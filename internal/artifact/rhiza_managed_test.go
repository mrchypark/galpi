package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/operator"
)

func clearRhizaModeEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"RHIZA_APP_MODE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "POD_NAME", "POD_UID", "POD_NAMESPACE",
		"RHIZA_GENERATION_GUARD", "ARTIFACT_RHIZA_DIR", "ARTIFACT_RHIZA_BACKUP_DIR", "ARTIFACT_RHIZA_OBJECT_CONFIG",
		"ARTIFACT_RHIZA_MODE", "RHIZA_LOCAL", "RHIZA_CLUSTER_ID", "RHIZA_NODE_ID", "RHIZA_CLUSTER_MEMBERS",
		"RHIZA_DATA_DIR", "RHIZA_PEER_ADDR", "RHIZA_LEARNER", "RHIZA_PEER_TOKEN", "RHIZA_PEER_TOKENS", "RHIZA_ADMIN_TOKEN",
	} {
		t.Setenv(key, "")
	}
}

func setManagedIdentity(t *testing.T) {
	t.Helper()
	t.Setenv("RHIZA_CLUSTER_NAME", "galpi")
	t.Setenv("RHIZA_CLUSTER_UID", "uid-1")
	t.Setenv("POD_NAME", "pod-1")
	t.Setenv("POD_UID", "pod-uid-1")
	t.Setenv("POD_NAMESPACE", "galpi")
}

func TestResolveManagedRhizaMode(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(t *testing.T)
		managed bool
		wantErr bool
	}{
		{name: "direct default", setup: func(*testing.T) {}, managed: false},
		{name: "direct chart pod", setup: func(t *testing.T) { t.Setenv("POD_NAME", "pod-1") }, managed: false},
		{name: "direct explicit", setup: func(t *testing.T) {
			t.Setenv("RHIZA_APP_MODE", "direct")
			t.Setenv("POD_NAME", "pod-1")
		}, managed: false},
		{name: "managed detected", setup: setManagedIdentity, managed: true},
		{name: "managed explicit", setup: func(t *testing.T) {
			setManagedIdentity(t)
			t.Setenv("RHIZA_APP_MODE", "managed")
		}, managed: true},
		{name: "managed guard env", setup: func(t *testing.T) {
			setManagedIdentity(t)
			t.Setenv("RHIZA_GENERATION_GUARD", "before-ack-v1")
		}, managed: true},
		{name: "invalid mode", setup: func(t *testing.T) { t.Setenv("RHIZA_APP_MODE", "typo") }, wantErr: true},
		{name: "partial identity", setup: func(t *testing.T) { t.Setenv("RHIZA_CLUSTER_NAME", "galpi") }, wantErr: true},
		{name: "partial guard marker", setup: func(t *testing.T) {
			t.Setenv("RHIZA_GENERATION_GUARD", "before-ack-v1")
		}, wantErr: true},
		{name: "direct conflicts with operator", setup: func(t *testing.T) {
			t.Setenv("RHIZA_APP_MODE", "direct")
			t.Setenv("RHIZA_CLUSTER_NAME", "galpi")
		}, wantErr: true},
		{name: "managed conflicts with rhiza dir", setup: func(t *testing.T) {
			setManagedIdentity(t)
			t.Setenv("ARTIFACT_RHIZA_DIR", "/data")
		}, wantErr: true},
		{name: "managed conflicts with cluster id", setup: func(t *testing.T) {
			setManagedIdentity(t)
			t.Setenv("RHIZA_CLUSTER_ID", "cluster-a")
		}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearRhizaModeEnv(t)
			tc.setup(t)
			managed, err := resolveManagedRhizaMode()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("resolveManagedRhizaMode() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveManagedRhizaMode() error = %v", err)
			}
			if managed != tc.managed {
				t.Fatalf("resolveManagedRhizaMode() = %v, want %v", managed, tc.managed)
			}
		})
	}
}

type guardProbeStubApp struct {
	managedruntime.App
	called bool
	auth   string
	nonce  string
	result network.RecoveryProbe
	err    error
}

func (a *guardProbeStubApp) GuardProbe(_ context.Context, auth, nonce string) (network.RecoveryProbe, error) {
	a.called = true
	a.auth = auth
	a.nonce = nonce
	if a.err != nil {
		return network.RecoveryProbe{}, a.err
	}
	return a.result, nil
}

func TestGuardProbeHandlerChain(t *testing.T) {
	nonce := strings.Repeat("ab", 32)
	newHandler := func(err error) (*guardProbeStubApp, http.Handler) {
		app := &guardProbeStubApp{
			result: network.RecoveryProbe{
				Nonce:  nonce,
				Status: network.VoterRecoveryStatus{NodeID: "node-1", Ready: true, Quorum: true},
				MAC:    "00",
			},
			err: err,
		}
		store := &rhizaStore{managed: true, db: managedRhizaRuntime{app: app}}
		mux := http.NewServeMux()
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		})
		mux.HandleFunc("/api/v1/example", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("api"))
		})
		return app, store.guardProbeHandler(mux)
	}
	request := func(method, target, auth string) *http.Request {
		req := httptest.NewRequest(method, target, nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		return req
	}

	t.Run("valid probe", func(t *testing.T) {
		app, handler := newHandler(nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request(http.MethodGet, "/recovery/probe?nonce="+nonce, "Bearer secret"))
		if response.Code != http.StatusOK || !app.called || app.auth != "Bearer secret" || app.nonce != nonce {
			t.Fatalf("status=%d called=%t auth=%q nonce=%q", response.Code, app.called, app.auth, app.nonce)
		}
		var body network.RecoveryProbe
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || body.Nonce != nonce || body.Status.NodeID != "node-1" {
			t.Fatalf("body=%s err=%v", response.Body.String(), err)
		}
	})

	reject := []struct {
		name   string
		method string
		target string
		auth   string
	}{
		{name: "missing auth", method: http.MethodGet, target: "/recovery/probe?nonce=" + nonce},
		{name: "wrong method", method: http.MethodPost, target: "/recovery/probe?nonce=" + nonce, auth: "Bearer secret"},
		{name: "short nonce", method: http.MethodGet, target: "/recovery/probe?nonce=abcd", auth: "Bearer secret"},
		{name: "non-hex nonce", method: http.MethodGet, target: "/recovery/probe?nonce=" + strings.Repeat("zz", 32), auth: "Bearer secret"},
		{name: "extra query", method: http.MethodGet, target: "/recovery/probe?nonce=" + nonce + "&x=1", auth: "Bearer secret"},
	}
	for _, tc := range reject {
		t.Run(tc.name, func(t *testing.T) {
			app, handler := newHandler(nil)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request(tc.method, tc.target, tc.auth))
			if response.Code != http.StatusForbidden || app.called {
				t.Fatalf("status=%d called=%t", response.Code, app.called)
			}
		})
	}

	t.Run("forbidden probe", func(t *testing.T) {
		_, handler := newHandler(managedsql.ErrGuardProbeForbidden)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request(http.MethodGet, "/recovery/probe?nonce="+nonce, "Bearer wrong"))
		if response.Code != http.StatusForbidden {
			t.Fatalf("status=%d", response.Code)
		}
	})

	t.Run("probe error", func(t *testing.T) {
		_, handler := newHandler(errors.New("no quorum"))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request(http.MethodGet, "/recovery/probe?nonce="+nonce, "Bearer secret"))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("status=%d", response.Code)
		}
	})

	t.Run("normal routes preserved", func(t *testing.T) {
		app, handler := newHandler(nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request(http.MethodGet, "/api/v1/example", ""))
		if response.Code != http.StatusOK || response.Body.String() != "api" || app.called {
			t.Fatalf("status=%d body=%q called=%t", response.Code, response.Body.String(), app.called)
		}
	})

	t.Run("non-managed store passes probe through", func(t *testing.T) {
		store := &rhizaStore{}
		next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("next"))
		})
		response := httptest.NewRecorder()
		store.guardProbeHandler(next).ServeHTTP(response, request(http.MethodGet, "/recovery/probe?nonce="+nonce, ""))
		if response.Code != http.StatusOK || response.Body.String() != "next" {
			t.Fatalf("status=%d body=%q", response.Code, response.Body.String())
		}
	})
}

func TestManagedContentConfigAndPrefixValidation(t *testing.T) {
	profileJSON := `{
		"ApplicationProtocol": "rhiza-managed-request-append-only/v1",
		"InitImage": "ghcr.io/mrchypark/rhiza-operator:v0.38.0@sha256:1111111111111111111111111111111111111111111111111111111111111111",
		"PeerPort": 9000,
		"EvidenceFormat": "rhiza-managed-request-append-only/v1",
		"ProfileSecretName": "galpi-runtime",
		"Storage": {
			"enable_reconfiguration": true,
			"admin_token": "admin",
			"objstore_provider": "s3",
			"objstore_endpoint": "versity:9000",
			"objstore_bucket": "galpi-guard",
			"objstore_prefix": "rhiza-managed",
			"objstore_region": "us-east-1",
			"objstore_insecure": true,
			"objstore_access_key": "access",
			"objstore_secret_key": "secret",
			"objstore_durability": "before-ack"
		}
	}`
	profile, err := operator.DecodeV1Alpha2RuntimeProfile(strings.NewReader(profileJSON))
	if err != nil {
		t.Fatalf("decode profile: %v", err)
	}
	cfg := managedContentConfig(profile)
	if !cfg.Local || cfg.ObjStoreProvider != "s3" || cfg.ObjStoreEndpoint != "versity:9000" ||
		cfg.ObjStoreBucket != "galpi-guard" || cfg.ObjStorePrefix != "rhiza-managed" || cfg.ObjStoreRegion != "us-east-1" ||
		!cfg.ObjStoreInsecure || cfg.ObjStoreAccessKey != "access" || cfg.ObjStoreSecretKey != "secret" ||
		cfg.ObjStoreDurability != "before-ack" {
		t.Fatalf("managedContentConfig() did not copy storage settings: %+v", cfg)
	}
	if err := validateArtifactRuntimeConfig(cfg, "content/"); err != nil {
		t.Fatalf("valid content prefix rejected: %v", err)
	}
	if err := validateArtifactRuntimeConfig(cfg, "rhiza-managed/content"); err == nil {
		t.Fatal("overlapping content prefix was accepted")
	}
	if err := validateArtifactRuntimeConfig(cfg, ""); err == nil {
		t.Fatal("empty content prefix was accepted")
	}
}

type managedRecoveryStubApp struct {
	managedruntime.App
	recoverFn func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error)
	statusFn  func(context.Context, network.RequestStatusRequest) (network.RequestStatusResponse, error)
}

func (a *managedRecoveryStubApp) RecoverRequest(ctx context.Context, selector network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
	if a.recoverFn == nil {
		return managedsql.RecoveryResult{}, errors.New("unexpected RecoverRequest call")
	}
	return a.recoverFn(ctx, selector)
}

func (a *managedRecoveryStubApp) RequestStatus(ctx context.Context, selector network.RequestStatusRequest) (network.RequestStatusResponse, error) {
	if a.statusFn == nil {
		return network.RequestStatusResponse{}, errors.New("unexpected RequestStatus call")
	}
	return a.statusFn(ctx, selector)
}

type managedStatusOnlyApp struct {
	managedruntime.App
	statusFn func(context.Context, network.RequestStatusRequest) (network.RequestStatusResponse, error)
}

func (a *managedStatusOnlyApp) RequestStatus(ctx context.Context, selector network.RequestStatusRequest) (network.RequestStatusResponse, error) {
	return a.statusFn(ctx, selector)
}

func TestManagedResolveExecute(t *testing.T) {
	request := rhiza.ExecuteRequest{RequestID: "revision-abc"}
	confirmedReceipt := rhiza.MutationReceipt{Slot: 7, Status: rhiza.MutationCommitted}

	t.Run("recover confirms durable retained receipt", func(t *testing.T) {
		app := &managedRecoveryStubApp{
			recoverFn: func(_ context.Context, selector network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
				if selector.Kind != "sql" || selector.RequestID != request.RequestID {
					t.Fatalf("selector=%+v", selector)
				}
				return managedsql.RecoveryResult{
					Kind:      "sql",
					RequestID: []byte(request.RequestID),
					SQL:       &managedsql.ExecuteResponse{MutationReceipt: confirmedReceipt},
				}, nil
			},
		}
		result, err := (managedRhizaRuntime{app: app}).ResolveExecute(context.Background(), request)
		if err != nil || result.State != network.ResolveExecuteRetained ||
			result.Durability != network.ResolveExecuteDurabilityConfirmed ||
			result.Receipt == nil || *result.Receipt != confirmedReceipt {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		if !(&rhizaStore{durability: rhiza.ObjectStoreDurabilityBeforeAck}).usableResolution(result) {
			t.Fatal("confirmed managed resolution was rejected by usableResolution")
		}
	})

	t.Run("missing original is unknown or expired", func(t *testing.T) {
		app := &managedRecoveryStubApp{
			recoverFn: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
				return managedsql.RecoveryResult{}, errors.New("request original is unknown or expired")
			},
			statusFn: func(context.Context, network.RequestStatusRequest) (network.RequestStatusResponse, error) {
				return network.RequestStatusResponse{State: "unknown_or_expired"}, nil
			},
		}
		result, err := (managedRhizaRuntime{app: app}).ResolveExecute(context.Background(), request)
		if err != nil || result.State != network.ResolveExecuteUnknownOrExpired {
			t.Fatalf("result=%+v err=%v", result, err)
		}
	})

	t.Run("barrier failure stays an error", func(t *testing.T) {
		app := &managedRecoveryStubApp{
			recoverFn: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
				return managedsql.RecoveryResult{}, errors.New("original SQL result is not durably confirmed")
			},
			statusFn: func(context.Context, network.RequestStatusRequest) (network.RequestStatusResponse, error) {
				receipt := confirmedReceipt
				return network.RequestStatusResponse{State: string(rhiza.MutationCommitted), Receipt: &receipt}, nil
			},
		}
		if _, err := (managedRhizaRuntime{app: app}).ResolveExecute(context.Background(), request); err == nil {
			t.Fatal("barrier failure was not propagated")
		}
	})

	t.Run("recover with no receipt is unknown or expired", func(t *testing.T) {
		app := &managedRecoveryStubApp{
			recoverFn: func(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
				return managedsql.RecoveryResult{Kind: "sql", RequestID: []byte(request.RequestID)}, nil
			},
		}
		result, err := (managedRhizaRuntime{app: app}).ResolveExecute(context.Background(), request)
		if err != nil || result.State != network.ResolveExecuteUnknownOrExpired {
			t.Fatalf("result=%+v err=%v", result, err)
		}
	})

	t.Run("status only fallback stays fail closed", func(t *testing.T) {
		receipt := confirmedReceipt
		app := &managedStatusOnlyApp{statusFn: func(context.Context, network.RequestStatusRequest) (network.RequestStatusResponse, error) {
			return network.RequestStatusResponse{State: string(rhiza.MutationCommitted), Receipt: &receipt}, nil
		}}
		result, err := (managedRhizaRuntime{app: app}).ResolveExecute(context.Background(), request)
		if err != nil || result.State != network.ResolveExecuteRetained ||
			result.Durability != network.ResolveExecuteDurabilityUnknown {
			t.Fatalf("result=%+v err=%v", result, err)
		}
		if (&rhizaStore{durability: rhiza.ObjectStoreDurabilityBeforeAck}).usableResolution(result) {
			t.Fatal("unconfirmed status observation was accepted")
		}
	})
}

func TestPeerRecoveryUnavailableInManagedMode(t *testing.T) {
	index := &revisionStore{index: &rhizaStore{managed: true, reconfiguration: true}}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/peers/retired-peer/recover", strings.NewReader(`{"writer_fenced":true}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	peerRecoveryHTTPHandler(index).ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "managed by the Rhiza operator") {
		t.Fatalf("status=%d body=%q", response.Code, response.Body.String())
	}
}

type liveGuardApp struct{ guardProbeStubApp }

func (*liveGuardApp) Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	return rhiza.QueryResponse{}, errors.New("sealed source")
}

func (*liveGuardApp) AuthorizeGuardAdmin(auth string) error {
	if auth != "Bearer test" {
		return managedsql.ErrGuardProbeForbidden
	}
	return nil
}

func TestManagedLiveHandoff(t *testing.T) {
	store := &rhizaStore{managed: true, db: managedRhizaRuntime{app: &liveGuardApp{}}}
	handler := artifactRuntimeHandler(http.NotFoundHandler(), store, nil, nil)
	control := `{"operation":"` + strings.Repeat("a", 64) + `","targetUID":"next"}`
	send := func(method, path, body string, admin bool, expected int) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if admin {
			req.Header.Set("Authorization", "Bearer test")
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != expected {
			t.Fatalf("%s %s: got %d, want %d", method, path, w.Code, expected)
		}
	}
	for _, path := range []string{"/recovery/drain", "/recovery/drain-abort", "/recovery/handoff"} {
		send("POST", path, control, false, 403)
	}
	send("POST", "/recovery/drain", control, true, 200)
	for _, p := range []string{"/healthz", "/readyz"} {
		send("GET", p, "", false, 204)
	}
	send("PUT", "/api/v1/blobs/workspaces/test", strings.Repeat("x", (4<<20)+1), false, 413)
	send("POST", "/recovery/drain-abort", control, true, 204)
	send("PUT", "/api/v1/blobs/workspaces/test", "", false, 404)
}

func TestManagedHandoffRetriesSealedReadAndForwardsRevision(t *testing.T) {
	const target = "/api/v1/artifact/workspaces/test/collections/pages/artifacts/doc?operation=a%2Bb"
	revision := strings.Repeat("r", revisionObjectLimit)
	green := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != target || r.Host != "example.com" {
			t.Errorf("unexpected route %s %s", r.Host, r.RequestURI)
		}
		if r.Method == http.MethodPut {
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != revision {
				t.Error("forwarded revision mismatch")
			}
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer green.Close()
	sealed := make(chan struct{})
	store := &rhizaStore{managed: true, db: managedRhizaRuntime{app: &liveGuardApp{}}}
	handler := artifactRuntimeHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, err := (&revisionStore{index: store}).Head(r.Context(), "test", "pages", "doc")
		artifactHTTPResult(w, err)
		close(sealed)
	}), store, nil, nil)
	control := func(path string, targets []string) {
		t.Helper()
		body := map[string]any{"operation": strings.Repeat("b", 64), "targetUID": "green"}
		if targets != nil {
			body["targets"] = targets
		}
		data, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != 200 {
			t.Fatalf("%s returned %d", path, w.Code)
		}
	}
	control("/recovery/drain", nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	read := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, target, nil))
		read <- w.Code
	}()
	select {
	case <-sealed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	control("/recovery/handoff", []string{strings.TrimPrefix(green.URL, "http://")})
	select {
	case code := <-read:
		if code != 201 {
			t.Fatalf("read returned %d", code)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodPut, target, strings.NewReader(revision)))
	if w.Code != 201 {
		t.Fatalf("write returned %d", w.Code)
	}
}

func (a *liveGuardApp) Ready(context.Context) error { return a.err }

func TestManagedReadinessUsesHostAdmissionWithoutQuorumQuery(t *testing.T) {
	app := &liveGuardApp{}
	store := &rhizaStore{managed: true, db: managedRhizaRuntime{app: app}}
	ready := func() error { return artifactReady(t.Context(), store, &revisionStore{}, &artifactReleaseStore{}) }
	if err := ready(); err != nil {
		t.Fatalf("ready managed voter: %v", err)
	}
	if err := store.CheckQuorum(t.Context()); err == nil {
		t.Fatal("explicit quorum check skipped")
	}
	app.err = errors.New("voter not admitted")
	if err := ready(); !errors.Is(err, app.err) {
		t.Fatalf("admission failure lost: %v", err)
	}
}
