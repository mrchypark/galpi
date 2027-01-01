package peercache

import (
	"context"
	"crypto/subtle"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHashRingDeterministicAndMembershipUpdates(t *testing.T) {
	ring := NewHashRing(32)
	if _, ok := ring.GetPeer("k1"); ok {
		t.Fatal("empty ring should not return a peer")
	}

	ring.SetNodes([]string{"http://10.0.0.1:8081/", "10.0.0.2:8081", "http://10.0.0.3:8081"})
	nodes := ring.Nodes()
	if len(nodes) != 3 {
		t.Fatalf("nodes = %v, want 3", nodes)
	}

	first, ok := ring.GetPeer("blob:ws/abc")
	if !ok || first == "" {
		t.Fatalf("GetPeer failed: %q %v", first, ok)
	}
	second, _ := ring.GetPeer("blob:ws/abc")
	if first != second {
		t.Fatalf("non-deterministic GetPeer: %q vs %q", first, second)
	}

	ring.RemoveNodes(first)
	after, ok := ring.GetPeer("blob:ws/abc")
	if !ok || after == first {
		t.Fatalf("after removal got %q (ok=%v), should move off %q", after, ok, first)
	}
}

func TestRelayForwardsToOwnerAndPreservesRange(t *testing.T) {
	payload := "0123456789abcdef"
	var ownerHits atomic.Int32
	var localHits atomic.Int32

	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get(DefaultHopHeader) != "1" {
			t.Errorf("expected %s=1, got %q", DefaultHopHeader, r.Header.Get(DefaultHopHeader))
		}
		ownerHits.Add(1)
		w.Header().Set("ETag", `"etag-1"`)
		http.ServeContent(w, r, "blob", time.Time{}, strings.NewReader(payload))
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr: "http://127.0.0.1:19999",
		Ring:     ring,
		KeyFunc: func(r *http.Request) (string, bool) {
			if r.Method != http.MethodGet {
				return "", false
			}
			return r.URL.Path, true
		},
	})

	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		_, _ = io.WriteString(w, "local-body")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	req.Header.Set("Range", "bytes=4-9")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", rec.Code)
	}
	if rec.Body.String() != "456789" {
		t.Fatalf("body = %q, want 456789", rec.Body.String())
	}
	if rec.Header().Get("ETag") != `"etag-1"` {
		t.Fatalf("etag = %q, want \"etag-1\"", rec.Header().Get("ETag"))
	}
	if ownerHits.Load() != 1 || localHits.Load() != 0 {
		t.Fatalf("ownerHits=%d localHits=%d, want 1/0", ownerHits.Load(), localHits.Load())
	}
	if st := relay.Stats(); st.Relayed != 1 || st.Fallbacks != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRelayPreventsForwardingLoopWithHopHeader(t *testing.T) {
	var ownerHits atomic.Int32
	var localHits atomic.Int32

	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr: "http://127.0.0.1:19999",
		Ring:     ring,
		KeyFunc:  func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		_, _ = io.WriteString(w, "handled-locally")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	req.Header.Set(DefaultHopHeader, "1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "handled-locally" {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if ownerHits.Load() != 0 || localHits.Load() != 1 {
		t.Fatalf("ownerHits=%d localHits=%d, want 0/1", ownerHits.Load(), localHits.Load())
	}
	if st := relay.Stats(); st.LoopSkipped != 1 {
		t.Fatalf("LoopSkipped = %d, want 1", st.LoopSkipped)
	}
}

func TestRelayFallsBackLocallyWhenOwnerFailsBeforeHeaders(t *testing.T) {
	// Start an owner that passes /healthz but immediately hijacks/closes on data request.
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 10 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "fallback-ok")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "fallback-ok" {
		t.Fatalf("status=%d body=%q, want 200 fallback-ok", rec.Code, rec.Body.String())
	}
	if st := relay.Stats(); st.Fallbacks != 1 || st.Relayed != 0 {
		t.Fatalf("stats = %+v, want Fallbacks=1 Relayed=0", st)
	}
}

func TestStartUpdaterPopulatesRingFromStaticProvider(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ring := NewHashRing(16)
	StartUpdater(ctx, ring, "http://10.0.0.1:8081", []Provider{
		&StaticProvider{Addrs: []string{"http://10.0.0.2:8081", "http://10.0.0.3:8081"}},
	}, 50*time.Millisecond, nil)

	nodes := ring.Nodes()
	if len(nodes) != 3 {
		t.Fatalf("nodes = %v, want 3", nodes)
	}
}

func TestRelayClientCancelDoesNotMarkHealthyPeerDown(t *testing.T) {
	started := make(chan struct{})
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/slow" {
			close(started)
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "owner-ok")
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})
	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 10 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "local-fallback")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/slow", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-started
	cancel()
	<-done

	// Subsequent request should still relay to ownerSrv (not fall back locally).
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/fast", nil))
	if rec.Body.String() != "owner-ok" {
		t.Fatalf("after client cancel got %q, want owner-ok (peer was wrongly marked down)", rec.Body.String())
	}
	if st := relay.Stats(); st.Relayed != 1 || st.Fallbacks != 0 {
		t.Fatalf("stats = %+v, want Relayed=1 Fallbacks=0", st)
	}
}

func TestRelayMutationDoesNotFallbackMidFlightByDefault(t *testing.T) {
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		// Hijack and close abruptly before writing response headers.
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("response writer does not support hijack")
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	var localCalls atomic.Int32
	var fallbackCalls atomic.Int32
	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 5 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
		OnFallback: func(_ *http.Request, _ string, _ error) {
			fallbackCalls.Add(1)
		},
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalls.Add(1)
		_, _ = io.WriteString(w, "local-mutation")
	}))

	// POST mid-flight failure must return 502 and NOT invoke local handler.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/items", strings.NewReader(`{"x":1}`)))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("POST mid-flight failure status = %d, want 502", rec.Code)
	}
	if localCalls.Load() != 0 || fallbackCalls.Load() != 0 {
		t.Fatalf("POST fell back locally: localCalls=%d fallbackCalls=%d", localCalls.Load(), fallbackCalls.Load())
	}
	if st := relay.Stats(); st.Errors != 1 || st.Relayed != 0 || st.Fallbacks != 0 {
		t.Fatalf("stats = %+v, want Errors=1 Relayed=0 Fallbacks=0", st)
	}

	// Custom ShouldFallback override can still opt in if desired.
	ring2 := NewHashRing(32)
	ring2.SetNodes([]string{ownerSrv.URL})
	relayOptIn := NewRelay(RelayConfig{
		SelfAddr:       "http://127.0.0.1:19999",
		Ring:           ring2,
		HealthTTL:      5 * time.Second,
		KeyFunc:        func(r *http.Request) (string, bool) { return r.URL.Path, true },
		ShouldFallback: func(_ *http.Request) bool { return true },
	})
	rec2 := httptest.NewRecorder()
	relayOptIn.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "opted-in-fallback")
	})).ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/items", nil))
	if rec2.Code != http.StatusOK || rec2.Body.String() != "opted-in-fallback" {
		t.Fatalf("opt-in ShouldFallback status=%d body=%q", rec2.Code, rec2.Body.String())
	}
}

func TestRelayCustomIsFromPeerRewriteAndHooks(t *testing.T) {
	const warmToken = "secret-peer-token"
	var gotAuth, gotFwdFor, gotReqID string
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		gotAuth = r.Header.Get("X-Patch-Fwd-Auth")
		gotFwdFor = r.Header.Get("X-Forwarded-For")
		gotReqID = r.Header.Get("X-Request-ID")
		_, _ = io.WriteString(w, "from-owner")
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	var forwardedPeer string
	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 5 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
		IsFromPeer: func(r *http.Request) bool {
			return subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Patch-Fwd-Auth")), []byte(warmToken)) == 1
		},
		Rewrite: func(pr *httputil.ProxyRequest, _ string) {
			pr.SetXForwarded()
			pr.Out.Header.Set("X-Patch-Fwd-Auth", warmToken)
			if id := pr.In.Header.Get("X-Request-ID"); id != "" {
				pr.Out.Header.Set("X-Request-ID", id)
			}
		},
		OnForward: func(_ *http.Request, targetPeer string) {
			forwardedPeer = targetPeer
		},
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "from-local")
	}))

	// 1. Spoofed X-PeerCache-Hop without valid token must NOT bypass relay.
	req := httptest.NewRequest(http.MethodGet, "/k1", nil)
	req.Header.Set(DefaultHopHeader, "1")
	req.Header.Set("X-Request-ID", "req-42")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Body.String() != "from-owner" {
		t.Fatalf("spoofed hop header bypassed relay: body=%q", rec.Body.String())
	}
	if forwardedPeer != ownerSrv.URL || gotAuth != warmToken || gotReqID != "req-42" || gotFwdFor == "" {
		t.Fatalf("hooks/rewrite mismatch: peer=%q auth=%q reqID=%q xff=%q", forwardedPeer, gotAuth, gotReqID, gotFwdFor)
	}

	// 2. Request with valid peer token is handled locally and counted as LoopSkipped.
	req2 := httptest.NewRequest(http.MethodGet, "/k1", nil)
	req2.Header.Set("X-Patch-Fwd-Auth", warmToken)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Body.String() != "from-local" {
		t.Fatalf("authenticated peer hop did not stay local: body=%q", rec2.Body.String())
	}
	if st := relay.Stats(); st.LoopSkipped != 1 || st.Relayed != 1 {
		t.Fatalf("stats = %+v, want LoopSkipped=1 Relayed=1", st)
	}
}

type dynamicProvider struct {
	mu    sync.Mutex
	addrs []string
}

func (p *dynamicProvider) Peers(_ context.Context) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.addrs...), nil
}

func (p *dynamicProvider) set(addrs ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.addrs = addrs
}

func TestHashRingSetNodesDiffAndUpdaterOnChange(t *testing.T) {
	ring := NewHashRing(16)
	added, removed := ring.SetNodes([]string{"http://10.0.0.2:8081", "http://10.0.0.1:8081"})
	if !slices.Equal(added, []string{"http://10.0.0.1:8081", "http://10.0.0.2:8081"}) || len(removed) != 0 {
		t.Fatalf("first SetNodes diff = (%v, %v)", added, removed)
	}
	if a, r := ring.SetNodes([]string{"http://10.0.0.1:8081", "http://10.0.0.2:8081"}); a != nil || r != nil {
		t.Fatalf("no-op SetNodes diff = (%v, %v), want nil, nil", a, r)
	}
	added, removed = ring.SetNodes([]string{"http://10.0.0.2:8081", "http://10.0.0.3:8081"})
	if !slices.Equal(added, []string{"http://10.0.0.3:8081"}) || !slices.Equal(removed, []string{"http://10.0.0.1:8081"}) {
		t.Fatalf("second SetNodes diff = (%v, %v)", added, removed)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	prov := &dynamicProvider{addrs: []string{"http://10.0.0.2:8081"}}
	ring2 := NewHashRing(16)
	ch := make(chan [2][]string, 4)
	StartUpdaterWithConfig(ctx, UpdaterConfig{
		Ring:      ring2,
		SelfAddr:  "http://10.0.0.1:8081",
		Providers: []Provider{prov},
		Interval:  20 * time.Millisecond,
		OnChange: func(added, removed []string) {
			ch <- [2][]string{added, removed}
		},
	})

	select {
	case ev := <-ch:
		if !slices.Equal(ev[0], []string{"http://10.0.0.2:8081"}) || len(ev[1]) != 0 {
			t.Fatalf("initial OnChange = (%v, %v)", ev[0], ev[1])
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial OnChange")
	}

	prov.set("http://10.0.0.3:8081")
	select {
	case ev := <-ch:
		if !slices.Equal(ev[0], []string{"http://10.0.0.3:8081"}) || !slices.Equal(ev[1], []string{"http://10.0.0.2:8081"}) {
			t.Fatalf("update OnChange = (%v, %v)", ev[0], ev[1])
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for update OnChange")
	}
}
