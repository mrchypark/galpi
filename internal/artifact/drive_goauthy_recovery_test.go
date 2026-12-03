package artifact

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func driveGoauthyRecoveryRequest(t *testing.T, client *http.Client, ctx context.Context) error {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.googleapis.com/drive/v3/files/generateIds", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(r)
	if resp != nil {
		_ = resp.Body.Close()
	}
	return err
}

func TestDriveGoauthyRecoveryRefreshesAfterRefreshing(t *testing.T) {
	f := newDriveGoauthyProtocolFixture(t)
	f.cfg.now = func() time.Time { return f.now }
	var waits, credentials, statuses, googleCalls int
	f.cfg.wait = func(context.Context, time.Duration) error { waits++; return nil }
	f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/base/oidc/token":
			return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential":
			credentials++
			if credentials == 1 {
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			}
			return driveGoauthyProtocolResponse(http.StatusOK, f.delivery("google-token", 6), nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential-status":
			statuses++
			state := "refreshing"
			if statuses == 2 {
				state = "ready"
			}
			return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":6,"connected":`+map[bool]string{true: "true", false: "false"}[state == "ready"]+`,"state":"`+state+`"}`, nil), nil
		default:
			t.Fatalf("unexpected issuer request %s", r.URL)
			return nil, nil
		}
	})
	f.cfg.googleTransport = driveGoauthyProtocolRT(func(*http.Request) (*http.Response, error) {
		googleCalls++
		return driveGoauthyProtocolResponse(http.StatusOK, "{}", nil), nil
	})
	client, err := newDriveGoauthyClient(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := driveGoauthyRecoveryRequest(t, client, context.Background()); err != nil {
		t.Fatal(err)
	}
	if waits != 1 || credentials != 2 || statuses != 2 || googleCalls != 1 {
		t.Fatalf("waits=%d credentials=%d statuses=%d google=%d", waits, credentials, statuses, googleCalls)
	}
}

func TestDriveGoauthyRecoveryBoundsRefreshingAndHonorsCancellation(t *testing.T) {
	t.Run("bounded", func(t *testing.T) {
		f := newDriveGoauthyProtocolFixture(t)
		f.cfg.now = func() time.Time { return f.now }
		var waits, statuses, googleCalls int
		f.cfg.wait = func(ctx context.Context, delay time.Duration) error {
			if delay != 5*time.Second {
				t.Fatalf("refresh polling delay=%s", delay)
			}
			deadline, ok := ctx.Deadline()
			if !ok || deadline.After(time.Now().Add(time.Minute)) {
				t.Fatal("refresh recovery must have a one-minute deadline")
			}
			waits++
			return nil
		}
		f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/base/oidc/token":
				return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential":
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential-status":
				statuses++
				return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":5,"connected":false,"state":"refreshing"}`, nil), nil
			default:
				t.Fatalf("unexpected issuer request %s", r.URL)
				return nil, nil
			}
		})
		f.cfg.googleTransport = driveGoauthyProtocolRT(func(*http.Request) (*http.Response, error) {
			googleCalls++
			return nil, errors.New("Google must not be called")
		})
		client, err := newDriveGoauthyClient(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := driveGoauthyRecoveryRequest(t, client, context.Background()); !errors.Is(err, errDriveGoauthyRetryable) {
			t.Fatalf("error=%v", err)
		}
		if waits != 12 || statuses != 13 || googleCalls != 0 {
			t.Fatalf("waits=%d statuses=%d google=%d", waits, statuses, googleCalls)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		f := newDriveGoauthyProtocolFixture(t)
		f.cfg.now = func() time.Time { return f.now }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f.cfg.wait = func(ctx context.Context, _ time.Duration) error { cancel(); <-ctx.Done(); return ctx.Err() }
		f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/base/oidc/token":
				return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential":
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential-status":
				return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":5,"connected":false,"state":"refreshing"}`, nil), nil
			default:
				t.Fatalf("unexpected issuer request %s", r.URL)
				return nil, nil
			}
		})
		client, err := newDriveGoauthyClient(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := driveGoauthyRecoveryRequest(t, client, ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("error=%v", err)
		}
	})
	t.Run("version-fence", func(t *testing.T) {
		f := newDriveGoauthyProtocolFixture(t)
		f.cfg.now = func() time.Time { return f.now }
		var credentials, statuses, googleCalls int
		f.cfg.wait = func(context.Context, time.Duration) error { return nil }
		f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/base/oidc/token":
				return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential":
				credentials++
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential-status":
				statuses++
				version, state, connected := "7", "refreshing", "false"
				if statuses == 2 {
					version, state, connected = "6", "ready", "true"
				}
				return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":`+version+`,"connected":`+connected+`,"state":"`+state+`"}`, nil), nil
			default:
				t.Fatalf("unexpected issuer request %s", r.URL)
				return nil, nil
			}
		})
		f.cfg.googleTransport = driveGoauthyProtocolRT(func(*http.Request) (*http.Response, error) {
			googleCalls++
			return nil, errors.New("Google must not be called")
		})
		client, err := newDriveGoauthyClient(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := driveGoauthyRecoveryRequest(t, client, context.Background()); err == nil {
			t.Fatal("accepted a ready status below a verified refreshing version")
		}
		if credentials != 1 || statuses != 2 || googleCalls != 0 {
			t.Fatalf("credentials=%d statuses=%d google=%d", credentials, statuses, googleCalls)
		}
	})
}

func TestDriveGoauthyRecoveryRefreshConflictAndTerminalFailures(t *testing.T) {
	t.Run("conflict", func(t *testing.T) {
		f := newDriveGoauthyProtocolFixture(t)
		f.cfg.now = func() time.Time { return f.now }
		var credentials, statuses, refreshes, waits, googleCalls int
		f.cfg.wait = func(context.Context, time.Duration) error { waits++; return nil }
		f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/base/oidc/token":
				return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential":
				credentials++
				if credentials < 3 {
					return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
				}
				return driveGoauthyProtocolResponse(http.StatusOK, f.delivery("google-token", 8), nil), nil
			case "/base/auth/v1/connection-grants/grant-01/credential-status":
				statuses++
				version := "7"
				if statuses == 2 {
					version = "8"
				}
				return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":`+version+`,"connected":true,"state":"ready"}`, nil), nil
			case "/base/auth/v1/connection-grants/grant-01/refresh":
				refreshes++
				return driveGoauthyProtocolResponse(http.StatusConflict, "", nil), nil
			default:
				t.Fatalf("unexpected issuer request %s", r.URL)
				return nil, nil
			}
		})
		f.cfg.googleTransport = driveGoauthyProtocolRT(func(*http.Request) (*http.Response, error) {
			googleCalls++
			return driveGoauthyProtocolResponse(http.StatusOK, "{}", nil), nil
		})
		client, err := newDriveGoauthyClient(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := driveGoauthyRecoveryRequest(t, client, context.Background()); err != nil {
			t.Fatal(err)
		}
		if credentials != 3 || statuses != 2 || refreshes != 1 || waits != 1 || googleCalls != 1 {
			t.Fatalf("credentials=%d statuses=%d refreshes=%d waits=%d google=%d", credentials, statuses, refreshes, waits, googleCalls)
		}
	})
	for _, tc := range []struct {
		name          string
		statusBody    string
		refreshStatus int
		refreshes     int
	}{
		{name: "uncertain", statusBody: `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":5,"connected":false,"state":"uncertain"}`},
		{name: "refresh-502", statusBody: `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":5,"connected":true,"state":"ready"}`, refreshStatus: http.StatusBadGateway, refreshes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDriveGoauthyProtocolFixture(t)
			f.cfg.now = func() time.Time { return f.now }
			var refreshes, googleCalls int
			f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/base/oidc/token":
					return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
				case "/base/auth/v1/connection-grants/grant-01/credential":
					return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
				case "/base/auth/v1/connection-grants/grant-01/credential-status":
					return driveGoauthyProtocolResponse(http.StatusOK, tc.statusBody, nil), nil
				case "/base/auth/v1/connection-grants/grant-01/refresh":
					refreshes++
					return driveGoauthyProtocolResponse(tc.refreshStatus, "", nil), nil
				default:
					t.Fatalf("unexpected issuer request %s", r.URL)
					return nil, nil
				}
			})
			f.cfg.googleTransport = driveGoauthyProtocolRT(func(*http.Request) (*http.Response, error) {
				googleCalls++
				return nil, errors.New("Google must not be called")
			})
			client, err := newDriveGoauthyClient(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := driveGoauthyRecoveryRequest(t, client, context.Background()); err == nil {
				t.Fatal("terminal recovery was accepted")
			}
			if refreshes != tc.refreshes || googleCalls != 0 {
				t.Fatalf("refreshes=%d google=%d", refreshes, googleCalls)
			}
		})
	}
}
