package artifact

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGalpiCacheRelayKey(t *testing.T) {
	hash := strings.Repeat("a", 64)
	tests := []struct {
		name    string
		method  string
		path    string
		wantKey string
		wantOK  bool
	}{
		{
			name:    "workspace blob GET",
			method:  http.MethodGet,
			path:    "/api/v1/blobs/workspaces/ws1/" + hash,
			wantKey: "blob:ws1/" + hash,
			wantOK:  true,
		},
		{
			name:    "collection blob GET shares workspace blob key",
			method:  http.MethodGet,
			path:    "/api/v1/artifact/workspaces/ws1/collections/assets/blobs/" + hash,
			wantKey: "blob:ws1/" + hash,
			wantOK:  true,
		},
		{
			name:    "immutable revision GET",
			method:  http.MethodGet,
			path:    "/api/v1/artifact/workspaces/ws1/collections/pages/artifacts/home/revisions/" + hash,
			wantKey: "rev:ws1/pages/home/" + hash,
			wantOK:  true,
		},
		{
			name:   "blob POST stays local",
			method: http.MethodPost,
			path:   "/api/v1/blobs/workspaces/ws1",
			wantOK: false,
		},
		{
			name:   "mutable head GET stays local",
			method: http.MethodGet,
			path:   "/api/v1/artifact/workspaces/ws1/collections/pages/artifacts/home/head",
			wantOK: false,
		},
		{
			name:   "healthz stays local",
			method: http.MethodGet,
			path:   "/healthz",
			wantOK: false,
		},
		{
			name:   "HEAD stays local",
			method: http.MethodHead,
			path:   "/api/v1/blobs/workspaces/ws1/" + hash,
			wantOK: false,
		},
		{
			name:   "query string stays local",
			method: http.MethodGet,
			path:   "/api/v1/blobs/workspaces/ws1/" + hash + "?foo=bar",
			wantOK: false,
		},
		{
			name:   "readyz stays local",
			method: http.MethodGet,
			path:   "/readyz",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			gotKey, gotOK := galpiCacheRelayKey(req)
			if gotOK != tc.wantOK || gotKey != tc.wantKey {
				t.Fatalf("galpiCacheRelayKey(%s %s) = (%q, %v), want (%q, %v)", tc.method, tc.path, gotKey, gotOK, tc.wantKey, tc.wantOK)
			}
		})
	}
}

func TestPeerCacheRequiresSelfAddrWhenEnabled(t *testing.T) {
	t.Setenv(peerCacheServiceEnv, "galpi-headless.galpi.svc.cluster.local")
	t.Setenv(peerCacheSelfEnv, "")
	t.Setenv("POD_IP", "")
	if err := validatePeerCacheConfig("0.0.0.0:8081"); err == nil {
		t.Fatal("expected error when self address and POD_IP are both unset")
	}
}

func TestPeerCacheRejectsMalformedURLsAndEmptyCommaList(t *testing.T) {
	t.Run("comma-only peers disabled", func(t *testing.T) {
		t.Setenv(peerCacheServiceEnv, "")
		t.Setenv(peerCachePeersEnv, " , , ")
		cfg, err := peerCacheConfigFromEnv("0.0.0.0:8081")
		if err != nil || cfg.enabled {
			t.Fatalf("cfg=%+v err=%v, want disabled", cfg, err)
		}
	})
	for _, bad := range []string{"ftp://10.0.0.2:8081", "http://10.0.0.2:badport", "http://10.0.0.2:8081/prefix", ":8081", "http://10.0.0.2:8081?"} {
		t.Run(bad, func(t *testing.T) {
			t.Setenv(peerCacheServiceEnv, "")
			t.Setenv(peerCachePeersEnv, bad)
			t.Setenv(peerCacheSelfEnv, "http://10.0.0.1:8081")
			if err := validatePeerCacheConfig("0.0.0.0:8081"); err == nil {
				t.Fatalf("expected error for malformed peer URL %q", bad)
			}
		})
	}
}

func TestArtifactDiskCacheDirEnv(t *testing.T) {
	base := filepath.Join(t.TempDir(), "cache-root")
	t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", "1048576")
	t.Setenv("ARTIFACT_DISK_CACHE_DIR", base)

	cache, err := newBlobCacheFromEnv()
	if err != nil {
		t.Fatalf("newBlobCacheFromEnv: %v", err)
	}
	if cache == nil {
		t.Fatal("expected non-nil disk cache")
	}
	defer cache.Close()

	if !strings.HasPrefix(cache.dir, base+string(os.PathSeparator)) {
		t.Fatalf("cache.dir = %q, want prefix %q", cache.dir, base)
	}
}

func TestWrapWithPeerCacheDisabledByDefault(t *testing.T) {
	called := false
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	})
	h, err := wrapWithPeerCache(context.Background(), "0.0.0.0:8081", inner)
	if err != nil {
		t.Fatalf("wrapWithPeerCache: %v", err)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if !called || rec.Code != http.StatusOK {
		t.Fatalf("called=%v code=%d", called, rec.Code)
	}
}
