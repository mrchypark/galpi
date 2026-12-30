package artifact

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

// Run against the disposable, port-forwarded GoAuthy fixture only. The TLS
// proxy terminates a test certificate and forwards to the local kube tunnel.
func TestDriveGoauthyKiriWorkload(t *testing.T) {
	base := os.Getenv("GALPI_TEST_WORKLOAD_LOOPBACK")
	if base == "" {
		t.Skip("requires disposable GoAuthy test issuer")
	}
	target, err := url.Parse(base)
	if err != nil || target.Scheme != "http" || target.Hostname() != "127.0.0.1" || target.Port() == "" || target.User != nil || target.Path != "" || target.RawQuery != "" || target.Fragment != "" {
		t.Fatal("expected local test tunnel")
	}
	proxy := httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(target))
	defer proxy.Close()
	secret := filepath.Join(t.TempDir(), "fixture-client")
	if err = os.WriteFile(secret, []byte("local-fixture-only-never-deploy"), 0600); err != nil {
		t.Fatal(err)
	}
	var written bool
	google := driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Authorization") != "Bearer fixture-rotated" {
			t.Fatal("expected refreshed credential")
		}
		switch r.Method {
		case http.MethodPost:
			data, err := io.ReadAll(r.Body)
			if err != nil || !strings.Contains(string(data), "kiri-test-body") {
				t.Fatal("upload body")
			}
			written = true
			return driveGoauthyProtocolResponse(200, `{"id":"fixture-object"}`, nil), nil
		case http.MethodGet:
			if !written || !strings.HasSuffix(r.URL.Path, "/fixture-object") {
				t.Fatal("unexpected read")
			}
			return driveGoauthyProtocolResponse(200, "kiri-test-body", nil), nil
		}
		t.Fatal("unexpected Drive operation")
		return nil, nil
	})
	client, err := newDriveGoauthyClient(driveGoauthyConfig{AuthMode: "client_credentials", Issuer: proxy.URL, GrantID: os.Getenv("GALPI_TEST_WORKLOAD_GRANT"), ProviderID: "fixture-provider", ConnectionGeneration: "fixture-generation", AccountID: "fixture-account", Scopes: []string{"https://www.googleapis.com/auth/drive.file"}, CredentialVersion: 1, Resource: "https://api.example.test/v1", ConsumerClientID: "fixture-worker", ClientSecretFile: secret, issuerTransport: proxy.Client().Transport, googleTransport: google})
	if err != nil {
		t.Fatal(err)
	}
	service, err := drive.NewService(t.Context(), option.WithHTTPClient(client))
	if err != nil {
		t.Fatal(err)
	}
	file, err := service.Files.Create(&drive.File{Name: "fixture"}).Media(strings.NewReader("kiri-test-body")).Do()
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Files.Get(file.Id).Download()
	if err != nil {
		t.Fatal(err)
	}
	defer result.Body.Close()
	data, err := io.ReadAll(result.Body)
	if err != nil || string(data) != "kiri-test-body" {
		t.Fatal("wrong downloaded object")
	}
}
