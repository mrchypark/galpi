package artifact

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

type driveGoauthyProtocolRT func(*http.Request) (*http.Response, error)

func (f driveGoauthyProtocolRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type driveGoauthyProtocolFixture struct {
	t       *testing.T
	now     time.Time
	private *ecdsa.PrivateKey
	secret  string
	cfg     driveGoauthyConfig
}

func newDriveGoauthyProtocolFixture(t *testing.T) *driveGoauthyProtocolFixture {
	t.Helper()
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, value string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	encode := func(v *big.Int) string { return base64.RawURLEncoding.EncodeToString(v.FillBytes(make([]byte, 32))) }
	key, err := json.Marshal(map[string]string{"kty": "EC", "crv": "P-256", "x": encode(private.X), "y": encode(private.Y), "d": encode(private.D)})
	if err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(dir, "dpop.json")
	if err := os.WriteFile(keyPath, key, 0o600); err != nil {
		t.Fatal(err)
	}
	return &driveGoauthyProtocolFixture{t: t, now: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), private: private, secret: "client-secret", cfg: driveGoauthyConfig{
		Issuer: "https://issuer.example/base", GrantID: "grant-01", ProviderID: "google", ConnectionGeneration: "generation-01", AccountID: "account-01",
		Scopes: []string{"https://www.googleapis.com/auth/drive.file"}, CredentialVersion: 5, Resource: "https://galpi.example/connections", ConsumerClientID: "galpi-client",
		SubjectTokenFile: write("subject", "subject-one\n"), ClientSecretFile: write("secret", "client-secret\n"), DPoPKeyFile: keyPath,
	}}
}

func (f *driveGoauthyProtocolFixture) writeSubject(value string) {
	if err := os.WriteFile(f.cfg.SubjectTokenFile, []byte(value+"\n"), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *driveGoauthyProtocolFixture) verifyBasic(t *testing.T, r *http.Request) {
	t.Helper()
	clientID, secret, ok := r.BasicAuth()
	if !ok {
		t.Fatal("missing Basic authorization")
	}
	clientID, err := url.QueryUnescape(clientID)
	if err != nil {
		t.Fatal(err)
	}
	secret, err = url.QueryUnescape(secret)
	if err != nil {
		t.Fatal(err)
	}
	if clientID != f.cfg.ConsumerClientID || secret != f.secret {
		t.Fatal("Basic identity or secret did not round-trip unchanged")
	}
}

func driveGoauthyProtocolResponse(status int, body string, headers http.Header) *http.Response {
	normalized := make(http.Header, len(headers))
	for key, values := range headers {
		for _, value := range values {
			normalized.Add(key, value)
		}
	}
	return &http.Response{StatusCode: status, Header: normalized, Body: io.NopCloser(strings.NewReader(body))}
}

func driveGoauthyProtocolNonce(t *testing.T, r *http.Request) string {
	t.Helper()
	parts := strings.Split(r.Header.Get("DPoP"), ".")
	if len(parts) != 3 {
		t.Fatal("invalid DPoP proof")
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims struct {
		Nonce string `json:"nonce"`
	}
	if err := json.Unmarshal(body, &claims); err != nil {
		t.Fatal(err)
	}
	return claims.Nonce
}

func (f *driveGoauthyProtocolFixture) verifyProof(r *http.Request, wantHTU, access string, jtis map[string]bool) {
	f.t.Helper()
	parts := strings.Split(r.Header.Get("DPoP"), ".")
	if len(parts) != 3 {
		f.t.Fatalf("invalid DPoP proof %q", r.Header.Get("DPoP"))
	}
	decode := func(value string) []byte {
		out, err := base64.RawURLEncoding.DecodeString(value)
		if err != nil {
			f.t.Fatal(err)
		}
		return out
	}
	var header struct {
		Typ string `json:"typ"`
		Alg string `json:"alg"`
		JWK struct {
			Kty string `json:"kty"`
			Crv string `json:"crv"`
			X   string `json:"x"`
			Y   string `json:"y"`
		} `json:"jwk"`
	}
	if json.Unmarshal(decode(parts[0]), &header) != nil || header.Typ != "dpop+jwt" || header.Alg != "ES256" || header.JWK.Kty != "EC" || header.JWK.Crv != "P-256" {
		f.t.Fatal("invalid DPoP header")
	}
	x, xerr := base64.RawURLEncoding.DecodeString(header.JWK.X)
	y, yerr := base64.RawURLEncoding.DecodeString(header.JWK.Y)
	if xerr != nil || yerr != nil || new(big.Int).SetBytes(x).Cmp(f.private.X) != 0 || new(big.Int).SetBytes(y).Cmp(f.private.Y) != 0 {
		f.t.Fatal("DPoP proof has an unexpected public JWK")
	}
	var claims struct {
		HTM string `json:"htm"`
		HTU string `json:"htu"`
		IAT int64  `json:"iat"`
		JTI string `json:"jti"`
		ATH string `json:"ath"`
	}
	if json.Unmarshal(decode(parts[1]), &claims) != nil || claims.HTM != r.Method || claims.HTU != wantHTU || claims.IAT != f.now.Unix() || claims.JTI == "" || jtis[claims.JTI] {
		f.t.Fatalf("invalid DPoP claims: %+v", claims)
	}
	jtis[claims.JTI] = true
	if access == "" && claims.ATH != "" {
		f.t.Fatal("token exchange proof included ath")
	}
	if access != "" {
		hash := sha256.Sum256([]byte(access))
		if claims.ATH != base64.RawURLEncoding.EncodeToString(hash[:]) {
			f.t.Fatal("credential proof ath does not bind the delegation token")
		}
	}
	sig := decode(parts[2])
	if len(sig) != 64 {
		f.t.Fatal("invalid ES256 signature length")
	}
	hash := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(&f.private.PublicKey, hash[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		f.t.Fatal("invalid ES256 DPoP signature")
	}
}

func (f *driveGoauthyProtocolFixture) delivery(token string, version int64) string {
	return f.deliveryAt(token, version, f.now.Add(time.Hour), f.now.Add(2*time.Hour))
}

func (f *driveGoauthyProtocolFixture) deliveryAt(token string, version int64, expires, consent time.Time) string {
	body, err := json.Marshal(map[string]any{
		"kind": "oauth2", "access_token": token, "token_type": "Bearer", "grant_id": f.cfg.GrantID, "provider_id": f.cfg.ProviderID,
		"connection_generation": f.cfg.ConnectionGeneration, "credential_version": version, "account_id": f.cfg.AccountID, "scopes": f.cfg.Scopes,
		"token_expires_at_unix_ms": expires.UnixMilli(), "consent_expires_at_unix_ms": consent.UnixMilli(),
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return string(body)
}

func driveGoauthyProtocolGenerateIDs(t *testing.T, client *http.Client) error {
	t.Helper()
	service, err := drive.NewService(context.Background(), option.WithHTTPClient(client))
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Files.GenerateIds().Count(1).Space("drive").Type("files").Context(context.Background()).Do()
	return err
}

func TestDriveGoauthyProtocolNativeSDKNonceRefreshAndDelegationRotation(t *testing.T) {
	f := newDriveGoauthyProtocolFixture(t)
	f.cfg.ConsumerClientID = "galpi:client&%+="
	f.secret = " s:e&c%r+e=t "
	if err := os.WriteFile(f.cfg.ClientSecretFile, []byte(f.secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	jtis := map[string]bool{}
	var tokenCalls, credentialCalls, statusCalls, refreshCalls, googleCalls int
	f.cfg.now = func() time.Time { return f.now }
	f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/base/oidc/token":
			tokenCalls++
			f.verifyProof(r, "https://issuer.example/base/oidc/token", "", jtis)
			f.verifyBasic(t, r)
			form, err := url.ParseQuery(readDriveGoauthyProtocolBody(t, r))
			if err != nil || form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" || form.Get("subject_token_type") != "urn:ietf:params:oauth:token-type:access_token" || form.Get("scope") != "goauthy.connections.use" || form.Get("resource") != f.cfg.Resource {
				t.Fatalf("invalid token exchange form=%v err=%v", form, err)
			}
			if tokenCalls == 1 {
				if form.Get("subject_token") != "subject-one" || r.Header.Get("DPoP-Nonce") != "" {
					t.Fatal("first exchange did not use the original subject without a nonce")
				}
				return driveGoauthyProtocolResponse(http.StatusBadRequest, `{"error":"use_dpop_nonce"}`, http.Header{"DPoP-Nonce": []string{"nonce-1"}}), nil
			}
			if tokenCalls == 2 && (form.Get("subject_token") != "subject-one" || !strings.Contains(r.Header.Get("DPoP"), ".")) {
				t.Fatal("nonce retry did not preserve the subject")
			}
			if tokenCalls == 2 && driveGoauthyProtocolNonce(t, r) != "nonce-1" {
				t.Fatal("nonce retry did not bind the challenge nonce into the proof")
			}
			if tokenCalls == 3 && form.Get("subject_token") != "subject-two" {
				t.Fatal("expired delegation did not reread the rotated subject")
			}
			return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential":
			credentialCalls++
			f.verifyProof(r, "https://issuer.example/base/auth/v1/connection-grants/grant-01/credential", "delegation-token", jtis)
			if credentialCalls <= 2 {
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			}
			return driveGoauthyProtocolResponse(http.StatusOK, f.delivery("google-token", 7), nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential-status":
			statusCalls++
			f.verifyProof(r, "https://issuer.example/base/auth/v1/connection-grants/grant-01/credential-status", "delegation-token", jtis)
			return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":7,"connected":true,"state":"ready"}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/refresh":
			refreshCalls++
			f.verifyProof(r, "https://issuer.example/base/auth/v1/connection-grants/grant-01/refresh", "delegation-token", jtis)
			if got := readDriveGoauthyProtocolBody(t, r); got != `{"credential_version":7}` {
				t.Fatalf("refresh body=%s", got)
			}
			return driveGoauthyProtocolResponse(http.StatusOK, "", nil), nil
		default:
			t.Fatalf("unexpected issuer request %s", r.URL)
			return nil, nil
		}
	})
	f.cfg.googleTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		googleCalls++
		if r.URL.Host != "www.googleapis.com" || !strings.HasPrefix(r.URL.Path, "/drive/v3/files/generateIds") || r.Header.Get("Authorization") != "Bearer google-token" {
			t.Fatalf("unexpected Google request %s authorization=%q", r.URL, r.Header.Get("Authorization"))
		}
		return driveGoauthyProtocolResponse(http.StatusOK, `{"ids":["drive-id-1"]}`, nil), nil
	})
	client, err := newDriveGoauthyClient(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := driveGoauthyProtocolGenerateIDs(t, client); err != nil {
		t.Fatal(err)
	}
	f.writeSubject("subject-two")
	if err := driveGoauthyProtocolGenerateIDs(t, client); err != nil {
		t.Fatal(err)
	}
	if tokenCalls != 2 {
		t.Fatalf("token exchanges=%d, want nonce retry only before expiry", tokenCalls)
	}
	f.now = f.now.Add(61 * time.Second)
	if err := driveGoauthyProtocolGenerateIDs(t, client); err != nil {
		t.Fatal(err)
	}
	if tokenCalls != 3 || credentialCalls != 5 || statusCalls != 1 || refreshCalls != 1 || googleCalls != 3 {
		t.Fatalf("calls token=%d credential=%d status=%d refresh=%d google=%d", tokenCalls, credentialCalls, statusCalls, refreshCalls, googleCalls)
	}
}

func readDriveGoauthyProtocolBody(t *testing.T, r *http.Request) string {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestDriveGoauthyProtocolFailsClosedBeforeGoogle(t *testing.T) {
	for _, tc := range []struct {
		name     string
		delivery func(*driveGoauthyProtocolFixture) string
		status   string
		nonce    http.Header
		expired  bool
	}{
		{name: "identity", delivery: func(f *driveGoauthyProtocolFixture) string {
			return strings.Replace(f.delivery("google", 5), `"account_id":"account-01"`, `"account_id":"other"`, 1)
		}},
		{name: "subject-returned-as-google-token", delivery: func(f *driveGoauthyProtocolFixture) string { return f.delivery("subject-one", 5) }},
		{name: "delegation-returned-as-google-token", delivery: func(f *driveGoauthyProtocolFixture) string { return f.delivery("delegation-token", 5) }},
		{name: "scope", delivery: func(f *driveGoauthyProtocolFixture) string {
			return strings.Replace(f.delivery("google", 5), `https://www.googleapis.com/auth/drive.file`, `https://www.googleapis.com/auth/drive.readonly`, 1)
		}},
		{name: "widened-scope", delivery: func(f *driveGoauthyProtocolFixture) string {
			return strings.Replace(f.delivery("google", 5), `https://www.googleapis.com/auth/drive.file`, `https://www.googleapis.com/auth/drive`, 1)
		}},
		{name: "version", delivery: func(f *driveGoauthyProtocolFixture) string { return f.delivery("google", 4) }},
		{name: "expired-token", delivery: func(f *driveGoauthyProtocolFixture) string {
			return f.deliveryAt("google", 5, f.now.Add(-time.Second), f.now.Add(time.Hour))
		}},
		{name: "expired-consent", delivery: func(f *driveGoauthyProtocolFixture) string {
			return f.deliveryAt("google", 5, f.now.Add(time.Hour), f.now.Add(-time.Second))
		}},
		{name: "duplicate-delivery", delivery: func(f *driveGoauthyProtocolFixture) string {
			return strings.Replace(f.delivery("google", 5), `"kind":"oauth2"`, `"kind":"oauth2","kind":"oauth2"`, 1)
		}},
		{name: "malformed-delivery", delivery: func(*driveGoauthyProtocolFixture) string { return `{` }},
		{name: "revoked", status: "404"},
		{name: "refreshing", status: "refreshing"},
		{name: "uncertain-status", status: "uncertain"},
		{name: "bad-nonce", nonce: http.Header{"DPoP-Nonce": []string{"bad nonce"}}},
		{name: "expired-delegation", expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDriveGoauthyProtocolFixture(t)
			f.cfg.now = func() time.Time { return f.now }
			if tc.status == "refreshing" {
				f.cfg.wait = func(context.Context, time.Duration) error { return errDriveGoauthyRetryable }
			}
			var refreshes, googleCalls int
			f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
				switch r.URL.Path {
				case "/base/oidc/token":
					if tc.nonce != nil {
						return driveGoauthyProtocolResponse(http.StatusBadRequest, `{"error":"use_dpop_nonce"}`, tc.nonce), nil
					}
					if tc.expired {
						return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":0}`, nil), nil
					}
					return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
				case "/base/auth/v1/connection-grants/grant-01/credential":
					if tc.status != "" {
						return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
					}
					return driveGoauthyProtocolResponse(http.StatusOK, tc.delivery(f), nil), nil
				case "/base/auth/v1/connection-grants/grant-01/credential-status":
					if tc.status == "404" {
						return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
					}
					if tc.status == "refreshing" || tc.status == "uncertain" {
						return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":5,"connected":false,"state":"`+tc.status+`"}`, nil), nil
					}
					return driveGoauthyProtocolResponse(http.StatusInternalServerError, "", nil), nil
				case "/base/auth/v1/connection-grants/grant-01/refresh":
					refreshes++
					return driveGoauthyProtocolResponse(http.StatusOK, "", nil), nil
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
			if err := driveGoauthyProtocolGenerateIDs(t, client); err == nil {
				t.Fatal("accepted invalid credential protocol response")
			}
			if googleCalls != 0 || refreshes != 0 {
				t.Fatalf("google=%d refresh=%d", googleCalls, refreshes)
			}
		})
	}
}

func TestDriveGoauthyProtocolRejectsDeliveryVersionBelowVerifiedStatus(t *testing.T) {
	f := newDriveGoauthyProtocolFixture(t)
	f.cfg.now = func() time.Time { return f.now }
	var credentialCalls, statusCalls, refreshCalls, googleCalls int
	f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/base/oidc/token":
			return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential":
			credentialCalls++
			if credentialCalls == 1 {
				return driveGoauthyProtocolResponse(http.StatusNotFound, "", nil), nil
			}
			return driveGoauthyProtocolResponse(http.StatusOK, f.delivery("google-token", 6), nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential-status":
			statusCalls++
			return driveGoauthyProtocolResponse(http.StatusOK, `{"provider_id":"google","account_id":"account-01","scopes":["https://www.googleapis.com/auth/drive.file"],"version":7,"connected":true,"state":"ready"}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/refresh":
			refreshCalls++
			return driveGoauthyProtocolResponse(http.StatusOK, "", nil), nil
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
	if err := driveGoauthyProtocolGenerateIDs(t, client); err == nil {
		t.Fatal("accepted a credential older than the verified status")
	}
	if credentialCalls != 2 || statusCalls != 1 || refreshCalls != 0 || googleCalls != 0 {
		t.Fatalf("credential=%d status=%d refresh=%d google=%d", credentialCalls, statusCalls, refreshCalls, googleCalls)
	}
}

func TestDriveGoauthyProtocolRejectsRedirects(t *testing.T) {
	for _, boundary := range []string{"issuer", "google"} {
		t.Run(boundary, func(t *testing.T) {
			f := newDriveGoauthyProtocolFixture(t)
			f.cfg.now = func() time.Time { return f.now }
			var issuerCalls, googleCalls int
			f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
				issuerCalls++
				if r.URL.Host != "issuer.example" {
					t.Fatal("issuer redirect reached another destination")
				}
				if boundary == "issuer" {
					return driveGoauthyProtocolResponse(http.StatusFound, "", http.Header{"Location": {"https://other.example/capture"}}), nil
				}
				if r.URL.Path == "/base/oidc/token" {
					return driveGoauthyProtocolResponse(http.StatusOK, `{"access_token":"delegation-token","token_type":"DPoP","expires_in":60}`, nil), nil
				}
				return driveGoauthyProtocolResponse(http.StatusOK, f.delivery("google-token", 5), nil), nil
			})
			f.cfg.googleTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
				googleCalls++
				if r.URL.Host != "www.googleapis.com" {
					t.Fatal("Google redirect reached another destination")
				}
				return driveGoauthyProtocolResponse(http.StatusFound, "", http.Header{"Location": {"https://other.example/capture"}}), nil
			})
			client, err := newDriveGoauthyClient(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := driveGoauthyProtocolGenerateIDs(t, client); err == nil {
				t.Fatal("redirect was accepted")
			}
			if boundary == "issuer" && (issuerCalls != 1 || googleCalls != 0) {
				t.Fatalf("issuer=%d Google=%d", issuerCalls, googleCalls)
			}
			if boundary == "google" && (issuerCalls != 2 || googleCalls != 1) {
				t.Fatalf("issuer=%d Google=%d", issuerCalls, googleCalls)
			}
		})
	}
}

func TestDriveGoauthyClientCredentials(t *testing.T) {
	f := newDriveGoauthyProtocolFixture(t)
	f.cfg.AuthMode = "client_credentials"
	if validDriveGoauthyConfig(f.cfg) {
		t.Fatal("mixed service and user credentials")
	}
	f.cfg.SubjectTokenFile = ""
	f.cfg.DPoPKeyFile = ""
	f.cfg.now = func() time.Time { return f.now }
	var tokenCalls, deliveries, driveCalls int
	f.cfg.issuerTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("DPoP") != "" {
			t.Fatal("unexpected DPoP key")
		}
		switch r.URL.Path {
		case "/base/oidc/token":
			f.verifyBasic(t, r)
			tokenCalls++
			if r.ParseForm() != nil || len(r.PostForm) != 3 || r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("resource") != f.cfg.Resource || r.Form.Get("scope") != "goauthy.connections.use" {
				t.Fatal("invalid service request")
			}
			return driveGoauthyProtocolResponse(200, `{"access_token":"service-token","token_type":"Bearer","expires_in":60}`, nil), nil
		case "/base/auth/v1/connection-grants/grant-01/credential":
			deliveries++
			if r.Header.Get("Authorization") != "Bearer service-token" {
				t.Fatal("wrong service authorization")
			}
			if deliveries == 4 {
				return driveGoauthyProtocolResponse(404, "", nil), nil
			}
			return driveGoauthyProtocolResponse(200, f.delivery("google-token", 6), nil), nil
		default:
			t.Fatal("unexpected manual refresh or fallback")
			return nil, nil
		}
	})
	f.cfg.googleTransport = driveGoauthyProtocolRT(func(r *http.Request) (*http.Response, error) {
		driveCalls++
		if r.Header.Get("Authorization") != "Bearer google-token" {
			t.Fatal("wrong upstream credential")
		}
		return driveGoauthyProtocolResponse(200, `{"ids":["id"]}`, nil), nil
	})
	client, err := newDriveGoauthyClient(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if i == 2 {
			f.now = f.now.Add(56 * time.Second)
		}
		if err := driveGoauthyProtocolGenerateIDs(t, client); err != nil {
			t.Fatal(err)
		}
	}
	if err = driveGoauthyProtocolGenerateIDs(t, client); err == nil || tokenCalls != 2 || deliveries != 4 || driveCalls != 3 {
		t.Fatalf("service=%d delivery=%d drive=%d", tokenCalls, deliveries, driveCalls)
	}
}
