package artifact

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDriveGoauthyDestinationAllowsNativeGoogleRequest(t *testing.T) {
	req, err := http.NewRequest(http.MethodPost, "https://www.googleapis.com/upload/drive/v3/files?uploadType=media", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !validDriveGoauthyDestination(req) {
		t.Fatal("native request was rejected")
	}
	req.Host = "attacker.example"
	if validDriveGoauthyDestination(req) {
		t.Fatal("custom Host was accepted")
	}
}

func TestDriveGoauthyDPoPSignature(t *testing.T) {
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	x, y := private.X.FillBytes(make([]byte, 32)), private.Y.FillBytes(make([]byte, 32))
	jwk, _ := json.Marshal(map[string]string{"kty": "EC", "crv": "P-256", "x": base64.RawURLEncoding.EncodeToString(x), "y": base64.RawURLEncoding.EncodeToString(y)})
	proof, err := (&driveGoauthyKey{private: private, jwk: jwk}).sign(http.MethodPost, "https://issuer.test/auth/v1/x", "nonce", "delegation", time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(proof, ".")
	if len(parts) != 3 {
		t.Fatal("invalid compact JWT")
	}
	payload, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	_ = json.Unmarshal(payload, &claims)
	ath := sha256.Sum256([]byte("delegation"))
	if claims["htm"] != "POST" || claims["htu"] != "https://issuer.test/auth/v1/x" || claims["nonce"] != "nonce" || claims["ath"] != base64.RawURLEncoding.EncodeToString(ath[:]) {
		t.Fatalf("claims=%v", claims)
	}
	sig, _ := base64.RawURLEncoding.DecodeString(parts[2])
	h := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if !ecdsa.Verify(&private.PublicKey, h[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])) {
		t.Fatal("signature invalid")
	}
}

func TestDriveGoauthyEnvelopeRejectsDuplicateAndMissing(t *testing.T) {
	if _, ok := decodeDriveGoauthyDelivery([]byte(`{"kind":"oauth2","kind":"oauth2"}`)); ok {
		t.Fatal("duplicate accepted")
	}
	if _, ok := decodeDriveGoauthyDelivery([]byte(`{"kind":"oauth2"}`)); ok {
		t.Fatal("incomplete accepted")
	}
}

func TestDriveGoauthyGrantID(t *testing.T) {
	for _, id := range []string{"", "/", "a/b", "..", "a?b", "a#b", "a\nb"} {
		if validDriveGoauthyGrantID(id) {
			t.Fatalf("grant ID %q was accepted", id)
		}
	}
	if !validDriveGoauthyGrantID("grant_01-ABC") {
		t.Fatal("valid grant ID was rejected")
	}
}

func TestDriveGoauthyConfigRequiresWriteScope(t *testing.T) {
	cfg := driveGoauthyConfig{GrantID: "grant", ProviderID: "google", ConnectionGeneration: "1", AccountID: "account", Resource: "https://issuer.test/resource", ConsumerClientID: "client", SubjectTokenFile: "/token", ClientSecretFile: "/secret", DPoPKeyFile: "/key", CredentialVersion: 1, Scopes: []string{"https://www.googleapis.com/auth/drive.readonly"}}
	if validDriveGoauthyConfig(cfg) {
		t.Fatal("read-only configuration was accepted")
	}
	cfg.Scopes = []string{"https://www.googleapis.com/auth/drive.file"}
	if !validDriveGoauthyConfig(cfg) {
		t.Fatal("write configuration was rejected")
	}
}
