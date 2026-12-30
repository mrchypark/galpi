package artifact

import (
	"bytes"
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
	pathpkg "path"
	"strings"
	"time"
)

const driveGoauthyTokenLimit = 8192
const driveGoauthyDeliveryLimit = 16 << 10

var errDriveGoauthyRetryable = errors.New("drive goauthy: credential recovery is retryable")

type driveGoauthyConfig struct {
	AuthMode             string   `json:"auth_mode,omitempty"`
	Issuer               string   `json:"issuer"`
	GrantID              string   `json:"grant_id"`
	ProviderID           string   `json:"provider_id"`
	ConnectionGeneration string   `json:"connection_generation"`
	AccountID            string   `json:"account_id"`
	Scopes               []string `json:"scopes"`
	CredentialVersion    int64    `json:"credential_version"`
	Resource             string   `json:"resource"`
	ConsumerClientID     string   `json:"consumer_client_id"`
	SubjectTokenFile     string   `json:"subject_token_file"`
	ClientSecretFile     string   `json:"client_secret_file"`
	DPoPKeyFile          string   `json:"dpop_key_file"`
	issuerTransport      http.RoundTripper
	googleTransport      http.RoundTripper
	now                  func() time.Time
	wait                 func(context.Context, time.Duration) error
}
type driveGoauthyRoundTripper struct {
	cfg              driveGoauthyConfig
	issuer           *url.URL
	key              *driveGoauthyKey
	issuerClient     *http.Client
	google           http.RoundTripper
	now              func() time.Time
	wait             func(context.Context, time.Duration) error
	gate             chan struct{}
	delegation       string
	delegationExpiry time.Time
	subjectHash      [sha256.Size]byte
	lastVersion      int64
}

func newDriveGoauthyClient(c driveGoauthyConfig) (*http.Client, error) {
	issuer, e := driveGoauthyIssuerURL(c.Issuer)
	if e != nil || !validDriveGoauthyConfig(c) {
		return nil, errors.New("drive goauthy: invalid configuration")
	}
	var key *driveGoauthyKey
	if c.AuthMode != "client_credentials" {
		key, e = loadDriveGoauthyKey(c.DPoPKeyFile)
		if e != nil {
			return nil, errors.New("drive goauthy: invalid DPoP key")
		}
	}
	now := c.now
	if now == nil {
		now = time.Now
	}
	c.Scopes = append([]string(nil), c.Scopes...)
	wait := c.wait
	if wait == nil {
		wait = driveGoauthyWait
	}
	timeout := 10 * time.Second
	if c.AuthMode == "client_credentials" {
		// A managed delivery can wait for the provider exchange and its durable commit.
		timeout = 30 * time.Second
	}
	t := &driveGoauthyRoundTripper{cfg: c, issuer: issuer, key: key, now: now, wait: wait, google: driveGoauthyBaseTransport(c.googleTransport), issuerClient: &http.Client{Transport: driveGoauthyBaseTransport(c.issuerTransport), Timeout: timeout, CheckRedirect: driveGoauthyRejectRedirect}, gate: make(chan struct{}, 1), lastVersion: c.CredentialVersion}
	return &http.Client{Transport: t, CheckRedirect: driveGoauthyRejectRedirect}, nil
}
func (t *driveGoauthyRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	dispatched := false
	defer func() {
		if !dispatched && r != nil && r.Body != nil {
			_ = r.Body.Close()
		}
	}()
	if !validDriveGoauthyDestination(r) {
		return nil, errors.New("drive goauthy: Google request is not allowed")
	}
	select {
	case t.gate <- struct{}{}:
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
	token, e := t.credential(r.Context())
	<-t.gate
	if e != nil {
		return nil, e
	}
	q := r.Clone(r.Context())
	q.Header = r.Header.Clone()
	if q.Header == nil {
		q.Header = make(http.Header)
	}
	q.Header.Del("Authorization")
	q.Header.Set("Authorization", "Bearer "+token)
	dispatched = true
	resp, e := t.google.RoundTrip(q)
	if e != nil {
		return nil, driveGoauthyContextError(r.Context())
	}
	return resp, nil
}
func (t *driveGoauthyRoundTripper) credential(ctx context.Context) (string, error) {
	d, e := t.delegationToken(ctx)
	if e != nil {
		return "", e
	}
	v, status, e := t.fetch(ctx, d)
	if e != nil {
		return "", e
	}
	if status == 404 && t.cfg.AuthMode != "client_credentials" {
		v, status, e = t.recoverCredential(ctx, d)
		if e != nil {
			return "", e
		}
	}
	if status != 200 {
		return "", errors.New("drive goauthy: credential delivery was rejected")
	}
	if !t.matches(v) || v.AccessToken == d || sha256.Sum256([]byte(v.AccessToken)) == t.subjectHash || !time.UnixMilli(v.TokenExpiresAt).After(t.now()) || !time.UnixMilli(v.ConsentExpiresAt).After(t.now()) || v.CredentialVersion < t.lastVersion {
		return "", errors.New("drive goauthy: credential delivery is unavailable")
	}
	t.lastVersion = v.CredentialVersion
	return v.AccessToken, nil
}
func (t *driveGoauthyRoundTripper) recoverCredential(ctx context.Context, d string) (driveGoauthyDelivery, int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	refreshAttempted := false
	for waits := 0; ; {
		ready, state, version, e := t.status(ctx, d)
		if e != nil {
			return driveGoauthyDelivery{}, 0, e
		}
		if version > t.lastVersion {
			t.lastVersion = version
		}
		if state == "refreshing" {
			if waits == 12 {
				return driveGoauthyDelivery{}, 0, errDriveGoauthyRetryable
			}
			waits++
			if e = t.wait(ctx, 5*time.Second); e != nil {
				return driveGoauthyDelivery{}, 0, e
			}
			continue
		}
		if !ready || state != "ready" {
			return driveGoauthyDelivery{}, 0, errors.New("drive goauthy: credential is not ready")
		}
		// A verified status is also an observation of the credential version.
		// A later delivery must not regress behind it.
		v, status, e := t.fetch(ctx, d)
		if e != nil || status != 404 {
			return v, status, e
		}
		if refreshAttempted {
			return v, status, nil
		}
		refreshAttempted = true
		if e = t.refresh(ctx, d, version); e == nil {
			return t.fetch(ctx, d)
		}
		if !errors.Is(e, errDriveGoauthyRetryable) {
			return driveGoauthyDelivery{}, 0, e
		}
		if waits == 12 {
			return driveGoauthyDelivery{}, 0, e
		}
		waits++
		if e = t.wait(ctx, 5*time.Second); e != nil {
			return driveGoauthyDelivery{}, 0, e
		}
	}
}
func (t *driveGoauthyRoundTripper) delegationToken(ctx context.Context) (string, error) {
	if t.delegation != "" && t.delegationExpiry.After(t.now()) {
		return t.delegation, nil
	}
	workload := t.cfg.AuthMode == "client_credentials"
	var subject string
	var e error
	if !workload {
		subject, e = readDriveGoauthyToken(t.cfg.SubjectTokenFile)
	}
	if e != nil {
		return "", driveGoauthyContextError(ctx)
	}
	secret, e := readDriveGoauthySecret(t.cfg.ClientSecretFile)
	if e != nil {
		return "", driveGoauthyContextError(ctx)
	}
	u := *t.issuer
	u.Path = strings.TrimRight(u.Path, "/") + "/oidc/token"
	u.RawPath = ""
	form := url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:token-exchange"}, "subject_token": {subject}, "subject_token_type": {"urn:ietf:params:oauth:token-type:access_token"}, "scope": {"goauthy.connections.use"}, "resource": {t.cfg.Resource}}
	tokenType := "DPoP"
	if workload {
		tokenType = "Bearer"
		form = url.Values{"grant_type": {"client_credentials"}, "scope": {"goauthy.connections.use"}, "resource": {t.cfg.Resource}}
	}
	nonce := ""
	for i := 0; i < 2; i++ {
		var proof string
		if !workload {
			proof, e = t.key.sign("POST", u.String(), nonce, "", t.now())
		}
		if e != nil {
			return "", errors.New("drive goauthy: DPoP proof failed")
		}
		r, e := http.NewRequestWithContext(ctx, "POST", u.String(), strings.NewReader(form.Encode()))
		if e != nil {
			return "", errors.New("drive goauthy: token request failed")
		}
		r.Header = http.Header{"Content-Type": {"application/x-www-form-urlencoded"}}
		r.SetBasicAuth(url.QueryEscape(t.cfg.ConsumerClientID), url.QueryEscape(secret))
		if !workload {
			r.Header.Set("DPoP", proof)
		}
		started := t.now()
		resp, e := t.issuerClient.Do(r)
		if e != nil {
			return "", driveGoauthyContextError(ctx)
		}
		body, re := io.ReadAll(io.LimitReader(resp.Body, driveGoauthyDeliveryLimit+1))
		_ = resp.Body.Close()
		if re != nil || len(body) > driveGoauthyDeliveryLimit {
			return "", errors.New("drive goauthy: token response is invalid")
		}
		var tokenError struct {
			Error string `json:"error"`
		}
		if !workload && resp.StatusCode == 400 && i == 0 && json.Unmarshal(body, &tokenError) == nil && tokenError.Error == "use_dpop_nonce" && validDriveGoauthyToken(resp.Header.Get("DPoP-Nonce")) {
			nonce = resp.Header.Get("DPoP-Nonce")
			continue
		}
		var x struct {
			AccessToken string `json:"access_token"`
			TokenType   string `json:"token_type"`
			ExpiresIn   int64  `json:"expires_in"`
		}
		if resp.StatusCode != 200 || json.Unmarshal(body, &x) != nil || !strings.EqualFold(x.TokenType, tokenType) || !validDriveGoauthyToken(x.AccessToken) || x.ExpiresIn < 1 || x.ExpiresIn > int64(time.Duration(^uint64(0)>>1)/time.Second) {
			return "", errors.New("drive goauthy: token exchange was rejected")
		}
		t.delegation = x.AccessToken
		t.delegationExpiry = started.Add(time.Duration(x.ExpiresIn) * time.Second)
		if workload {
			t.delegationExpiry = t.delegationExpiry.Add(-min(30*time.Second, time.Duration(x.ExpiresIn)*time.Second/10))
		}
		t.subjectHash = sha256.Sum256([]byte(subject))
		return t.delegation, nil
	}
	return "", errors.New("drive goauthy: token exchange was rejected")
}
func (t *driveGoauthyRoundTripper) fetch(ctx context.Context, d string) (driveGoauthyDelivery, int, error) {
	resp, e := t.call(ctx, "POST", "/auth/v1/connection-grants/"+t.cfg.GrantID+"/credential", d, nil)
	if e != nil {
		return driveGoauthyDelivery{}, 0, e
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return driveGoauthyDelivery{}, resp.StatusCode, nil
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, driveGoauthyDeliveryLimit+1))
	if e != nil || len(b) > driveGoauthyDeliveryLimit {
		return driveGoauthyDelivery{}, 0, errors.New("drive goauthy: credential delivery is invalid")
	}
	v, ok := decodeDriveGoauthyDelivery(b)
	if !ok {
		return v, 0, errors.New("drive goauthy: credential delivery is invalid")
	}
	return v, 200, nil
}
func (t *driveGoauthyRoundTripper) status(ctx context.Context, d string) (bool, string, int64, error) {
	resp, e := t.call(ctx, "GET", "/auth/v1/connection-grants/"+t.cfg.GrantID+"/credential-status", d, nil)
	if e != nil {
		return false, "", 0, e
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return false, "revoked", 0, nil
	}
	if resp.StatusCode != 200 {
		return false, "", 0, errors.New("drive goauthy: credential status was rejected")
	}
	var s struct {
		ProviderID string   `json:"provider_id"`
		AccountID  string   `json:"account_id"`
		Scopes     []string `json:"scopes"`
		Version    int64    `json:"version"`
		Connected  bool     `json:"connected"`
		State      string   `json:"state"`
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if e != nil || len(b) > 4096 || json.Unmarshal(b, &s) != nil || s.ProviderID != t.cfg.ProviderID || s.AccountID != t.cfg.AccountID || s.Version < t.lastVersion || !validDriveGoauthyScopes(s.Scopes) || !driveGoauthyScopeSubset(s.Scopes, t.cfg.Scopes) {
		return false, "", 0, errors.New("drive goauthy: credential status is invalid")
	}
	return s.Connected, s.State, s.Version, nil
}
func (t *driveGoauthyRoundTripper) refresh(ctx context.Context, d string, v int64) error {
	b, _ := json.Marshal(struct {
		CredentialVersion int64 `json:"credential_version"`
	}{v})
	resp, e := t.call(ctx, "POST", "/auth/v1/connection-grants/"+t.cfg.GrantID+"/refresh", d, bytes.NewReader(b))
	if e != nil {
		return e
	}
	defer resp.Body.Close()
	if resp.StatusCode == 409 {
		return errDriveGoauthyRetryable
	}
	if resp.StatusCode != 200 {
		return errors.New("drive goauthy: credential refresh was rejected")
	}
	return nil
}
func (t *driveGoauthyRoundTripper) call(ctx context.Context, m, p, d string, b io.Reader) (*http.Response, error) {
	u := *t.issuer
	u.Path = strings.TrimRight(u.Path, "/") + p
	u.RawPath = ""
	r, e := http.NewRequestWithContext(ctx, m, u.String(), b)
	if e != nil {
		return nil, e
	}
	if t.cfg.AuthMode == "client_credentials" {
		r.Header.Set("Authorization", "Bearer "+d)
	} else {
		proof, e := t.key.sign(m, u.String(), "", d, t.now())
		if e != nil {
			return nil, errors.New("drive goauthy: DPoP proof failed")
		}
		r.Header.Set("Authorization", "DPoP "+d)
		r.Header.Set("DPoP", proof)
	}
	if b != nil {
		r.Header.Set("Content-Type", "application/json")
	}
	resp, e := t.issuerClient.Do(r)
	if e != nil {
		return nil, driveGoauthyContextError(ctx)
	}
	return resp, nil
}

type driveGoauthyDelivery struct {
	Kind, AccessToken, TokenType, GrantID, ProviderID, ConnectionGeneration, AccountID string
	CredentialVersion                                                                  int64
	Scopes                                                                             []string
	TokenExpiresAt, ConsentExpiresAt                                                   int64
}

func decodeDriveGoauthyDelivery(b []byte) (driveGoauthyDelivery, bool) {
	d := json.NewDecoder(bytes.NewReader(b))
	if x, e := d.Token(); e != nil || x != json.Delim('{') {
		return driveGoauthyDelivery{}, false
	}
	f := map[string]json.RawMessage{}
	for d.More() {
		x, e := d.Token()
		k, ok := x.(string)
		if e != nil || !ok || f[k] != nil {
			return driveGoauthyDelivery{}, false
		}
		var v json.RawMessage
		if d.Decode(&v) != nil {
			return driveGoauthyDelivery{}, false
		}
		f[k] = v
	}
	if x, e := d.Token(); e != nil || x != json.Delim('}') {
		return driveGoauthyDelivery{}, false
	}
	var z any
	if d.Decode(&z) != io.EOF || len(f) != 11 {
		return driveGoauthyDelivery{}, false
	}
	var v driveGoauthyDelivery
	for _, x := range []struct {
		k string
		p any
	}{{"kind", &v.Kind}, {"access_token", &v.AccessToken}, {"token_type", &v.TokenType}, {"grant_id", &v.GrantID}, {"provider_id", &v.ProviderID}, {"connection_generation", &v.ConnectionGeneration}, {"credential_version", &v.CredentialVersion}, {"account_id", &v.AccountID}, {"scopes", &v.Scopes}, {"token_expires_at_unix_ms", &v.TokenExpiresAt}, {"consent_expires_at_unix_ms", &v.ConsentExpiresAt}} {
		if f[x.k] == nil || json.Unmarshal(f[x.k], x.p) != nil {
			return v, false
		}
	}
	return v, true
}
func (t *driveGoauthyRoundTripper) matches(v driveGoauthyDelivery) bool {
	return v.Kind == "oauth2" && v.TokenType == "Bearer" && v.GrantID == t.cfg.GrantID && v.ProviderID == t.cfg.ProviderID && v.ConnectionGeneration == t.cfg.ConnectionGeneration && v.AccountID == t.cfg.AccountID && v.CredentialVersion >= t.cfg.CredentialVersion && validDriveGoauthyToken(v.AccessToken) && validDriveGoauthyScopes(v.Scopes) && driveGoauthyScopeSubset(v.Scopes, t.cfg.Scopes) && hasDriveWriteScope(v.Scopes)
}

func driveGoauthyIssuerURL(raw string) (*url.URL, error) {
	u, e := url.Parse(raw)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("invalid issuer")
	}
	return u, nil
}
func validDriveGoauthyConfig(c driveGoauthyConfig) bool {
	switch c.AuthMode {
	case "client_credentials":
		if c.SubjectTokenFile != "" || c.DPoPKeyFile != "" {
			return false
		}
	case "", "token_exchange":
		if c.SubjectTokenFile == "" || c.DPoPKeyFile == "" {
			return false
		}
	default:
		return false
	}
	if c.GrantID == "" || !validDriveGoauthyGrantID(c.GrantID) || c.ProviderID == "" || c.ConnectionGeneration == "" || c.AccountID == "" || c.Resource == "" || c.ConsumerClientID == "" || c.ClientSecretFile == "" || c.CredentialVersion < 1 {
		return false
	}
	for _, v := range []string{c.GrantID, c.ProviderID, c.ConnectionGeneration, c.AccountID, c.Resource, c.ConsumerClientID, c.SubjectTokenFile, c.ClientSecretFile, c.DPoPKeyFile} {
		if len(v) > driveGoauthyTokenLimit || strings.ContainsAny(v, "\r\n\x00") {
			return false
		}
	}
	return validDriveGoauthyScopes(c.Scopes) && hasDriveWriteScope(c.Scopes)
}
func validDriveGoauthyGrantID(v string) bool {
	return v != "" && len(v) <= 256 && !strings.ContainsAny(v, "/?#\\\r\n\x00") && v != "." && v != ".."
}
func validDriveGoauthyScopes(s []string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	m := map[string]bool{}
	for _, v := range s {
		if v == "" || len(v) > 2048 || strings.ContainsAny(v, " \t\r\n\x00") || m[v] {
			return false
		}
		m[v] = true
	}
	return true
}
func driveGoauthyScopeSubset(got, allow []string) bool {
	m := map[string]bool{}
	for _, v := range allow {
		m[v] = true
	}
	for _, v := range got {
		if !m[v] {
			return false
		}
	}
	return true
}
func hasDriveWriteScope(s []string) bool {
	for _, v := range s {
		if v == "https://www.googleapis.com/auth/drive.file" || v == "https://www.googleapis.com/auth/drive" {
			return true
		}
	}
	return false
}
func validDriveGoauthyDestination(r *http.Request) bool {
	if r == nil || r.URL == nil || r.URL.Scheme != "https" || r.URL.Host != "www.googleapis.com" || r.URL.User != nil || (r.Host != "" && r.Host != r.URL.Host) || r.URL.Fragment != "" || r.URL.Path != pathpkg.Clean(r.URL.Path) {
		return false
	}
	p := r.URL.EscapedPath()
	return strings.HasPrefix(p, "/drive/v3/") || strings.HasPrefix(p, "/upload/drive/v3/")
}
func readDriveGoauthyToken(name string) (string, error) {
	f, e := os.Open(name)
	if e != nil {
		return "", e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, driveGoauthyTokenLimit+1))
	if e != nil || len(b) > driveGoauthyTokenLimit {
		return "", errors.New("invalid token")
	}
	v := strings.TrimSpace(string(b))
	if !validDriveGoauthyToken(v) {
		return "", errors.New("invalid token")
	}
	return v, nil
}
func readDriveGoauthySecret(name string) (string, error) {
	f, e := os.Open(name)
	if e != nil {
		return "", e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, driveGoauthyTokenLimit+1))
	if e != nil || len(b) > driveGoauthyTokenLimit {
		return "", errors.New("invalid secret")
	}
	v := string(b)
	switch {
	case strings.HasSuffix(v, "\r\n"):
		v = strings.TrimSuffix(v, "\r\n")
	case strings.HasSuffix(v, "\n") || strings.HasSuffix(v, "\r"):
		v = v[:len(v)-1]
	}
	if v == "" || strings.ContainsAny(v, "\r\n\x00") {
		return "", errors.New("invalid secret")
	}
	return v, nil
}
func validDriveGoauthyToken(v string) bool {
	return v != "" && len(v) <= driveGoauthyTokenLimit && !strings.ContainsAny(v, " \t\r\n\x00")
}
func driveGoauthyBaseTransport(t http.RoundTripper) http.RoundTripper {
	if t != nil {
		return t
	}
	return http.DefaultTransport
}
func driveGoauthyRejectRedirect(*http.Request, []*http.Request) error {
	return errors.New("drive goauthy: redirects are not allowed")
}
func driveGoauthyContextError(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	return errors.New("drive goauthy: request failed")
}
func driveGoauthyWait(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type driveGoauthyKey struct {
	private *ecdsa.PrivateKey
	jwk     json.RawMessage
}

func loadDriveGoauthyKey(name string) (*driveGoauthyKey, error) {
	f, e := os.Open(name)
	if e != nil {
		return nil, errors.New("key")
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, (16<<10)+1))
	if e != nil || len(b) > 16<<10 {
		return nil, errors.New("key")
	}
	var j struct{ Kty, Crv, X, Y, D string }
	if json.Unmarshal(b, &j) != nil || j.Kty != "EC" || j.Crv != "P-256" {
		return nil, errors.New("key")
	}
	dec := base64.RawURLEncoding.DecodeString
	x, e := dec(j.X)
	if e != nil {
		return nil, e
	}
	y, e := dec(j.Y)
	if e != nil {
		return nil, e
	}
	d, e := dec(j.D)
	if e != nil {
		return nil, e
	}
	if len(x) != 32 || len(y) != 32 || len(d) != 32 {
		return nil, errors.New("key")
	}
	p := elliptic.P256()
	key := &ecdsa.PrivateKey{PublicKey: ecdsa.PublicKey{Curve: p, X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}, D: new(big.Int).SetBytes(d)}
	if !p.IsOnCurve(key.X, key.Y) || key.D.Sign() <= 0 || key.D.Cmp(p.Params().N) >= 0 {
		return nil, errors.New("key")
	}
	dx, dy := p.ScalarBaseMult(d)
	if dx.Cmp(key.X) != 0 || dy.Cmp(key.Y) != 0 {
		return nil, errors.New("key")
	}
	pub, _ := json.Marshal(struct {
		Crv string `json:"crv"`
		Kty string `json:"kty"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}{"P-256", "EC", j.X, j.Y})
	return &driveGoauthyKey{private: key, jwk: pub}, nil
}
func (k *driveGoauthyKey) sign(method, htu, nonce, access string, now time.Time) (string, error) {
	jti := make([]byte, 16)
	if _, e := rand.Read(jti); e != nil {
		return "", e
	}
	head, _ := json.Marshal(struct {
		Typ string          `json:"typ"`
		Alg string          `json:"alg"`
		JWK json.RawMessage `json:"jwk"`
	}{"dpop+jwt", "ES256", k.jwk})
	claims := map[string]any{"htm": method, "htu": htu, "iat": now.Unix(), "jti": base64.RawURLEncoding.EncodeToString(jti)}
	if nonce != "" {
		claims["nonce"] = nonce
	}
	if access != "" {
		h := sha256.Sum256([]byte(access))
		claims["ath"] = base64.RawURLEncoding.EncodeToString(h[:])
	}
	payload, _ := json.Marshal(claims)
	in := base64.RawURLEncoding.EncodeToString(head) + "." + base64.RawURLEncoding.EncodeToString(payload)
	hash := sha256.Sum256([]byte(in))
	r, s, e := ecdsa.Sign(rand.Reader, k.private, hash[:])
	if e != nil {
		return "", e
	}
	sig := make([]byte, 64)
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])
	return in + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}
