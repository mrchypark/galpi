package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const artifactHTTPPrefix = "/api/v1/artifact/workspaces/"
const artifactHTTPMaxBody = 1 << 20
const artifactHTTPMaxPage = 100

var ErrArtifactHTTPNotFound = errors.New("artifact not found")
var ErrArtifactHTTPConflict = errors.New("artifact conflict")
var ErrArtifactHTTPInvalidCursor = errors.New("invalid artifact cursor")

// ArtifactHTTPCallbacks keeps the HTTP boundary independent from storage clients.
type ArtifactHTTPCallbacks struct {
	WriteArtifact    func(context.Context, string, string, string, ArtifactWrite) (string, error)
	ReadArtifact     func(context.Context, string, string, string, string) (ArtifactBody, error)
	ArtifactHead     func(context.Context, string, string, string) (string, error)
	ArtifactVersions func(context.Context, string, string, string, string, int) ([]artifactVersion, string, error)
	ListArtifacts    func(context.Context, string, string, string, int) (ArtifactListPage, error)
	ListReleases     func(context.Context, string, string, string, int) (ArtifactReleaseListPage, error)
	CreateRelease    func(context.Context, string, string, ArtifactReleaseView) (ArtifactReleaseView, error)
	ReadRelease      func(context.Context, string, string, string) (ArtifactReleaseView, error)
	ReadActive       func(context.Context, string, string) (ArtifactReleaseActivation, error)
	Activate         func(context.Context, string, string, string, int64, string) (ArtifactReleaseActivation, error)
	History          func(context.Context, string, string, string, int) (ArtifactReleaseHistoryPage, error)
}

type ArtifactWrite struct {
	Parent    string `json:"parent"`
	Operation string `json:"operation"`
	Body      []byte `json:"body"`
}
type ArtifactBody struct {
	Revision string `json:"revision"`
	Body     []byte `json:"body"`
}
type ArtifactListPage struct {
	Artifacts  []string `json:"artifacts"`
	NextCursor string   `json:"next_cursor,omitempty"`
}
type ArtifactReleaseHistoryPage struct {
	History    []ArtifactReleaseActivation `json:"history"`
	NextCursor string                      `json:"next_cursor,omitempty"`
}
type ArtifactReleaseListPage struct {
	Releases   []string `json:"releases"`
	NextCursor string   `json:"next_cursor,omitempty"`
}
type ArtifactReleaseView struct {
	ID         string                     `json:"id"`
	Workspace  string                     `json:"workspace,omitempty"`
	Collection string                     `json:"collection,omitempty"`
	References []ArtifactReleaseReference `json:"references"`
}

func NewArtifactHTTPHandler(callbacks ArtifactHTTPCallbacks) http.Handler {
	return artifactHTTPHandler{callbacks}
}

type artifactHTTPHandler struct{ callbacks ArtifactHTTPCallbacks }

func (h artifactHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path || r.URL.ForceQuery {
		http.Error(w, "ambiguous request target", 400)
		return
	}
	ws, col, p, ok := artifactHTTPPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodGet && len(p) == 1 && p[0] == "artifacts":
		h.list(w, r, ws, col)
	case r.Method == http.MethodPut && len(p) == 2 && p[0] == "artifacts":
		h.write(w, r, ws, col, p[1])
	case r.Method == http.MethodGet && len(p) == 3 && p[0] == "artifacts" && p[2] == "head":
		h.head(w, r, ws, col, p[1])
	case r.Method == http.MethodGet && len(p) == 3 && p[0] == "artifacts" && p[2] == "versions":
		h.versions(w, r, ws, col, p[1])
	case r.Method == http.MethodGet && len(p) == 4 && p[0] == "artifacts" && p[2] == "revisions":
		h.read(w, r, ws, col, p[1], p[3])
	case r.Method == http.MethodPost && len(p) == 1 && p[0] == "releases":
		h.createRelease(w, r, ws, col)
	case r.Method == http.MethodGet && len(p) == 1 && p[0] == "releases":
		h.listReleases(w, r, ws, col)
	case r.Method == http.MethodGet && len(p) == 2 && p[0] == "releases":
		h.readRelease(w, r, ws, col, p[1])
	case r.Method == http.MethodGet && len(p) == 1 && p[0] == "active":
		h.active(w, r, ws, col)
	case r.Method == http.MethodPut && len(p) == 1 && p[0] == "active":
		h.activate(w, r, ws, col)
	case r.Method == http.MethodGet && len(p) == 1 && p[0] == "history":
		h.history(w, r, ws, col)
	default:
		http.NotFound(w, r)
	}
}

func artifactHTTPPath(path string) (string, string, []string, bool) {
	tail, ok := strings.CutPrefix(path, artifactHTTPPrefix)
	if !ok {
		return "", "", nil, false
	}
	p := strings.Split(tail, "/")
	if len(p) < 3 || p[1] != "collections" || !artifactHTTPID(p[0]) || !artifactHTTPID(p[2]) {
		return "", "", nil, false
	}
	for _, v := range p[3:] {
		if !artifactHTTPID(v) {
			return "", "", nil, false
		}
	}
	return p[0], p[2], p[3:], true
}
func (h artifactHTTPHandler) list(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.ListArtifacts == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) {
		return
	}
	c, n, ok := artifactHTTPPage(w, r)
	if !ok {
		return
	}
	out, e := h.callbacks.ListArtifacts(r.Context(), ws, col, c, n)
	if !artifactHTTPResult(w, e) {
		return
	}
	if len(out.Artifacts) > n || !artifactHTTPCursor(out.NextCursor, c) {
		http.Error(w, "invalid artifact list", 502)
		return
	}
	for _, x := range out.Artifacts {
		if !artifactHTTPID(x) {
			http.Error(w, "invalid artifact list", 502)
			return
		}
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) write(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if h.callbacks.WriteArtifact == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	var in ArtifactWrite
	if !artifactHTTPDecode(w, r, &in) {
		return
	}
	if !artifactHTTPRevision(in.Parent) || !artifactHTTPID(in.Operation) {
		http.Error(w, "invalid artifact write", 400)
		return
	}
	id, e := h.callbacks.WriteArtifact(r.Context(), ws, col, name, in)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRevision(id) || id == "" {
		http.Error(w, "invalid artifact result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, map[string]string{"revision": id})
}
func (h artifactHTTPHandler) read(w http.ResponseWriter, r *http.Request, ws, col, name, id string) {
	if h.callbacks.ReadArtifact == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	if !artifactHTTPRevision(id) || id == "" {
		http.Error(w, "invalid artifact revision", http.StatusBadRequest)
		return
	}
	out, e := h.callbacks.ReadArtifact(r.Context(), ws, col, name, id)
	if !artifactHTTPResult(w, e) {
		return
	}
	if out.Revision != id || len(out.Body) > artifactHTTPMaxBody {
		http.Error(w, "invalid artifact result", 502)
		return
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) head(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if h.callbacks.ArtifactHead == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	id, e := h.callbacks.ArtifactHead(r.Context(), ws, col, name)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRevision(id) || id == "" {
		http.Error(w, "invalid artifact result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, map[string]string{"revision": id})
}
func (h artifactHTTPHandler) versions(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if h.callbacks.ArtifactVersions == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) {
		return
	}
	c, n, ok := artifactHTTPPage(w, r)
	if !ok {
		return
	}
	vs, next, e := h.callbacks.ArtifactVersions(r.Context(), ws, col, name, c, n)
	if !artifactHTTPResult(w, e) {
		return
	}
	if len(vs) > n || !artifactHTTPCursor(next, c) {
		http.Error(w, "invalid artifact history", 502)
		return
	}
	for _, v := range vs {
		if !artifactHTTPRevision(v.ID) || v.ID == "" {
			http.Error(w, "invalid artifact history", 502)
			return
		}
	}
	artifactHTTPJSON(w, struct {
		Versions   []artifactVersion `json:"versions"`
		NextCursor string            `json:"next_cursor,omitempty"`
	}{vs, next})
}
func (h artifactHTTPHandler) createRelease(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.CreateRelease == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	var in ArtifactReleaseView
	if !artifactHTTPDecode(w, r, &in) {
		return
	}
	if !artifactHTTPRelease(in, ws, col) {
		http.Error(w, "invalid release input", 400)
		return
	}
	out, e := h.callbacks.CreateRelease(r.Context(), ws, col, in)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRelease(out, ws, col) {
		http.Error(w, "invalid release result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) listReleases(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.ListReleases == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) {
		return
	}
	c, n, ok := artifactHTTPPage(w, r)
	if !ok {
		return
	}
	out, e := h.callbacks.ListReleases(r.Context(), ws, col, c, n)
	if !artifactHTTPResult(w, e) {
		return
	}
	if len(out.Releases) > n || !artifactHTTPCursor(out.NextCursor, c) {
		http.Error(w, "invalid artifact release list", 502)
		return
	}
	for _, id := range out.Releases {
		if !artifactHTTPID(id) {
			http.Error(w, "invalid artifact release list", 502)
			return
		}
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) readRelease(w http.ResponseWriter, r *http.Request, ws, col, id string) {
	if h.callbacks.ReadRelease == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	out, e := h.callbacks.ReadRelease(r.Context(), ws, col, id)
	if !artifactHTTPResult(w, e) {
		return
	}
	if out.ID != id || !artifactHTTPRelease(out, ws, col) {
		http.Error(w, "invalid release result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) active(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.ReadActive == nil || h.callbacks.ReadRelease == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	a, e := h.callbacks.ReadActive(r.Context(), ws, col)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPActivation(a) {
		http.Error(w, "invalid active release", http.StatusBadGateway)
		return
	}
	rel, e := h.callbacks.ReadRelease(r.Context(), ws, col, a.ReleaseID)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRelease(rel, ws, col) {
		http.Error(w, "invalid release result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, struct {
		ArtifactReleaseActivation
		Release ArtifactReleaseView `json:"release"`
	}{a, rel})
}
func (h artifactHTTPHandler) activate(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.Activate == nil || h.callbacks.ReadRelease == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	var in struct {
		ReleaseID          string `json:"release_id"`
		ExpectedGeneration int64  `json:"expected_generation"`
		Operation          string `json:"operation"`
	}
	if !artifactHTTPDecode(w, r, &in) {
		return
	}
	if !artifactHTTPID(in.ReleaseID) || !artifactHTTPID(in.Operation) || in.ExpectedGeneration < 0 {
		http.Error(w, "invalid activation input", 400)
		return
	}
	rel, e := h.callbacks.ReadRelease(r.Context(), ws, col, in.ReleaseID)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRelease(rel, ws, col) {
		http.Error(w, "invalid release result", http.StatusBadGateway)
		return
	}
	out, e := h.callbacks.Activate(r.Context(), ws, col, in.ReleaseID, in.ExpectedGeneration, in.Operation)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPActivation(out) || out.ReleaseID != in.ReleaseID {
		http.Error(w, "invalid activation result", http.StatusBadGateway)
		return
	}
	artifactHTTPJSON(w, out)
}
func (h artifactHTTPHandler) history(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.History == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) {
		return
	}
	c, n, ok := artifactHTTPPage(w, r)
	if !ok {
		return
	}
	out, e := h.callbacks.History(r.Context(), ws, col, c, n)
	if !artifactHTTPResult(w, e) {
		return
	}
	if len(out.History) > n || !artifactHTTPCursor(out.NextCursor, c) {
		http.Error(w, "invalid activation history", 502)
		return
	}
	for _, a := range out.History {
		if !artifactHTTPActivation(a) {
			http.Error(w, "invalid activation history", 502)
			return
		}
	}
	artifactHTTPJSON(w, out)
}
func artifactHTTPReferences(refs []ArtifactReleaseReference) bool {
	seen := map[string]bool{}
	for _, x := range refs {
		if !artifactHTTPID(x.Name) || !artifactHTTPRevision(x.Revision) || x.Revision == "" || seen[x.Name] {
			return false
		}
		seen[x.Name] = true
	}
	return true
}

func artifactHTTPResult(w http.ResponseWriter, e error) bool {
	if e == nil {
		return true
	}
	s := 502
	if errors.Is(e, ErrArtifactHTTPNotFound) {
		s = 404
	}
	if errors.Is(e, ErrArtifactHTTPConflict) {
		s = 409
	}
	if errors.Is(e, ErrArtifactHTTPInvalidCursor) {
		s = 400
	}
	http.Error(w, http.StatusText(s), s)
	return false
}
func artifactHTTPRelease(x ArtifactReleaseView, ws, col string) bool {
	if !artifactHTTPID(x.ID) || x.Workspace != "" && x.Workspace != ws || x.Collection != "" && x.Collection != col {
		return false
	}
	return x.References != nil && len(x.References) <= artifactHTTPMaxPage && artifactHTTPReferences(x.References)
}
func artifactHTTPActivation(x ArtifactReleaseActivation) bool {
	return artifactHTTPID(x.ReleaseID) && x.Generation > 0 && (artifactHTTPID(x.Operation) || x.Operation == "")
}
func artifactHTTPJSONRequest(w http.ResponseWriter, r *http.Request) bool {
	mt, _, e := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if e != nil || mt != "application/json" {
		http.Error(w, "application/json required", 415)
		return false
	}
	return true
}
func artifactHTTPDecode(w http.ResponseWriter, r *http.Request, out any) bool {
	raw, e := io.ReadAll(io.LimitReader(r.Body, artifactHTTPMaxBody+1))
	if e != nil {
		http.Error(w, "invalid JSON body", 400)
		return false
	}
	if len(raw) > artifactHTTPMaxBody {
		http.Error(w, "request body exceeds size limit", http.StatusRequestEntityTooLarge)
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil || d.Decode(&struct{}{}) != io.EOF {
		http.Error(w, "invalid JSON body", 400)
		return false
	}
	return true
}
func artifactHTTPNoBody(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		http.Error(w, "unexpected request body", 400)
		return false
	}
	return true
}
func artifactHTTPNoQuery(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawQuery != "" {
		http.Error(w, "unexpected query", 400)
		return false
	}
	return true
}
func artifactHTTPPage(w http.ResponseWriter, r *http.Request) (string, int, bool) {
	q, e := url.ParseQuery(r.URL.RawQuery)
	if e != nil {
		http.Error(w, "invalid pagination", http.StatusBadRequest)
		return "", 0, false
	}
	for k, v := range q {
		if (k != "cursor" && k != "limit") || len(v) != 1 || (k == "limit" && v[0] == "") {
			http.Error(w, "invalid pagination", 400)
			return "", 0, false
		}
	}
	c := q.Get("cursor")
	if len(c) > 1024 || strings.ContainsAny(c, "\r\n\x00") {
		http.Error(w, "invalid pagination", 400)
		return "", 0, false
	}
	n := 50
	if x := q.Get("limit"); x != "" {
		n, e = strconv.Atoi(x)
		if e != nil || n < 1 || n > artifactHTTPMaxPage || strconv.Itoa(n) != x {
			http.Error(w, "invalid pagination", 400)
			return "", 0, false
		}
	}
	return c, n, true
}
func artifactHTTPCursor(next, cur string) bool {
	return len(next) <= 1024 && !strings.ContainsAny(next, "\r\n\x00") && (next == "" || next != cur)
}
func artifactHTTPJSON(w http.ResponseWriter, x any) {
	raw, e := json.Marshal(x)
	if e != nil || len(raw) > 2*artifactHTTPMaxBody {
		http.Error(w, "artifact response exceeds size limit", 502)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}
func artifactHTTPID(x string) bool       { return artifactIdentifier.MatchString(x) }
func artifactHTTPRevision(x string) bool { return x == "" || (len(x) == 64 && artifactHTTPID(x)) }
func artifactHTTPArtifact(ws, col, name string) string {
	return artifactHTTPPrefix + ws + "/collections/" + col + "/artifacts/" + name
}
