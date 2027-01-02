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
	"time"

	revisioncontract "github.com/mrchypark/galpi/internal/revision"
)

const artifactHTTPPrefix = "/api/v1/artifact/workspaces/"
const artifactHTTPMaxBody int64 = 3 << 20
const artifactHTTPMaxConfiguredBody int64 = 1 << 30
const artifactHTTPMetadataEnvelope int64 = 2 << 10
const artifactHTTPResponseEnvelope int64 = 4 << 10
const artifactHTTPMaxReleaseRequest = 1 << 20
const artifactHTTPMaxReleaseResponse = 2 << 20
const artifactHTTPMinMetadataResponse = 2 << 20
const artifactHTTPMaxPage = 100

var errManagedQueryUnavailable = errors.New("managed query unavailable")

var ErrArtifactHTTPNotFound = errors.New("artifact not found")
var ErrArtifactHTTPConflict = errors.New("artifact conflict")
var ErrArtifactHTTPInvalidCursor = errors.New("invalid artifact cursor")

// ArtifactHTTPCallbacks keeps the HTTP boundary independent from storage clients.
type ArtifactHTTPCallbacks struct {
	WriteArtifact     func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error)
	ReadArtifact      func(context.Context, string, string, string, string) (ArtifactBody, error)
	OperationArtifact func(context.Context, string, string, string, string) (ArtifactBody, error)
	ArtifactHead      func(context.Context, string, string, string) (string, error)
	ArtifactVersions  func(context.Context, string, string, string, string, int) ([]artifactVersion, string, error)
	ListArtifacts     func(context.Context, string, string, string, int) (ArtifactListPage, error)
	ListReleases      func(context.Context, string, string, string, int) (ArtifactReleaseListPage, error)
	CreateRelease     func(context.Context, string, string, ArtifactReleaseView) (ArtifactReleaseView, error)
	ReadRelease       func(context.Context, string, string, string) (ArtifactReleaseView, error)
	ReadActive        func(context.Context, string, string) (ArtifactReleaseActivation, error)
	Activate          func(context.Context, string, string, string, int64, string) (ArtifactReleaseActivation, error)
	History           func(context.Context, string, string, string, int) (ArtifactReleaseHistoryPage, error)
	UpsertCollection  func(context.Context, string, string, bool) (ArtifactCollectionView, error)
	GetCollection     func(context.Context, string, string) (ArtifactCollectionView, error)
	ListCollections   func(context.Context, string, string, int) (ArtifactCollectionListPage, error)
	IsBlobEnabled     func(context.Context, string, string) (bool, error)
	VerifyBlob        func(context.Context, string, string) (int64, error)
	ServeBlob         http.Handler
}

// ArtifactBlobRefWrite is the JSON payload accepted by PUT .../artifacts/{name}
// on blob-enabled collections to commit an artifact revision referencing an
// already-uploaded workspace blob by SHA-256 hash.
type ArtifactBlobRefWrite struct {
	Parent      string         `json:"parent,omitempty"`
	Operation   string         `json:"operation"`
	Action      string         `json:"action,omitempty"`
	Actor       string         `json:"actor,omitempty"`
	BlobHash    string         `json:"blob_hash"`
	ContentType string         `json:"content_type,omitempty"`
	Filename    string         `json:"filename,omitempty"`
	Metadata    map[string]any `json:"metadata,omitempty"`
}

type artifactBlobManifest struct {
	BlobHash    string         `json:"blob_hash"`
	Size        int64          `json:"size"`
	ContentType string         `json:"content_type,omitempty"`
	Filename    string         `json:"filename,omitempty"`
	Metadata    map[string]any `json:"metadata,omitempty"`
}

type ArtifactWrite struct {
	Parent    string `json:"parent"`
	Operation string `json:"operation"`
	Action    string `json:"action,omitempty"`
	Actor     string `json:"actor,omitempty"`
}
type ArtifactBody struct {
	Revision string                          `json:"revision"`
	Record   revisioncontract.RevisionRecord `json:"record"`
	Body     io.ReadCloser                   `json:"-"`
	Size     int64                           `json:"size"`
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
	return newArtifactHTTPHandlerWithLimit(callbacks, artifactHTTPMaxBody)
}

func newArtifactHTTPHandlerWithLimit(callbacks ArtifactHTTPCallbacks, bodyLimit int64) http.Handler {
	return newArtifactHTTPHandlerWithRuntimeLimits(callbacks, bodyLimit, revisionUploadRuntimeLimits{Timeout: defaultRevisionUploadTimeout, Concurrency: defaultRevisionUploadConcurrency})
}

func newArtifactHTTPHandlerWithRuntimeLimits(callbacks ArtifactHTTPCallbacks, bodyLimit int64, limits revisionUploadRuntimeLimits) http.Handler {
	if bodyLimit < 1 || bodyLimit > artifactHTTPMaxConfiguredBody {
		bodyLimit = artifactHTTPMaxBody
	}
	if limits.Timeout <= 0 || limits.Timeout > maxRevisionUploadTimeout || limits.Concurrency < 1 || limits.Concurrency > maxRevisionUploadConcurrency {
		limits = revisionUploadRuntimeLimits{Timeout: defaultRevisionUploadTimeout, Concurrency: defaultRevisionUploadConcurrency}
	}
	return artifactHTTPHandler{callbacks: callbacks, bodyLimit: bodyLimit, readBodyLimit: artifactHTTPMaxConfiguredBody, uploadTimeout: limits.Timeout, uploadSlots: make(chan struct{}, limits.Concurrency), readSlots: make(chan struct{}, 128)}
}

type artifactHTTPHandler struct {
	callbacks     ArtifactHTTPCallbacks
	bodyLimit     int64
	readBodyLimit int64
	uploadTimeout time.Duration
	uploadSlots   chan struct{}
	readSlots     chan struct{}
}

func (h artifactHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path || r.URL.ForceQuery {
		http.Error(w, "ambiguous request target", 400)
		return
	}
	if ws, ok := artifactCollectionsRootPath(r.URL.Path); ok {
		if r.Method == http.MethodGet {
			h.listCollections(w, r, ws)
			return
		}
		http.NotFound(w, r)
		return
	}
	ws, col, p, ok := artifactHTTPPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch {
	case len(p) == 0 && r.Method == http.MethodPut:
		h.upsertCollection(w, r, ws, col)
	case len(p) == 0 && r.Method == http.MethodGet:
		h.getCollection(w, r, ws, col)
	case len(p) >= 1 && p[0] == "blobs":
		h.serveCollectionBlob(w, r, ws, col, p[1:])
	case r.Method == http.MethodGet && len(p) == 1 && p[0] == "artifacts":
		h.list(w, r, ws, col)
	case r.Method == http.MethodPut && len(p) == 2 && p[0] == "artifacts":
		h.write(w, r, ws, col, p[1])
	case r.Method == http.MethodGet && len(p) == 2 && p[0] == "artifacts":
		h.operation(w, r, ws, col, p[1])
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

func artifactCollectionsRootPath(path string) (string, bool) {
	tail, ok := strings.CutPrefix(path, artifactHTTPPrefix)
	if !ok {
		return "", false
	}
	p := strings.Split(tail, "/")
	if len(p) != 2 || p[1] != "collections" || !artifactHTTPID(p[0]) {
		return "", false
	}
	return p[0], true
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
	h.json(w, out)
}
func (h artifactHTTPHandler) listCollections(w http.ResponseWriter, r *http.Request, ws string) {
	if h.callbacks.ListCollections == nil {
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
	out, e := h.callbacks.ListCollections(r.Context(), ws, c, n)
	if !artifactHTTPResult(w, e) {
		return
	}
	if out.Collections == nil {
		out.Collections = []ArtifactCollectionView{}
	}
	h.json(w, out)
}

func (h artifactHTTPHandler) upsertCollection(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.UpsertCollection == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	var in struct {
		BlobEnabled bool `json:"blob_enabled"`
	}
	if !artifactHTTPDecode(w, r, artifactHTTPMetadataEnvelope, &in) {
		return
	}
	out, e := h.callbacks.UpsertCollection(r.Context(), ws, col, in.BlobEnabled)
	if !artifactHTTPResult(w, e) {
		return
	}
	h.json(w, out)
}

func (h artifactHTTPHandler) getCollection(w http.ResponseWriter, r *http.Request, ws, col string) {
	if h.callbacks.GetCollection == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	out, e := h.callbacks.GetCollection(r.Context(), ws, col)
	if !artifactHTTPResult(w, e) {
		return
	}
	h.json(w, out)
}

func (h artifactHTTPHandler) serveCollectionBlob(w http.ResponseWriter, r *http.Request, ws, col string, rest []string) {
	if h.callbacks.IsBlobEnabled == nil || h.callbacks.ServeBlob == nil {
		http.Error(w, "blob backend unavailable", http.StatusServiceUnavailable)
		return
	}
	enabled, err := h.callbacks.IsBlobEnabled(r.Context(), ws, col)
	if !artifactHTTPResult(w, err) {
		return
	}
	if !enabled {
		http.Error(w, "blob support is not enabled for this collection", http.StatusConflict)
		return
	}
	rewritten := blobHTTPPrefix + ws
	if len(rest) > 0 {
		rewritten += "/" + strings.Join(rest, "/")
	}
	cloned := r.Clone(r.Context())
	u := *r.URL
	u.Path = rewritten
	u.RawPath = ""
	cloned.URL = &u
	h.callbacks.ServeBlob.ServeHTTP(w, cloned)
}

func (h artifactHTTPHandler) write(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if h.callbacks.WriteArtifact == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err == nil && mediaType == "application/json" {
		h.writeBlobRef(w, r, ws, col, name)
		return
	}
	if !artifactHTTPMultipartRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	select {
	case h.uploadSlots <- struct{}{}:
		defer func() { <-h.uploadSlots }()
	default:
		http.Error(w, "revision upload capacity unavailable", http.StatusServiceUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.uploadTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	controller := http.NewResponseController(w)
	if err := controller.SetReadDeadline(time.Now().Add(h.uploadTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "set revision upload deadline", http.StatusInternalServerError)
		return
	}
	defer func() { _ = controller.SetReadDeadline(time.Time{}) }()
	in, body, ok := artifactHTTPReadRevisionMultipart(w, r, h.bodyLimit)
	if !ok {
		return
	}
	defer body.Close()
	id, e := h.callbacks.WriteArtifact(ctx, ws, col, name, in, body)
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRevision(id) || id == "" {
		http.Error(w, "invalid artifact result", http.StatusBadGateway)
		return
	}
	h.json(w, map[string]string{"revision": id})
}

func (h artifactHTTPHandler) writeBlobRef(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if !artifactHTTPJSONRequest(w, r) || !artifactHTTPNoQuery(w, r) {
		return
	}
	if h.callbacks.IsBlobEnabled == nil || h.callbacks.VerifyBlob == nil {
		http.Error(w, "blob backend unavailable", http.StatusServiceUnavailable)
		return
	}
	var in ArtifactBlobRefWrite
	if !artifactHTTPDecode(w, r, 64<<10, &in) {
		return
	}
	if !artifactHTTPRevision(in.Parent) || !artifactHTTPID(in.Operation) || !validRevisionHash(in.BlobHash) {
		http.Error(w, "invalid blob reference write", http.StatusBadRequest)
		return
	}
	if in.Action == "" {
		in.Action = "artifact.write"
	}
	enabled, err := h.callbacks.IsBlobEnabled(r.Context(), ws, col)
	if !artifactHTTPResult(w, err) {
		return
	}
	if !enabled {
		http.Error(w, "blob support is not enabled for this collection", http.StatusConflict)
		return
	}
	size, err := h.callbacks.VerifyBlob(r.Context(), ws, in.BlobHash)
	if errors.Is(err, errBlobNotFound) {
		http.Error(w, "referenced blob not found", http.StatusNotFound)
		return
	}
	if !artifactHTTPResult(w, err) {
		return
	}
	manifestBytes, err := json.Marshal(artifactBlobManifest{
		BlobHash:    in.BlobHash,
		Size:        size,
		ContentType: in.ContentType,
		Filename:    in.Filename,
		Metadata:    in.Metadata,
	})
	if err != nil {
		http.Error(w, "encode blob manifest", http.StatusInternalServerError)
		return
	}
	id, e := h.callbacks.WriteArtifact(r.Context(), ws, col, name, ArtifactWrite{
		Parent:    in.Parent,
		Operation: in.Operation,
		Action:    in.Action,
		Actor:     in.Actor,
	}, bytes.NewReader(manifestBytes))
	if !artifactHTTPResult(w, e) {
		return
	}
	if !artifactHTTPRevision(id) || id == "" {
		http.Error(w, "invalid artifact result", http.StatusBadGateway)
		return
	}
	h.json(w, map[string]string{"revision": id, "blob_hash": in.BlobHash})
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
	if !h.acquireReadSlot(w) {
		return
	}
	defer func() { <-h.readSlots }()
	out, e := h.callbacks.ReadArtifact(r.Context(), ws, col, name, id)
	if !artifactHTTPResult(w, e) {
		artifactHTTPCloseBody(out.Body)
		return
	}
	body, ok := artifactHTTPStageResponseBody(r.Context(), out, ws, col, name, "", h.readBodyLimit)
	if !ok || out.Revision != id {
		artifactHTTPCloseBody(body)
		http.Error(w, "invalid artifact result", 502)
		return
	}
	defer body.Close()
	artifactHTTPWriteRevisionMultipart(w, out, body)
}
func (h artifactHTTPHandler) operation(w http.ResponseWriter, r *http.Request, ws, col, name string) {
	if h.callbacks.OperationArtifact == nil {
		http.Error(w, "artifact backend unavailable", http.StatusServiceUnavailable)
		return
	}
	if !artifactHTTPNoBody(w, r) {
		return
	}
	operation, ok := artifactHTTPOperationQuery(r)
	if !ok {
		http.Error(w, "invalid artifact operation", http.StatusBadRequest)
		return
	}
	if !h.acquireReadSlot(w) {
		return
	}
	defer func() { <-h.readSlots }()
	out, e := h.callbacks.OperationArtifact(r.Context(), ws, col, name, operation)
	if !artifactHTTPResult(w, e) {
		artifactHTTPCloseBody(out.Body)
		return
	}
	body, ok := artifactHTTPStageResponseBody(r.Context(), out, ws, col, name, operation, h.readBodyLimit)
	if !ok {
		http.Error(w, "invalid artifact result", http.StatusBadGateway)
		return
	}
	defer body.Close()
	artifactHTTPWriteRevisionMultipart(w, out, body)
}

func artifactHTTPCloseBody(body io.Closer) {
	if body != nil {
		_ = body.Close()
	}
}

func (h artifactHTTPHandler) acquireReadSlot(w http.ResponseWriter) bool {
	select {
	case h.readSlots <- struct{}{}:
		return true
	default:
		http.Error(w, "revision download capacity unavailable", http.StatusServiceUnavailable)
		return false
	}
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
	h.json(w, map[string]string{"revision": id})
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
	h.json(w, struct {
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
	if !artifactHTTPDecode(w, r, artifactHTTPMaxReleaseRequest, &in) {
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
	h.releaseJSON(w, out)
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
	h.releaseJSON(w, out)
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
	h.releaseJSON(w, out)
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
	h.releaseJSON(w, struct {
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
	if !artifactHTTPDecode(w, r, artifactHTTPMaxReleaseRequest, &in) {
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
	h.releaseJSON(w, out)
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
	h.releaseJSON(w, out)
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
	if errors.Is(e, errManagedQueryUnavailable) {
		s = http.StatusServiceUnavailable
	}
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
func artifactHTTPDecode(w http.ResponseWriter, r *http.Request, limit int64, out any) bool {
	if r.ContentLength > limit {
		http.Error(w, "request body exceeds size limit", http.StatusRequestEntityTooLarge)
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		artifactHTTPDecodeResult(w, r.Body, err)
		return false
	}
	if err := d.Decode(&struct{}{}); err != io.EOF {
		artifactHTTPDecodeResult(w, r.Body, err)
		return false
	}
	return true
}

func artifactHTTPDecodeResult(w http.ResponseWriter, body io.Reader, err error) {
	if !artifactHTTPMaxBytesError(err) {
		_, drainErr := io.Copy(io.Discard, body)
		if artifactHTTPMaxBytesError(drainErr) {
			err = drainErr
		}
	}
	if artifactHTTPMaxBytesError(err) {
		http.Error(w, "request body exceeds size limit", http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid JSON body", http.StatusBadRequest)
}

func artifactHTTPMaxBytesError(err error) bool {
	var maxErr *http.MaxBytesError
	return errors.As(err, &maxErr)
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
func (h artifactHTTPHandler) json(w http.ResponseWriter, x any) {
	h.writeJSON(w, x, artifactHTTPArtifactResponseLimit(h.bodyLimit))
}

func (h artifactHTTPHandler) releaseJSON(w http.ResponseWriter, x any) {
	h.writeJSON(w, x, artifactHTTPMaxReleaseResponse)
}

func (h artifactHTTPHandler) writeJSON(w http.ResponseWriter, x any, limit int64) {
	raw, e := json.Marshal(x)
	if e != nil || int64(len(raw)) > limit {
		http.Error(w, "artifact response exceeds size limit", 502)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}
func artifactHTTPID(x string) bool       { return artifactIdentifier.MatchString(x) }
func artifactHTTPRevision(x string) bool { return x == "" || (len(x) == 64 && artifactHTTPID(x)) }
func artifactHTTPMetadata(x string) bool { return len(x) <= 256 && artifactMetadata.MatchString(x) }
func artifactHTTPActor(x string) bool    { return artifactActor.MatchString(x) }

func artifactHTTPOperationQuery(r *http.Request) (string, bool) {
	q := r.URL.Query()
	values, ok := q["operation"]
	if !ok || len(q) != 1 || len(values) != 1 || !artifactHTTPMetadata(values[0]) {
		return "", false
	}
	return values[0], true
}

func artifactHTTPBody(x ArtifactBody, workspace, collection, name, operation string, bodyLimit int64) bool {
	r := x.Record
	return x.Revision != "" && artifactHTTPRevision(x.Revision) && x.Size >= 0 && x.Size <= bodyLimit && validRevisionHash(r.BodyHash) &&
		r.Workspace == workspace && r.Product == artifactProduct(collection) && r.Document == name &&
		artifactHTTPRevision(r.Parent) && artifactHTTPMetadata(r.Operation) && artifactHTTPMetadata(r.Action) && artifactHTTPActor(r.Actor) &&
		(operation == "" || r.Operation == operation)
}

func artifactHTTPArtifactResponseLimit(bodyLimit int64) int64 {
	limit := (bodyLimit+2)/3*4 + artifactHTTPResponseEnvelope
	if limit < artifactHTTPMinMetadataResponse {
		return artifactHTTPMinMetadataResponse
	}
	return limit
}
func artifactHTTPArtifact(ws, col, name string) string {
	return artifactHTTPPrefix + ws + "/collections/" + col + "/artifacts/" + name
}
