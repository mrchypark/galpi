package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"testing"
	"time"
)

// apiPerformanceWorkload drives the public artifact APIs only. The cluster
// harness supplies its three complete service URLs and records observations.
type apiPerformanceWorkload struct {
	t          *testing.T
	ctx        context.Context
	urls       []string
	client     *http.Client
	generation int64
}

func newAPIPerformanceWorkload(t *testing.T, ctx context.Context, urls []string) *apiPerformanceWorkload {
	t.Helper()
	if len(urls) != 3 {
		t.Fatalf("service URLs=%d, want 3", len(urls))
	}
	base := make([]string, len(urls))
	for i, raw := range urls {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			t.Fatalf("service URL %d=%q is invalid", i, raw)
		}
		base[i] = strings.TrimRight(raw, "/")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = false
	transport.DisableCompression = true
	client := &http.Client{Transport: transport, Timeout: 30 * time.Second}
	w := &apiPerformanceWorkload{t: t, ctx: ctx, urls: base, client: client}
	t.Cleanup(client.CloseIdleConnections)

	// Establish the known rollback target without adding it to measurements.
	baseline := []byte("baseline")
	id := w.writeRevision(0, "baseline", ArtifactWrite{Operation: "baseline.write", Action: "artifact.write", Actor: "performance"}, baseline, http.StatusOK)
	w.createRelease(0, ArtifactReleaseView{ID: "baseline", References: []ArtifactReleaseReference{{Name: "baseline", Revision: id}}})
	activation, _ := w.activate(0, "baseline", 0, "baseline.activate")
	if activation.ReleaseID != "baseline" || activation.Generation != 1 {
		t.Fatalf("baseline activation=%+v", activation)
	}
	w.generation = activation.Generation
	return w
}

func (w *apiPerformanceWorkload) Run(caseID string, size int, seed int, node int, emit func(apiPerfObservation)) {
	w.t.Helper()
	if node < 0 || node >= len(w.urls) {
		w.t.Fatalf("node=%d, want 0..2", node)
	}
	if size < 65536 {
		w.t.Fatalf("size=%d, want at least 65536", size)
	}
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte((i + seed) % 251)
	}
	digest := sha256.Sum256(payload)
	hash := hex.EncodeToString(digest[:])
	rangeDigest := sha256.Sum256(payload[:65536])
	rangeHash := hex.EncodeToString(rangeDigest[:])
	token := sha256.Sum256([]byte(caseID))
	name := "p-" + hex.EncodeToString(token[:8])
	releaseID := "r-" + hex.EncodeToString(token[:8])
	operation := "performance." + hex.EncodeToString(token[:8]) + ".write"

	next := func(delta int) int { return (node + delta) % len(w.urls) }
	observe := func(operation string, target int, transferred int64, fn func() int) {
		started := time.Now()
		status := fn()
		if emit != nil {
			emit(apiPerfObservation{Operation: operation, Node: target + 1, BytesTransferred: transferred, Status: status, ElapsedNS: time.Since(started).Nanoseconds()})
		}
	}

	var revision string
	metadata := ArtifactWrite{Parent: "", Operation: operation, Action: "artifact.write", Actor: "performance"}
	observe("revision_write", next(0), int64(size), func() int {
		var status int
		revision, status = w.writeRevisionStatus(next(0), name, metadata, payload, http.StatusOK)
		return status
	})
	updateOperation := caseID + "-update"
	var updatedRevision string
	observe("revision_update", next(1), int64(size), func() int {
		var status int
		updatedRevision, status = w.writeRevisionStatus(next(1), name, ArtifactWrite{Parent: revision, Operation: updateOperation, Action: "artifact.write", Actor: "performance"}, payload, http.StatusOK)
		if updatedRevision == revision {
			w.t.Fatalf("revision update=%q matches original", updatedRevision)
		}
		return status
	})
	observe("revision_retry", next(2), int64(size), func() int {
		got, status := w.writeRevisionStatus(next(2), name, metadata, payload, http.StatusOK)
		if got != revision {
			w.t.Fatalf("revision retry=%q, want %q", got, revision)
		}
		return status
	})
	observe("revision_read", next(0), int64(size), func() int {
		return w.readRevision(next(0), name, updatedRevision, revision, updateOperation, hash, int64(size))
	})
	observe("operation_lookup", next(1), int64(size), func() int {
		return w.readOperation(next(1), name, operation, revision, "", hash, int64(size))
	})
	observe("head", next(2), 0, func() int { return w.head(next(2), name, updatedRevision) })
	observe("versions", next(0), 0, func() int { return w.versions(next(0), name, updatedRevision, revision) })
	observe("artifact_list", next(1), 0, func() int { return w.artifactList(next(1), name) })

	observe("blob_write", next(2), int64(size), func() int { return w.writeBlob(next(2), payload, hash, http.StatusCreated) })
	observe("blob_retry", next(0), int64(size), func() int { return w.writeBlob(next(0), payload, hash, http.StatusOK) })
	observe("blob_read", next(1), int64(size), func() int { return w.readBlob(next(1), hash, hash, int64(size), "") })
	observe("blob_range", next(2), 65536, func() int { return w.readBlob(next(2), hash, rangeHash, 65536, "bytes=0-65535") })

	colName := "assets"
	colPayload := make([]byte, size)
	copy(colPayload, payload)
	colPayload[0] ^= 0xff
	colDigest := sha256.Sum256(colPayload)
	colHash := hex.EncodeToString(colDigest[:])
	observe("collection_upsert", next(0), 0, func() int { return w.upsertCollection(next(0), colName, true) })
	observe("collection_get", next(1), 0, func() int { return w.getCollection(next(1), colName, true) })
	observe("collection_list", next(2), 0, func() int { return w.listCollections(next(2), colName) })
	observe("collection_blob_write", next(0), int64(size), func() int { return w.writeCollectionBlob(next(0), colName, colPayload, colHash, http.StatusCreated) })
	observe("collection_blob_read", next(1), int64(size), func() int { return w.readCollectionBlob(next(1), colName, colHash, colHash, int64(size)) })
	observe("artifact_blob_ref_write", next(2), 0, func() int { return w.writeBlobRef(next(2), colName, name, "blobref."+caseID, colHash) })

	observe("release_create", next(0), 0, func() int {
		return w.createRelease(next(0), ArtifactReleaseView{ID: releaseID, References: []ArtifactReleaseReference{{Name: name, Revision: updatedRevision}}})
	})
	observe("release_read", next(1), 0, func() int { return w.readRelease(next(1), releaseID, name, updatedRevision) })
	var activated int64
	observe("release_activate", next(2), 0, func() int {
		a, status := w.activate(next(2), releaseID, w.generation, "activate."+releaseID)
		if a.ReleaseID != releaseID || a.Generation != w.generation+1 {
			w.t.Fatalf("release activation=%+v", a)
		}
		w.generation = a.Generation
		activated = a.Generation
		return status
	})
	observe("rollback", next(0), 0, func() int {
		a, status := w.activate(next(0), "baseline", w.generation, "rollback."+releaseID)
		if a.ReleaseID != "baseline" || a.Generation != w.generation+1 {
			w.t.Fatalf("rollback=%+v", a)
		}
		w.generation = a.Generation
		return status
	})
	observe("active", next(1), 0, func() int { return w.active(next(1), "baseline", w.generation) })
	observe("history", next(2), 0, func() int { return w.history(next(2), releaseID, activated, w.generation) })
	observe("release_list", next(0), 0, func() int { return w.releaseList(next(0), releaseID) })
	observe("metrics", next(1), 0, func() int { return w.getPlain(next(1), "/metrics", "galpi_http_requests_total") })
	observe("readyz", next(2), 0, func() int { return w.getPlain(next(2), "/readyz", "") })
}

func (w *apiPerformanceWorkload) request(node int, method, path string, body io.Reader, contentType string) *http.Request {
	w.t.Helper()
	req, err := http.NewRequestWithContext(w.ctx, method, w.urls[node]+path, body)
	if err != nil {
		w.t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return req
}

func (w *apiPerformanceWorkload) response(req *http.Request, want int) (*http.Response, int) {
	w.t.Helper()
	response, err := w.client.Do(req)
	if err != nil {
		w.t.Fatal(err)
	}
	if response.StatusCode != want {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		w.t.Fatalf("%s %s status=%d, want %d: %s", req.Method, req.URL.Path, response.StatusCode, want, strings.TrimSpace(string(message)))
	}
	return response, response.StatusCode
}

func (w *apiPerformanceWorkload) decodeAndClose(response *http.Response, out any) {
	w.t.Helper()
	decoder := json.NewDecoder(response.Body)
	err := decoder.Decode(out)
	if err == nil {
		var extra any
		if next := decoder.Decode(&extra); next != io.EOF {
			if next == nil {
				err = errors.New("unexpected trailing JSON value")
			} else {
				err = next
			}
		}
	}
	var drainErr error
	_, drainErr = io.Copy(io.Discard, response.Body)
	closeErr := response.Body.Close()
	if err != nil || drainErr != nil || closeErr != nil {
		w.t.Fatalf("JSON response err=%v drain=%v close=%v", err, drainErr, closeErr)
	}
}

func (w *apiPerformanceWorkload) drainAndClose(response *http.Response) {
	w.t.Helper()
	_, readErr := io.Copy(io.Discard, response.Body)
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil {
		w.t.Fatalf("response drain=%v close=%v", readErr, closeErr)
	}
}

func (w *apiPerformanceWorkload) writeRevision(node int, name string, metadata ArtifactWrite, payload []byte, want int) string {
	id, _ := w.writeRevisionStatus(node, name, metadata, payload, want)
	return id
}

func (w *apiPerformanceWorkload) writeRevisionStatus(node int, name string, metadata ArtifactWrite, payload []byte, want int) (string, int) {
	w.t.Helper()
	reader, writer := io.Pipe()
	multi := multipart.NewWriter(writer)
	done := make(chan error, 1)
	go func() {
		var result error
		defer func() { _ = writer.CloseWithError(result); done <- result }()
		part, err := multi.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="metadata"`}, "Content-Type": {"application/json"}})
		if err == nil {
			err = json.NewEncoder(part).Encode(metadata)
		}
		if err == nil {
			part, err = multi.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="body"`}, "Content-Type": {"application/octet-stream"}})
		}
		if err == nil {
			_, err = io.Copy(part, bytes.NewReader(payload))
		}
		if err == nil {
			err = multi.Close()
		}
		result = err
	}()
	defer func() {
		_ = reader.Close()
		_ = writer.Close()
		if err := <-done; err != nil {
			w.t.Fatal(err)
		}
	}()
	req := w.request(node, http.MethodPut, artifactHTTPArtifact("performance", "api", name), reader, multi.FormDataContentType())
	response, status := w.response(req, want)
	var out struct {
		Revision string `json:"revision"`
	}
	w.decodeAndClose(response, &out)
	if len(out.Revision) != 64 {
		w.t.Fatalf("revision=%q", out.Revision)
	}
	return out.Revision, status
}

func (w *apiPerformanceWorkload) readRevision(node int, name, revision, parent, operation, hash string, size int64) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPArtifact("performance", "api", name)+"/revisions/"+revision, nil, ""), http.StatusOK)
	defer w.drainAndClose(response)
	result, digest := revisionResponseHash(w.t, response)
	w.checkRevision(result, revision, name, parent, operation, hash, size, digest)
	return status
}

func (w *apiPerformanceWorkload) readOperation(node int, name, operation, revision, parent, hash string, size int64) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPArtifact("performance", "api", name)+"?operation="+url.QueryEscape(operation), nil, ""), http.StatusOK)
	defer w.drainAndClose(response)
	result, digest := revisionResponseHash(w.t, response)
	w.checkRevision(result, revision, name, parent, operation, hash, size, digest)
	return status
}

func (w *apiPerformanceWorkload) checkRevision(result revisionWireResponse, revision, name, parent, operation, hash string, size int64, digest string) {
	w.t.Helper()
	if result.Revision != revision || result.Size != size || digest != hash || result.Record.Workspace != "performance" || result.Record.Product != "artifact:api" || result.Record.Document != name || result.Record.Parent != parent || result.Record.Operation != operation || result.Record.Action != "artifact.write" || result.Record.Actor != "performance" || result.Record.BodyHash != hash {
		w.t.Fatalf("revision result=%+v digest=%s", result, digest)
	}
}

func (w *apiPerformanceWorkload) head(node int, name, revision string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPArtifact("performance", "api", name)+"/head", nil, ""), http.StatusOK)
	var out struct {
		Revision string `json:"revision"`
	}
	w.decodeAndClose(response, &out)
	if out.Revision != revision {
		w.t.Fatalf("head=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) versions(node int, name, current, first string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPArtifact("performance", "api", name)+"/versions?limit=100", nil, ""), http.StatusOK)
	var out struct {
		Versions []artifactVersion `json:"versions"`
	}
	w.decodeAndClose(response, &out)
	if len(out.Versions) != 2 || out.Versions[0].ID != current || out.Versions[1].ID != first {
		w.t.Fatalf("versions=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) artifactList(node int, name string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/api/artifacts?limit=100", nil, ""), http.StatusOK)
	var out ArtifactListPage
	w.decodeAndClose(response, &out)
	if !containsPerformanceID(out.Artifacts, name) {
		w.t.Fatalf("artifact list=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) writeBlob(node int, payload []byte, hash string, want int) int {
	req := w.request(node, http.MethodPost, "/api/v1/blobs/workspaces/performance", bytes.NewReader(payload), "application/octet-stream")
	response, status := w.response(req, want)
	var out struct {
		Hash string `json:"sha256"`
		Size int64  `json:"size"`
	}
	w.decodeAndClose(response, &out)
	if out.Hash != hash || out.Size != int64(len(payload)) {
		w.t.Fatalf("blob write=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) readBlob(node int, hash, wantHash string, wantSize int64, rangeHeader string) int {
	req := w.request(node, http.MethodGet, "/api/v1/blobs/workspaces/performance/"+hash, nil, "")
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	wantStatus := http.StatusOK
	if rangeHeader != "" {
		wantStatus = http.StatusPartialContent
	}
	response, status := w.response(req, wantStatus)
	digest := sha256.New()
	n, err := io.Copy(digest, response.Body)
	closeErr := response.Body.Close()
	if err != nil || closeErr != nil || n != wantSize || hex.EncodeToString(digest.Sum(nil)) != wantHash {
		w.t.Fatalf("blob read bytes=%d hash=%s err=%v close=%v", n, hex.EncodeToString(digest.Sum(nil)), err, closeErr)
	}
	return status
}

func (w *apiPerformanceWorkload) createRelease(node int, release ArtifactReleaseView) int {
	w.t.Helper()
	raw, err := json.Marshal(release)
	if err != nil {
		w.t.Fatal(err)
	}
	response, status := w.response(w.request(node, http.MethodPost, artifactHTTPPrefix+"performance/collections/api/releases", bytes.NewReader(raw), "application/json"), http.StatusOK)
	var out ArtifactReleaseView
	w.decodeAndClose(response, &out)
	if out.ID != release.ID || len(out.References) != len(release.References) || (len(out.References) > 0 && out.References[0] != release.References[0]) {
		w.t.Fatalf("release create=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) readRelease(node int, id, name, revision string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/api/releases/"+id, nil, ""), http.StatusOK)
	var out ArtifactReleaseView
	w.decodeAndClose(response, &out)
	if out.ID != id || len(out.References) != 1 || out.References[0] != (ArtifactReleaseReference{Name: name, Revision: revision}) {
		w.t.Fatalf("release read=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) activate(node int, id string, generation int64, operation string) (ArtifactReleaseActivation, int) {
	w.t.Helper()
	raw, err := json.Marshal(struct {
		ReleaseID          string `json:"release_id"`
		ExpectedGeneration int64  `json:"expected_generation"`
		Operation          string `json:"operation"`
	}{id, generation, operation})
	if err != nil {
		w.t.Fatal(err)
	}
	response, status := w.response(w.request(node, http.MethodPut, artifactHTTPPrefix+"performance/collections/api/active", bytes.NewReader(raw), "application/json"), http.StatusOK)
	var out ArtifactReleaseActivation
	w.decodeAndClose(response, &out)
	return out, status
}

func (w *apiPerformanceWorkload) active(node int, id string, generation int64) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/api/active", nil, ""), http.StatusOK)
	var out struct {
		ArtifactReleaseActivation
		Release ArtifactReleaseView `json:"release"`
	}
	w.decodeAndClose(response, &out)
	if out.ReleaseID != id || out.Generation != generation || out.Release.ID != id {
		w.t.Fatalf("active=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) history(node int, releaseID string, activated, current int64) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/api/history?limit=100", nil, ""), http.StatusOK)
	var out ArtifactReleaseHistoryPage
	w.decodeAndClose(response, &out)
	var sawRelease, sawBaseline bool
	for _, item := range out.History {
		sawRelease = sawRelease || item.ReleaseID == releaseID && item.Generation == activated
		sawBaseline = sawBaseline || item.ReleaseID == "baseline" && item.Generation == current
	}
	if !sawRelease || !sawBaseline {
		w.t.Fatalf("history=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) releaseList(node int, id string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/api/releases?limit=100", nil, ""), http.StatusOK)
	var out ArtifactReleaseListPage
	w.decodeAndClose(response, &out)
	if !containsPerformanceID(out.Releases, id) {
		w.t.Fatalf("release list=%+v", out)
	}
	return status
}

func containsPerformanceID(ids []string, want string) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}

func (w *apiPerformanceWorkload) upsertCollection(node int, col string, blobEnabled bool) int {
	raw, err := json.Marshal(map[string]bool{"blob_enabled": blobEnabled})
	if err != nil {
		w.t.Fatal(err)
	}
	response, status := w.response(w.request(node, http.MethodPut, artifactHTTPPrefix+"performance/collections/"+col, bytes.NewReader(raw), "application/json"), http.StatusOK)
	var out ArtifactCollectionView
	w.decodeAndClose(response, &out)
	if out.Workspace != "performance" || out.Collection != col || out.BlobEnabled != blobEnabled {
		w.t.Fatalf("collection upsert=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) getCollection(node int, col string, blobEnabled bool) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/"+col, nil, ""), http.StatusOK)
	var out ArtifactCollectionView
	w.decodeAndClose(response, &out)
	if out.Workspace != "performance" || out.Collection != col || out.BlobEnabled != blobEnabled {
		w.t.Fatalf("collection get=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) listCollections(node int, wantCol string) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections?limit=100", nil, ""), http.StatusOK)
	var out ArtifactCollectionListPage
	w.decodeAndClose(response, &out)
	found := false
	for _, item := range out.Collections {
		if item.Collection == wantCol {
			found = true
			break
		}
	}
	if !found {
		w.t.Fatalf("collection list=%+v missing %q", out, wantCol)
	}
	return status
}

func (w *apiPerformanceWorkload) writeCollectionBlob(node int, col string, payload []byte, wantHash string, wantStatus int) int {
	response, status := w.response(w.request(node, http.MethodPost, artifactHTTPPrefix+"performance/collections/"+col+"/blobs", bytes.NewReader(payload), "application/octet-stream"), wantStatus)
	var out struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	}
	w.decodeAndClose(response, &out)
	if out.SHA256 != wantHash || out.Size != int64(len(payload)) {
		w.t.Fatalf("collection blob write=%+v want hash=%s size=%d", out, wantHash, len(payload))
	}
	return status
}

func (w *apiPerformanceWorkload) readCollectionBlob(node int, col, hash, wantHash string, wantSize int64) int {
	response, status := w.response(w.request(node, http.MethodGet, artifactHTTPPrefix+"performance/collections/"+col+"/blobs/"+hash, nil, ""), http.StatusOK)
	defer response.Body.Close()
	sum := sha256.New()
	n, err := io.Copy(sum, response.Body)
	if err != nil {
		w.t.Fatal(err)
	}
	if n != wantSize || hex.EncodeToString(sum.Sum(nil)) != wantHash {
		w.t.Fatalf("collection blob read size=%d hash=%s", n, hex.EncodeToString(sum.Sum(nil)))
	}
	return status
}

func (w *apiPerformanceWorkload) writeBlobRef(node int, col, name, operation, blobHash string) int {
	raw, err := json.Marshal(ArtifactBlobRefWrite{
		Operation:   operation,
		Actor:       "performance",
		BlobHash:    blobHash,
		ContentType: "application/octet-stream",
		Filename:    name + ".bin",
	})
	if err != nil {
		w.t.Fatal(err)
	}
	response, status := w.response(w.request(node, http.MethodPut, artifactHTTPPrefix+"performance/collections/"+col+"/artifacts/"+name, bytes.NewReader(raw), "application/json"), http.StatusOK)
	var out struct {
		Revision string `json:"revision"`
		BlobHash string `json:"blob_hash"`
	}
	w.decodeAndClose(response, &out)
	if out.Revision == "" || out.BlobHash != blobHash {
		w.t.Fatalf("blob ref write=%+v", out)
	}
	return status
}

func (w *apiPerformanceWorkload) getPlain(node int, path, wantSubstr string) int {
	response, status := w.response(w.request(node, http.MethodGet, path, nil, ""), http.StatusOK)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		w.t.Fatal(err)
	}
	if wantSubstr != "" && !strings.Contains(string(body), wantSubstr) {
		w.t.Fatalf("GET %s missing %q", path, wantSubstr)
	}
	return status
}
