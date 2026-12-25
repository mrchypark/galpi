package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type memoryBlobStore struct {
	mu    sync.Mutex
	blobs map[string][]byte
}

func newMemoryBlobStore() *memoryBlobStore {
	return &memoryBlobStore{blobs: map[string][]byte{}}
}

func (m *memoryBlobStore) put(_ context.Context, workspace, hash string, file *os.File, size int64) (bool, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	data, err := io.ReadAll(io.LimitReader(file, size+1))
	if err != nil {
		return false, err
	}
	key := workspace + "/" + hash
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.blobs[key]; exists {
		return false, nil
	}
	m.blobs[key] = data
	return true, nil
}

func (m *memoryBlobStore) open(_ context.Context, workspace, hash string) (io.ReadCloser, error) {
	key := workspace + "/" + hash
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.blobs[key]
	if !ok {
		return nil, errBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func TestCollectionRegistryAndBlobIntegration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := openRhizaStore(ctx, filepath.Join(dir, "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	objects := &revisionTestObjects{objects: map[string][]byte{}}
	idx, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	memBlobs := newMemoryBlobStore()
	blobH := &blobHTTPHandler{
		store:     memBlobs,
		limit:     1 << 20,
		readLimit: 1 << 20,
		slots:     make(chan struct{}, 2),
	}
	h, _, err := artifactServiceHandlerWithBlobs(ctx, idx, db, blobH, blobH.statBlob)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unregistered collection: GET returns 404, blob endpoints & blob_hash writes return 409
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections/assets", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unregistered GET collection status = %d, want 404", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/artifact/workspaces/w/collections/assets/blobs", strings.NewReader("raw")))
	if rec.Code != http.StatusConflict {
		t.Fatalf("unregistered collection blob POST status = %d, want 409", rec.Code)
	}

	dummyHash := strings.Repeat("a", 64)
	blobRefReq := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/w/collections/assets/artifacts/hero",
		strings.NewReader(`{"operation":"op-1","actor":"alice","blob_hash":"`+dummyHash+`"}`))
	blobRefReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, blobRefReq)
	if rec.Code != http.StatusConflict {
		t.Fatalf("unregistered collection blob_hash write status = %d, want 409", rec.Code)
	}

	// 2. Register collections: assets (blob_enabled=true), pages (blob_enabled=false)
	for _, tc := range []struct {
		name string
		body string
		want bool
	}{
		{"assets", `{"blob_enabled":true}`, true},
		{"pages", `{"blob_enabled":false}`, false},
	} {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/w/collections/"+tc.name, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("PUT collection %s status = %d: %s", tc.name, rec.Code, rec.Body.String())
		}
		var view ArtifactCollectionView
		if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		if view.Workspace != "w" || view.Collection != tc.name || view.BlobEnabled != tc.want {
			t.Fatalf("unexpected collection view: %+v", view)
		}
	}

	// List collections in workspace
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET collections status = %d: %s", rec.Code, rec.Body.String())
	}
	var listPage ArtifactCollectionListPage
	if err := json.Unmarshal(rec.Body.Bytes(), &listPage); err != nil {
		t.Fatal(err)
	}
	if len(listPage.Collections) != 2 || listPage.Collections[0].Collection != "assets" || !listPage.Collections[0].BlobEnabled || listPage.Collections[1].Collection != "pages" || listPage.Collections[1].BlobEnabled {
		t.Fatalf("unexpected collections list: %+v", listPage)
	}

	// 3. Upload blob through collection-scoped route /collections/assets/blobs
	payload := []byte("original-binary-asset-content")
	sum := sha256.Sum256(payload)
	wantHash := hex.EncodeToString(sum[:])

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/artifact/workspaces/w/collections/assets/blobs", bytes.NewReader(payload)))
	if rec.Code != http.StatusCreated && rec.Code != http.StatusOK {
		t.Fatalf("POST /collections/assets/blobs status = %d: %s", rec.Code, rec.Body.String())
	}
	var uploadResp struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &uploadResp); err != nil {
		t.Fatal(err)
	}
	if uploadResp.SHA256 != wantHash || uploadResp.Size != int64(len(payload)) {
		t.Fatalf("unexpected upload response: %+v", uploadResp)
	}

	// Download blob through collection-scoped route
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections/assets/blobs/"+wantHash, nil))
	if rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), payload) {
		t.Fatalf("GET /collections/assets/blobs/%s status=%d body=%q", wantHash, rec.Code, rec.Body.String())
	}

	// Blob access via blob_enabled=false collection (pages) must be rejected with 409
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections/pages/blobs/"+wantHash, nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("GET /collections/pages/blobs status = %d, want 409", rec.Code)
	}

	// 4. Commit artifact referencing missing blob_hash -> 404
	missingReq := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/w/collections/assets/artifacts/hero",
		strings.NewReader(`{"operation":"op-missing","actor":"alice","blob_hash":"`+dummyHash+`"}`))
	missingReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, missingReq)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing blob_hash write status = %d, want 404", rec.Code)
	}

	// 5. Commit artifact referencing uploaded blob_hash -> 200 and readable manifest
	refBody := `{"operation":"op-hero-1","actor":"alice","blob_hash":"` + wantHash + `","content_type":"image/png","filename":"hero.png","metadata":{"width":1200}}`
	refReq := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/w/collections/assets/artifacts/hero", strings.NewReader(refBody))
	refReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, refReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("blob_hash write status = %d: %s", rec.Code, rec.Body.String())
	}
	var writeResp struct {
		Revision string `json:"revision"`
		BlobHash string `json:"blob_hash"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &writeResp); err != nil {
		t.Fatal(err)
	}
	if writeResp.Revision == "" || writeResp.BlobHash != wantHash {
		t.Fatalf("unexpected blob_hash write response: %+v", writeResp)
	}

	// Read back committed revision and verify canonical blob manifest body
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections/assets/artifacts/hero/revisions/"+writeResp.Revision, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET revision status = %d: %s", rec.Code, rec.Body.String())
	}
	_, params, err := mime.ParseMediaType(rec.Header().Get("Content-Type"))
	if err != nil {
		t.Fatal(err)
	}
	mr := multipart.NewReader(rec.Body, params["boundary"])
	var bodyBytes []byte
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if part.FormName() == "body" {
			bodyBytes, err = io.ReadAll(part)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	var gotManifest artifactBlobManifest
	if err := json.Unmarshal(bodyBytes, &gotManifest); err != nil {
		t.Fatalf("unmarshal manifest %q: %v", bodyBytes, err)
	}
	if gotManifest.BlobHash != wantHash || gotManifest.Size != int64(len(payload)) || gotManifest.ContentType != "image/png" || gotManifest.Filename != "hero.png" {
		t.Fatalf("unexpected manifest: %+v", gotManifest)
	}

	// 6. Toggle assets to blob_enabled=false -> blocks blob routes immediately
	toggleReq := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/w/collections/assets", strings.NewReader(`{"blob_enabled":false}`))
	toggleReq.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, toggleReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("toggle assets off status = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/w/collections/assets/blobs/"+wantHash, nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("GET blobs after disabling status = %d, want 409", rec.Code)
	}
}
