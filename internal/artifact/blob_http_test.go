package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
)

type blobMemoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (s *blobMemoryStore) put(_ context.Context, workspace, hash string, file *os.File, size int64) (bool, error) {
	key, err := blobObjectKey("", workspace, hash)
	if err != nil {
		return false, err
	}
	data, err := io.ReadAll(io.LimitReader(file, size+1))
	if err != nil || int64(len(data)) != size {
		return false, errors.New("read staged blob")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.objects[key]; ok {
		if !bytes.Equal(existing, data) {
			return false, errors.New("immutable blob collision")
		}
		return false, nil
	}
	s.objects[key] = bytes.Clone(data)
	return true, nil
}

func (s *blobMemoryStore) open(_ context.Context, workspace, hash string) (io.ReadCloser, error) {
	key, err := blobObjectKey("", workspace, hash)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	data, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		return nil, errBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func newBlobTestHandler(t *testing.T, limit string) (http.Handler, *blobMemoryStore) {
	t.Helper()
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", limit)
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	return newBlobTestHandlerWithStore(t, objects), objects
}

func newBlobTestHandlerWithStore(t *testing.T, objects *blobMemoryStore) http.Handler {
	t.Helper()
	bodyLimit, err := artifactBlobBodyLimit()
	if err != nil {
		t.Fatal(err)
	}
	return &blobHTTPHandler{store: objects, limit: bodyLimit, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency)}
}

func TestBlobHTTPUploadDeduplicatesAndServesRange(t *testing.T) {
	h, _ := newBlobTestHandler(t, "1024")
	body := []byte("immutable raw blob")
	post := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
		return w
	}
	if w := post(); w.Code != http.StatusCreated || !strings.Contains(w.Body.String(), `"size":18`) {
		t.Fatalf("first upload status=%d body=%s", w.Code, w.Body.String())
	}
	if w := post(); w.Code != http.StatusOK {
		t.Fatalf("deduplicated upload status=%d body=%s", w.Code, w.Body.String())
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=3-11")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Header().Get("Content-Range") != "bytes 3-11/18" || w.Body.String() != "utable ra" {
		t.Fatalf("range status=%d content-range=%q body=%q", w.Code, w.Header().Get("Content-Range"), w.Body.String())
	}
	w = httptest.NewRecorder()
	r = httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=wrong")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("malformed range status=%d", w.Code)
	}
}

func TestBlobHTTPScopesWorkspaceAndRejectsOversize(t *testing.T) {
	h, _ := newBlobTestHandler(t, "4")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", strings.NewReader("12345")))
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize status=%d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", strings.NewReader("1234")))
	if w.Code != http.StatusCreated {
		t.Fatalf("upload status=%d", w.Code)
	}
	sum := sha256.Sum256([]byte("1234"))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/beta/"+hex.EncodeToString(sum[:]), nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("cross-workspace read status=%d", w.Code)
	}
}

func TestBlobHTTPRejectsCorruptStoredContentBeforeResponse(t *testing.T) {
	h, objects := newBlobTestHandler(t, "1024")
	body := []byte("valid content")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
	if w.Code != http.StatusCreated {
		t.Fatalf("upload status=%d", w.Code)
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	objects.mu.Lock()
	objects.objects["blobs/workspaces/alpha/"+hash] = []byte("corrupt")
	objects.mu.Unlock()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil))
	if w.Code != http.StatusBadGateway || w.Body.String() == string(body) {
		t.Fatalf("corrupt read status=%d body=%q", w.Code, w.Body.String())
	}
}

func TestBlobHTTPRejectsEmptyBodies(t *testing.T) {
	h, _ := newBlobTestHandler(t, "4")
	for _, body := range []io.Reader{strings.NewReader(""), io.LimitReader(strings.NewReader(""), 4)} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", body))
		if w.Code != http.StatusBadRequest {
			t.Fatalf("empty body status=%d", w.Code)
		}
	}
}

func TestBlobHTTPReadsBlobAfterUploadLimitIsReduced(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "8")
	upload := newBlobTestHandlerWithStore(t, objects)
	body := []byte("123456")
	w := httptest.NewRecorder()
	upload.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
	if w.Code != http.StatusCreated {
		t.Fatalf("upload status=%d", w.Code)
	}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "4")
	download := newBlobTestHandlerWithStore(t, objects)
	sum := sha256.Sum256(body)
	w = httptest.NewRecorder()
	download.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hex.EncodeToString(sum[:]), nil))
	if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), body) {
		t.Fatalf("reduced-limit read status=%d body=%q", w.Code, w.Body.Bytes())
	}
}
