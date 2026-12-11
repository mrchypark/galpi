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
	"time"

	"google.golang.org/api/googleapi"
)

type blobMemoryStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

type gcsFlowWriter struct {
	writeErr error
	closeErr error
	closed   error
}

func (w *gcsFlowWriter) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return len(p), nil
}
func (w *gcsFlowWriter) Close() error { return w.closeErr }
func (w *gcsFlowWriter) CloseWithError(err error) error {
	w.closed = err
	return nil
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

func (s *blobMemoryStore) putStagedObject(_ context.Context, key string, body io.ReadSeeker, size int64) error {
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil || int64(len(data)) != size {
		return errors.New("read staged object")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = bytes.Clone(data)
	return nil
}

func (s *blobMemoryStore) putStagedObjectIfAbsent(_ context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil || int64(len(data)) != size {
		return false, errors.New("read staged object")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.objects[key]; ok {
		return false, nil
	}
	s.objects[key] = bytes.Clone(data)
	return true, nil
}

func (s *blobMemoryStore) maxTransferSize() int64 { return maxConfiguredBlobBytes }

func (s *blobMemoryStore) openStagedObject(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	data, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		return nil, errBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (s *blobMemoryStore) deleteStagedObject(_ context.Context, key string) error {
	s.mu.Lock()
	delete(s.objects, key)
	s.mu.Unlock()
	return nil
}

func (s *blobMemoryStore) listStagedObjects(_ context.Context, prefix string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func (s *blobMemoryStore) putFinalObject(_ context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil || int64(len(data)) != size {
		return false, errors.New("read staged object")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.objects[key]; ok {
		if !bytes.Equal(existing, data) {
			return false, errors.New("immutable staged object collision")
		}
		return false, nil
	}
	s.objects[key] = bytes.Clone(data)
	return true, nil
}

func (s *blobMemoryStore) publishStagedObject(_ context.Context, stagingKey, finalKey string, size int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[stagingKey]
	if !ok || int64(len(data)) != size {
		return false, errors.New("staged object is missing")
	}
	if existing, ok := s.objects[finalKey]; ok {
		if !bytes.Equal(existing, data) {
			return false, errors.New("immutable staged object collision")
		}
		return false, nil
	}
	s.objects[finalKey] = bytes.Clone(data)
	return true, nil
}

func (s *blobMemoryStore) statBlob(_ context.Context, workspace, hash string) (int64, error) {
	size, _, err := s.statBlobVersion(nil, workspace, hash)
	return size, err
}

func (s *blobMemoryStore) statBlobVersion(_ context.Context, workspace, hash string) (int64, string, error) {
	key, err := blobObjectKey("", workspace, hash)
	if err != nil {
		return 0, "", err
	}
	s.mu.Lock()
	data, ok := s.objects[key]
	s.mu.Unlock()
	if !ok {
		return 0, "", errBlobNotFound
	}
	return int64(len(data)), hash, nil
}

func (s *blobMemoryStore) openBlobRange(_ context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	return s.openBlobRangeVersioned(nil, workspace, hash, offset, length, "")
}

func (s *blobMemoryStore) openBlobRangeVersioned(_ context.Context, workspace, hash string, offset, length int64, version string) (io.ReadCloser, error) {
	if version != "" && version != hash {
		return nil, errors.New("blob version mismatch")
	}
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
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return nil, errors.New("invalid blob range")
	}
	return io.NopCloser(bytes.NewReader(data[offset : offset+length])), nil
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
	return &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: bodyLimit, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency)}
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

func TestGCSWriteFlowVerifiesPreconditionFailures(t *testing.T) {
	conflict := &googleapi.Error{Code: http.StatusPreconditionFailed}
	collision := errors.New("immutable revision object collision")
	for _, tc := range []struct {
		name     string
		writer   gcsFlowWriter
		verify   error
		want     error
		created  bool
		verified bool
	}{
		{name: "write conflict", writer: gcsFlowWriter{writeErr: conflict}, verified: true},
		{name: "close conflict", writer: gcsFlowWriter{closeErr: conflict}, verified: true},
		{name: "collision", writer: gcsFlowWriter{writeErr: conflict}, verify: collision, want: collision, verified: true},
		{name: "other write error", writer: gcsFlowWriter{writeErr: &googleapi.Error{Code: http.StatusInternalServerError}}, want: &googleapi.Error{Code: http.StatusInternalServerError}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := tc.writer
			verified := false
			created, err := writeGCSIfAbsent(context.Background(), &writer, strings.NewReader("body"), func(context.Context) error {
				verified = true
				return tc.verify
			})
			if created != tc.created || verified != tc.verified {
				t.Fatalf("created=%v verified=%v", created, verified)
			}
			if tc.want == nil {
				if err != nil {
					t.Fatal(err)
				}
			} else if !errors.Is(err, tc.want) && (err == nil || err.Error() != tc.want.Error()) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
			if tc.writer.writeErr != nil && writer.closed == nil {
				t.Fatal("write failure did not close the writer with its error")
			}
		})
	}
}
