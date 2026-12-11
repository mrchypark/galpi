package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

func blobTestHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func initBlobTestUpload(t *testing.T, h *blobHTTPHandler, body blobInitRequest) blobInitResponse {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var response blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	return response
}

func putBlobTestPart(t *testing.T, h *blobHTTPHandler, target string, body []byte) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, target, bytes.NewReader(body)))
	if w.Code != http.StatusNoContent {
		t.Fatalf("part status=%d body=%s", w.Code, w.Body.String())
	}
}

func completeBlobTestUpload(t *testing.T, h *blobHTTPHandler, workspace, id string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/"+workspace+"/uploads/"+id+"/complete", strings.NewReader(`{}`)))
	return w
}

func TestBlobChunkedUploadCompletesAndServesRanges(t *testing.T) {
	h, objects := newBlobTestHandler(t, "64")
	handler := h.(*blobHTTPHandler)
	handler.transferConfig.PartSize = 4
	handler.transferConfig.MinPartSize = 4
	body := []byte("abcdefghij")
	init := initBlobTestUpload(t, handler, blobInitRequest{SHA256: blobTestHash(string(body)), Size: int64(len(body)), PartSize: 4, Mode: "proxy"})
	if init.Direct || len(init.Parts) != 3 || init.PartSize != 4 {
		t.Fatalf("unexpected init response: %+v", init)
	}
	for i, part := range init.Parts {
		putBlobTestPart(t, handler, part.URL, body[i*4:min((i+1)*4, len(body))])
	}
	if w := completeBlobTestUpload(t, handler, "alpha", init.UploadID); w.Code != http.StatusCreated || !strings.Contains(w.Body.String(), `"size":10`) {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobUploadSessionKey("alpha", init.UploadID)] != nil {
		t.Fatal("upload session was not removed")
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+blobTestHash(string(body)), nil)
	r.Header.Set("Range", "bytes=2-7")
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "cdefgh" {
		t.Fatalf("range status=%d body=%q", w.Code, w.Body.String())
	}
	// A repeat init reports the existing blob without creating another session.
	raw, _ := json.Marshal(blobInitRequest{SHA256: blobTestHash(string(body)), Size: int64(len(body)), Mode: "proxy"})
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"existing":true`) {
		t.Fatalf("existing init status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestBlobChunkedUploadRejectsWrongDigest(t *testing.T) {
	h, objects := newBlobTestHandler(t, "64")
	handler := h.(*blobHTTPHandler)
	handler.transferConfig.PartSize = 4
	handler.transferConfig.MinPartSize = 4
	init := initBlobTestUpload(t, handler, blobInitRequest{SHA256: blobTestHash("01234567"), Size: 8, PartSize: 4, Mode: "proxy"})
	putBlobTestPart(t, handler, init.Parts[0].URL, []byte("aaaa"))
	putBlobTestPart(t, handler, init.Parts[1].URL, []byte("bbbb"))
	if w := completeBlobTestUpload(t, handler, "alpha", init.UploadID); w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobLogicalKey("alpha", blobTestHash("01234567"))] != nil {
		t.Fatal("mismatched parts created a blob")
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/blobs/workspaces/alpha/uploads/"+init.UploadID, nil))
	if w.Code != http.StatusNoContent {
		t.Fatalf("abort status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobUploadPartKey("alpha", init.UploadID, 1)] != nil {
		t.Fatal("abort left upload parts behind")
	}
}

func TestBlobChunkedUploadRequiresEveryPart(t *testing.T) {
	h, _ := newBlobTestHandler(t, "64")
	handler := h.(*blobHTTPHandler)
	handler.transferConfig.PartSize = 4
	handler.transferConfig.MinPartSize = 4
	body := []byte("abcdefgh")
	init := initBlobTestUpload(t, handler, blobInitRequest{SHA256: blobTestHash(string(body)), Size: 8, PartSize: 4, Mode: "proxy"})
	putBlobTestPart(t, handler, init.Parts[0].URL, body[:4])
	if w := completeBlobTestUpload(t, handler, "alpha", init.UploadID); w.Code != http.StatusConflict {
		t.Fatalf("incomplete complete status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestBlobChunkedUploadLargeSequence(t *testing.T) {
	h, _ := newBlobTestHandler(t, "8388608")
	handler := h.(*blobHTTPHandler)
	handler.transferConfig.PartSize = 1 << 20
	handler.transferConfig.MinPartSize = 1 << 20
	body := bytes.Repeat([]byte("chunked-contract-"), (2*1024*1024)/16+1)
	init := initBlobTestUpload(t, handler, blobInitRequest{SHA256: blobTestHash(string(body)), Size: int64(len(body)), PartSize: 1 << 20, Mode: "proxy"})
	for i, part := range init.Parts {
		start := i * (1 << 20)
		end := start + (1 << 20)
		if end > len(body) {
			end = len(body)
		}
		putBlobTestPart(t, handler, part.URL, body[start:end])
	}
	if w := completeBlobTestUpload(t, handler, "alpha", init.UploadID); w.Code != http.StatusCreated {
		t.Fatalf("large complete status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestBlobCompleteAcceptsLargePartLists(t *testing.T) {
	h, _ := newBlobTestHandler(t, "64")
	handler := h.(*blobHTTPHandler)
	handler.transferConfig.PartSize = 4
	handler.transferConfig.MinPartSize = 4
	body := []byte("abcd")
	init := initBlobTestUpload(t, handler, blobInitRequest{SHA256: blobTestHash(string(body)), Size: 4, PartSize: 4, Mode: "proxy"})
	putBlobTestPart(t, handler, init.Parts[0].URL, body)
	parts := make([]blobCompletedPart, 200)
	for i := range parts {
		parts[i] = blobCompletedPart{Number: i + 1, ETag: strings.Repeat("a", 64)}
	}
	raw, _ := json.Marshal(blobCompleteRequest{Parts: parts})
	if len(raw) <= blobRequestJSONLimit {
		t.Fatalf("test body is too small: %d", len(raw))
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+init.UploadID+"/complete", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("large complete status=%d body=%s", w.Code, w.Body.String())
	}
}

type eofBoundaryStore struct{ *blobMemoryStore }

type failingBlobPresigner struct{}

type mutatingPartStore struct {
	*blobMemoryStore
	mu    sync.Mutex
	opens map[string]int
}

func (s *mutatingPartStore) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	s.opens[key]++
	count := s.opens[key]
	s.mu.Unlock()
	r, err := s.blobMemoryStore.openStagedObject(ctx, key)
	if err != nil || count == 1 || !strings.HasSuffix(key, "/parts/00001") {
		return r, err
	}
	_ = r.Close()
	return io.NopCloser(strings.NewReader("wxyz")), nil
}

func (failingBlobPresigner) directMaxSize() int64 { return maxConfiguredBlobBytes }
func (failingBlobPresigner) beginDirect(context.Context, blobUploadSession, time.Duration) (string, []blobUploadPart, error) {
	return "", nil, errors.New("presign unavailable")
}
func (failingBlobPresigner) finishDirect(context.Context, blobUploadSession, []blobCompletedPart) error {
	return errors.New("multipart upload unavailable")
}
func (failingBlobPresigner) abortDirect(context.Context, blobUploadSession) error { return nil }
func (failingBlobPresigner) downloadURL(context.Context, string, string, time.Duration) (string, error) {
	return "", errors.New("presign unavailable")
}

func (s eofBoundaryStore) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	r, err := s.blobMemoryStore.openStagedObject(ctx, key)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		return nil, err
	}
	return io.NopCloser(&eofBoundaryReader{data: data}), nil
}

type eofBoundaryReader struct{ data []byte }

func (r *eofBoundaryReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

func TestBlobPartSequenceReaderContinuesAfterBoundaryEOF(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	id := "0123456789abcdef0123456789abcdef"
	objects.objects[blobUploadPartKey("alpha", id, 1)] = []byte("abcd")
	objects.objects[blobUploadPartKey("alpha", id, 2)] = []byte("efgh")
	reader := &blobPartSequenceReader{ctx: context.Background(), store: eofBoundaryStore{objects}, workspace: "alpha", id: id, parts: 2, size: 8, partSize: 4}
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "abcdefgh" {
		t.Fatalf("sequence=%q", data)
	}
}

func TestBlobExpiredUploadReaperRemovesSessionAndParts(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	id := "0123456789abcdef0123456789abcdef"
	session := blobUploadSession{Version: 1, Workspace: "alpha", SHA256: blobTestHash("abcd"), Size: 4, PartSize: 4, Parts: 1, CreatedAt: time.Now().Add(-26 * time.Hour), ExpiresAt: time.Now().Add(-25 * time.Hour)}
	raw, _ := json.Marshal(session)
	objects.objects[blobUploadSessionKey("alpha", id)] = raw
	objects.objects[blobUploadPartKey("alpha", id, 1)] = []byte("abcd")
	handler := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 64, slots: make(chan struct{}, 1)}
	handler.reapExpiredUploads(context.Background())
	if objects.objects[blobUploadSessionKey("alpha", id)] != nil || objects.objects[blobUploadPartKey("alpha", id, 1)] != nil {
		t.Fatal("reaper left expired upload objects behind")
	}
}

func TestBlobProxyCompleteFallsBackToExistingFinal(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("abcd")
	hash := blobTestHash(string(body))
	id := "0123456789abcdef0123456789abcdef"
	objects.objects[blobLogicalKey("alpha", hash)] = body
	session := blobUploadSession{Version: 1, Workspace: "alpha", SHA256: hash, Size: 4, PartSize: 4, Parts: 1, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	raw, _ := json.Marshal(session)
	objects.objects[blobUploadSessionKey("alpha", id)] = raw
	handler := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 64, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+id+"/complete", strings.NewReader(`{}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("fallback complete status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobUploadSessionKey("alpha", id)] != nil {
		t.Fatal("fallback complete left the session behind")
	}
}

func TestBlobProxyCompleteDetectsPartMutation(t *testing.T) {
	base := &blobMemoryStore{objects: map[string][]byte{}}
	store := &mutatingPartStore{blobMemoryStore: base, opens: map[string]int{}}
	body := []byte("abcdefgh")
	hash := blobTestHash(string(body))
	id := "0123456789abcdef0123456789abcdef"
	session := blobUploadSession{Version: 1, Workspace: "alpha", SHA256: hash, Size: 8, PartSize: 4, Parts: 2, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	raw, _ := json.Marshal(session)
	base.objects[blobUploadSessionKey("alpha", id)] = raw
	base.objects[blobUploadPartKey("alpha", id, 1)] = []byte("abcd")
	base.objects[blobUploadPartKey("alpha", id, 2)] = []byte("efgh")
	handler := &blobHTTPHandler{store: store, transfer: store, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 64, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+id+"/complete", strings.NewReader(`{}`)))
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("mutation complete status=%d body=%s", w.Code, w.Body.String())
	}
	if base.objects[blobLogicalKey("alpha", hash)] != nil {
		t.Fatal("mutated parts created a final blob")
	}
}

func TestBlobCompleteKeepsUploadWhenExistingFinalIsCorrupt(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("abcd")
	hash := blobTestHash(string(body))
	id := "0123456789abcdef0123456789abcdef"
	session := blobUploadSession{Version: 1, Workspace: "alpha", SHA256: hash, Size: 4, PartSize: 4, Parts: 1, CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	raw, _ := json.Marshal(session)
	objects.objects[blobUploadSessionKey("alpha", id)] = raw
	objects.objects[blobUploadPartKey("alpha", id, 1)] = body
	objects.objects[blobLogicalKey("alpha", hash)] = []byte("wxyz")
	handler := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 64, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+id+"/complete", strings.NewReader(`{}`)))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("corrupt final status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobUploadSessionKey("alpha", id)] == nil || objects.objects[blobUploadPartKey("alpha", id, 1)] == nil {
		t.Fatal("corrupt final check deleted the repair source")
	}
}

func TestBlobDirectCompleteFallsBackToExistingFinal(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("abcd")
	hash := blobTestHash(string(body))
	id := "0123456789abcdef0123456789abcdef"
	objects.objects[blobLogicalKey("alpha", hash)] = body
	session := blobUploadSession{Version: 1, Workspace: "alpha", SHA256: hash, Size: 4, PartSize: 4, Parts: 1, Direct: true, ProviderUploadID: "upload", StagingKey: blobUploadStagingKey("alpha", id), CreatedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour)}
	raw, _ := json.Marshal(session)
	objects.objects[blobUploadSessionKey("alpha", id)] = raw
	handler := &blobHTTPHandler{store: objects, transfer: objects, presign: failingBlobPresigner{}, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 64, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+id+"/complete", strings.NewReader(`{}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("direct fallback status=%d body=%s", w.Code, w.Body.String())
	}
	if objects.objects[blobUploadSessionKey("alpha", id)] != nil {
		t.Fatal("direct fallback left the session behind")
	}
}

func TestBlobLargeRangeStreamsWithoutVerifiedSpool(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("0123456789abcdef")
	hash := blobTestHash(string(body))
	objects.objects[blobLogicalKey("alpha", hash)] = body
	commit, _ := json.Marshal(blobCommit{Version: 1, SHA256: hash, Size: int64(len(body)), ObjectVersion: hash})
	objects.objects[blobCommitKey("alpha", hash)] = commit
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "64")
	h := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 8, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=4-9")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "456789" || w.Header().Get("Content-Range") != "bytes 4-9/16" {
		t.Fatalf("range status=%d body=%q header=%q", w.Code, w.Body.String(), w.Header().Get("Content-Range"))
	}
	w = httptest.NewRecorder()
	r = httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=-4")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "cdef" {
		t.Fatalf("suffix status=%d body=%q", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r = httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=99-100")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("unsatisfiable status=%d", w.Code)
	}
	w = httptest.NewRecorder()
	r = httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=wrong")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("malformed status=%d", w.Code)
	}
}

func TestBlobLargeRangeRepairsMissingCommitMetadata(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("0123456789abcdef")
	hash := blobTestHash(string(body))
	objects.objects[blobLogicalKey("alpha", hash)] = body
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "64")
	h := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 8, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=0-3")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "0123" {
		t.Fatalf("missing commit status=%d body=%q", w.Code, w.Body.String())
	}
	if objects.objects[blobCommitKey("alpha", hash)] == nil {
		t.Fatal("missing commit metadata was not repaired")
	}
}

func TestBlobLargeRangeRepairsStaleCommitVersion(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	body := []byte("0123456789abcdef")
	hash := blobTestHash(string(body))
	objects.objects[blobLogicalKey("alpha", hash)] = body
	commit, _ := json.Marshal(blobCommit{Version: 1, SHA256: hash, Size: int64(len(body)), ObjectVersion: "stale"})
	objects.objects[blobCommitKey("alpha", hash)] = commit
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "64")
	h := &blobHTTPHandler{store: objects, transfer: objects, transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute}, limit: 64, readLimit: 8, slots: make(chan struct{}, 1)}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=0-3")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || w.Body.String() != "0123" {
		t.Fatalf("stale version status=%d body=%q", w.Code, w.Body.String())
	}
	var repaired blobCommit
	if err := json.Unmarshal(objects.objects[blobCommitKey("alpha", hash)], &repaired); err != nil || repaired.ObjectVersion != hash {
		t.Fatalf("stale commit was not repaired: %+v err=%v", repaired, err)
	}
}

func TestBlobDownloadURLRequiresPresigner(t *testing.T) {
	h, _ := newBlobTestHandler(t, "64")
	body := []byte("content")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
	if w.Code != http.StatusCreated {
		t.Fatalf("upload status=%d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+blobTestHash(string(body))+"/download-url", nil))
	if w.Code != http.StatusNotImplemented {
		t.Fatalf("download-url status=%d", w.Code)
	}
}

func TestS3PresignedURLsUsePublicEndpoint(t *testing.T) {
	t.Setenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT", "https://s3.example.com")
	creds := credentials.NewStaticV4("key", "secret", "")
	client, err := minio.New("internal.example.com", &minio.Options{Creds: creds, Region: "us-east-1", Secure: false})
	if err != nil {
		t.Fatal(err)
	}
	base := &s3RevisionObjects{client: client, bucket: "bucket", prefix: "prefix", creds: creds, region: "us-east-1"}
	presigner, err := newS3BlobPresigner(s3BlobStore{base}, blobTransferConfig{})
	if err != nil {
		t.Fatal(err)
	}
	s3 := presigner.(*s3BlobPresigner)
	value, err := s3.presignPart(context.Background(), "prefix/blobs/workspaces/alpha/"+blobTestHash("content"), "upload-id", 3, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(value)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Host != "s3.example.com" || parsed.Query().Get("partNumber") != "3" || parsed.Query().Get("uploadId") != "upload-id" || parsed.Query().Get("X-Amz-Signature") == "" {
		t.Fatalf("unexpected presigned part URL: %s", value)
	}
	download, err := s3.downloadURL(context.Background(), "alpha", blobTestHash("content"), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err = url.Parse(download)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Host != "s3.example.com" || parsed.Query().Get("X-Amz-Signature") == "" {
		t.Fatalf("unexpected presigned download URL: %s", download)
	}
}

func TestBlobBodyLimitAllowsLargeObjectsButKeepsReadCeiling(t *testing.T) {
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "2147483648")
	if limit, err := artifactBlobBodyLimit(); err != nil || limit != 2<<30 {
		t.Fatalf("limit=%d err=%v", limit, err)
	}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "5497558138881")
	if _, err := artifactBlobBodyLimit(); err == nil {
		t.Fatal("expected limit above 5 TiB to fail")
	}
}

func TestAzureSASURLSignsBlobPath(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	cred, err := azblob.NewSharedKeyCredential("account", key)
	if err != nil {
		t.Fatal(err)
	}
	client, err := azblob.NewClientWithSharedKeyCredential("https://account.blob.core.windows.net/", cred, nil)
	if err != nil {
		t.Fatal(err)
	}
	presigner := &azureBlobPresigner{store: azureBlobStore{&azureRevisionObjects{client: client, bucket: "bucket", prefix: "prefix", sasCred: cred}}}
	value, err := presigner.sign("prefix/blobs/workspaces/alpha/"+blobTestHash("content"), "rw", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(value)
	if err != nil {
		t.Fatal(err)
	}
	if parsed.Host != "account.blob.core.windows.net" || parsed.Path != "/bucket/prefix/blobs/workspaces/alpha/"+blobTestHash("content") || parsed.Query().Get("sig") == "" || parsed.Query().Get("sp") != "rw" || parsed.Query().Get("sr") != "b" {
		t.Fatalf("unexpected SAS URL: %s", value)
	}
}

var _ io.ReadSeeker = (*blobPartSequenceReader)(nil)
