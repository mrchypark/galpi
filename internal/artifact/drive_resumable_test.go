package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDriveBodyRangeUsesProviderRange(t *testing.T) {
	objects, _, _ := newDriveTestObjects(t)
	body := []byte("0123456789abcdef")
	key := blobLogicalKey("alpha", blobTestHash(string(body)))
	if _, err := objects.putBody(context.Background(), key, true, bytes.NewReader(body), int64(len(body))); err != nil {
		t.Fatal(err)
	}
	r, err := objects.openBodyRange(context.Background(), key, true, 4, 5)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil || string(got) != string(body[4:9]) {
		t.Fatalf("range=%q err=%v", got, err)
	}
}

func TestDriveSingleCapabilityUpload(t *testing.T) {
	objects, server, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "67108864")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	body := bytes.Repeat([]byte("single-capability-"), (2*1024*1024)/18+1)
	body = body[:2*1024*1024]
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	raw, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: int64(len(body)), Mode: "single"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if !upload.Single || upload.SingleURL == "" || len(upload.Parts) != 0 {
		t.Fatalf("unexpected init: %+v", upload)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, upload.SingleURL, bytes.NewReader(body)))
	if w.Code != http.StatusCreated {
		t.Fatalf("single upload status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, upload.SingleURL, bytes.NewReader(body)))
	if w.Code != http.StatusNotFound {
		t.Fatalf("reused capability status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=5-14")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[5:15]) {
		t.Fatalf("range status=%d body=%q", w.Code, w.Body.String())
	}
	if len(server.files) != 1 {
		t.Fatalf("Drive files=%d", len(server.files))
	}
}

func TestDriveSingleCapabilityRejectsWrongHash(t *testing.T) {
	objects, server, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "67108864")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	body := bytes.Repeat([]byte("wrong-capability-"), (2*1024*1024)/17+1)
	body = body[:2*1024*1024]
	raw, _ := json.Marshal(blobInitRequest{SHA256: blobTestHash("other"), Size: int64(len(body)), Mode: "single"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, upload.SingleURL, bytes.NewReader(body)))
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("wrong hash status=%d body=%s", w.Code, w.Body.String())
	}
	if len(server.files) != 0 {
		t.Fatalf("wrong hash left Drive files=%d", len(server.files))
	}
}

func TestDriveResumableBlobUpload(t *testing.T) {
	objects, server, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "67108864")
	t.Setenv("ARTIFACT_BLOB_PART_SIZE", "1048576")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	body := bytes.Repeat([]byte("drive-resumable-"), (2*1024*1024)/16+1)
	body = body[:2*1024*1024]
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	raw, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: int64(len(body)), PartSize: 1 << 20, Mode: "auto"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if upload.Direct || len(upload.Parts) != 2 || upload.PartSize != 1<<20 {
		t.Fatalf("unexpected upload: %+v", upload)
	}
	for i, part := range upload.Parts {
		start, end := i*(1<<20), (i+1)*(1<<20)
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, part.URL, bytes.NewReader(body[start:end])))
		if w.Code != http.StatusNoContent {
			t.Fatalf("part %d status=%d body=%s", part.Number, w.Code, w.Body.String())
		}
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader([]byte(`{}`))))
	if w.Code != http.StatusCreated || !bytes.Contains(w.Body.Bytes(), []byte(`"size":2097152`)) {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=5-14")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[5:15]) {
		t.Fatalf("range status=%d body=%q", w.Code, w.Body.String())
	}
	if len(server.files) != 1 {
		t.Fatalf("Drive files=%d", len(server.files))
	}
}

func TestDriveBlobInitAllowsOverOneGiB(t *testing.T) {
	objects, _, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "5497558138880")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	raw, _ := json.Marshal(blobInitRequest{SHA256: blobTestHash("large-drive"), Size: 2 << 30, Mode: "auto"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if upload.Direct || upload.Parts == nil {
		t.Fatalf("unexpected upload: %+v", upload)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID, nil))
	if w.Code != http.StatusNoContent {
		t.Fatalf("abort status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestDriveSingleCapabilityInitFiveGiB(t *testing.T) {
	objects, server, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "5497558138880")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	raw, _ := json.Marshal(blobInitRequest{SHA256: blobTestHash("five-gib-single"), Size: 5 << 30, Mode: "single"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if !upload.Single || upload.SingleURL == "" || len(upload.Parts) != 0 {
		t.Fatalf("unexpected upload: %+v", upload)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID, nil))
	if w.Code != http.StatusNoContent {
		t.Fatalf("abort status=%d body=%s", w.Code, w.Body.String())
	}
	if len(server.files) != 0 {
		t.Fatalf("init left Drive files=%d", len(server.files))
	}
}
