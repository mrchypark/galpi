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
	"time"
)

func TestBlobDirectS3Contract(t *testing.T) {
	endpoint, accessKey, secretKey, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, accessKey, secretKey)
	cfg := realS3RecoveryConfig(t, t.TempDir(), bucket, "blob-direct", endpoint, accessKey, secretKey)
	objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, "blob-direct", maxConfiguredBlobBytes)
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "67108864")
	t.Setenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT", endpoint.String())
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	body := bytes.Repeat([]byte("direct-s3-"), (6*1024*1024)/10+1)
	body = body[:6*1024*1024]
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	raw, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: int64(len(body)), PartSize: 5 << 20, Mode: "direct"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("direct init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if !upload.Direct || len(upload.Parts) != 2 {
		t.Fatalf("unexpected direct upload: %+v", upload)
	}
	completed := make([]blobCompletedPart, 0, len(upload.Parts))
	for _, part := range upload.Parts {
		start := (part.Number - 1) * int(upload.PartSize)
		end := start + int(upload.PartSize)
		if end > len(body) {
			end = len(body)
		}
		assertBlobSignaturePolicy(t, "S3", ctx, part, body[start:end])
		request, err := http.NewRequestWithContext(ctx, http.MethodPut, part.URL, bytes.NewReader(body[start:end]))
		if err != nil {
			t.Fatal(err)
		}
		for name, value := range part.Headers {
			request.Header.Set(name, value)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("direct part %d status=%d", part.Number, response.StatusCode)
		}
		completed = append(completed, blobCompletedPart{Number: part.Number, ETag: response.Header.Get("ETag")})
	}
	completeRaw, _ := json.Marshal(blobCompleteRequest{Parts: completed})
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader(completeRaw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("direct complete status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=5-14")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[5:15]) {
		t.Fatalf("direct range status=%d body=%q", w.Code, w.Body.String())
	}
}
