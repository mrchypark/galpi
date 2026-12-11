package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
)

func TestBlobDirectAWS3Contract(t *testing.T) {
	if os.Getenv("GALPI_TEST_AWS_S3") != "1" {
		t.Skip("requires GALPI_TEST_AWS_S3=1 and AWS credentials")
	}
	endpoint, region, bucket := os.Getenv("GALPI_TEST_AWS_S3_ENDPOINT"), os.Getenv("GALPI_TEST_AWS_S3_REGION"), os.Getenv("GALPI_TEST_AWS_S3_BUCKET")
	if endpoint == "" || region == "" || bucket == "" || os.Getenv("AWS_ACCESS_KEY_ID") == "" || os.Getenv("AWS_SECRET_ACCESS_KEY") == "" {
		t.Fatal("AWS S3 endpoint, region, bucket, and credentials are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	client, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")), Secure: true, Region: region})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: region}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cleanupCancel()
		core := minio.Core{Client: client}
		keyMarker, uploadIDMarker := "", ""
		for {
			result, err := core.ListMultipartUploads(cleanupCtx, bucket, "", keyMarker, uploadIDMarker, "", 1000)
			if err != nil {
				t.Errorf("list multipart uploads: %v", err)
				break
			}
			for _, upload := range result.Uploads {
				_ = core.AbortMultipartUpload(cleanupCtx, bucket, upload.Key, upload.UploadID)
			}
			if !result.IsTruncated {
				break
			}
			keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
		}
		for obj := range client.ListObjects(cleanupCtx, bucket, minio.ListObjectsOptions{Recursive: true}) {
			if obj.Err != nil {
				t.Errorf("list objects: %v", obj.Err)
				break
			}
			if err := client.RemoveObject(cleanupCtx, bucket, obj.Key, minio.RemoveObjectOptions{}); err != nil {
				t.Errorf("remove %s: %v", obj.Key, err)
			}
		}
		if err := client.RemoveBucket(cleanupCtx, bucket); err != nil {
			t.Errorf("remove bucket %s: %v", bucket, err)
		} else {
			t.Logf("removed bucket %s", bucket)
		}
	})

	prefix := fmt.Sprintf("galpi-aws-test-%d", time.Now().UnixNano())
	cfg := rhiza.Config{ObjStoreProvider: "s3", ObjStoreEndpoint: endpoint, ObjStoreBucket: bucket, ObjStorePrefix: prefix, ObjStoreRegion: region, ObjStoreAccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), ObjStoreSecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), ObjStoreSessionToken: os.Getenv("AWS_SESSION_TOKEN")}
	objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, prefix, maxConfiguredBlobBytes)
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "67108864")
	t.Setenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT", "https://"+endpoint)
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })

	body := bytes.Repeat([]byte("aws-s3-direct-"), (6*1024*1024)/14+1)
	body = body[:6*1024*1024]
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	raw, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: int64(len(body)), PartSize: 5 << 20, Mode: "direct"})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(raw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if !upload.Direct || len(upload.Parts) != 2 {
		t.Fatalf("unexpected upload: %+v", upload)
	}
	completed := make([]blobCompletedPart, 0, len(upload.Parts))
	for _, part := range upload.Parts {
		start := (part.Number - 1) * int(upload.PartSize)
		end := start + int(upload.PartSize)
		if end > len(body) {
			end = len(body)
		}
		partBody := body[start:end]
		parsed, err := url.Parse(part.URL)
		if err != nil {
			t.Fatal(err)
		}
		parseQuery := parsed.Query()
		parseQuery.Set("X-Amz-Signature", strings.Repeat("0", 64))
		parsed.RawQuery = parseQuery.Encode()
		tampered, err := http.NewRequestWithContext(ctx, http.MethodPut, parsed.String(), bytes.NewReader(partBody))
		if err != nil {
			t.Fatal(err)
		}
		response, err := http.DefaultClient.Do(tampered)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode < 400 {
			t.Fatalf("AWS accepted tampered signature with status %d", response.StatusCode)
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPut, part.URL, bytes.NewReader(partBody))
		if err != nil {
			t.Fatal(err)
		}
		response, err = http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("part %d status=%d", part.Number, response.StatusCode)
		}
		completed = append(completed, blobCompletedPart{Number: part.Number, ETag: response.Header.Get("ETag")})
	}
	completeRaw, _ := json.Marshal(blobCompleteRequest{Parts: completed})
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader(completeRaw)))
	if w.Code != http.StatusCreated {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=5-14")
	h.ServeHTTP(w, r)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[5:15]) {
		t.Fatalf("range status=%d body=%q", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash+"/download-url", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("download-url status=%d body=%s", w.Code, w.Body.String())
	}
	var download struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &download); err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, download.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	downloaded, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK || !bytes.Equal(downloaded, body) {
		t.Fatalf("download status=%d error=%v bytes=%d", response.StatusCode, err, len(downloaded))
	}
}
