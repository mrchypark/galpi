package artifact

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
)

// TestBlobDirectAWS3FiveGiB uploads 5 GiB and downloads it once for verification.
// Run it only against a disposable bucket with GALPI_TEST_AWS_S3_5GB=1.
func TestBlobDirectAWS3FiveGiB(t *testing.T) {
	if os.Getenv("GALPI_TEST_AWS_S3_5GB") != "1" {
		t.Skip("requires GALPI_TEST_AWS_S3_5GB=1 and AWS credentials")
	}
	endpoint, region, bucket := os.Getenv("GALPI_TEST_AWS_S3_ENDPOINT"), os.Getenv("GALPI_TEST_AWS_S3_REGION"), os.Getenv("GALPI_TEST_AWS_S3_BUCKET")
	if endpoint == "" || region == "" || bucket == "" {
		t.Fatal("AWS S3 configuration is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Minute)
	defer cancel()
	client, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN")), Secure: true, Region: region})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: region}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Minute)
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

	const size = int64(5) << 30
	const partSize = int64(256) << 20
	prefix := fmt.Sprintf("galpi-aws-5gb-%d", time.Now().UnixNano())
	cfg := rhiza.Config{ObjStoreProvider: "s3", ObjStoreEndpoint: endpoint, ObjStoreBucket: bucket, ObjStorePrefix: prefix, ObjStoreRegion: region, ObjStoreAccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), ObjStoreSecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), ObjStoreSessionToken: os.Getenv("AWS_SESSION_TOKEN")}
	objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, prefix, maxConfiguredBlobBytes)
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", strconv.FormatInt(6<<30, 10))
	t.Setenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT", "https://"+endpoint)
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })

	mode := os.Getenv("GALPI_TEST_AWS_S3_5GB_MODE")
	if mode == "" {
		mode = "direct"
	}
	if mode != "direct" && mode != "proxy" {
		t.Fatalf("unsupported mode %q", mode)
	}
	hash := blobPatternHash(size)
	initBody, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: size, PartSize: partSize, Mode: mode})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(initBody)))
	if w.Code != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
	}
	var upload blobInitResponse
	if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
		t.Fatal(err)
	}
	if upload.Direct != (mode == "direct") || upload.PartSize != partSize || len(upload.Parts) != 20 {
		t.Fatalf("unexpected upload: direct=%v partSize=%d parts=%d", upload.Direct, upload.PartSize, len(upload.Parts))
	}
	httpClient := &http.Client{Timeout: 30 * time.Minute}
	completed := make([]blobCompletedPart, 0, len(upload.Parts))
	for _, part := range upload.Parts {
		start := int64(part.Number-1) * upload.PartSize
		remaining := upload.PartSize
		if start+remaining > size {
			remaining = size - start
		}
		reader := &blobPatternReader{remaining: remaining, offset: start}
		if mode == "proxy" {
			w = httptest.NewRecorder()
			partRequest := httptest.NewRequest(http.MethodPut, part.URL, reader)
			partRequest.ContentLength = remaining
			h.ServeHTTP(w, partRequest)
			if w.Code != http.StatusNoContent {
				t.Fatalf("part %d status=%d body=%s", part.Number, w.Code, w.Body.String())
			}
		} else {
			request, err := http.NewRequestWithContext(ctx, http.MethodPut, part.URL, reader)
			if err != nil {
				t.Fatal(err)
			}
			request.ContentLength = remaining
			for name, value := range part.Headers {
				request.Header.Set(name, value)
			}
			response, err := httpClient.Do(request)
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
		t.Logf("uploaded part %d/%d", part.Number, len(upload.Parts))
	}
	completeRequest := blobCompleteRequest{}
	if mode == "direct" {
		completeRequest.Parts = completed
	}
	completeBody, _ := json.Marshal(completeRequest)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader(completeBody)))
	if w.Code != http.StatusCreated {
		t.Fatalf("complete status=%d body=%s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header.Set("Range", "bytes=0-15")
	h.ServeHTTP(w, r)
	want := make([]byte, 16)
	_, _ = (&blobPatternReader{remaining: 16}).Read(want)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), want) {
		t.Fatalf("range status=%d body=%s", w.Code, hex.EncodeToString(w.Body.Bytes()))
	}
	info, err := client.StatObject(ctx, bucket, prefix+"/blobs/workspaces/alpha/"+hash, minio.StatObjectOptions{})
	if err != nil || info.Size != size {
		t.Fatalf("final size err=%v size=%d", err, info.Size)
	}
}
