package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestBlobDirectSignedCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires the isolated Floci endpoints")
	}
	endpoints := map[string]*url.URL{}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
		if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
			t.Fatalf("%s endpoint must be loopback HTTP with port", provider)
		}
		endpoints[provider] = endpoint
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			bucket := fmt.Sprintf("artifact-direct-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, "blob-direct", maxConfiguredBlobBytes)
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "8388608")
			t.Setenv("ARTIFACT_BLOB_PART_SIZE", "1048576")
			if provider == "S3" {
				t.Setenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT", endpoints[provider].String())
			}
			h, err := newBlobHTTPHandler(objects)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()

			body := bytes.Repeat([]byte("signed-direct-"), (2*1024*1024)/14+1)
			sum := sha256.Sum256(body)
			hash := hex.EncodeToString(sum[:])
			initBody, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: int64(len(body)), PartSize: 1 << 20, Mode: "direct"})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(initBody)))
			if w.Code != http.StatusCreated {
				t.Fatalf("direct init status=%d body=%s", w.Code, w.Body.String())
			}
			var upload blobInitResponse
			if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
				t.Fatal(err)
			}
			if !upload.Direct {
				t.Fatalf("expected direct upload: %+v", upload)
			}
			completed := make([]blobCompletedPart, 0, len(upload.Parts))
			for _, part := range upload.Parts {
				parsed, err := url.Parse(part.URL)
				if err != nil {
					t.Fatal(err)
				}
				if net.ParseIP(parsed.Hostname()) == nil || !net.ParseIP(parsed.Hostname()).IsLoopback() {
					t.Fatalf("%s signed URL host is not loopback: %s", provider, parsed.Host)
				}
				assertSignedURLShape(t, provider, parsed, part.Headers)
				start := (part.Number - 1) * int(upload.PartSize)
				end := start + int(upload.PartSize)
				if end > len(body) {
					end = len(body)
				}
				assertBlobSignaturePolicy(t, provider, ctx, part, body[start:end])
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
				if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusCreated {
					t.Fatalf("direct part %d status=%d", part.Number, response.StatusCode)
				}
				completed = append(completed, blobCompletedPart{Number: part.Number, ETag: response.Header.Get("ETag")})
			}
			completeBody, _ := json.Marshal(blobCompleteRequest{Parts: completed})
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader(completeBody)))
			if w.Code != http.StatusCreated {
				t.Fatalf("direct complete status=%d body=%s", w.Code, w.Body.String())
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
				t.Fatalf("direct download status=%d error=%v bytes=%d", response.StatusCode, err, len(downloaded))
			}
			w = httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
			r.Header.Set("Range", "bytes=5-14")
			h.ServeHTTP(w, r)
			if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[5:15]) {
				t.Fatalf("direct range status=%d body=%q", w.Code, w.Body.String())
			}
		})
	}
}

func assertBlobSignaturePolicy(t *testing.T, provider string, ctx context.Context, part blobUploadPart, body []byte) {
	t.Helper()
	parsed, err := url.Parse(part.URL)
	if err != nil {
		t.Fatal(err)
	}
	query := parsed.Query()
	changed := false
	for _, name := range []string{"X-Amz-Signature", "X-Goog-Signature", "sig"} {
		if query.Has(name) {
			query.Set(name, "0000000000000000")
			changed = true
			break
		}
	}
	if !changed {
		t.Fatalf("signed URL has no recognizable signature parameter: %s", parsed.Redacted())
	}
	if provider != "AZURE" && os.Getenv("GALPI_TEST_STRICT_SIGNATURES") != "1" {
		// Floci accepts arbitrary S3 SigV4 and GCS V4 signatures for presigned
		// PUTs. The URL flow still runs here; signature rejection needs a real
		// provider or an emulator that verifies signatures. Set
		// GALPI_TEST_STRICT_SIGNATURES=1 to require rejection.
		return
	}
	parsed.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, parsed.String(), bytes.NewReader(body))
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
	if response.StatusCode < 400 {
		t.Fatalf("emulator accepted a tampered signature with status %d", response.StatusCode)
	}
}

func assertSignedURLShape(t *testing.T, provider string, parsed *url.URL, headers map[string]string) {
	t.Helper()
	query := parsed.Query()
	switch provider {
	case "S3":
		multipart := query.Get("partNumber") != "" && query.Get("uploadId") != ""
		singlePut := headers["x-amz-checksum-sha256"] != "" && strings.Contains(query.Get("X-Amz-SignedHeaders"), "x-amz-checksum-sha256")
		if query.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" || len(query.Get("X-Amz-Signature")) != 64 || (!multipart && !singlePut) {
			t.Fatalf("invalid S3 presigned URL: %s headers=%v", parsed.Redacted(), headers)
		}
	case "GCS":
		if query.Get("X-Goog-Algorithm") != "GOOG4-RSA-SHA256" || query.Get("X-Goog-Signature") == "" || query.Get("ifGenerationMatch") != "0" || headers["Content-Type"] != "application/octet-stream" {
			t.Fatalf("invalid GCS signed URL: %s", parsed.Redacted())
		}
	case "AZURE":
		if query.Get("sig") == "" || query.Get("sv") == "" || headers["x-ms-blob-type"] != "BlockBlob" {
			t.Fatalf("invalid Azure SAS URL: %s", parsed.Redacted())
		}
	}
}
