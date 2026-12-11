package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

type unavailableBlobReads struct{ blobStore }

func (unavailableBlobReads) open(context.Context, string, string) (io.ReadCloser, error) {
	return nil, fmt.Errorf("object-store read unavailable after cache fill")
}

// TestBlobHTTPCloudContract uses the isolated Floci provider endpoints through
// the production S3, GCS, and Azure adapters.
func TestBlobHTTPCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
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
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("artifact-blobs-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjects(ctx, cfg, "blob-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "8388608")
			t.Setenv("ARTIFACT_BLOB_PART_SIZE", "1048576")
			t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", "1048576")
			h, err := newBlobHTTPHandler(objects)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = h.Close() })
			body := bytes.Repeat([]byte("blob-contract-"), 4096)
			post := func() *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
				return w
			}
			if w := post(); w.Code != http.StatusCreated {
				t.Fatalf("create status=%d body=%s", w.Code, w.Body.String())
			}
			if w := post(); w.Code != http.StatusOK {
				t.Fatalf("dedupe status=%d body=%s", w.Code, w.Body.String())
			}
			sum := sha256.Sum256(body)
			hash := hex.EncodeToString(sum[:])
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
			r.Header.Set("Range", "bytes=7-19")
			h.ServeHTTP(w, r)
			if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[7:20]) {
				t.Fatalf("range status=%d body length=%d", w.Code, w.Body.Len())
			}
			// The first fetch used the real SDK. A repeat must use the verified
			// local file even when the remote read boundary becomes unavailable.
			cached := h.(*blobHTTPHandler)
			remote := cached.store
			cached.store = unavailableBlobReads{remote}
			w = httptest.NewRecorder()
			r = httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
			r.Header.Set("Range", "bytes=20-31")
			h.ServeHTTP(w, r)
			cached.store = remote
			if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[20:32]) {
				t.Fatalf("cached range status=%d bytes=%d", w.Code, w.Body.Len())
			}
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/beta/"+hash, nil))
			if w.Code != http.StatusNotFound {
				t.Fatalf("workspace isolation status=%d", w.Code)
			}
			chunked := bytes.Repeat([]byte("chunked-contract-"), (2*1024*1024)/16+1)
			chunkedSum := sha256.Sum256(chunked)
			chunkedSHA := hex.EncodeToString(chunkedSum[:])
			initBody, _ := json.Marshal(blobInitRequest{SHA256: chunkedSHA, Size: int64(len(chunked)), PartSize: 1 << 20, Mode: "proxy"})
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/init", bytes.NewReader(initBody)))
			if w.Code != http.StatusCreated {
				t.Fatalf("chunk init status=%d body=%s", w.Code, w.Body.String())
			}
			var upload blobInitResponse
			if err := json.Unmarshal(w.Body.Bytes(), &upload); err != nil {
				t.Fatal(err)
			}
			for i, part := range upload.Parts {
				start, end := i*(1<<20), (i+1)*(1<<20)
				if end > len(chunked) {
					end = len(chunked)
				}
				w = httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPut, part.URL, bytes.NewReader(chunked[start:end])))
				if w.Code != http.StatusNoContent {
					t.Fatalf("chunk part %d status=%d body=%s", part.Number, w.Code, w.Body.String())
				}
			}
			w = httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha/uploads/"+upload.UploadID+"/complete", bytes.NewReader([]byte(`{}`))))
			if w.Code != http.StatusCreated {
				t.Fatalf("chunk complete status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}

const blobCloudExactLimit int64 = 256 << 20

type blobPatternReader struct {
	remaining int64
	offset    int64
}

func (r *blobPatternReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	for i := range p {
		p[i] = byte((r.offset + int64(i)) % 251)
	}
	r.offset += int64(len(p))
	r.remaining -= int64(len(p))
	return len(p), nil
}

func blobPatternHash(size int64) string {
	h := sha256.New()
	_, _ = io.Copy(h, &blobPatternReader{remaining: size})
	return hex.EncodeToString(h.Sum(nil))
}

type blobHashResponseWriter struct {
	header http.Header
	code   int
	hash   hash.Hash
}

func (w *blobHashResponseWriter) Header() http.Header  { return w.header }
func (w *blobHashResponseWriter) WriteHeader(code int) { w.code = code }
func (w *blobHashResponseWriter) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.hash.Write(p)
}

// TestBlobHTTPLargeCloudContract proves the configured 256 MiB boundary using
// streamed data and hash-only output. It does not allocate a 256 MiB Go slice.
func TestBlobHTTPLargeCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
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
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			bucket := fmt.Sprintf("artifact-blobs-large-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjects(ctx, cfg, "blob-large-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			t.Setenv("ARTIFACT_BLOB_MAX_BYTES", fmt.Sprint(blobCloudExactLimit))
			h, err := newBlobHTTPHandler(objects)
			if err != nil {
				t.Fatal(err)
			}
			post := func(size int64) *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", &blobPatternReader{remaining: size}))
				return w
			}
			if w := post(blobCloudExactLimit); w.Code != http.StatusCreated {
				t.Fatalf("exact-limit create status=%d body=%s", w.Code, w.Body.String())
			}
			if w := post(blobCloudExactLimit); w.Code != http.StatusOK {
				t.Fatalf("exact-limit dedupe status=%d body=%s", w.Code, w.Body.String())
			}
			hash := blobPatternHash(blobCloudExactLimit)
			w := &blobHashResponseWriter{header: make(http.Header), hash: sha256.New()}
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil))
			if w.code != http.StatusOK || hex.EncodeToString(w.hash.Sum(nil)) != hash {
				t.Fatalf("full read status=%d hash=%s", w.code, hex.EncodeToString(w.hash.Sum(nil)))
			}
			if w := post(blobCloudExactLimit + 1); w.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("over-limit status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}
