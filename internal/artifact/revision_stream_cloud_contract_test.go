package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

// The pipe and generated source keep the test client bounded too.
func streamedRevisionRequest(t *testing.T, ctx context.Context, target string, metadata ArtifactWrite, size, offset int64) (*http.Request, func()) {
	t.Helper()
	reader, writer := io.Pipe()
	multipartWriter := multipart.NewWriter(writer)
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, target, reader)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	done := make(chan error, 1)
	go func() {
		var result error
		defer func() { _ = writer.CloseWithError(result); done <- result }()
		part, err := multipartWriter.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="metadata"`}, "Content-Type": {"application/json"}})
		if err != nil {
			result = err
			return
		}
		if err = json.NewEncoder(part).Encode(metadata); err != nil {
			result = err
			return
		}
		part, err = multipartWriter.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="body"`}, "Content-Type": {"application/octet-stream"}})
		if err != nil {
			result = err
			return
		}
		if _, err = io.Copy(part, &blobPatternReader{remaining: size, offset: offset}); err != nil {
			result = err
			return
		}
		result = multipartWriter.Close()
	}()
	return request, func() { _ = reader.Close(); _ = writer.Close(); <-done }
}

func revisionResponseHash(t *testing.T, response *http.Response) (revisionWireResponse, string) {
	t.Helper()
	media, params, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || media != "multipart/mixed" {
		t.Fatalf("response type=%s err=%v", media, err)
	}
	reader := multipart.NewReader(response.Body, params["boundary"])
	metadata, err := reader.NextRawPart()
	if err != nil {
		t.Fatal(err)
	}
	var result revisionWireResponse
	if err := json.NewDecoder(metadata).Decode(&result); err != nil {
		t.Fatal(err)
	}
	body, err := reader.NextRawPart()
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.New()
	size, err := io.Copy(digest, body)
	if err != nil || size != result.Size {
		t.Fatalf("body size=%d want=%d err=%v", size, result.Size, err)
	}
	if _, err := reader.NextRawPart(); err != io.EOF {
		t.Fatalf("unexpected response part: %v", err)
	}
	return result, hex.EncodeToString(digest.Sum(nil))
}

func TestRevisionStreamingCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires isolated Floci S3, GCS and Azure endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
			if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
				t.Fatal("explicit loopback endpoint required")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, fmt.Sprintf("galpi-revision-stream-%d", time.Now().UnixNano()))
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			cfg.Local = true
			cfg.ClusterID = "revision-stream-contract"
			cfg.NodeID = rhizaNodeID
			cfg.DataDir = filepath.Join(t.TempDir(), "rhiza")
			cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
			t.Setenv("ARTIFACT_REVISION_MAX_BYTES", "8388608")
			index, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
			var server *httptest.Server
			t.Cleanup(func() {
				if server != nil {
					server.Close()
				}
				closeRuntime()
			})
			start := func(limit int64) {
				index.bodyLimit = limit
				handler, _, err := artifactServiceHandler(ctx, index, index.index)
				if err != nil {
					t.Fatal(err)
				}
				server = httptest.NewServer(handler)
			}
			start(8 << 20)
			base := "/api/v1/artifact/workspaces/w/collections/c/artifacts/"
			put := func(name string, metadata ArtifactWrite, size, offset int64, want int) string {
				t.Helper()
				request, cleanup := streamedRevisionRequest(t, ctx, server.URL+base+name, metadata, size, offset)
				response, err := server.Client().Do(request)
				cleanup()
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != want {
					message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
					t.Fatalf("PUT %s status=%d want=%d: %s", name, response.StatusCode, want, message)
				}
				if want != http.StatusOK {
					return ""
				}
				var result struct {
					Revision string `json:"revision"`
				}
				if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
					t.Fatal(err)
				}
				return result.Revision
			}
			metadata := ArtifactWrite{Operation: "large:write", Actor: "writer", Action: "knowledge.write"}
			id := put("large", metadata, 8<<20, 0, http.StatusOK)
			if retry := put("large", metadata, 8<<20, 0, http.StatusOK); retry != id {
				t.Fatalf("retry=%s want=%s", retry, id)
			}
			put("large", metadata, 8<<20, 1, http.StatusConflict)
			server.Close()
			start(3 << 20)
			put("limit", ArtifactWrite{Operation: "exact-limit"}, 3<<20, 0, http.StatusOK)
			put("over", ArtifactWrite{Operation: "over-limit"}, 3<<20+1, 0, http.StatusRequestEntityTooLarge)
			put("empty", ArtifactWrite{Operation: "empty"}, 0, 0, http.StatusOK)
			read := func(path string) {
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+base+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				response, err := server.Client().Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusOK {
					t.Fatalf("read status=%d", response.StatusCode)
				}
				result, digest := revisionResponseHash(t, response)
				if result.Revision != id || result.Size != 8<<20 || digest != blobPatternHash(8<<20) || result.Record.Actor != "writer" || result.Record.Operation != metadata.Operation {
					t.Fatalf("read metadata=%+v digest=%s", result, digest)
				}
			}
			read("large/revisions/" + id)
			read("large?operation=large%3Awrite")
			server.Close()
			closeRuntime()
			if err := os.RemoveAll(cfg.DataDir); err != nil {
				t.Fatal(err)
			}
			index, _, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
			start(8 << 20)
			if retry := put("large", metadata, 8<<20, 0, http.StatusOK); retry != id {
				t.Fatalf("retry after archive restore=%s want=%s", retry, id)
			}
			read("large/revisions/" + id)
		})
	}
}
