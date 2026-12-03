package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestArtifactRuntimeRealS3StartupShutdownAndRecovery(t *testing.T) {
	endpoint, accessKey, secretKey, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, accessKey, secretKey)
	root := t.TempDir()
	dataDir := filepath.Join(root, "rhiza")
	archivePrefix := "runtime-real-s3-archive-" + realS3Suffix(t)
	contentPrefix := "runtime-real-s3-content-" + realS3Suffix(t)
	cfg := realS3RecoveryConfig(t, dataDir, bucket, archivePrefix, endpoint, accessKey, secretKey)
	t.Setenv("ARTIFACT_GC_INTERVAL", "")

	first := startRealS3Runtime(t, cfg, contentPrefix)
	first.awaitReady(t)
	var written struct {
		Revision string `json:"revision"`
	}
	first.request(t, http.MethodPut, "/api/v1/artifact/workspaces/runtime/collections/docs/artifacts/home", revisionTestUpload{Metadata: ArtifactWrite{Operation: "runtime-write"}, Body: []byte("stored through the real S3 runtime")}, http.StatusOK, &written)
	if len(written.Revision) != 64 {
		t.Fatalf("written revision = %q", written.Revision)
	}
	var initial revisionWireResponse
	first.request(t, http.MethodGet, "/api/v1/artifact/workspaces/runtime/collections/docs/artifacts/home/revisions/"+written.Revision, nil, http.StatusOK, &initial)
	if initial.Revision != written.Revision || string(initial.Body) != "stored through the real S3 runtime" {
		t.Fatalf("initial body = %+v", initial)
	}
	first.stop(t)

	if err := os.RemoveAll(dataDir); err != nil {
		t.Fatalf("remove only test Rhiza data: %v", err)
	}
	second := startRealS3Runtime(t, cfg, contentPrefix)
	second.awaitReady(t)
	var recovered revisionWireResponse
	second.request(t, http.MethodGet, "/api/v1/artifact/workspaces/runtime/collections/docs/artifacts/home/revisions/"+written.Revision, nil, http.StatusOK, &recovered)
	if recovered.Revision != written.Revision || string(recovered.Body) != "stored through the real S3 runtime" {
		t.Fatalf("recovered body = %+v", recovered)
	}
	second.stop(t)
}

type realS3Runtime struct {
	baseURL string
	client  *http.Client
	cancel  context.CancelFunc
	done    <-chan error
	stopped bool
}

func startRealS3Runtime(t *testing.T, cfg rhiza.Config, contentPrefix string) *realS3Runtime {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback listener: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release loopback listener: %v", err)
	}
	t.Setenv("ARTIFACT_LISTEN", address)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- RunWithConfig(ctx, cfg, contentPrefix)
	}()
	runtime := &realS3Runtime{
		baseURL: "http://" + address,
		client:  &http.Client{Timeout: 2 * time.Second},
		cancel:  cancel,
		done:    done,
	}
	t.Cleanup(func() { runtime.stop(t) })
	return runtime
}

func (runtime *realS3Runtime) awaitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		request, err := http.NewRequest(http.MethodGet, runtime.baseURL+"/readyz", nil)
		if err != nil {
			t.Fatalf("create readiness request: %v", err)
		}
		response, err := runtime.client.Do(request)
		if err == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
		}
		select {
		case runErr := <-runtime.done:
			runtime.stopped = true
			t.Fatalf("runtime exited before readiness: %v", runErr)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime did not become ready before deadline: %v", err)
		}
		timer := time.NewTimer(25 * time.Millisecond)
		select {
		case <-runtime.done:
			runtime.stopped = true
			timer.Stop()
			t.Fatalf("runtime exited before readiness")
		case <-timer.C:
		}
	}
}

func (runtime *realS3Runtime) request(t *testing.T, method, path string, input any, status int, output any) {
	t.Helper()
	if upload, ok := input.(revisionTestUpload); ok {
		request := newSmallRevisionRequest(t, method, runtime.baseURL+path, upload.Metadata, upload.Body)
		response, err := runtime.client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != status {
			t.Fatalf("write status=%d", response.StatusCode)
		}
		if output != nil && json.NewDecoder(response.Body).Decode(output) != nil {
			t.Fatal("invalid revision write result")
		}
		return
	}
	var body io.Reader
	if input != nil {
		raw, err := json.Marshal(input)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		body = bytes.NewReader(raw)
	}
	request, err := http.NewRequest(method, runtime.baseURL+path, body)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := runtime.client.Do(request)
	if err != nil {
		t.Fatalf("request %s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	if streamed, ok := output.(*revisionWireResponse); ok && response.StatusCode == status {
		*streamed = readRevisionMultipart(t, response.Header.Get("Content-Type"), response.Body)
		return
	}
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if response.StatusCode != status {
		t.Fatalf("%s %s status=%d body=%s, want %d", method, path, response.StatusCode, raw, status)
	}
	if output != nil {
		if err := json.Unmarshal(raw, output); err != nil {
			t.Fatalf("decode response: %v", err)
		}
	}
}

func (runtime *realS3Runtime) stop(t *testing.T) {
	t.Helper()
	if runtime.stopped {
		return
	}
	runtime.cancel()
	select {
	case err := <-runtime.done:
		runtime.stopped = true
		if err != nil {
			t.Fatalf("graceful runtime shutdown: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("runtime did not stop before deadline")
	}
}
