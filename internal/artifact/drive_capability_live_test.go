package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// TestDriveCapabilityLive5GB runs against a deployed Galpi capability ingress.
// It uploads 5 GiB and leaves the Drive object for the operator to remove.
func TestDriveCapabilityLive5GB(t *testing.T) {
	if os.Getenv("GALPI_TEST_DRIVE_CAPABILITY_5GB") != "1" {
		t.Skip("requires a deployed Drive capability ingress")
	}
	base := os.Getenv("GALPI_TEST_DRIVE_CAPABILITY_URL")
	if base == "" {
		t.Fatal("GALPI_TEST_DRIVE_CAPABILITY_URL is required")
	}
	base = strings.TrimRight(base, "/")
	const size = int64(5) << 30
	hash := blobPatternHash(size)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	initBody, _ := json.Marshal(blobInitRequest{SHA256: hash, Size: size, Mode: "single"})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v1/blobs/workspaces/test/uploads/init", bytes.NewReader(initBody))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("init status=%d body=%s", response.StatusCode, raw)
	}
	var upload blobInitResponse
	if err := json.Unmarshal(raw, &upload); err != nil {
		t.Fatal(err)
	}
	if !upload.Single || upload.SingleURL == "" {
		t.Fatalf("unexpected init response: %+v", upload)
	}
	t.Logf("upload_id=%s hash=%s size=%d", upload.UploadID, hash, size)
	client := &http.Client{Timeout: 30 * time.Minute}
	request, err = http.NewRequestWithContext(ctx, http.MethodPut, base+upload.SingleURL, &blobPatternReader{remaining: size})
	if err != nil {
		t.Fatal(err)
	}
	request.ContentLength = size
	request.Header.Set("Content-Type", "application/octet-stream")
	response, err = client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("single upload status=%d body=%s", response.StatusCode, raw)
	}
	var receipt blobReceipt
	if err := json.Unmarshal(raw, &receipt); err != nil || receipt.SHA256 != hash || receipt.Size != size {
		t.Fatalf("unexpected receipt: %+v err=%v", receipt, err)
	}
	request, err = http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/blobs/workspaces/test/"+hash, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Range", "bytes=0-15")
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(response.Body)
	_ = response.Body.Close()
	want := make([]byte, 16)
	_, _ = (&blobPatternReader{remaining: 16}).Read(want)
	if response.StatusCode != http.StatusPartialContent || !bytes.Equal(raw, want) {
		t.Fatalf("range status=%d body=%x", response.StatusCode, raw)
	}
	t.Logf("5 GiB capability upload verified: %s", fmt.Sprintf("%d", receipt.Size))
}
