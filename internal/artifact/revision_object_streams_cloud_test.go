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
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestRevisionObjectStreamsCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
			if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
				t.Fatal("explicit loopback endpoint required")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, fmt.Sprintf("galpi-stream-objects-%d", time.Now().UnixNano()))
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, "stream-objects", 8<<20)
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				defer closer.Close()
			}
			const size = int64(1<<20) + 77
			body, err := stageRevisionBody(ctx, &blobPatternReader{remaining: size}, size)
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			key := body.hash
			for i := 0; i < 2; i++ {
				if err := objects.PutReaderIfAbsent(ctx, key, body, body.size); err != nil {
					t.Fatalf("immutable PUT attempt%d: %v", i, err)
				}
			}
			changed, err := stageRevisionBody(ctx, io.MultiReader(&blobPatternReader{remaining: size - 1}, bytes.NewReader([]byte{254})), size)
			if err != nil {
				t.Fatal(err)
			}
			defer changed.Close()
			if err := objects.PutReaderIfAbsent(ctx, key, changed, changed.size); err == nil {
				t.Fatal("conditional PUT replaced a different object")
			}
			reader, err := objects.OpenReader(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.New()
			n, readErr := io.Copy(digest, reader)
			closeErr := reader.Close()
			if readErr != nil || closeErr != nil || n != size || hex.EncodeToString(digest.Sum(nil)) != key {
				t.Fatalf("stored bytes changed: size=%d read=%v close=%v", n, readErr, closeErr)
			}
			empty, err := stageRevisionBody(ctx, bytes.NewReader(nil), 1)
			if err != nil {
				t.Fatal(err)
			}
			defer empty.Close()
			if err := objects.PutReaderIfAbsent(ctx, empty.hash, empty, 0); err != nil {
				t.Fatalf("empty immutable PUT: %v", err)
			}
			emptyReader, err := objects.OpenReader(ctx, empty.hash)
			if err != nil {
				t.Fatal(err)
			}
			n, readErr = io.Copy(io.Discard, emptyReader)
			_ = emptyReader.Close()
			if readErr != nil || n != 0 {
				t.Fatalf("empty body n=%d err=%v", n, readErr)
			}
		})
	}
}
