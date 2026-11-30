package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestRevisionObjectsCloudContractExtra(t *testing.T) {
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

			bucket := fmt.Sprintf("artifact-revision-objects-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjects(ctx, cfg, "revision-objects-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() {
					if err := closer.Close(); err != nil {
						t.Error(err)
					}
				})
			}

			contentKey := strings.Repeat("a", 64)
			content := []byte("content bytes")
			if err := objects.PutIfAbsent(ctx, contentKey, content); err != nil {
				t.Fatalf("put content: %v", err)
			}
			if err := objects.PutIfAbsent(ctx, contentKey, content); err != nil {
				t.Fatalf("retry identical content: %v", err)
			}
			if err := objects.PutIfAbsent(ctx, contentKey, []byte("different content bytes")); err == nil {
				t.Fatal("accepted a different value for an existing key")
			}
			got, err := objects.Get(ctx, contentKey)
			if err != nil || !bytes.Equal(got, content) {
				t.Fatalf("get content=%q want=%q err=%v", got, content, err)
			}

			for index, kind := range []string{"pending", "resolved", "artifact-release-pending", "artifact-release-resolved"} {
				key := strings.Repeat(string(rune('b'+index)), 64)
				if err := objects.PutIfAbsent(ctx, kind+"/"+key, []byte(kind)); err != nil {
					t.Fatalf("put %s journal entry: %v", kind, err)
				}
				keys, err := objects.List(ctx, kind)
				if err != nil || !reflect.DeepEqual(keys, []string{key}) {
					t.Fatalf("list %s=%q want=%q err=%v", kind, keys, []string{key}, err)
				}
			}

			missingKey := strings.Repeat("f", 64)
			if _, err := objects.Get(ctx, missingKey); !errors.Is(err, errRevisionObjectNotFound) {
				t.Fatalf("get missing error=%v, want errRevisionObjectNotFound", err)
			}

			unrelatedKey := strings.Repeat("e", 64)
			unrelated := []byte("unrelated bytes")
			if err := objects.PutIfAbsent(ctx, unrelatedKey, unrelated); err != nil {
				t.Fatalf("put unrelated content: %v", err)
			}
			if err := objects.Delete(ctx, contentKey); err != nil {
				t.Fatalf("delete content: %v", err)
			}
			if err := objects.Delete(ctx, contentKey); err != nil {
				t.Fatalf("repeat delete content: %v", err)
			}
			if _, err := objects.Get(ctx, contentKey); !errors.Is(err, errRevisionObjectNotFound) {
				t.Fatalf("get deleted error=%v, want errRevisionObjectNotFound", err)
			}
			got, err = objects.Get(ctx, unrelatedKey)
			if err != nil || !bytes.Equal(got, unrelated) {
				t.Fatalf("get unrelated=%q want=%q err=%v", got, unrelated, err)
			}
		})
	}
}
