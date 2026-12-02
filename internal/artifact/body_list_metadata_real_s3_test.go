package artifact

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
)

func TestRevisionBodyMetadataRealS3(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	cfg := realS3RecoveryConfig(t, t.TempDir(), bucket, "metadata-real", endpoint, access, secret)
	objects, closer, err := newRevisionObjects(ctx, cfg, "metadata-real")
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	want := make(map[string]bool)
	for i := 0; i < 3; i++ {
		body := []byte{byte(i)}
		record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", BodyHash: revisionHash(body)}
		key, err := newGeneratedRevisionBodyObjectKey(2, record)
		if err != nil {
			t.Fatal(err)
		}
		key = strings.Replace(key, "enroute/v1/", "enroute/v2/", 1)
		if err := objects.PutIfAbsent(ctx, key, body); err != nil {
			t.Fatal(err)
		}
		want[key] = true
	}
	lister, ok := objects.(revisionBodyMetadataLister)
	if !ok {
		t.Fatal("storage adapter cannot list generation metadata")
	}
	cursor := ""
	for i := 0; i < 5; i++ {
		page, next, err := lister.ListBodyMetadata(ctx, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range page {
			if !want[item.Key] || item.LastModified.IsZero() {
				t.Fatalf("unexpected object: %+v", item)
			}
			delete(want, item.Key)
		}
		if next == "" {
			break
		}
		if next == cursor {
			t.Fatal("listing cursor did not advance")
		}
		cursor = next
	}
	if len(want) != 0 {
		t.Fatalf("missing %d generation objects", len(want))
	}
}
