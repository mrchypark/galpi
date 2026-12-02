package artifact

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
)

func TestArtifactBodyLimits(t *testing.T) {
	for _, tc := range []struct {
		name string
		read func() (int64, error)
		want int64
	}{
		{"ARTIFACT_REVISION_MAX_BYTES", artifactRevisionBodyLimit, 3 << 20},
		{"ARTIFACT_BLOB_MAX_BYTES", artifactBlobBodyLimit, 256 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.name, "")
			if err := os.Unsetenv(tc.name); err != nil {
				t.Fatal(err)
			}
			if got, err := tc.read(); err != nil || got != tc.want {
				t.Fatalf("default = %d, %v; want %d", got, err, tc.want)
			}
			for _, value := range []string{"", "0", "-1", "1073741825", "2MiB"} {
				t.Setenv(tc.name, value)
				if _, err := tc.read(); err == nil {
					t.Fatalf("accepted invalid value %q", value)
				}
			}
			t.Setenv(tc.name, "4194304")
			if got, err := tc.read(); err != nil || got != 4<<20 {
				t.Fatalf("configured = %d, %v", got, err)
			}
		})
	}
}

func TestRevisionStoreUsesConfiguredBodyLimit(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	store.bodyLimit = 4 << 20
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "large", Action: "save", Actor: "writer"}
	body := bytes.Repeat([]byte("x"), 3<<20+1)
	if _, err := store.Append(ctx, record, body); err != nil {
		t.Fatalf("body within configured limit: %v", err)
	}
	record.Document, record.Operation = "e", "too-large"
	if _, err := store.Append(ctx, record, bytes.Repeat([]byte("x"), 4<<20+1)); err == nil {
		t.Fatal("accepted body above configured limit")
	}
}
