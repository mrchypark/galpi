package artifact

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
)

func TestArtifactBodyLimits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		read    func() (int64, error)
		want    int64
		maximum int64
	}{
		{"ARTIFACT_REVISION_MAX_BYTES", artifactRevisionBodyLimit, 3 << 20, maxConfiguredBodyBytes},
		{"ARTIFACT_BLOB_MAX_BYTES", artifactBlobBodyLimit, 256 << 20, maxConfiguredBlobBytes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.name, "")
			if err := os.Unsetenv(tc.name); err != nil {
				t.Fatal(err)
			}
			if got, err := tc.read(); err != nil || got != tc.want {
				t.Fatalf("default = %d, %v; want %d", got, err, tc.want)
			}
			for _, value := range []string{"", "0", "-1", strconv.FormatInt(tc.maximum+1, 10), "2MiB"} {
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

func TestRevisionReadsSurviveWriteLimitReduction(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	index.bodyLimit = 8
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "write:1", Action: "save", Actor: "writer"}
	body := []byte("12345")
	id, err := index.Append(ctx, record, body)
	if err != nil {
		t.Fatal(err)
	}
	index.bodyLimit = 4
	if _, err := index.Append(ctx, revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "e", Operation: "write:2", Action: "save", Actor: "writer"}, body); err == nil {
		t.Fatal("write above reduced limit succeeded")
	}
	h, _, err := artifactServiceHandler(ctx, index, db)
	if err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/artifact/workspaces/w/collections/c/artifacts/d"
	for _, path := range []string{"/revisions/" + id, "?operation=write%3A1"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, base+path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("read %s: status=%d body=%s", path, w.Code, w.Body.String())
		}
	}
}
