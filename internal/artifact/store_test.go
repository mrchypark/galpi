package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestArtifactVersionsAndIdempotency(t *testing.T) {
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
	store := artifactStore{index: index}
	first, err := store.append(ctx, "w", "pages", "home", "", "op1", "alice", []byte("v1"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := store.append(ctx, "w", "pages", "home", "", "op1", "alice", []byte("v1"))
	if err != nil || again != first {
		t.Fatalf("retry: %q %v", again, err)
	}
	_, err = store.append(ctx, "w", "pages", "home", "", "op1", "alice", []byte("different"))
	if !errors.Is(err, errRevisionConflict) {
		t.Fatalf("idempotency conflict: %v", err)
	}
	second, err := store.append(ctx, "w", "pages", "home", first, "op2", "alice", []byte("v2"))
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.append(ctx, "w", "pages", "home", first, "op3", "alice", []byte("stale"))
	if !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale head: %v", err)
	}
	head, err := store.head(ctx, "w", "pages", "home")
	if err != nil || head != second {
		t.Fatalf("head: %q %v", head, err)
	}
	_, body, err := store.read(ctx, "w", "pages", "home", first)
	if err != nil || string(body) != "v1" {
		t.Fatalf("old version: %q %v", body, err)
	}
	versions, next, err := store.versions(ctx, "w", "pages", "home", "", 1)
	if err != nil || len(versions) != 1 || versions[0].ID != second || next != first {
		t.Fatalf("first history page: %+v %q %v", versions, next, err)
	}
	versions, next, err = store.versions(ctx, "w", "pages", "home", next, 1)
	if err != nil || len(versions) != 1 || versions[0].ID != first || next != "" {
		t.Fatalf("second history page: %+v %q %v", versions, next, err)
	}
	_, _, err = store.read(ctx, "other", "pages", "home", first)
	if !errors.Is(err, errRevisionNotFound) {
		t.Fatalf("cross-workspace read: %v", err)
	}
	_, err = store.append(ctx, "w", "pages:other", "home", "", "op4", "alice", nil)
	if err == nil {
		t.Fatal("invalid collection accepted")
	}
}
