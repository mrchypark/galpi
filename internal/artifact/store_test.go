package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
)

type unavailableReadObjects struct {
	*revisionTestObjects
	unavailable bool
}

func TestArtifactWritesDoNotAccumulateUndeliverableEvents(t *testing.T) {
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
	first, err := store.append(ctx, "w", "c", "doc", "", "op1", "alice", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.append(ctx, "w", "c", "doc", first, "op2", "alice", []byte("two")); err != nil {
		t.Fatal(err)
	}
	rows, err := db.db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT count(*) FROM operable_outbox", Consistency: db.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(0) {
		t.Fatalf("outbox count=%v err=%v", rows.Rows, err)
	}
}

func (o *unavailableReadObjects) Get(ctx context.Context, key string) ([]byte, error) {
	if o.unavailable {
		return nil, errors.New("object storage unavailable")
	}
	return o.revisionTestObjects.Get(ctx, key)
}

func TestArtifactVersionsDoNotReadBodies(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &unavailableReadObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store := artifactStore{index: index}
	id, err := store.append(ctx, "w", "pages", "home", "", "op", "alice", []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	objects.unavailable = true
	versions, _, err := store.versions(ctx, "w", "pages", "home", "", 10)
	if err != nil || len(versions) != 1 || versions[0].ID != id {
		t.Fatalf("metadata while object reads fail: versions=%v err=%v", versions, err)
	}
	if _, _, err := store.read(ctx, "w", "pages", "home", id); err == nil {
		t.Fatal("body read succeeded while object storage was unavailable")
	}
}

func TestArtifactVersionsAndIdempotency(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := newRevisionStore(ctx, db, objects)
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
	if _, err := objects.Get(ctx, revisionHash([]byte("stale"))); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("stale write uploaded a body: %v", err)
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

func TestArtifactMetadataOperationAndIdempotency(t *testing.T) {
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
	operation := "event-1:committed"
	id, err := store.appendWithMetadata(ctx, "w", "pages", "home", "", operation, "knowledge:write", "operable.user+1", []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := store.appendWithMetadata(ctx, "w", "pages", "home", "", operation, "knowledge:write", "operable.user+1", []byte("body")); err != nil || retry != id {
		t.Fatalf("retry=%q err=%v", retry, err)
	}
	if _, err := store.appendWithMetadata(ctx, "w", "pages", "home", "", operation, "knowledge:publish", "operable.user+1", []byte("body")); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("action conflict=%v", err)
	}
	gotID, record, body, err := store.operation(ctx, "w", "pages", "home", operation)
	if err != nil || gotID != id || record.Operation != operation || record.Action != "knowledge:write" || record.Actor != "operable.user+1" || string(body) != "body" {
		t.Fatalf("operation=%q record=%+v body=%q err=%v", gotID, record, body, err)
	}
	if _, err := store.appendWithMetadata(ctx, "w", "pages", "other", "", "event-2:committed", "knowledge:write", "operable:bad", nil); err == nil {
		t.Fatal("invalid actor accepted")
	}
}
