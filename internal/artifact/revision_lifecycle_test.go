package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

func lifecycleRevisionRecord(operation string) revision.RevisionRecord {
	return revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: operation, Action: "artifact.write", Actor: "tester"}
}

func TestRevisionLifecycleRecoversWhenAsyncArchiveLostReservation(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.durability = rhiza.ObjectStoreDurabilityAsync
	revisions, err := newRevisionStore(ctx, store, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	revisions.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		return rhiza.ExecuteResponse{}, errors.New("request was not committed")
	}
	revisions.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	}
	if _, err := revisions.Append(ctx, lifecycleRevisionRecord("lost-reservation"), []byte("body")); err == nil {
		t.Fatal("expected uncertain append")
	}
	_, err = store.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "test-simulate-archive-rollback", SQL: `DELETE FROM operable_object_lifecycle`})
	if err != nil {
		t.Fatal(err)
	}
	if err := revisions.Ready(ctx); err != nil {
		t.Fatalf("recover journal after reservation loss: %v", err)
	}
}

func TestRevisionAppendReferencesReservedLifecycleBody(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	revisions, err := newRevisionStore(ctx, store, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := revisions.Append(ctx, lifecycleRevisionRecord("lifecycle-append"), []byte("body")); err != nil {
		t.Fatal(err)
	}
	rows, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT body_key,body_hash FROM operable_object_lifecycle WHERE state='referenced'`, Consistency: store.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 {
		t.Fatalf("referenced lifecycle row = %#v, %v", rows.Rows, err)
	}
}

func TestRevisionLifecyclePendingJournalRecoversAfterLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "rhiza")
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store, err := openRhizaStore(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	store.durability = rhiza.ObjectStoreDurabilityAsync
	revisions, err := newRevisionStore(ctx, store, objects)
	if err != nil {
		t.Fatal(err)
	}
	original := revisions.execute
	revisions.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		response, err := original(ctx, request)
		return response, errors.Join(err, errors.New("lost acknowledgement"))
	}
	if _, err := revisions.Append(ctx, lifecycleRevisionRecord("lifecycle-lost-ack"), []byte("body")); err == nil {
		t.Fatal("accepted a lost acknowledgement")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = openRhizaStore(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.durability = rhiza.ObjectStoreDurabilityAsync
	revisions, err = newRevisionStore(ctx, store, objects)
	if err != nil {
		t.Fatalf("recover versioned pending lifecycle journal: %v", err)
	}
	if err := revisions.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT COUNT(*) FROM operable_object_lifecycle WHERE state='referenced'`, Consistency: store.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(1) {
		t.Fatalf("recovered lifecycle state = %#v, %v", rows.Rows, err)
	}
}
