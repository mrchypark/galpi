package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func lifecycleTestStore(t *testing.T) (*rhizaStore, *objectLifecycle) {
	t.Helper()
	store, err := openRhizaStore(context.Background(), filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	lifecycle, err := newObjectLifecycle(context.Background(), store)
	if err != nil {
		t.Fatal(err)
	}
	return store, lifecycle
}

func lifecycleBodyKey(body []byte) (string, string) {
	hash := revisionHash(body)
	return "body/" + revisionHash([]byte("generation:"+hash)) + "/" + hash, hash
}

func TestObjectLifecycleReservesBeforePutAndRetriesExactIntent(t *testing.T) {
	_, lifecycle := lifecycleTestStore(t)
	ctx := context.Background()
	key, hash := lifecycleBodyKey([]byte("body"))
	first, err := lifecycle.Reserve(ctx, key, hash, "put-1")
	if err != nil || first.State != objectPending {
		t.Fatalf("first reserve = %#v, %v", first, err)
	}
	second, err := lifecycle.Reserve(ctx, key, hash, "put-1")
	if err != nil || second != first {
		t.Fatalf("exact retry = %#v, %v", second, err)
	}
	if _, err := lifecycle.Reserve(ctx, key, hash, "put-2"); err == nil {
		t.Fatal("accepted a different reservation for one key")
	}
	if _, err := lifecycle.Reserve(ctx, hash, hash, "legacy"); err == nil {
		t.Fatal("accepted legacy hash-only key")
	}
}

func TestObjectLifecycleResolvesLostReservationAcknowledgement(t *testing.T) {
	store, lifecycle := lifecycleTestStore(t)
	ctx := context.Background()
	// Local Rhiza has no archive configured. Async is the matching resolver
	// mode for this acknowledgement-only test; byte deletion stays forbidden.
	store.durability = rhiza.ObjectStoreDurabilityAsync
	original := lifecycle.executeMutation
	lost := true
	lifecycle.executeMutation = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		response, err := original(ctx, request)
		if lost {
			lost = false
			return response, errors.New("lost acknowledgement")
		}
		return response, err
	}
	key, hash := lifecycleBodyKey([]byte("lost-ack"))
	if _, err := lifecycle.Reserve(ctx, key, hash, "put-lost-ack"); err != nil {
		t.Fatalf("resolve lost acknowledgement: %v", err)
	}
	if err := lifecycle.DeletionMayRemoveBytes(); err == nil {
		t.Fatal("async lifecycle allowed irreversible body deletion")
	}
	store.durability = ""
	if err := lifecycle.DeletionMayRemoveBytes(); err == nil {
		t.Fatal("unspecified durability allowed irreversible body deletion")
	}
}

func TestObjectLifecycleDeletionTombstonePersistsAndAbandonIsExplicit(t *testing.T) {
	store, lifecycle := lifecycleTestStore(t)
	ctx := context.Background()
	key, hash := lifecycleBodyKey([]byte("body"))
	if _, err := lifecycle.Reserve(ctx, key, hash, "put-1"); err != nil {
		t.Fatal(err)
	}
	if claimed, err := lifecycle.ClaimDeletion(ctx, key, "delete-1"); err != nil || !claimed {
		t.Fatalf("claim = %v, %v", claimed, err)
	}
	if claimed, err := lifecycle.ClaimDeletion(ctx, key, "delete-1"); err != nil || !claimed {
		t.Fatalf("retry claim = %v, %v", claimed, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := openRhizaStore(ctx, store.dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	lifecycle, err = newObjectLifecycle(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if claimed, err := lifecycle.ClaimDeletion(ctx, key, "delete-1"); err != nil || !claimed {
		t.Fatalf("durable retry claim = %v, %v", claimed, err)
	}
	otherKey, otherHash := lifecycleBodyKey([]byte("abandoned"))
	if _, err := lifecycle.Reserve(ctx, otherKey, otherHash, "put-2"); err != nil {
		t.Fatal(err)
	}
	if abandoned, err := lifecycle.MarkAbandoned(ctx, otherKey, "abandon-1"); err != nil || !abandoned {
		t.Fatalf("abandon = %v, %v", abandoned, err)
	}
	if claimed, err := lifecycle.ClaimDeletion(ctx, otherKey, "delete-abandoned"); err != nil || !claimed {
		t.Fatalf("claim abandoned = %v, %v", claimed, err)
	}
}

func TestObjectLifecycleConcurrentClaimVsReferenceCommit(t *testing.T) {
	store, lifecycle := lifecycleTestStore(t)
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	if _, err := newRevisionStore(ctx, store, objects); err != nil {
		t.Fatal(err)
	}
	key, hash := lifecycleBodyKey([]byte("body"))
	if _, err := lifecycle.Reserve(ctx, key, hash, "put-1"); err != nil {
		t.Fatal(err)
	}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", BodyHash: hash, BodyKey: key}
	raw := []byte(`{"workspace":"w","product":"artifact:c","document":"d","operation":"op","body_hash":"` + hash + `","body_key":"` + key + `"}`)
	id := revisionHash(raw)
	guard, guardArgs, err := lifecycle.ReferenceGuard(key)
	if err != nil {
		t.Fatal(err)
	}
	marker, err := lifecycle.ReferenceCommitStatement(key, "reference-1", id, record)
	if err != nil {
		t.Fatal(err)
	}
	appendArgs := []any{"w", "artifact:c", "d", id, "", "op", string(raw)}
	appendArgs = append(appendArgs, guardArgs...)
	appendSQL := `INSERT INTO operable_revision_head(workspace,product,document,revision,parent,operation,record)
		SELECT ?,?,?,?,?,?,? WHERE ` + guard
	start := make(chan struct{})
	var wg sync.WaitGroup
	var claim bool
	var claimErr, commitErr error
	wg.Add(2)
	go func() { defer wg.Done(); <-start; claim, claimErr = lifecycle.ClaimDeletion(ctx, key, "delete-1") }()
	go func() {
		defer wg.Done()
		<-start
		_, commitErr = store.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "object-lifecycle-reference", Statements: []rhiza.SQLStatement{{SQL: appendSQL, Args: appendArgs}, marker}})
	}()
	close(start)
	wg.Wait()
	if claimErr != nil || commitErr != nil {
		t.Fatalf("claim err=%v commit err=%v", claimErr, commitErr)
	}
	state, err := lifecycle.get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace='w' AND product='artifact:c' AND document='d'`, Consistency: store.readConsistency()})
	if err != nil {
		t.Fatal(err)
	}
	if claim {
		if state.State != objectDeleting || len(rows.Rows) != 0 {
			t.Fatalf("delete won but state=%q heads=%d", state.State, len(rows.Rows))
		}
	} else if state.State != objectReferenced || len(rows.Rows) != 1 {
		t.Fatalf("reference won but state=%q heads=%d", state.State, len(rows.Rows))
	}
}
