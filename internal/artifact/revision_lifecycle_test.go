package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

func lifecycleRevisionRecord(operation string) revision.RevisionRecord {
	return revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: operation, Action: "artifact.write", Actor: "tester"}
}

func TestValidatePendingRevisionAcceptsV011Journal(t *testing.T) {
	record := lifecycleRevisionRecord("legacy-pending")
	record.BodyHash = revisionHash([]byte("legacy body"))
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	id := revisionHash(raw)
	request := rhiza.ExecuteRequest{
		RequestID: "revision-" + id[:16] + "-legacy",
		SQL: `INSERT INTO operable_revision_head(workspace,product,document,revision,parent,operation,record)
		SELECT ?,?,?,?,?,?,? WHERE ?='' OR EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=?)
		ON CONFLICT(workspace,product,document) DO UPDATE SET revision=excluded.revision,parent=excluded.parent,operation=excluded.operation,record=excluded.record WHERE operable_revision_head.revision=excluded.parent`,
		Args: []any{record.Workspace, record.Product, record.Document, id, record.Parent, record.Operation, string(raw), record.Parent, record.Workspace, record.Product, record.Document},
	}
	if _, err := validatePendingRevision(pendingRevision{Record: record, Revision: id, Request: request}); err != nil {
		t.Fatalf("v0.1.1 pending journal rejected: %v", err)
	}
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

func TestRevisionAppendRejectsAbandonedLifecycleInitialParent(t *testing.T) {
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
	execute := revisions.execute
	revisions.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		for _, statement := range request.Statements {
			if !strings.Contains(statement.SQL, "INSERT INTO operable_revision_head") {
				continue
			}
			raw, ok := statement.Args[6].(string)
			if !ok {
				t.Fatal("initial revision has no body record")
			}
			var record revision.RevisionRecord
			if err := json.Unmarshal([]byte(raw), &record); err != nil {
				t.Fatal(err)
			}
			if _, err := revisions.lifecycle.MarkAbandoned(ctx, record.BodyKey, "test-abandon-initial"); err != nil {
				t.Fatal(err)
			}
			break
		}
		return execute(ctx, request)
	}
	record := lifecycleRevisionRecord("abandoned-initial-parent")
	if _, err := revisions.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("append accepted an abandoned initial lifecycle")
	}
	rows, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: store.readConsistency()})
	if err != nil || len(rows.Rows) != 0 {
		t.Fatalf("abandoned initial lifecycle created head: %#v, %v", rows.Rows, err)
	}
}

func TestRevisionReadyRejectsMissingPendingWithoutMatchingReceipt(t *testing.T) {
	for _, test := range []struct {
		name           string
		recordMismatch bool
	}{
		{name: "absent receipt"},
		{name: "mismatched receipt", recordMismatch: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			objects := &revisionTestObjects{objects: map[string][]byte{}}
			revisions, err := newRevisionStore(ctx, store, objects)
			if err != nil {
				t.Fatal(err)
			}
			revisions.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				return rhiza.ExecuteResponse{}, errors.New("lost acknowledgement")
			}
			record := lifecycleRevisionRecord("missing-pending-" + test.name)
			if _, err := revisions.Append(ctx, record, []byte("body")); err == nil {
				t.Fatal("append accepted a lost acknowledgement")
			}
			revisions.flightsMu.Lock()
			flight := revisions.flights[revisionOperationFor(record)]
			revisions.flightsMu.Unlock()
			if flight == nil || flight.pending == nil {
				t.Fatal("append did not retain pending revision")
			}
			key := revisionHash([]byte(flight.pending.Request.RequestID))
			if err := objects.Delete(ctx, "pending/"+key); err != nil {
				t.Fatal(err)
			}
			if test.recordMismatch {
				if err := recordJournalReceipt(ctx, store, "pending", key, []byte("different pending revision")); err != nil {
					t.Fatal(err)
				}
			}
			if err := revisions.Ready(ctx); err == nil {
				t.Fatal("ready accepted a missing pending revision without a matching receipt")
			}
		})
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
