package artifact

import (
	"context"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestReferenceAuditInvalidatesOnHistoryAndProjectionChanges(t *testing.T) {
	for _, change := range []string{"history", "projection"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			store := newRevisionTestStore(t, &revisionTestObjects{objects: map[string][]byte{}})
			record := lifecycleRevisionRecord("committed")
			id, err := store.Append(ctx, record, []byte("body"))
			if err != nil {
				t.Fatal(err)
			}
			committed, err := store.readRecord(ctx, record.Workspace, record.Product, record.Document, id)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				found, err := store.hasCommittedGenerationReference(ctx, committed.BodyKey)
				if err != nil || !found {
					t.Fatalf("reference=%v err=%v", found, err)
				}
			}
			epoch := store.index.referenceAuditEpoch
			var sql string
			if change == "history" {
				sql = `UPDATE operable_revision_history SET record='not-json'`
			} else {
				sql = `DELETE FROM galpi_revision_body_reference`
			}
			result, err := store.index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "tamper-" + change, SQL: sql})
			if err != nil || result.Status != rhiza.MutationCommitted {
				t.Fatalf("tamper: %s %v", result.Status, err)
			}
			current, err := referenceEpoch(ctx, store.index)
			if err != nil || current == epoch {
				t.Fatalf("epoch did not invalidate: %d -> %d: %v", epoch, current, err)
			}
			if _, err := store.hasCommittedGenerationReference(ctx, committed.BodyKey); err == nil {
				t.Fatal("corrupt history/projection reused a prior successful audit")
			}
		})
	}
}
