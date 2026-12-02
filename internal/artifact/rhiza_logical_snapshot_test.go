package artifact

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
)

// Independent linearizable queries are not one point-in-time export.
func TestRhizaPagedQueryCanIncludeLaterWrite(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, request := range []rhiza.ExecuteRequest{
		{RequestID: "snapshot-demo-schema", SQL: `CREATE TABLE snapshot_demo (id INTEGER PRIMARY KEY)`},
		{RequestID: "snapshot-demo-initial", SQL: `INSERT INTO snapshot_demo VALUES (1),(3)`},
	} {
		if _, err := store.db.Execute(ctx, request); err != nil {
			t.Fatal(err)
		}
	}
	first, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT id FROM snapshot_demo WHERE id>? ORDER BY id LIMIT 1`, Args: []any{0}, Consistency: store.readConsistency()})
	if err != nil || len(first.Rows) != 1 || first.Rows[0][0] != int64(1) {
		t.Fatalf("first page: %#v %v", first, err)
	}
	if _, err := store.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "snapshot-demo-later", SQL: `INSERT INTO snapshot_demo VALUES (2)`}); err != nil {
		t.Fatal(err)
	}
	second, err := store.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT id FROM snapshot_demo WHERE id>? ORDER BY id LIMIT 1`, Args: []any{1}, Consistency: store.readConsistency()})
	if err != nil || len(second.Rows) != 1 || second.Rows[0][0] != int64(2) {
		t.Fatalf("second page: %#v %v", second, err)
	}
	if second.AppliedSlot <= first.AppliedSlot {
		t.Fatalf("expected later applied slot: first=%d second=%d", first.AppliedSlot, second.AppliedSlot)
	}
}
