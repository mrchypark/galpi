package artifact

import (
	"context"
	_ "embed"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

//go:embed testdata/legacy-generation-pending.json
var historicalGenerationPending []byte

// The fixture is a pending outbox request emitted by the v0.3.0 request format.
// It is static so future changes must preserve the original durable bytes.
func TestRecoveryOfHistoricalOutboxPendingRevision(t *testing.T) {
	ctx := context.Background()
	raw, err := os.ReadFile(filepath.Join("testdata", "legacy-outbox-pending.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pending pendingRevision
	if err := json.Unmarshal(raw, &pending); err != nil {
		t.Fatal(err)
	}
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionPendingRecoveryStore(t, objects)
	if err := objects.PutIfAbsent(ctx, pending.Record.BodyHash, []byte("historic body")); err != nil {
		t.Fatal(err)
	}
	result, err := store.index.db.Execute(ctx, pending.Request)
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed historical transaction: status=%s err=%v", result.Status, err)
	}
	if err := objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(pending.Request.RequestID)), raw); err != nil {
		t.Fatal(err)
	}
	resolver := func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	}
	recovered, err := newRevisionStoreWithResolver(ctx, store.index, objects, resolver)
	if err != nil {
		t.Fatalf("recover historical journal: %v", err)
	}
	_, body, err := recovered.Read(ctx, pending.Record.Workspace, pending.Record.Product, pending.Record.Document, pending.Revision)
	if err != nil || string(body) != "historic body" {
		t.Fatalf("recovered body=%q err=%v", body, err)
	}
	rows, err := store.index.db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT COUNT(*) FROM operable_outbox WHERE status='pending'", Consistency: store.index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 || rows.Rows[0][0] != int64(1) {
		t.Fatalf("historical outbox rows=%v err=%v", rows.Rows, err)
	}
	keys, err := objects.List(ctx, "pending")
	if err != nil || len(keys) != 0 {
		t.Fatalf("pending after recovery=%v err=%v", keys, err)
	}
}

// Captured with the pre-refactor generation/lifecycle SQL builder. Do not
// regenerate this fixture with the current implementation.
func TestHistoricalGenerationPendingRequestRemainsValid(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "legacy-generation-pending.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pending pendingRevision
	if err := json.Unmarshal(raw, &pending); err != nil {
		t.Fatal(err)
	}
	if _, err := validatePendingRevision(pending); err != nil {
		t.Fatalf("historical request fingerprint changed: %v", err)
	}
}
