package artifact

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

type countingRhizaRuntime struct {
	rhizaRuntime
	executes int
}

func (c *countingRhizaRuntime) Execute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	c.executes++
	return c.rhizaRuntime.Execute(ctx, req)
}

func TestStartupSchemaSkipsRedundantDDLExecutes(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	objects := &revisionTestObjects{objects: map[string][]byte{}}
	revisions, err := newRevisionStore(ctx, store, objects)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: revisions}, store); err != nil {
		t.Fatal(err)
	}

	counter := &countingRhizaRuntime{rhizaRuntime: store.db}
	store.db = counter
	revisions2, err := newRevisionStore(ctx, store, objects)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: revisions2}, store); err != nil {
		t.Fatal(err)
	}
	if counter.executes != 0 {
		t.Fatalf("re-initializing already-created schema executed %d DDL mutations, want 0", counter.executes)
	}

	// Partial schema (missing trigger) must fall back to DDL execution and restore it.
	if _, err := counter.rhizaRuntime.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("drop-trigger-test", "v1"),
		SQL:       `DROP TRIGGER galpi_artifact_release_activate`,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: revisions2}, store); err != nil {
		t.Fatal(err)
	}
	if counter.executes != 1 {
		t.Fatalf("partial schema fallback executed %d DDL mutations, want 1", counter.executes)
	}
	ok, err := store.hasSchemaObjects(ctx, "galpi_artifact_release_activate")
	if err != nil || !ok {
		t.Fatalf("expected dropped trigger to be restored, ok=%v err=%v", ok, err)
	}
}

func TestRhizaWatchTipAndWatchTables(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	tipCh, stopTip, err := store.WatchTip()
	if err != nil {
		t.Fatalf("WatchTip failed: %v", err)
	}
	defer stopTip()

	tblCh, stopTbl, err := store.WatchTables("galpi_core")
	if err != nil {
		t.Fatalf("WatchTables failed: %v", err)
	}
	defer stopTbl()

	if err := store.Put(ctx, "watch-key", "watch-val"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	select {
	case slot := <-tipCh:
		if slot == 0 {
			t.Fatalf("WatchTip emitted slot 0")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchTip wakeup")
	}

	select {
	case slot := <-tblCh:
		if slot == 0 {
			t.Fatalf("WatchTables emitted slot 0")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WatchTables wakeup on galpi_core")
	}
}

func TestRhizaEphemeralPubSubAndMetrics(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	// 1. EphemeralPublish / EphemeralSubscribe / EphemeralDrops
	subCh, stopSub, err := store.EphemeralSubscribe("galpi.hint")
	if err != nil {
		t.Fatalf("EphemeralSubscribe failed: %v", err)
	}
	defer stopSub()

	wantPayload := []byte("cache-warm-hint")
	if err := store.EphemeralPublish(ctx, "galpi.hint", wantPayload); err != nil {
		t.Fatalf("EphemeralPublish failed: %v", err)
	}
	select {
	case got := <-subCh:
		if !bytes.Equal(got, wantPayload) {
			t.Fatalf("ephemeral payload = %q, want %q", got, wantPayload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ephemeral message")
	}
	if _, ok := store.EphemeralDrops(); !ok {
		t.Fatal("expected EphemeralDrops to be supported on direct runtime")
	}

	// 2. /metrics exposes WatchTables-backed local counts + Rhiza retention & ephemeral gauges
	if err := ensureJournalReceipts(ctx, store); err != nil {
		t.Fatalf("ensureJournalReceipts: %v", err)
	}
	metrics := &artifactMetrics{startup: 50 * time.Millisecond, store: store}
	rec := httptest.NewRecorder()
	metrics.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"galpi_journal_receipts 0",
		"galpi_outbox_pending 0",
		"galpi_rhiza_retention_barrier_slot ",
		"galpi_rhiza_ephemeral_drops_total 0",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
	if !metrics.metadataWatchOn {
		t.Fatal("expected WatchTables metadata watcher to be active")
	}

	// Write a receipt and verify WatchTables marks metrics dirty and refreshes count
	if err := recordJournalReceipt(ctx, store, "rev", "0123456789abcdef0123456789abcdef", []byte("payload")); err != nil {
		t.Fatalf("recordJournalReceipt: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !metrics.metadataDirty.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	if !metrics.metadataDirty.Load() {
		t.Fatal("expected WatchTables to mark metadataDirty after galpi_journal_receipt insert")
	}
	rec2 := httptest.NewRecorder()
	metrics.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec2.Body.String(), "galpi_journal_receipts 1") {
		t.Fatalf("expected refreshed galpi_journal_receipts 1, got:\n%s", rec2.Body.String())
	}
}

type queryRecordingRuntime struct {
	rhizaRuntime
	consistencies []string
	localMiss     bool
}

func (q *queryRecordingRuntime) Query(ctx context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	q.consistencies = append(q.consistencies, req.Consistency)
	if q.localMiss && req.Consistency == rhiza.ConsistencyLocal {
		return rhiza.QueryResponse{}, nil
	}
	return q.rhizaRuntime.Query(ctx, req)
}

func TestQueryImmutableTwoPhaseLocalThenLinearizable(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })

	if err := store.Put(ctx, "immutable-k", "immutable-v"); err != nil {
		t.Fatal(err)
	}

	// Simulate HA mode (local=false): local hit should avoid ConsistencyLinearizable
	rec := &queryRecordingRuntime{rhizaRuntime: store.db}
	haStore := &rhizaStore{db: rec, local: false}
	resp, err := haStore.queryImmutable(ctx, "SELECT value FROM galpi_core WHERE id=?", "immutable-k")
	if err != nil || len(resp.Rows) != 1 {
		t.Fatalf("local hit failed: rows=%v err=%v", resp.Rows, err)
	}
	if len(rec.consistencies) != 1 || rec.consistencies[0] != rhiza.ConsistencyLocal {
		t.Fatalf("expected single ConsistencyLocal query on hit, got %v", rec.consistencies)
	}

	// Local miss in HA mode should fall back to ConsistencyLinearizable
	rec.consistencies = nil
	rec.localMiss = true
	resp, err = haStore.queryImmutable(ctx, "SELECT value FROM galpi_core WHERE id=?", "immutable-k")
	if err != nil || len(resp.Rows) != 1 {
		t.Fatalf("linearizable fallback failed: rows=%v err=%v", resp.Rows, err)
	}
	if len(rec.consistencies) != 2 || rec.consistencies[0] != rhiza.ConsistencyLocal || rec.consistencies[1] != rhiza.ConsistencyLinearizable {
		t.Fatalf("expected [local, linearizable] fallback on miss, got %v", rec.consistencies)
	}
}
