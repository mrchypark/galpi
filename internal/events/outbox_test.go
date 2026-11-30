package events

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeOutboxRow struct {
	eventID     string
	kind        string
	eventType   string
	workspaceID string
	resourceID  string
	operationID string
	digest      string
	payload     string
	status      string
	attempts    int
	lockedBy    string
	leaseUntil  string
	nextRetryAt string
	lastError   string
	createdAt   string
	publishedAt string
}

type fakeOutboxExecutor struct {
	mu   sync.Mutex
	rows map[string]*fakeOutboxRow
}

func newFakeOutboxExecutor() *fakeOutboxExecutor {
	return &fakeOutboxExecutor{rows: make(map[string]*fakeOutboxRow)}
}

func (f *fakeOutboxExecutor) Exec(_ context.Context, stmts []Statement) ([]ExecResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	results := make([]ExecResult, 0, len(stmts))
	for _, st := range stmts {
		switch {
		case strings.HasPrefix(st.SQL, "INSERT INTO operable_outbox"):
			id := st.Args[0].(string)
			if _, exists := f.rows[id]; exists {
				results = append(results, ExecResult{RowsAffected: 0})
				continue
			}
			f.rows[id] = &fakeOutboxRow{
				eventID:     id,
				kind:        st.Args[1].(string),
				eventType:   st.Args[2].(string),
				workspaceID: st.Args[3].(string),
				resourceID:  st.Args[4].(string),
				operationID: st.Args[5].(string),
				digest:      st.Args[6].(string),
				payload:     st.Args[7].(string),
				status:      "pending",
				nextRetryAt: st.Args[8].(string),
				createdAt:   st.Args[9].(string),
			}
			results = append(results, ExecResult{RowsAffected: 1})

		case strings.HasPrefix(st.SQL, "UPDATE operable_outbox SET locked_by=?"):
			workerID, leaseUntil, id, now1, now2 := st.Args[0].(string), st.Args[1].(string), st.Args[2].(string), st.Args[3].(string), st.Args[4].(string)
			r, ok := f.rows[id]
			if !ok || r.status != "pending" || r.nextRetryAt > now1 || (r.leaseUntil != "" && r.leaseUntil > now2) {
				results = append(results, ExecResult{RowsAffected: 0})
				continue
			}
			r.lockedBy = workerID
			r.leaseUntil = leaseUntil
			results = append(results, ExecResult{RowsAffected: 1})

		case strings.HasPrefix(st.SQL, "UPDATE operable_outbox SET status='published'"):
			at, id, workerID := st.Args[0].(string), st.Args[1].(string), st.Args[2].(string)
			r, ok := f.rows[id]
			if !ok || r.lockedBy != workerID || r.status != "pending" {
				results = append(results, ExecResult{RowsAffected: 0})
				continue
			}
			r.status = "published"
			r.lockedBy = ""
			r.leaseUntil = ""
			r.publishedAt = at
			results = append(results, ExecResult{RowsAffected: 1})

		case strings.HasPrefix(st.SQL, "UPDATE operable_outbox SET status=?"):
			status, nextRetry, errMsg, id, workerID := st.Args[0].(string), st.Args[1].(string), st.Args[2].(string), st.Args[3].(string), st.Args[4].(string)
			r, ok := f.rows[id]
			if !ok || r.lockedBy != workerID || r.status != "pending" {
				results = append(results, ExecResult{RowsAffected: 0})
				continue
			}
			r.status = status
			r.attempts++
			r.lockedBy = ""
			r.leaseUntil = ""
			r.nextRetryAt = nextRetry
			r.lastError = errMsg
			results = append(results, ExecResult{RowsAffected: 1})

		case strings.HasPrefix(st.SQL, "DELETE FROM operable_outbox"):
			before, limit := st.Args[0].(string), st.Args[1].(int)
			var deleted int64
			for id, r := range f.rows {
				if int(deleted) >= limit {
					break
				}
				if r.status == "published" && r.publishedAt != "" && r.publishedAt < before {
					delete(f.rows, id)
					deleted++
				}
			}
			results = append(results, ExecResult{RowsAffected: deleted})
		}
	}
	return results, nil
}

func (f *fakeOutboxExecutor) Query(_ context.Context, sql string, args ...any) ([][]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case strings.Contains(sql, "SELECT digest FROM operable_outbox"):
		id := args[0].(string)
		if r, ok := f.rows[id]; ok {
			return [][]any{{r.digest}}, nil
		}
		return nil, nil

	case strings.Contains(sql, "SELECT attempts FROM operable_outbox"):
		id := args[0].(string)
		if r, ok := f.rows[id]; ok {
			return [][]any{{r.attempts}}, nil
		}
		return nil, nil

	case strings.Contains(sql, "SELECT 1 FROM operable_outbox"):
		ws, resID, ca1, ca2, eid := args[0].(string), args[1].(string), args[2].(string), args[3].(string), args[4].(string)
		for _, r := range f.rows {
			if r.workspaceID == ws && r.resourceID == resID && r.status == "pending" &&
				(r.createdAt < ca1 || (r.createdAt == ca2 && r.eventID < eid)) {
				return [][]any{{1}}, nil
			}
		}
		return nil, nil

	case strings.Contains(sql, "SELECT event_id, workspace_id, resource_id, created_at, payload"):
		now1, now2, limit := args[0].(string), args[1].(string), args[2].(int)
		var list []*fakeOutboxRow
		for _, r := range f.rows {
			if r.status == "pending" && r.nextRetryAt <= now1 && (r.leaseUntil == "" || r.leaseUntil <= now2) {
				list = append(list, r)
			}
		}
		sort.Slice(list, func(i, j int) bool {
			if list[i].createdAt != list[j].createdAt {
				return list[i].createdAt < list[j].createdAt
			}
			return list[i].eventID < list[j].eventID
		})
		if len(list) > limit {
			list = list[:limit]
		}
		out := make([][]any, 0, len(list))
		for _, r := range list {
			out = append(out, []any{r.eventID, r.workspaceID, r.resourceID, r.createdAt, r.payload})
		}
		return out, nil
	}
	return nil, nil
}

func makeTestEvent(opID, resID string, createdAt time.Time) EventRecord {
	return EventRecord{
		Kind:        KindDomain,
		EventType:   "knowledge.binding.written",
		Phase:       "committed",
		Outcome:     OutcomeCommitted,
		WorkspaceID: "ws-1",
		Actor:       "user-1",
		Action:      "operable.knowledge.binding.write",
		OperationID: opID,
		Causation:   Causation{Source: "http", AttemptID: "att-" + opID},
		SourceRef:   SourceRef{Provider: "operable", ResourceType: "binding", ResourceID: resID},
		CreatedAt:   createdAt,
	}
}

func TestOutboxRecordIdempotentAndConflict(t *testing.T) {
	ctx := context.Background()
	exec := newFakeOutboxExecutor()
	store := NewOutboxStore(exec)
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

	ev := makeTestEvent("op-1", "res-1", now)
	if err := store.Record(ctx, ev); err != nil {
		t.Fatalf("Record failed: %v", err)
	}
	// Idempotent retry with different CreatedAt must succeed.
	evRetry := ev
	evRetry.CreatedAt = now.Add(time.Minute)
	if err := store.Record(ctx, evRetry); err != nil {
		t.Fatalf("idempotent Record failed: %v", err)
	}
	// Different digest with same EventID must return ErrConflict.
	evConflict := ev
	evConflict.Actor = "user-other"
	if err := store.Record(ctx, evConflict); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}
}

func TestRelayWorkerLeaseContentionAndFencing(t *testing.T) {
	ctx := context.Background()
	exec := newFakeOutboxExecutor()
	store := NewOutboxStore(exec)
	sink := NewMemorySink()
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

	for i := 0; i < 5; i++ {
		op := "op-" + string(rune('a'+i))
		if err := store.Record(ctx, makeTestEvent(op, "res-"+string(rune('a'+i)), now.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatalf("Record %s failed: %v", op, err)
		}
	}

	var wg sync.WaitGroup
	stepNow := now.Add(5 * time.Second)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		worker := NewRelayWorker(store, sink, "worker-"+string(rune('0'+w)), DefaultRelayConfig())
		go func() {
			defer wg.Done()
			_ = worker.Step(ctx, stepNow)
		}()
	}
	wg.Wait()

	if got := len(sink.Events()); got != 5 {
		t.Fatalf("expected 5 unique published events, got %d", got)
	}

	// Fencing check: stale worker cannot mark published after another worker holds lease.
	ev := makeTestEvent("op-fenced", "res-fenced", now)
	_ = store.Record(ctx, ev)
	claimed, err := store.ClaimBatch(ctx, "worker-new", 10, now, 30*time.Second)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("expected 1 claimed event, got %d, err=%v", len(claimed), err)
	}
	_ = store.MarkPublished(ctx, claimed[0].EventID, "worker-stale", now)
	if exec.rows[claimed[0].EventID].status != "pending" {
		t.Fatalf("stale worker bypassed locked_by fencing")
	}
}

func TestPerResourceOrderingAndNonBlockingDeadLetter(t *testing.T) {
	ctx := context.Background()
	exec := newFakeOutboxExecutor()
	store := NewOutboxStore(exec)
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

	// Two events for same non-empty resource_id -> only the first is claimed.
	_ = store.Record(ctx, makeTestEvent("op-1", "res-1", now))
	_ = store.Record(ctx, makeTestEvent("op-2", "res-1", now.Add(time.Second)))
	// Two events with empty resource_id -> neither blocks the other.
	_ = store.Record(ctx, makeTestEvent("op-empty-1", "", now))
	_ = store.Record(ctx, makeTestEvent("op-empty-2", "", now.Add(time.Second)))

	claimed, err := store.ClaimBatch(ctx, "w1", 10, now.Add(2*time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claimed) != 3 {
		t.Fatalf("expected 3 claimed (1 for res-1 + 2 empty resource_id), got %d", len(claimed))
	}
	for _, ev := range claimed {
		if ev.OperationID == "op-2" {
			t.Fatalf("op-2 should be blocked by earlier pending op-1 for res-1")
		}
	}

	// If op-1 moves to dead_letter, op-2 must no longer be blocked.
	_ = store.MarkRetryOrDeadLetter(ctx, claimed[0].EventID, "w1", "fatal", now.Add(time.Minute), true)
	claimed2, err := store.ClaimBatch(ctx, "w1", 10, now.Add(3*time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("second ClaimBatch failed: %v", err)
	}
	foundOp2 := false
	for _, ev := range claimed2 {
		if ev.OperationID == "op-2" {
			foundOp2 = true
		}
	}
	if !foundOp2 {
		t.Fatalf("expected op-2 to be claimed once op-1 moved to dead_letter")
	}
}

type poisonSink struct {
	badOp string
	inner *MemorySink
}

func (p *poisonSink) Publish(ctx context.Context, events []EventRecord) error {
	for _, ev := range events {
		if ev.OperationID == p.badOp {
			return errors.New("boom Bearer secret-tok https://x.test/a?token=abc")
		}
	}
	return p.inner.Publish(ctx, events)
}

func TestRelayWorkerBatchFallbackAndPruneAndSanitize(t *testing.T) {
	ctx := context.Background()
	exec := newFakeOutboxExecutor()
	store := NewOutboxStore(exec)
	mem := NewMemorySink()
	sink := &poisonSink{badOp: "op-bad", inner: mem}
	cfg := DefaultRelayConfig()
	cfg.MaxRetries = 1
	cfg.PublishedTTL = time.Hour
	worker := NewRelayWorker(store, sink, "w1", cfg)

	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	_ = store.Record(ctx, makeTestEvent("op-good-1", "r1", now))
	_ = store.Record(ctx, makeTestEvent("op-bad", "r2", now.Add(time.Second)))
	_ = store.Record(ctx, makeTestEvent("op-good-2", "r3", now.Add(2*time.Second)))

	if err := worker.Step(ctx, now.Add(3*time.Second)); err != nil {
		t.Fatalf("Step failed: %v", err)
	}
	if got := len(mem.Events()); got != 2 {
		t.Fatalf("expected 2 good events published via fallback, got %d", got)
	}

	badPrep, _ := Prepare(makeTestEvent("op-bad", "r2", now.Add(time.Second)))
	badRow := exec.rows[badPrep.EventID]
	if badRow.status != "dead_letter" {
		t.Fatalf("expected bad event in dead_letter, got %s", badRow.status)
	}
	if strings.Contains(badRow.lastError, "secret-tok") || strings.Contains(badRow.lastError, "token=abc") {
		t.Fatalf("expected secrets redacted in last_error, got %q", badRow.lastError)
	}

	// Prune published rows older than PublishedTTL.
	if err := worker.Step(ctx, now.Add(2*time.Hour)); err != nil {
		t.Fatalf("prune Step failed: %v", err)
	}
	if len(exec.rows) != 1 {
		t.Fatalf("expected only dead_letter row remaining after prune, got %d rows", len(exec.rows))
	}
}
