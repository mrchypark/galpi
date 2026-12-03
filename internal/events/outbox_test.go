package events

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeOutboxExecutor struct{ rows map[string]string }

func newFakeOutboxExecutor() *fakeOutboxExecutor {
	return &fakeOutboxExecutor{rows: map[string]string{}}
}
func (f *fakeOutboxExecutor) Exec(_ context.Context, stmts []Statement) ([]ExecResult, error) {
	results := make([]ExecResult, 0, len(stmts))
	for _, st := range stmts {
		id := st.Args[0].(string)
		if _, exists := f.rows[id]; exists {
			results = append(results, ExecResult{})
			continue
		}
		f.rows[id] = st.Args[6].(string)
		results = append(results, ExecResult{RowsAffected: 1})
	}
	return results, nil
}
func (f *fakeOutboxExecutor) Query(_ context.Context, _ string, args ...any) ([][]any, error) {
	if digest, ok := f.rows[args[0].(string)]; ok {
		return [][]any{{digest}}, nil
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
