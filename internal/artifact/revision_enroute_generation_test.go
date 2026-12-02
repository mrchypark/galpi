package artifact

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestRevisionEnrouteGenerationUsesCurrentWindowAndFreshRetryKey(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionPendingRecoveryStore(t, objects)
	for i := 0; i < 3; i++ {
		if _, err := store.uploadGeneration.Advance(ctx, "sweep-generation-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	record := revisionPendingRecoveryRecord("enroute-retry")
	original := store.execute
	attempts := 0
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		attempts++
		if attempts == 1 {
			return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
		}
		return original(ctx, request)
	}
	id, err := store.Append(ctx, record, []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := store.Read(ctx, record.Workspace, record.Product, record.Document, id)
	if err != nil {
		t.Fatal(err)
	}
	generation, ok := revisionBodyGeneration(got.BodyKey)
	if !ok || generation != 3 || !strings.HasPrefix(got.BodyKey, "enroute/v1/3/"+revisionGenerationIdentity(got)+"/") {
		t.Fatalf("body key = %q, generation=%d ok=%v", got.BodyKey, generation, ok)
	}
	if current, err := store.uploadGeneration.Generation(ctx); err != nil || current != 3 {
		t.Fatalf("upload generation = %d, %v; append advanced it", current, err)
	}
	objects.mu.Lock()
	var keys []string
	for key := range objects.objects {
		if strings.HasPrefix(key, "enroute/v1/") {
			keys = append(keys, key)
		}
	}
	objects.mu.Unlock()
	if len(keys) != 2 || keys[0] == keys[1] {
		t.Fatalf("enroute attempt keys = %v", keys)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}

func TestRevisionEnrouteAppendReturnsConflictForStaleParent(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionPendingRecoveryStore(t, objects)
	first := revisionPendingRecoveryRecord("enroute-parent-first")
	head, err := store.Append(ctx, first, []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	stale := revisionPendingRecoveryRecord("enroute-parent-stale")
	stale.Parent = "not-" + head
	if _, err := store.Append(ctx, stale, []byte("stale")); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale parent append = %v, want conflict", err)
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("store remained uncertain after stale parent: %v", err)
	}
	got, err := store.Head(ctx, first.Workspace, first.Product, first.Document)
	if err != nil || got != head {
		t.Fatalf("head after stale parent = %q, %v", got, err)
	}
}

func TestRevisionEnrouteStaleRetryStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionPendingRecoveryStore(t, objects)
	attempts := 0
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		attempts++
		cancel()
		return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
	}
	if _, err := store.Append(ctx, revisionPendingRecoveryRecord("enroute-canceled"), []byte("body")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled stale retry = %v", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}
