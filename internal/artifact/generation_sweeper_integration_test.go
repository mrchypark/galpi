package artifact

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
)

// generationSweeperIntegrationObjects provides an in-memory object provider
// around the real Rhiza index. It can hold Delete at a defined point.
type generationSweeperIntegrationObjects struct {
	*revisionTestObjects
	listed        []revisionBodyMetadata
	delayedKey    string
	deleteStarted chan struct{}
	allowDelete   chan struct{}
	deleteOnce    sync.Once
}

func (o *generationSweeperIntegrationObjects) ListBodyMetadata(_ context.Context, _ string, _ int) ([]revisionBodyMetadata, string, error) {
	return append([]revisionBodyMetadata(nil), o.listed...), "", nil
}

func (o *generationSweeperIntegrationObjects) Delete(ctx context.Context, key string) error {
	if key == o.delayedKey {
		o.deleteOnce.Do(func() { close(o.deleteStarted) })
		select {
		case <-o.allowDelete:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return o.revisionTestObjects.Delete(ctx, key)
}

type generationSweeperIntegrationObservation struct{}

func (generationSweeperIntegrationObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func newGenerationSweeperIntegrationStore(t *testing.T, dir string, objects revisionObjects) (*rhizaStore, *revisionStore, *rhizaGenerationSweepState) {
	t.Helper()
	index, err := openRhizaStore(context.Background(), dir)
	if err != nil {
		t.Fatal(err)
	}
	revisions, err := newRevisionStore(context.Background(), index, objects)
	if err != nil {
		_ = index.Close()
		t.Fatal(err)
	}
	state, err := newRhizaGenerationSweepState(index)
	if err != nil {
		_ = index.Close()
		t.Fatal(err)
	}
	return index, revisions, state
}

func generationSweeperIntegrationKey(t *testing.T, generation int64, operation string) string {
	t.Helper()
	record := revision.RevisionRecord{
		Workspace: "w", Product: "artifact:c", Document: "d", Operation: operation,
		BodyHash: revisionHash([]byte(operation)),
	}
	key, err := newGeneratedRevisionBodyObjectKey(generation, record)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func advanceGenerationIntegration(t *testing.T, generation *uploadGenerationStore, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := generation.Advance(context.Background(), "generation-sweeper-integration-advance-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGenerationSweeperIntegrationKeepsConcurrentWriteDuringDelayedDelete(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "rhiza")
	objects := &generationSweeperIntegrationObjects{
		revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}},
		deleteStarted:       make(chan struct{}),
		allowDelete:         make(chan struct{}),
	}
	index, revisions, state := newGenerationSweeperIntegrationStore(t, dir, objects)
	defer index.Close()

	orphan := generationSweeperIntegrationKey(t, 0, "orphan")
	if err := objects.PutIfAbsent(ctx, orphan, []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	objects.listed = []revisionBodyMetadata{{Key: orphan}}
	objects.delayedKey = orphan
	advanceGenerationIntegration(t, revisions.uploadGeneration, 5)

	sweeper, err := newGenerationSweeper(objects, objects, state, generationSweeperIntegrationObservation{}, func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	type sweepOutcome struct {
		result generationSweepResult
		err    error
	}
	done := make(chan sweepOutcome, 1)
	go func() {
		result, err := sweeper.Sweep(ctx, "", 1)
		done <- sweepOutcome{result: result, err: err}
	}()
	select {
	case <-objects.deleteStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("sweeper did not reach delayed delete")
	}

	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "new", Operation: "concurrent", Action: "artifact.write", Actor: "tester"}
	if _, err := revisions.Append(ctx, record, []byte("concurrent body")); err != nil {
		t.Fatalf("commit concurrent revision: %v", err)
	}
	_, committed, _, err := revisions.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil {
		t.Fatalf("read concurrent revision: %v", err)
	}
	close(objects.allowDelete)
	outcome := <-done
	if outcome.err != nil || outcome.result.Deleted != 1 {
		t.Fatalf("sweep result=%+v err=%v", outcome.result, outcome.err)
	}
	if _, err := objects.Get(ctx, orphan); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("orphan remains after delayed delete: %v", err)
	}
	if body, err := objects.Get(ctx, committed.BodyKey); err != nil || string(body) != "concurrent body" {
		t.Fatalf("concurrent body=%q err=%v", body, err)
	}
	snapshot, err := state.Snapshot(ctx, committed.BodyKey)
	if err != nil || !snapshot.Referenced {
		t.Fatalf("concurrent reference snapshot=%+v err=%v", snapshot, err)
	}
}

func TestGenerationSweeperIntegrationRetriesAfterRecoveryFailureAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "rhiza")
	objects := &generationSweeperIntegrationObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	index, revisions, state := newGenerationSweeperIntegrationStore(t, dir, objects)

	orphan := generationSweeperIntegrationKey(t, 0, "recovery-failure")
	if err := objects.PutIfAbsent(ctx, orphan, []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	objects.listed = []revisionBodyMetadata{{Key: orphan}}
	advanceGenerationIntegration(t, revisions.uploadGeneration, 5)
	sweeper, err := newGenerationSweeper(objects, objects, state, generationSweeperIntegrationObservation{}, func(context.Context, string) error {
		return errors.New("recovery check failed")
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sweeper.Sweep(ctx, "", 1); err == nil {
		t.Fatal("sweeper accepted a failed recovery check")
	}
	if _, err := objects.Get(ctx, orphan); err != nil {
		t.Fatalf("recovery failure deleted body: %v", err)
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}

	index, _, state = newGenerationSweeperIntegrationStore(t, dir, objects)
	defer index.Close()
	sweeper, err = newGenerationSweeper(objects, objects, state, generationSweeperIntegrationObservation{}, func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 1)
	if err != nil || result.Deleted != 1 {
		t.Fatalf("retry after restart=%+v err=%v", result, err)
	}
	if _, err := objects.Get(ctx, orphan); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("orphan remains after restart retry: %v", err)
	}
}
