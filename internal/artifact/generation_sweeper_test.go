package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type generationSweepObjects struct {
	mu      sync.Mutex
	keys    []revisionBodyMetadata
	deleted map[string]int
	fail    error
}
type generationSweepPagedObjects struct {
	generationSweepObjects
	pages [][]revisionBodyMetadata
}

type countingGenerationSweepState struct {
	generationSweepState
	historyScans  int
	keys          [][]string
	beforeRefresh chan struct{}
	allowRefresh  <-chan struct{}
}

func (s *countingGenerationSweepState) Snapshots(ctx context.Context, keys []string) (map[string]generationSweepSnapshot, error) {
	s.historyScans++
	s.keys = append(s.keys, append([]string(nil), keys...))
	if s.historyScans == 2 && s.beforeRefresh != nil {
		close(s.beforeRefresh)
		<-s.allowRefresh
	}
	return s.generationSweepState.Snapshots(ctx, keys)
}

func (o *generationSweepPagedObjects) ListBodyMetadata(_ context.Context, cursor string, _ int) ([]revisionBodyMetadata, string, error) {
	page := 0
	if cursor != "" {
		page = 1
	}
	next := ""
	if page+1 < len(o.pages) {
		next = "provider-page-2"
	}
	return append([]revisionBodyMetadata(nil), o.pages[page]...), next, nil
}

func (o *generationSweepObjects) ListBodyMetadata(_ context.Context, _ string, _ int) ([]revisionBodyMetadata, string, error) {
	return append([]revisionBodyMetadata(nil), o.keys...), "", nil
}
func (o *generationSweepObjects) Delete(_ context.Context, key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.fail != nil {
		return o.fail
	}
	if o.deleted == nil {
		o.deleted = map[string]int{}
	}
	o.deleted[key]++
	return nil
}

type generationSweepTestObservation struct {
	mu     sync.Mutex
	now    time.Time
	first  map[string]time.Time
	mature bool
	err    error
}

func (o *generationSweepTestObservation) Mature(_ context.Context, key string, retention time.Duration) (bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.err != nil {
		return false, o.err
	}
	if o.mature {
		return true, nil
	}
	if o.first == nil {
		o.first = map[string]time.Time{}
	}
	if first, ok := o.first[key]; ok && o.now.Sub(first) >= retention {
		o.mature = true
		return true, nil
	}
	o.first[key] = o.now
	return false, nil
}

func newGenerationSweepRhiza(t *testing.T) (*rhizaStore, *uploadGenerationStore, *rhizaGenerationSweepState) {
	t.Helper()
	index, err := openRhizaStore(context.Background(), filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	if _, err := newRevisionStore(context.Background(), index, &revisionTestObjects{objects: map[string][]byte{}}); err != nil {
		t.Fatal(err)
	}
	generation, err := newUploadGenerationStore(context.Background(), index)
	if err != nil {
		t.Fatal(err)
	}
	state, err := newRhizaGenerationSweepState(index)
	if err != nil {
		t.Fatal(err)
	}
	return index, generation, state
}
func generationSweepKey(t *testing.T, generation int64, operation string) string {
	t.Helper()
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: operation, BodyHash: fmt.Sprintf("%064x", len(operation))}
	key, err := newGeneratedRevisionBodyObjectKey(generation, record)
	if err != nil {
		t.Fatal(err)
	}
	return key
}
func advanceGeneration(t *testing.T, s *uploadGenerationStore, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := s.Advance(context.Background(), fmt.Sprintf("sweep-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGenerationSweeperProtectsHistoricAndWindowKeys(t *testing.T) {
	ctx := context.Background()
	index, generation, state := newGenerationSweepRhiza(t)
	key := generationSweepKey(t, 0, "historic")
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "historic", BodyKey: key, BodyHash: revisionStoredKeyHash(key)}
	raw, _ := json.Marshal(record)
	id := revisionHash(raw)
	if r, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "sweep-historic", SQL: "INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)", Args: []any{"w", "artifact:c", "d", id, "", "historic", string(raw)}}); err != nil || r.Status != rhiza.MutationCommitted {
		t.Fatalf("history=%+v %v", r, err)
	}
	advanceGeneration(t, generation, 5)
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: key}, {Key: generationSweepKey(t, 3, "window")}}}
	observation := &generationSweepTestObservation{now: time.Now()}
	sweeper, err := newGenerationSweeper(objects, objects, state, observation, func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 0 || !result.Advanced {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}

func TestGenerationSweeperUsesRetentionRecoveryAndLateReference(t *testing.T) {
	ctx := context.Background()
	index, generation, state := newGenerationSweepRhiza(t)
	key := generationSweepKey(t, 0, "orphan")
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: key}}, fail: errors.New("temporary")}
	obs := &generationSweepTestObservation{now: time.Unix(1, 0)}
	sweeper, _ := newGenerationSweeper(objects, objects, state, obs, func(context.Context, string) error { return errors.New("recovery unknown") })
	advanceGeneration(t, generation, 5)
	if r, err := sweeper.Sweep(ctx, "", 1); err != nil || r.Deleted != 0 {
		t.Fatalf("first=%+v %v", r, err)
	}
	obs.now = obs.now.Add(7 * time.Hour)
	if _, err := sweeper.Sweep(ctx, "", 1); err == nil {
		t.Fatal("accepted unproven recovery")
	}
	sweeper.recovery = func(context.Context, string) error { return nil }
	if r, err := sweeper.Sweep(ctx, "", 1); err == nil || r.Deleted != 0 {
		t.Fatalf("delete retry=%+v %v", r, err)
	}
	objects.fail = nil
	sweeper.recovery = func(context.Context, string) error {
		record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "late", BodyKey: key, BodyHash: revisionStoredKeyHash(key)}
		raw, _ := json.Marshal(record)
		_, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "sweep-late", SQL: "INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)", Args: []any{"w", "artifact:c", "d", revisionHash(raw), "", "late", string(raw)}})
		return err
	}
	if r, err := sweeper.Sweep(ctx, "", 1); err != nil || r.Deleted != 0 {
		t.Fatalf("late reference=%+v %v", r, err)
	}
}

func TestGenerationSweeperBatchesHistoryScansAndRevalidatesAfterRecovery(t *testing.T) {
	ctx := context.Background()
	index, generation, state := newGenerationSweepRhiza(t)
	first := generationSweepKey(t, 0, "first")
	second := generationSweepKey(t, 0, "second")
	advanceGeneration(t, generation, 5)
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: first}, {Key: second}}}
	allowRefresh := make(chan struct{})
	countingState := &countingGenerationSweepState{generationSweepState: state, beforeRefresh: make(chan struct{}), allowRefresh: allowRefresh}
	recoveries := 0
	sweeper, err := newGenerationSweeper(objects, objects, countingState, &generationSweepTestObservation{mature: true}, func(context.Context, string) error {
		recoveries++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	type sweepOutcome struct {
		result generationSweepResult
		err    error
	}
	done := make(chan sweepOutcome, 1)
	go func() {
		result, err := sweeper.Sweep(ctx, "", 2)
		done <- sweepOutcome{result: result, err: err}
	}()
	select {
	case <-countingState.beforeRefresh:
	case <-time.After(5 * time.Second):
		t.Fatal("sweeper did not begin post-fence revalidation")
	}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "late", BodyKey: first, BodyHash: revisionStoredKeyHash(first)}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "sweep-batched-late-reference", SQL: "INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)", Args: []any{"w", "artifact:c", "d", revisionHash(raw), "", record.Operation, string(raw)}}); err != nil {
		t.Fatal(err)
	}
	close(allowRefresh)
	var outcome sweepOutcome
	select {
	case outcome = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("sweeper did not complete post-fence revalidation")
	}
	result := outcome.result
	err = outcome.err
	if err != nil || recoveries != 2 || result.Deleted != 1 || objects.deleted[first] != 0 || objects.deleted[second] != 1 {
		t.Fatalf("result=%+v recoveries=%d deleted=%v err=%v", result, recoveries, objects.deleted, err)
	}
	if countingState.historyScans != 2 || len(countingState.keys) != 2 || len(countingState.keys[0]) != 2 || len(countingState.keys[1]) != 2 {
		t.Fatalf("history scans=%d keys=%v", countingState.historyScans, countingState.keys)
	}
}

type providerObservationBackend struct {
	mu       sync.Mutex
	body     []byte
	token    string
	modified time.Time
	now      time.Time
}

func (b *providerObservationBackend) load(context.Context) (sweepObservation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.token == "" {
		return sweepObservation{}, errSweepObservationNotFound
	}
	return sweepObservation{Body: bytes.Clone(b.body), Token: b.token, ModifiedAt: b.modified}, nil
}
func (b *providerObservationBackend) store(_ context.Context, token string, body []byte) (sweepObservation, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if token != b.token {
		return sweepObservation{}, errSweepObservationConflict
	}
	b.body = bytes.Clone(body)
	b.token = fmt.Sprintf("v%d", len(b.token)+1)
	b.modified = b.now
	return sweepObservation{Body: bytes.Clone(body), Token: b.token, ModifiedAt: b.modified}, nil
}
func TestProviderGenerationSweepObservationUsesOnlyProviderTime(t *testing.T) {
	key := generationSweepKey(t, 0, "provider")
	backend := &providerObservationBackend{now: time.Unix(1, 0)}
	observation := providerGenerationSweepObservation{open: func(string) (*sweepObservationStore, error) { return &sweepObservationStore{backend: backend}, nil }}
	if mature, err := observation.Mature(context.Background(), key, generationSweepRetention); err != nil || mature {
		t.Fatalf("first mature=%t err=%v", mature, err)
	}
	for range 5 {
		backend.now = backend.now.Add(time.Hour)
		if mature, err := observation.Mature(context.Background(), key, generationSweepRetention); err != nil || mature {
			t.Fatalf("early mature=%t err=%v", mature, err)
		}
	}
	backend.now = backend.now.Add(time.Hour)
	if mature, err := observation.Mature(context.Background(), key, generationSweepRetention); err != nil || !mature {
		t.Fatalf("mature=%t err=%v", mature, err)
	}
}
func TestProviderGenerationSweepObservationResumesInterruptedCreate(t *testing.T) {
	key := generationSweepKey(t, 0, "resume")
	backend := &providerObservationBackend{now: time.Unix(1, 0)}
	store := &sweepObservationStore{backend: backend}
	// This is the durable first CAS after a crash before the second CAS.
	if _, err := store.CompareAndSwap(context.Background(), "", generationSweepObservationBody(providerGenerationSweepRecord{Key: key})); err != nil {
		t.Fatal(err)
	}
	backend.now = backend.now.Add(7 * time.Hour)
	observation := providerGenerationSweepObservation{open: func(string) (*sweepObservationStore, error) { return store, nil }}
	if mature, err := observation.Mature(context.Background(), key, generationSweepRetention); err != nil || mature {
		t.Fatalf("resume mature=%t err=%v", mature, err)
	}
	backend.now = backend.now.Add(7 * time.Hour)
	if mature, err := observation.Mature(context.Background(), key, generationSweepRetention); err != nil || !mature {
		t.Fatalf("resumed maturity=%t err=%v", mature, err)
	}
}
func TestGenerationSweeperRequiresDependencies(t *testing.T) {
	if _, err := newGenerationSweeper(nil, nil, nil, nil, nil); err == nil {
		t.Fatal("accepted missing dependencies")
	}
}

func TestGenerationSweeperRetiresUploadBeforeCheckingMarker(t *testing.T) {
	ctx := context.Background()
	_, generation, state := newGenerationSweepRhiza(t)
	key := generationSweepKey(t, 0, "paused-writer")
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: key}}}
	checks := 0
	check := func(ctx context.Context, _ string) error {
		checks++
		current, err := generation.Generation(ctx)
		if err != nil || !generationSweepOldEnough(0, current) {
			t.Fatalf("marker checked before generation retirement: generation=%d err=%v", current, err)
		}
		result, err := generation.GuardedHeadCommit(ctx, "late-paused-writer", 0, revisionGenerationWindow, rhiza.SQLStatement{SQL: "UPDATE galpi_upload_generation SET generation=generation WHERE id=1"})
		if err != nil || !revisionGenerationRejected(result) {
			t.Fatalf("retired writer admitted: status=%s err=%v", result.Status, err)
		}
		return nil
	}
	sweeper, err := newGenerationSweeper(objects, objects, state, &generationSweepTestObservation{mature: true}, check)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		result, err := sweeper.Sweep(ctx, "", 1)
		if err != nil || !result.Advanced || result.Deleted != 0 || checks != 0 {
			t.Fatalf("generation advance %d: %+v checks=%d err=%v", i, result, checks, err)
		}
	}
	result, err := sweeper.Sweep(ctx, "", 1)
	if err != nil || result.Deleted != 1 || checks != 1 {
		t.Fatalf("retired sweep: %+v checks=%d err=%v", result, checks, err)
	}
}

func TestGenerationSweeperAdvancesOnceAndRecoversFutureGeneration(t *testing.T) {
	ctx := context.Background()
	_, generation, state := newGenerationSweepRhiza(t)
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: generationSweepKey(t, 0, "one")}, {Key: generationSweepKey(t, 0, "two")}, {Key: generationSweepKey(t, 0, "three")}}}
	obs := &generationSweepTestObservation{now: time.Now()}
	sweeper, _ := newGenerationSweeper(objects, objects, state, obs, func(context.Context, string) error { return nil })
	if result, err := sweeper.Sweep(ctx, "", 100); err != nil || !result.Advanced {
		t.Fatalf("advance result=%+v err=%v", result, err)
	}
	current, err := generation.Generation(ctx)
	if err != nil || current != 1 {
		t.Fatalf("generation=%d err=%v", current, err)
	}
	key := generationSweepKey(t, 3, "future")
	objects.keys = []revisionBodyMetadata{{Key: key}}
	obs.mature = true
	for want := int64(2); want <= 6; want++ {
		result, err := sweeper.Sweep(ctx, "", 100)
		if err != nil || result.Deleted != 0 || !result.Advanced {
			t.Fatalf("future generation advance to %d: %+v %v", want, result, err)
		}
		current, err = generation.Generation(ctx)
		if err != nil || current != want {
			t.Fatalf("generation=%d want=%d err=%v", current, want, err)
		}
	}
	if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 1 || objects.deleted[key] != 1 {
		t.Fatalf("future orphan collection: %+v %v", result, err)
	}
}

func TestGenerationSweeperDoesNotAdvanceForReferencedFutureBody(t *testing.T) {
	ctx := context.Background()
	index, generation, state := newGenerationSweepRhiza(t)
	key := generationSweepKey(t, 3, "future-reference")
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "future-reference", BodyKey: key, BodyHash: revisionStoredKeyHash(key)}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	_, err = index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "future-reference", SQL: "INSERT INTO operable_revision_history(workspace,product,document,revision,parent,operation,record) VALUES(?,?,?,?,?,?,?)", Args: []any{"w", "artifact:c", "d", revisionHash(raw), "", record.Operation, string(raw)}})
	if err != nil {
		t.Fatal(err)
	}
	objects := &generationSweepObjects{keys: []revisionBodyMetadata{{Key: key}}}
	sweeper, err := newGenerationSweeper(objects, objects, state, &generationSweepTestObservation{mature: true}, func(context.Context, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 1)
	current, generationErr := generation.Generation(ctx)
	if err != nil || generationErr != nil || result.Advanced || result.Deleted != 0 || current != 0 {
		t.Fatalf("referenced future body: result=%+v generation=%d err=%v generationErr=%v", result, current, err, generationErr)
	}
}

func TestGenerationSweeperAdvancesOnceAfterMultiPageCycle(t *testing.T) {
	ctx := context.Background()
	_, generation, state := newGenerationSweepRhiza(t)
	objects := &generationSweepPagedObjects{pages: [][]revisionBodyMetadata{
		{{Key: generationSweepKey(t, 0, "page-one")}},
		{{Key: generationSweepKey(t, 0, "page-two")}},
	}}
	obs := &generationSweepTestObservation{now: time.Now()}
	sweeper, _ := newGenerationSweeper(objects, objects, state, obs, func(context.Context, string) error { return nil })
	first, err := sweeper.Sweep(ctx, "", 1)
	if err != nil || first.Advanced || first.NextCursor == "" {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := sweeper.Sweep(ctx, first.NextCursor, 1)
	if err != nil || !second.Advanced || second.NextCursor != "" {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	current, err := generation.Generation(ctx)
	if err != nil || current != 1 {
		t.Fatalf("generation=%d err=%v", current, err)
	}
}
