package artifact

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"github.com/mrchypark/rhiza"
)

func TestUploadGenerationAdvanceIsSharedMonotonicAndIdempotent(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	const advances = 32
	got := make(chan int64, advances)
	errs := make(chan error, advances)
	var wg sync.WaitGroup
	for i := 0; i < advances; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			generation, err := store.Advance(ctx, fmt.Sprintf("upload-generation-advance-%d", i))
			if err != nil {
				errs <- err
				return
			}
			got <- generation
		}(i)
	}
	wg.Wait()
	close(got)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	values := make([]int64, 0, advances)
	for generation := range got {
		values = append(values, generation)
	}
	if len(values) != advances {
		t.Fatalf("advances = %d, want %d", len(values), advances)
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	for i, generation := range values {
		if generation != int64(i+1) {
			t.Fatalf("generation %d = %d", i, generation)
		}
	}
	current, err := store.Generation(ctx)
	if err != nil || current != advances {
		t.Fatalf("generation = %d, %v", current, err)
	}
	retry, err := store.Advance(ctx, "upload-generation-advance-0")
	if err != nil || retry < 1 || retry > advances {
		t.Fatalf("idempotent retry = %d, %v", retry, err)
	}
	current, err = store.Generation(ctx)
	if err != nil || current != advances {
		t.Fatalf("generation after retry = %d, %v", current, err)
	}
}

func TestUploadGenerationGuardRejectsExpiredGenerationAndKeepsCASNoOp(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "upload-generation-head-schema", Statements: []rhiza.SQLStatement{
		{SQL: `CREATE TABLE upload_generation_head (id INTEGER PRIMARY KEY, value TEXT NOT NULL)`},
		{SQL: `INSERT INTO upload_generation_head VALUES(1,'empty')`},
	}}); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("create head: %+v %v", result, err)
	}
	first, err := store.Advance(ctx, "upload-generation-first")
	if err != nil {
		t.Fatal(err)
	}
	commit := rhiza.SQLStatement{SQL: `UPDATE upload_generation_head SET value=? WHERE id=1 AND value=?`, Args: []any{"first", "empty"}}
	if result, err := store.GuardedHeadCommit(ctx, "upload-generation-first-head", first, 0, commit); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("first guarded commit: %+v %v", result, err)
	}
	if _, err := store.Advance(ctx, "upload-generation-second"); err != nil {
		t.Fatal(err)
	}
	stale := rhiza.SQLStatement{SQL: `UPDATE upload_generation_head SET value=? WHERE id=1`, Args: []any{"stale"}}
	result, err := store.GuardedHeadCommit(ctx, "upload-generation-stale-head", first, 0, stale)
	if err != nil || result.Status != rhiza.MutationRejected || result.ErrorCode != rhiza.MutationErrorCodePreconditionFailed {
		t.Fatalf("stale guarded commit: %+v %v", result, err)
	}
	rows, err := index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT value FROM upload_generation_head`, Consistency: index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != "first" {
		t.Fatalf("head after rejected guard: %+v %v", rows, err)
	}
	noOp := rhiza.SQLStatement{SQL: `UPDATE upload_generation_head SET value=? WHERE id=1 AND value=?`, Args: []any{"ignored", "missing"}}
	result, err = store.GuardedHeadCommit(ctx, "upload-generation-cas-noop", first+1, 0, noOp)
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("guarded CAS no-op: %+v %v", result, err)
	}
	rows, err = index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT value FROM upload_generation_head`, Consistency: index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0][0] != "first" {
		t.Fatalf("head after CAS no-op: %+v %v", rows, err)
	}
}

func TestUploadGenerationConcurrentAdvanceAndGuard(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "upload-generation-race-head-schema", Statements: []rhiza.SQLStatement{
		{SQL: `CREATE TABLE upload_generation_race_head (id INTEGER PRIMARY KEY, value TEXT NOT NULL)`},
		{SQL: `INSERT INTO upload_generation_race_head VALUES(1,'empty')`},
	}}); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("create race head: %+v %v", result, err)
	}
	first, err := store.Advance(ctx, "upload-generation-race-first")
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var guard rhiza.ExecuteResponse
	var guardErr, advanceErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		guard, guardErr = store.GuardedHeadCommit(ctx, "upload-generation-race-guard", first, 0, rhiza.SQLStatement{SQL: `UPDATE upload_generation_race_head SET value='guarded' WHERE id=1`})
	}()
	go func() {
		defer wg.Done()
		<-start
		_, advanceErr = store.Advance(ctx, "upload-generation-race-second")
	}()
	close(start)
	wg.Wait()
	if advanceErr != nil || guardErr != nil {
		t.Fatalf("advance=%v guard=%v", advanceErr, guardErr)
	}
	if guard.Status != rhiza.MutationCommitted && (guard.Status != rhiza.MutationRejected || guard.ErrorCode != rhiza.MutationErrorCodePreconditionFailed) {
		t.Fatalf("guard status: %+v", guard)
	}
	current, err := store.Generation(ctx)
	if err != nil || current != first+1 {
		t.Fatalf("generation after race = %d, %v", current, err)
	}
	rows, err := index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT value FROM upload_generation_race_head`, Consistency: index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 {
		t.Fatalf("race head: %+v %v", rows, err)
	}
	if guard.Status == rhiza.MutationCommitted && rows.Rows[0][0] != "guarded" {
		t.Fatalf("committed guard did not update head: %+v", rows)
	}
	if guard.Status == rhiza.MutationRejected && rows.Rows[0][0] != "empty" {
		t.Fatalf("rejected guard updated head: %+v", rows)
	}
}

func TestUploadGenerationCompetingSweepersAdvanceOnce(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	const contenders = 8
	results := make(chan bool, contenders)
	errs := make(chan error, contenders)
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			advanced, err := store.AdvanceIfCurrent(ctx, fmt.Sprintf("generation-sweep-%d", i), 0)
			if err != nil {
				errs <- err
				return
			}
			results <- advanced
		}(i)
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	winners := 0
	for advanced := range results {
		if advanced {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("sweep winners=%d, want 1", winners)
	}
	generation, err := store.Generation(ctx)
	if err != nil || generation != 1 {
		t.Fatalf("generation=%d err=%v", generation, err)
	}
}

func TestUploadGenerationRejectsMalformedGeneration(t *testing.T) {
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	store, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	head := rhiza.SQLStatement{SQL: `SELECT 1`}
	for _, test := range []struct {
		name       string
		requestID  string
		generation int64
		window     int64
	}{
		{name: "empty request", generation: 0},
		{name: "negative generation", requestID: "bad-generation", generation: -1},
		{name: "negative window", requestID: "bad-window", window: -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := store.GuardedHeadCommit(ctx, test.requestID, test.generation, test.window, head)
			if !errors.Is(err, errInvalidUploadGeneration) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	if _, err := store.Advance(ctx, ""); !errors.Is(err, errInvalidUploadGeneration) {
		t.Fatalf("empty advance request = %v", err)
	}
}
