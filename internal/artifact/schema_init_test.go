package artifact

import (
	"context"
	"path/filepath"
	"testing"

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
