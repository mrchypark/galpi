package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

func TestArtifactReleaseStoreRhizaActivationRetryRollbackAndABA(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	artifacts := artifactStore{index: index}
	first, err := artifacts.append(ctx, "w", "pages", "home", "", "artifact-1", "alice", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := artifacts.append(ctx, "w", "pages", "home", first, "artifact-2", "alice", []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifacts, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: first}}}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r2", References: []ArtifactReleaseReference{{Name: "home", Revision: second}}}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r3", References: []ArtifactReleaseReference{{Name: "home", Revision: second}}}); err != nil {
		t.Fatal(err)
	}
	ids, next, err := store.ListReleaseIDs(ctx, "w", "pages", "", 2)
	if err != nil || strings.Join(ids, ",") != "r1,r2" || next != "r2" {
		t.Fatalf("first release page=%v next=%q err=%v", ids, next, err)
	}
	ids, next, err = store.ListReleaseIDs(ctx, "w", "pages", next, 2)
	if err != nil || strings.Join(ids, ",") != "r3" || next != "" {
		t.Fatalf("second release page=%v next=%q err=%v", ids, next, err)
	}
	a1, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "activate-r1")
	if err != nil || a1.Generation != 1 {
		t.Fatalf("activate r1: %+v %v", a1, err)
	}
	retry, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "activate-r1")
	if err != nil || retry != a1 {
		t.Fatalf("duplicate request: %+v %v", retry, err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r2", 0, "activate-r1"); err == nil {
		t.Fatal("operation reused a pending key with different payload")
	}
	a2, err := store.ActivateRelease(ctx, "w", "pages", "r2", a1.Generation, "activate-r2")
	if err != nil || a2.Generation != 2 {
		t.Fatalf("activate r2: %+v %v", a2, err)
	}
	rollback, err := store.ActivateRelease(ctx, "w", "pages", "r1", a2.Generation, "rollback-r1")
	if err != nil || rollback.Generation != 3 {
		t.Fatalf("rollback: %+v %v", rollback, err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r2", a1.Generation, "stale-after-aba"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("ABA activation accepted: %v", err)
	}
	digest, err := releaseRequestDigest(releaseRequestIntent{Kind: releaseRequestKindActivate, Workspace: "w", Collection: "pages", BusinessID: "stale-after-aba", ReleaseID: "r2", ExpectedGeneration: a1.Generation})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT intent_digest,outcome FROM galpi_release_request WHERE kind=? AND workspace=? AND collection=? AND business_id=?`, Args: []any{releaseRequestKindActivate, "w", "pages", "stale-after-aba"}, Consistency: store.index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 || rows.Rows[0][0] != digest || rows.Rows[0][1] != releaseRequestConflict {
		t.Fatalf("stale CAS ledger=%+v err=%v", rows.Rows, err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r2", a1.Generation, "stale-after-aba"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale CAS retry accepted: %v", err)
	}
	active, err := store.ActiveRelease(ctx, "w", "pages")
	if err != nil || active.ReleaseID != "r1" || active.Generation != 3 {
		t.Fatalf("active: %+v %v", active, err)
	}
	history, err := store.ActivationHistory(ctx, "w", "pages")
	if err != nil || len(history) != 3 || history[2] != rollback {
		t.Fatalf("history: %+v %v", history, err)
	}
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		keys, err := objects.List(ctx, kind)
		if err != nil || len(keys) != 0 {
			t.Fatalf("new release write journal %s=%v err=%v", kind, keys, err)
		}
	}
}

func TestArtifactReleaseLedgerKeepsNoOpConflictAfterLaterStateChanges(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "later", 0, "later-operation"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("missing release activation=%v", err)
	}
	if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "later", References: []ArtifactReleaseReference{}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "later", 0, "later-operation"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("replayed no-op became successful: %v", err)
	}
}

func TestArtifactReleaseLedgerChangedIntentUsesConflictWithoutReceiptFingerprint(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two"} {
		if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: id, References: []ArtifactReleaseReference{}}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := store.ActivateRelease(ctx, "w", "pages", "one", 0, "same-operation")
	if err != nil || first.Generation != 1 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "two", 0, "same-operation"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("changed intent=%v", err)
	}
}

func TestArtifactReleaseLedgerReturnsSameActivationAcrossNodeAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "rhiza")
	db, err := openRhizaStore(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	firstIndex, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	first, err := newArtifactReleaseStore(ctx, artifactStore{index: firstIndex}, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{}}); err != nil {
		t.Fatal(err)
	}
	secondIndex, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	second, err := newArtifactReleaseStore(ctx, artifactStore{index: secondIndex}, db)
	if err != nil {
		t.Fatal(err)
	}
	want, err := first.ActivateRelease(ctx, "w", "pages", "r1", 0, "cross-node")
	if err != nil || want.Generation != 1 {
		t.Fatalf("first activation=%+v err=%v", want, err)
	}
	if got, err := second.ActivateRelease(ctx, "w", "pages", "r1", 0, "cross-node"); err != nil || got != want {
		t.Fatalf("second activation=%+v want=%+v err=%v", got, want, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = openRhizaStore(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	restartedIndex, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := newArtifactReleaseStore(ctx, artifactStore{index: restartedIndex}, db)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := restarted.ActivateRelease(ctx, "w", "pages", "r1", 0, "cross-node"); err != nil || got != want {
		t.Fatalf("restart activation=%+v want=%+v err=%v", got, want, err)
	}
}

func TestReleaseIdenticalPendingRequestOnAnotherVoterIsRetryable(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	idx, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db)
	if err != nil {
		t.Fatal(err)
	}
	pending, data := pendingReleaseForTest(t, "w", "c", artifactReleaseManifest{ID: "release", References: []ArtifactReleaseReference{}})
	key := revisionHash([]byte(pending.Request.RequestID))
	if err := objects.PutIfAbsent(ctx, artifactReleasePendingKind+"/"+key, data); err != nil {
		t.Fatal(err)
	}
	pending.NodeID = "other-voter"
	_, err = store.executeConfirmed(ctx, pending)
	if err == nil || errors.Is(err, errRevisionConflict) {
		t.Fatalf("identical in-flight retry should be transient, not a conflict: %v", err)
	}
}

func TestArtifactReleaseStoreRejectsInvalidReferences(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "bad", References: []ArtifactReleaseReference{{Name: "home", Revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}})
	if !errors.Is(err, errRevisionNotFound) {
		t.Fatalf("missing reference: %v", err)
	}
	_, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "bad-scope", References: []ArtifactReleaseReference{{Name: "bad:name", Revision: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}})
	if err == nil {
		t.Fatal("invalid reference accepted")
	}
}

func TestArtifactReleaseStoreRequiresConfirmedResolveAfterExecuteError(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	artifacts := artifactStore{index: index}
	revision, err := artifacts.append(ctx, "w", "pages", "home", "", "artifact-1", "alice", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifacts, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: revision}}}); err != nil {
		t.Fatal(err)
	}
	actualExecute := store.execute
	actualResolve := store.resolve
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		response, err := actualExecute(ctx, request)
		if err != nil {
			return response, err
		}
		return response, errors.New("before acknowledgement")
	}
	store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "after-error"); err == nil {
		t.Fatal("unconfirmed mutation was accepted")
	}
	store.execute = actualExecute
	store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteRetained, Durability: network.ResolveExecuteDurabilityConfirmed, Receipt: &rhiza.MutationReceipt{Status: rhiza.MutationCommitted}}, nil
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "after-error"); err != nil {
		t.Fatalf("safe retry did not recover: %v", err)
	}
	store.resolve = actualResolve
	if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r2", References: []ArtifactReleaseReference{{Name: "home", Revision: revision}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadRelease(ctx, "w", "pages", "r2"); err != nil {
		t.Fatalf("read release: %v", err)
	}
	if _, err := store.ReadRelease(ctx, "w", "pages", "missing"); !errors.Is(err, errRevisionNotFound) {
		t.Fatalf("missing release: %v", err)
	}
	if _, err := store.ActiveRelease(ctx, "w", "other"); !errors.Is(err, errRevisionNotFound) {
		t.Fatalf("missing active release: %v", err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "pages", "r1", int64(^uint64(0)>>1), "overflow"); err == nil {
		t.Fatal("generation overflow accepted")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openRhizaStore(ctx, filepath.Join(filepath.Dir(db.dir), filepath.Base(db.dir)))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedStore, err := newArtifactReleaseStore(ctx, artifacts, reopened)
	if err != nil {
		t.Fatalf("reopen after resolved mutation: %v", err)
	}
	if _, err := reopenedStore.ActiveRelease(ctx, "w", "pages"); err != nil {
		t.Fatalf("read after reopen: %v", err)
	}
}

func TestArtifactReleaseRecoversUnacknowledgedActivationAfterRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "rhiza")
	cfg, err := rhizaConfigForPaths(dir, filepath.Join(root, "archive"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	db, err := openRhizaConfigured(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	artifacts := artifactStore{index: index}
	revision, err := artifacts.append(ctx, "w", "pages", "home", "", "write", "alice", []byte("body"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifacts, db)
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: revision}}})
	if err != nil {
		t.Fatal(err)
	}
	execute := store.execute
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		result, err := execute(ctx, request)
		if err != nil {
			return result, err
		}
		return result, errors.New("acknowledgement lost")
	}
	if activation, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "activation"); err != nil || activation.Generation != 1 {
		t.Fatalf("confirm lost acknowledgement activation=%+v err=%v", activation, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	db, err = openRhizaConfigured(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err = newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err = newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatalf("recover activation: %v", err)
	}
	active, err := store.ActiveRelease(ctx, "w", "pages")
	if err != nil || active.ReleaseID != "r1" || active.Generation != 1 {
		t.Fatalf("active=%+v err=%v", active, err)
	}
	retry, err := store.ActivateRelease(ctx, "w", "pages", "r1", 0, "activation")
	if err != nil || retry.Generation != 1 {
		t.Fatalf("retry=%+v err=%v", retry, err)
	}
	history, err := store.ActivationHistory(ctx, "w", "pages")
	if err != nil || len(history) != 1 {
		t.Fatalf("history=%+v err=%v", history, err)
	}
}
