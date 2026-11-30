package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

type releaseLostAckObjects struct {
	revisionObjects
	lost bool
}

func (o *releaseLostAckObjects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	err := o.revisionObjects.PutIfAbsent(ctx, key, data)
	if err == nil && !o.lost && strings.HasPrefix(key, artifactReleasePendingKind+"/") {
		o.lost = true
		return errors.New("object-store acknowledgement lost")
	}
	return err
}

type releaseTransientPutObjects struct {
	revisionObjects
	failures int
}

func (o *releaseTransientPutObjects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, artifactReleasePendingKind+"/") && o.failures > 0 {
		o.failures--
		return errors.New("temporary object-store failure")
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, data)
}

func releaseRecoveryStore(index *revisionStore, objects revisionObjects, resolve func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)) *artifactReleaseStore {
	return &artifactReleaseStore{
		artifacts: artifactStore{index: index},
		index:     index.index,
		objects:   objects,
		nodeID:    rhizaNodeID,
		execute:   index.index.db.Execute,
		resolve:   resolve,
	}
}

func pendingReleaseForTest(t *testing.T, workspace, collection string, release artifactReleaseManifest) (pendingArtifactRelease, []byte) {
	t.Helper()
	canonical, manifest, err := canonicalRelease(workspace, collection, release)
	if err != nil {
		t.Fatal(err)
	}
	pending := pendingArtifactRelease{
		NodeID:     rhizaNodeID,
		Workspace:  workspace,
		Collection: collection,
		ReleaseID:  canonical.ID,
		Manifest:   manifest,
	}
	pending.Request = rhiza.ExecuteRequest{
		RequestID: artifactReleaseRequestID("create", workspace, collection, canonical.ID),
		SQL:       `INSERT INTO operable_artifact_release(workspace,collection,id,manifest) VALUES(?,?,?,?) ON CONFLICT(workspace,collection,id) DO NOTHING`,
		Args:      []any{workspace, collection, canonical.ID, manifest},
	}
	data, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	return pending, data
}

func TestArtifactReleaseRecoveryReplaysExpiredDurableIntentAfterLostPutAck(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := &revisionTestObjects{objects: map[string][]byte{}}
	objects := &releaseLostAckObjects{revisionObjects: base}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	executed := false
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		executed = true
		return rhiza.ExecuteResponse{}, errors.New("must not execute after a lost object acknowledgement")
	}
	if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "lost-ack", References: []ArtifactReleaseReference{}}); err == nil {
		t.Fatal("accepted a lost durable-intent acknowledgement")
	}
	if executed {
		t.Fatal("executed after the durable intent acknowledgement was lost")
	}
	restartedIndex, err := newRevisionStore(ctx, db, base)
	if err != nil {
		t.Fatal(err)
	}
	restarted := releaseRecoveryStore(restartedIndex, base, func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	})
	if err := restarted.recoverDurable(ctx); err != nil {
		t.Fatalf("recover durable intent with expired receipt: %v", err)
	}
	release, err := restarted.ReadRelease(ctx, "w", "pages", "lost-ack")
	if err != nil || release.References == nil || len(release.References) != 0 {
		t.Fatalf("recovered release=%+v err=%v", release, err)
	}
}

func TestArtifactReleaseStoreRetriesAbsentPendingIntentBeforeExecute(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := &revisionTestObjects{objects: map[string][]byte{}}
	objects := &releaseTransientPutObjects{revisionObjects: base, failures: 2}
	index, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	execute := store.execute
	executions := 0
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		executions++
		return execute(ctx, request)
	}
	if _, err := store.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "retry-put", References: []ArtifactReleaseReference{}}); err == nil {
		t.Fatal("accepted an absent durable intent")
	}
	if executions != 0 {
		t.Fatalf("executed before durable intent: %d", executions)
	}
	if _, err := store.ReadRelease(ctx, "w", "pages", "retry-put"); err == nil {
		t.Fatal("recovered before the second durable intent write")
	}
	if executions != 0 {
		t.Fatalf("executed during transient durable intent failure: %d", executions)
	}
	release, err := store.ReadRelease(ctx, "w", "pages", "retry-put")
	if err != nil || release.References == nil || len(release.References) != 0 {
		t.Fatalf("recovered release=%+v err=%v", release, err)
	}
	if executions != 1 {
		t.Fatalf("executed durable request %d times", executions)
	}
	if _, err := store.ReadRelease(ctx, "w", "pages", "retry-put"); err != nil {
		t.Fatal(err)
	}
	if executions != 1 {
		t.Fatalf("re-executed resolved request: %d", executions)
	}
}

func TestArtifactReleaseRecoveryExpiredReceiptUsesCanonicalState(t *testing.T) {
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
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db); err != nil {
		t.Fatal(err)
	}
	pending, data := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "committed", References: []ArtifactReleaseReference{}})
	key := artifactReleasePendingKind + "/" + revisionHash([]byte(pending.Request.RequestID))
	if err := objects.PutIfAbsent(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	if result, err := db.db.Execute(ctx, pending.Request); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("commit before lost receipt: %+v %v", result, err)
	}
	index.index.local = false
	restarted := releaseRecoveryStore(index, objects, func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	})
	if err := restarted.recoverDurable(ctx); err != nil {
		t.Fatalf("recover committed expired request: %v", err)
	}
	receiptKey := revisionHash([]byte(pending.Request.RequestID))
	if _, found, err := journalReceipt(ctx, index.index, artifactReleasePendingKind, receiptKey); err != nil || !found {
		t.Fatalf("missing durable resolution receipt: found=%v err=%v", found, err)
	}
}

func TestArtifactReleaseRecoveryExpiredReceiptRejectsRealCollision(t *testing.T) {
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
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db); err != nil {
		t.Fatal(err)
	}
	pending, data := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "collision", References: []ArtifactReleaseReference{}})
	other, otherManifest, err := canonicalRelease("w", "pages", artifactReleaseManifest{ID: "collision"})
	if err != nil {
		t.Fatal(err)
	}
	if otherManifest == pending.Manifest || other.References != nil {
		t.Fatal("collision fixture is not distinct")
	}
	seed := rhiza.ExecuteRequest{RequestID: "seed-release-collision", SQL: `INSERT INTO operable_artifact_release(workspace,collection,id,manifest) VALUES(?,?,?,?)`, Args: []any{"w", "pages", "collision", otherManifest}}
	if result, err := db.db.Execute(ctx, seed); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed collision: %+v %v", result, err)
	}
	key := artifactReleasePendingKind + "/" + revisionHash([]byte(pending.Request.RequestID))
	if err := objects.PutIfAbsent(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	restarted := releaseRecoveryStore(index, objects, func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	})
	if err := restarted.recoverDurable(ctx); err != nil {
		t.Fatalf("recover collision: %v", err)
	}
	release, err := restarted.ReadRelease(ctx, "w", "pages", "collision")
	if err != nil || release.References != nil {
		t.Fatalf("collision was falsely acknowledged: release=%+v err=%v", release, err)
	}
}

func TestCanonicalReleasePreservesEmptyReferencesAndPagesLargeHistory(t *testing.T) {
	ctx := context.Background()
	canonical, manifest, err := canonicalRelease("w", "pages", artifactReleaseManifest{ID: "empty", References: []ArtifactReleaseReference{}})
	if err != nil || canonical.References == nil || !strings.Contains(manifest, `"references":[]`) {
		t.Fatalf("canonical empty release=%+v manifest=%q err=%v", canonical, manifest, err)
	}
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
	seed := rhiza.ExecuteRequest{RequestID: "seed-release-history", SQL: `WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n < ?) INSERT INTO operable_artifact_release_history(workspace,collection,generation,release_id,operation) SELECT ?, ?, n, 'empty', 'history-' || n FROM seq`, Args: []any{10001, "w", "pages"}}
	if result, err := db.db.Execute(ctx, seed); err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed history: %+v %v", result, err)
	}
	page, next, err := store.ActivationHistoryPage(ctx, "w", "pages", 9998, 2)
	if err != nil || len(page) != 2 || page[0].Generation != 9999 || page[1].Generation != 10000 || next != 10000 {
		t.Fatalf("first history page=%+v next=%d err=%v", page, next, err)
	}
	page, next, err = store.ActivationHistoryPage(ctx, "w", "pages", next, 2)
	if err != nil || len(page) != 1 || page[0].Generation != 10001 || next != 0 {
		t.Fatalf("last history page=%+v next=%d err=%v", page, next, err)
	}
}
