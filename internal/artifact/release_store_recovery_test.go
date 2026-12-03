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

func TestArtifactReleaseRecoveryInitializesMissingSchema(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index := newRevisionTestStore(t, objects)
	// An older async archive can predate release schema while the object
	// store already contains an intent from the lost writer.
	pending, data := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "recover", References: []ArtifactReleaseReference{}})
	if err := objects.PutIfAbsent(ctx, artifactReleasePendingKind+"/"+revisionHash([]byte(pending.Request.RequestID)), data); err != nil {
		t.Fatal(err)
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, index.index)
	if err != nil {
		t.Fatalf("recover intent without release schema: %v", err)
	}
	if _, err := store.ReadRelease(ctx, "w", "pages", "recover"); err != nil {
		t.Fatalf("read recovered release: %v", err)
	}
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
	pending, _ := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "lost-ack", References: []ArtifactReleaseReference{}})
	if _, err := store.executeConfirmed(ctx, pending); err == nil {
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
	pending, _ := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "retry-put", References: []ArtifactReleaseReference{}})
	if _, err := store.executeConfirmed(ctx, pending); err == nil {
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

func TestArtifactReleaseOwnerRecoversCompactedPendingReceipt(t *testing.T) {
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
	owner, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
	if err != nil {
		t.Fatal(err)
	}
	execute := owner.execute
	owner.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		if _, err := execute(ctx, request); err != nil {
			return rhiza.ExecuteResponse{}, err
		}
		return rhiza.ExecuteResponse{}, errors.New("lost execute acknowledgement")
	}
	pending, _ := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "compacted", References: []ArtifactReleaseReference{}})
	if _, err := owner.executeConfirmed(ctx, pending); err == nil {
		t.Fatal("accepted lost execute acknowledgement")
	}
	if owner.pending == nil || !owner.pendingExecutionStarted {
		t.Fatal("owner did not retain its uncertain pending intent")
	}
	pending = *owner.pending
	peer := releaseRecoveryStore(index, objects, index.index.db.ResolveExecute)
	if err := peer.confirmAndMarkResolved(ctx, pending, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted}); err != nil {
		t.Fatalf("peer confirmation: %v", err)
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	if _, err := objects.Get(ctx, artifactReleasePendingKind+"/"+key); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("pending journal remains: %v", err)
	}
	if _, found, err := journalReceipt(ctx, db, artifactReleasePendingKind, key); err != nil || !found {
		t.Fatalf("receipt found=%v err=%v", found, err)
	}

	got, err := owner.ReadRelease(ctx, "w", "pages", "compacted")
	if err != nil || got.ID != "compacted" {
		t.Fatalf("owner did not recover compacted receipt: release=%+v err=%v", got, err)
	}
	if owner.pending != nil || owner.uncertain != nil {
		t.Fatalf("owner remains uncertain: pending=%+v uncertain=%v", owner.pending, owner.uncertain)
	}
}

func TestArtifactReleaseOwnerRejectsInvalidCompactedPending(t *testing.T) {
	for _, test := range []struct {
		name    string
		mutate  func(*revisionTestObjects, string, []byte)
		receipt []byte
	}{
		{
			name: "mismatched receipt",
			mutate: func(objects *revisionTestObjects, key string, _ []byte) {
				objects.mu.Lock()
				delete(objects.objects, key)
				objects.mu.Unlock()
			},
			receipt: []byte("different pending intent"),
		},
		{
			name: "oversized object",
			mutate: func(objects *revisionTestObjects, key string, _ []byte) {
				objects.mu.Lock()
				objects.objects[key] = make([]byte, 64<<10+1)
				objects.mu.Unlock()
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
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
			owner, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, db)
			if err != nil {
				t.Fatal(err)
			}
			execute := owner.execute
			owner.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				if _, err := execute(ctx, request); err != nil {
					return rhiza.ExecuteResponse{}, err
				}
				return rhiza.ExecuteResponse{}, errors.New("lost execute acknowledgement")
			}
			pending, _ := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "invalid", References: []ArtifactReleaseReference{}})
			if _, err := owner.executeConfirmed(ctx, pending); err == nil {
				t.Fatal("accepted lost execute acknowledgement")
			}
			pending = *owner.pending
			data, err := json.Marshal(pending)
			if err != nil {
				t.Fatal(err)
			}
			key := artifactReleasePendingKind + "/" + revisionHash([]byte(pending.Request.RequestID))
			receipt := data
			if test.receipt != nil {
				receipt = test.receipt
			}
			if err := recordJournalReceipt(ctx, db, artifactReleasePendingKind, strings.TrimPrefix(key, artifactReleasePendingKind+"/"), receipt); err != nil {
				t.Fatal(err)
			}
			test.mutate(objects, key, data)
			if _, err := owner.ReadRelease(ctx, "w", "pages", "invalid"); err == nil {
				t.Fatal("accepted invalid compacted pending intent")
			}
			if owner.pending == nil || owner.uncertain == nil {
				t.Fatalf("invalid journal cleared owner uncertainty: pending=%+v uncertain=%v", owner.pending, owner.uncertain)
			}
		})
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
