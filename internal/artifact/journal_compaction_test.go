package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type journalDeleteFault struct {
	revisionObjects
	failPrefix string
	remaining  int
}

func (o *journalDeleteFault) Delete(ctx context.Context, key string) error {
	if o.remaining > 0 && strings.HasPrefix(key, o.failPrefix+"/") {
		o.remaining--
		return errors.New("injected delete failure")
	}
	return o.revisionObjects.Delete(ctx, key)
}

func TestJournalCompactionSurvivesDeleteFailures(t *testing.T) {
	for _, fail := range []string{"pending", "resolved"} {
		t.Run(fail, func(t *testing.T) {
			ctx := context.Background()
			db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			base := &revisionTestObjects{objects: map[string][]byte{}}
			objects := &journalDeleteFault{revisionObjects: base, failPrefix: fail, remaining: 1}
			idx, err := newRevisionStore(ctx, db, objects)
			if err != nil {
				t.Fatal(err)
			}
			store := artifactStore{index: idx}
			id, err := store.append(ctx, "w", "c", "item", "", "op", "actor", []byte("body"))
			if err != nil {
				t.Fatal(err)
			}
			if got, err := store.head(ctx, "w", "c", "item"); err != nil || got != id {
				t.Fatalf("head=%q err=%v", got, err)
			}
			idx, err = newRevisionStore(ctx, db, objects)
			if err != nil {
				t.Fatalf("restart: %v", err)
			}
			if got, _, err := (artifactStore{index: idx}).read(ctx, "w", "c", "item", id); err != nil || got.Operation != "op" {
				t.Fatalf("read=%+v err=%v", got, err)
			}
			for _, kind := range []string{"pending", "resolved"} {
				keys, err := objects.List(ctx, kind)
				if err != nil {
					t.Fatal(err)
				}
				if kind == "resolved" && onlyDowngradeFenceKeys(keys) {
					continue
				}
				if len(keys) != 0 {
					t.Fatalf("%s journal remains: %v", kind, keys)
				}
			}
		})
	}
}

func TestJournalCompactionPreservesReleaseIdempotencyAndConflicts(t *testing.T) {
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
	manifest := artifactReleaseManifest{ID: "empty", References: []ArtifactReleaseReference{}}
	if _, err := store.CreateRelease(ctx, "w", "c", manifest); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateRelease(ctx, "w", "c", manifest); err != nil {
		t.Fatalf("release retry: %v", err)
	}
	first, err := store.ActivateRelease(ctx, "w", "c", "empty", 0, "activate")
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := store.ActivateRelease(ctx, "w", "c", "empty", 0, "activate"); err != nil || retry != first {
		t.Fatalf("activation retry=%+v err=%v", retry, err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "c", "empty", 1, "activate"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("changed request accepted: %v", err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "c", "empty", 0, "stale"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale accepted: %v", err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "c", "empty", 1, "stale"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("reused stale operation accepted: %v", err)
	}
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		keys, err := objects.List(ctx, kind)
		if err != nil || len(keys) != 0 {
			t.Fatalf("%s=%v err=%v", kind, keys, err)
		}
	}
	idx, err = newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store, err = newArtifactReleaseStore(ctx, artifactStore{index: idx}, db)
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := store.ActivateRelease(ctx, "w", "c", "empty", 0, "activate"); err != nil || retry != first {
		t.Fatalf("retry after restart=%+v err=%v", retry, err)
	}
}

func TestJournalCompactionMigratesLegacyResolvedPair(t *testing.T) {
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
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db); err != nil {
		t.Fatal(err)
	}
	pending, data := pendingReleaseForTest(t, "w", "c", artifactReleaseManifest{ID: "legacy", References: []ArtifactReleaseReference{}})
	key := revisionHash([]byte(pending.Request.RequestID))
	if res, err := db.db.Execute(ctx, pending.Request); err != nil || res.Status != rhiza.MutationCommitted {
		t.Fatalf("seed: %+v %v", res, err)
	}
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		if err := objects.PutIfAbsent(ctx, kind+"/"+key, data); err != nil {
			t.Fatal(err)
		}
	}
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db)
	if err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, found, err := journalReceipt(ctx, db, artifactReleasePendingKind, key); err != nil || !found {
		t.Fatalf("receipt found=%v err=%v", found, err)
	}
	if _, err := store.CreateRelease(ctx, "w", "c", artifactReleaseManifest{ID: "legacy", References: []ArtifactReleaseReference{}}); err != nil {
		t.Fatalf("legacy retry: %v", err)
	}
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		keys, err := objects.List(ctx, kind)
		if err != nil || len(keys) != 0 {
			t.Fatalf("%s=%v err=%v", kind, keys, err)
		}
	}
}

func TestJournalRecoveryRejectsOrphanWithoutDurableReceipt(t *testing.T) {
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
	pending, data := pendingReleaseForTest(t, "w", "c", artifactReleaseManifest{ID: "orphan", References: []ArtifactReleaseReference{}})
	key := revisionHash([]byte(pending.Request.RequestID))
	if err := objects.PutIfAbsent(ctx, artifactReleaseResolvedKind+"/"+key, data); err != nil {
		t.Fatal(err)
	}
	if _, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db); err == nil {
		t.Fatal("orphan without durable receipt was accepted")
	}
	if _, err := objects.Get(ctx, artifactReleaseResolvedKind+"/"+key); err != nil {
		t.Fatalf("unsafe deletion: %v", err)
	}
}

func TestJournalFenceMakesLegacyReadersFailClosed(t *testing.T) {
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
	if _, err := (artifactStore{index: index}).append(ctx, "w", "c", "item", "", "op", "actor", []byte("body")); err != nil {
		t.Fatal(err)
	}
	resolved, err := objects.List(ctx, "resolved")
	if err != nil || len(resolved) != 2 || !onlyDowngradeFenceKeys(resolved) {
		t.Fatalf("resolved=%v err=%v", resolved, err)
	}
	// v0.1.1 recognizes journalFenceKey, but it requires a pending twin for
	// every other resolved key. The BodyKey fence must stop that startup.
	if _, err := objects.Get(ctx, "pending/"+bodyKeyFenceKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("v0.1.1 reader would not fail closed: %v", err)
	}
	if _, err := newRevisionStore(ctx, db, objects); err != nil {
		t.Fatalf("current reader rejected valid fence: %v", err)
	}
}

func onlyDowngradeFenceKeys(keys []string) bool {
	if len(keys) == 0 {
		return false
	}
	for _, key := range keys {
		if key != journalFenceKey && key != bodyKeyFenceKey && key != releaseLedgerFenceKey {
			return false
		}
	}
	return true
}

type journalFenceFault struct {
	revisionObjects
	failures int
}

func (o *journalFenceFault) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if o.failures > 0 && key == "resolved/"+journalFenceKey {
		o.failures--
		return errors.New("injected fence write failure")
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, data)
}

func TestJournalRecoveryAfterReceiptBeforeFence(t *testing.T) {
	for _, kind := range []string{"revision", "release"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			base := &revisionTestObjects{objects: map[string][]byte{}}
			o := &journalFenceFault{revisionObjects: base, failures: 1}
			idx, err := newRevisionStore(ctx, db, o)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "revision" {
				if _, err := (artifactStore{index: idx}).append(ctx, "w", "c", "item", "", "op", "actor", []byte("body")); err == nil {
					t.Fatal("expected fence failure")
				}
				idx, err = newRevisionStore(ctx, db, o)
				if err != nil {
					t.Fatalf("recover: %v", err)
				}
				if _, err := (artifactStore{index: idx}).head(ctx, "w", "c", "item"); err != nil {
					t.Fatalf("head: %v", err)
				}
			} else {
				r, err := newArtifactReleaseStore(ctx, artifactStore{index: idx}, db)
				if err != nil {
					t.Fatal(err)
				}
				manifest := artifactReleaseManifest{ID: "fence", References: []ArtifactReleaseReference{}}
				if _, err := createLegacyReleaseForTest(t, ctx, r, "w", "c", manifest); err == nil {
					t.Fatal("expected fence failure")
				}
				idx, err = newRevisionStore(ctx, db, o)
				if err != nil {
					t.Fatalf("reopen index: %v", err)
				}
				r, err = newArtifactReleaseStore(ctx, artifactStore{index: idx}, db)
				if err != nil {
					t.Fatalf("recover release: %v", err)
				}
				if _, err := r.CreateRelease(ctx, "w", "c", manifest); err != nil {
					t.Fatalf("retry: %v", err)
				}
			}
			keys, err := o.List(ctx, "resolved")
			if err != nil || !onlyDowngradeFenceKeys(keys) {
				t.Fatalf("resolved=%v err=%v", keys, err)
			}
		})
	}
}

func TestJournalCompactionMigratesLegacyRevisionPair(t *testing.T) {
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
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "legacy", Operation: "op", Action: "artifact.write", Actor: "actor", BodyHash: revisionHash([]byte("body"))}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	id := revisionHash(raw)
	pending := pendingRevision{NodeID: rhizaNodeID, Request: revisionAppendRequest(record, raw, id), Record: record, Revision: id}
	data, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	if err := objects.PutIfAbsent(ctx, record.BodyHash, []byte("body")); err != nil {
		t.Fatal(err)
	}
	result, err := db.db.Execute(ctx, pending.Request)
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed result=%+v err=%v", result, err)
	}
	for _, kind := range []string{"pending", "resolved"} {
		if err := objects.PutIfAbsent(ctx, kind+"/"+key, data); err != nil {
			t.Fatal(err)
		}
	}
	idx, err = newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatalf("migrate legacy: %v", err)
	}
	_, body, err := (artifactStore{index: idx}).read(ctx, "w", "c", "legacy", id)
	if err != nil || string(body) != "body" {
		t.Fatalf("body=%q err=%v", body, err)
	}
	if digest, found, err := journalReceipt(ctx, db, "pending", key); err != nil || !found || digest != revisionHash(data) {
		t.Fatalf("receipt=%q found=%v err=%v", digest, found, err)
	}
	if keys, err := objects.List(ctx, "pending"); err != nil || len(keys) != 0 {
		t.Fatalf("pending=%v err=%v", keys, err)
	}
}

type journalCountObjects struct {
	revisionObjects
	gets, lists int
}

func (o *journalCountObjects) Get(ctx context.Context, key string) ([]byte, error) {
	o.gets++
	return o.revisionObjects.Get(ctx, key)
}
func (o *journalCountObjects) List(ctx context.Context, kind string) ([]string, error) {
	o.lists++
	return o.revisionObjects.List(ctx, kind)
}

func TestJournalRecoveryDoesNotScanCompletedHistory(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	objects := &journalCountObjects{revisionObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	idx, err := newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	store := artifactStore{index: idx}
	head := ""
	for i := 0; i < 50; i++ {
		id, err := store.append(ctx, "w", "c", "item", head, fmt.Sprintf("op-%d", i), "actor", []byte(fmt.Sprintf("body-%d", i)))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		head = id
	}
	objects.gets, objects.lists = 0, 0
	idx, err = newRevisionStore(ctx, db, objects)
	if err != nil {
		t.Fatal(err)
	}
	if objects.lists != 2 || objects.gets != 2 {
		t.Fatalf("startup scanned completed operations: lists=%d gets=%d", objects.lists, objects.gets)
	}
	if got, err := (artifactStore{index: idx}).head(ctx, "w", "c", "item"); err != nil || got != head {
		t.Fatalf("head=%q err=%v", got, err)
	}
}
