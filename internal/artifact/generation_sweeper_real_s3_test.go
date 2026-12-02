package artifact

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
)

type generationSweeperRealS3MatureObservation struct{}

func (generationSweeperRealS3MatureObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func generationSweeperRealS3Key(t *testing.T, generation int64, record revision.RevisionRecord) string {
	t.Helper()
	key, err := newGeneratedRevisionBodyObjectKey(generation, record)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Replace(key, "enroute/v1/", "enroute/v2/", 1)
}

// This test uses an isolated Kiri bucket. It exercises the production S3
// adapter and the Rhiza archive, but injects mature observation time.
func TestGenerationSweeperRealS3PreservesCommittedBodyAndRestoresRhiza(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	data := filepath.Join(t.TempDir(), "rhiza")
	cfg := realS3RecoveryConfig(t, data, bucket, "generation-sweeper-archive", endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)

	objects, ok := revisions.objects.(*s3RevisionObjects)
	if !ok || cfg.ObjStoreProvider != "s3" {
		closeRuntime()
		t.Fatal("generation sweeper test did not use the production S3 provider")
	}
	protectedBody := []byte("protected committed generation body")
	protected := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "protected", Operation: "protected", Action: "artifact.write", Actor: "tester"}
	protectedID, err := revisions.Append(ctx, protected, protectedBody)
	if err != nil {
		closeRuntime()
		t.Fatalf("append protected revision: %v", err)
	}
	_, protectedRecord, _, err := revisions.Operation(ctx, protected.Workspace, protected.Product, protected.Document, protected.Operation)
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	if !strings.HasPrefix(protectedRecord.BodyKey, "enroute/v2/") {
		closeRuntime()
		t.Fatalf("append did not use protected v2 body key %q", protectedRecord.BodyKey)
	}

	protector, ok := revisions.objects.(generationBodyProtector)
	if !ok {
		closeRuntime()
		t.Fatal("production S3 provider has no generation protector")
	}
	protectedByMarker, err := protector.GenerationBodyProtected(ctx, protectedRecord.BodyKey)
	if err != nil || !protectedByMarker {
		closeRuntime()
		t.Fatalf("committed body protection marker=%t err=%v", protectedByMarker, err)
	}

	recoveryBody := []byte("protected unreferenced generation body")
	recoveryRecord := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "restore", Operation: "restore", BodyHash: revisionHash(recoveryBody)}
	recoveryKey := generationSweeperRealS3Key(t, 0, recoveryRecord)
	if err := objects.PutIfAbsent(ctx, recoveryKey, recoveryBody); err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	if err := protector.ProtectGenerationBody(ctx, recoveryKey); err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	protectedByMarker, err = protector.GenerationBodyProtected(ctx, recoveryKey)
	if err != nil || !protectedByMarker {
		closeRuntime()
		t.Fatalf("unreferenced recovery marker=%t err=%v", protectedByMarker, err)
	}

	orphanBody := []byte("expired orphan generation body")
	orphan := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "orphan", Operation: "orphan", BodyHash: revisionHash(orphanBody)}
	orphanKey := generationSweeperRealS3Key(t, 0, orphan)
	if err := objects.PutIfAbsent(ctx, orphanKey, orphanBody); err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "generation-sweeper-real-s3-advance-"+string(rune('a'+i))); err != nil {
			closeRuntime()
			t.Fatal(err)
		}
	}

	listed, next, err := objects.ListBodyMetadata(ctx, "", 10)
	if err != nil || next != "" {
		closeRuntime()
		t.Fatalf("list real S3 candidates=%+v next=%q err=%v", listed, next, err)
	}
	candidates := map[string]bool{}
	for _, candidate := range listed {
		candidates[candidate.Key] = true
	}
	if !candidates[protectedRecord.BodyKey] || !candidates[recoveryKey] || !candidates[orphanKey] || len(candidates) != 3 {
		closeRuntime()
		t.Fatalf("real S3 candidates=%v", candidates)
	}

	sweeper, err := newRuntimeGenerationSweeper(revisions, generationSweeperRealS3MatureObservation{})
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	sweep, err := sweeper.Sweep(ctx, "", 10)
	if err != nil || sweep.Deleted != 1 {
		closeRuntime()
		t.Fatalf("sweep=%+v err=%v", sweep, err)
	}
	if body, err := objects.Get(ctx, protectedRecord.BodyKey); err != nil || string(body) != string(protectedBody) {
		closeRuntime()
		t.Fatalf("protected body=%q err=%v", body, err)
	}
	if body, err := objects.Get(ctx, recoveryKey); err != nil || string(body) != string(recoveryBody) {
		closeRuntime()
		t.Fatalf("protected recovery body=%q err=%v", body, err)
	}
	if _, err := objects.Get(ctx, orphanKey); !errors.Is(err, errRevisionObjectNotFound) {
		closeRuntime()
		t.Fatalf("orphan remains after sweep: %v", err)
	}
	autoBody := []byte("automatic scheduled orphan")
	autoRecord := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "scheduled", Operation: "scheduled", BodyHash: revisionHash(autoBody)}
	autoKey := generationSweeperRealS3Key(t, 0, autoRecord)
	if err := objects.PutIfAbsent(ctx, autoKey, autoBody); err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	observation, err := protector.GenerationObservation(autoKey)
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	created, err := observation.CompareAndSwap(ctx, "", generationSweepObservationBody(providerGenerationSweepRecord{Key: autoKey}))
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	_, err = observation.CompareAndSwap(ctx, created.Token, generationSweepObservationBody(providerGenerationSweepRecord{Key: autoKey, FirstObservedAt: created.ModifiedAt.Add(-generationSweepRetention - time.Hour)}))
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	scheduler, err := startGenerationScheduler(ctx, revisions, MaintenanceGCConfig{Interval: 100 * time.Millisecond, Limit: 2})
	if err != nil {
		closeRuntime()
		t.Fatal(err)
	}
	deadline := time.After(15 * time.Second)
	for {
		_, err := objects.Get(ctx, autoKey)
		if errors.Is(err, errRevisionObjectNotFound) {
			break
		}
		if err != nil {
			_ = scheduler.Stop(ctx)
			closeRuntime()
			t.Fatal(err)
		}
		select {
		case <-deadline:
			_ = scheduler.Stop(ctx)
			closeRuntime()
			t.Fatal("automatic scheduler did not delete orphan")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := scheduler.Stop(ctx); err != nil {
		closeRuntime()
		t.Fatal(err)
	}

	closeRuntime()
	if err := os.RemoveAll(data); err != nil {
		t.Fatal(err)
	}
	restored, _, closeRestored := artifactRecoveryRuntime(t, ctx, cfg)
	defer closeRestored()
	_, body, err := (artifactStore{index: restored}).read(ctx, protected.Workspace, "c", protected.Document, protectedID)
	if err != nil || string(body) != string(protectedBody) {
		t.Fatalf("restored protected body=%q err=%v", body, err)
	}
	restoredObjects, ok := restored.objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("restored runtime did not use the production S3 provider")
	}
	if _, err := restoredObjects.Get(ctx, orphanKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("restored runtime found deleted orphan: %v", err)
	}
	if err := restoredObjects.ProtectGenerationBody(ctx, orphanKey); err == nil {
		t.Fatal("restored runtime allowed a deleted body to be protected again")
	}
}
