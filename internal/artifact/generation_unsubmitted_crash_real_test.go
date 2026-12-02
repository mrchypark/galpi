package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
)

const (
	generationUnsubmittedCrashDirEnv    = "GALPI_TEST_GENERATION_UNSUBMITTED_CRASH_DIR"
	generationUnsubmittedCrashBucketEnv = "GALPI_TEST_GENERATION_UNSUBMITTED_CRASH_BUCKET"
	generationUnsubmittedCrashPrefixEnv = "GALPI_TEST_GENERATION_UNSUBMITTED_CRASH_PREFIX"
)

type generationUnsubmittedCrashObjects struct{ *s3RevisionObjects }

func (o generationUnsubmittedCrashObjects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if err := o.s3RevisionObjects.PutIfAbsent(ctx, key, data); err != nil {
		return err
	}
	if strings.HasPrefix(key, "pending/") {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	return nil
}

type generationUnsubmittedCrashMatureObservation struct{}

func (generationUnsubmittedCrashMatureObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

// TestGenerationUnsubmittedCrashRealS3Process stops after the durable pending
// journal write and before the append can create its protection marker.
func TestGenerationUnsubmittedCrashRealS3Process(t *testing.T) {
	data := os.Getenv(generationUnsubmittedCrashDirEnv)
	bucket := os.Getenv(generationUnsubmittedCrashBucketEnv)
	prefix := os.Getenv(generationUnsubmittedCrashPrefixEnv)
	if data == "" || bucket == "" || prefix == "" {
		t.Skip("crash helper")
	}
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	cfg := realS3RecoveryConfig(t, data, bucket, prefix, endpoint, access, secret)
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, context.Background(), cfg)
	defer closeRuntime()
	objects, ok := revisions.objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("crash helper did not use the production S3 adapter")
	}
	revisions.objects = generationUnsubmittedCrashObjects{s3RevisionObjects: objects}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "crash", Operation: "crash", Action: "artifact.write", Actor: "tester"}
	_, _ = revisions.Append(context.Background(), record, []byte("crashed unsubmitted body"))
	t.Fatal("crash helper did not stop after the pending journal write")
}

func generationUnsubmittedCrashAtPending(ctx context.Context, data, bucket, prefix string) error {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGenerationUnsubmittedCrashRealS3Process$")
	cmd.Env = append(os.Environ(),
		generationUnsubmittedCrashDirEnv+"="+data,
		generationUnsubmittedCrashBucketEnv+"="+bucket,
		generationUnsubmittedCrashPrefixEnv+"="+prefix,
	)
	err := cmd.Run()
	if ctx.Err() != nil {
		return fmt.Errorf("crash helper timed out: %w", ctx.Err())
	}
	if err == nil {
		return errors.New("crash helper exited successfully")
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		return fmt.Errorf("start crash helper: %w", err)
	}
	status, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		return fmt.Errorf("crash helper did not receive SIGKILL: %w", err)
	}
	return nil
}

// TestGenerationUnsubmittedCrashRealS3 verifies recovery from a process that
// died after durable intent persistence but before it protected the v2 body.
func TestGenerationUnsubmittedCrashRealS3(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	root := t.TempDir()
	cfg := realS3RecoveryConfig(t, filepath.Join(root, "crashed"), bucket, "generation-unsubmitted-crash-"+realS3Suffix(t), endpoint, access, secret)
	if err := generationUnsubmittedCrashAtPending(ctx, cfg.DataDir, bucket, cfg.ObjStorePrefix); err != nil {
		t.Fatal(err)
	}

	restoreCfg := cfg
	restoreCfg.DataDir = filepath.Join(root, "recovered")
	revisions, _, closeRuntime := artifactRecoveryRuntime(t, ctx, restoreCfg)
	closed := false
	defer func() {
		if !closed {
			closeRuntime()
		}
	}()
	objects, ok := revisions.objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("recovered runtime did not use the production S3 adapter")
	}
	listed, next, err := objects.ListBodyMetadata(ctx, "", 10)
	if err != nil || next != "" || len(listed) != 1 || !strings.HasPrefix(listed[0].Key, "enroute/v2/") {
		t.Fatalf("unsubmitted bodies=%+v next=%q err=%v", listed, next, err)
	}
	oldKey := listed[0].Key
	protected, err := objects.GenerationBodyProtected(ctx, oldKey)
	if err != nil || protected {
		t.Fatalf("crashed body protection=%t err=%v", protected, err)
	}

	for i := 0; i < 3; i++ {
		if _, err := revisions.uploadGeneration.Advance(ctx, "generation-unsubmitted-crash-advance-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions, generationUnsubmittedCrashMatureObservation{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 1 {
		t.Fatalf("sweep=%+v err=%v", result, err)
	}
	if _, err := objects.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("crashed body remains after sweep: %v", err)
	}

	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "crash", Operation: "crash", Action: "artifact.write", Actor: "tester"}
	newBody := []byte("retried crash-recovery body")
	id, err := revisions.Append(ctx, record, newBody)
	if err != nil {
		t.Fatalf("retry crashed operation: %v", err)
	}
	_, retried, _, err := revisions.Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil || retried.BodyKey == oldKey {
		t.Fatalf("retried body key=%q old=%q err=%v", retried.BodyKey, oldKey, err)
	}

	closeRuntime()
	closed = true
	restoreCfg.DataDir = filepath.Join(root, "restored")
	restored, _, closeRestored := artifactRecoveryRuntime(t, ctx, restoreCfg)
	defer closeRestored()
	_, body, err := (artifactStore{index: restored}).read(ctx, record.Workspace, "c", record.Document, id)
	if err != nil || string(body) != string(newBody) {
		t.Fatalf("restored retry body=%q err=%v", body, err)
	}
}

var _ revisionObjects = generationUnsubmittedCrashObjects{}
var _ generationBodyProtector = generationUnsubmittedCrashObjects{}
