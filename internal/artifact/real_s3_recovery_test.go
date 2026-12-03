package artifact

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
)

const (
	realS3EndpointEnv    = "GALPI_TEST_REAL_S3_ENDPOINT"
	realS3AccessKeyEnv   = "GALPI_TEST_REAL_S3_ACCESS_KEY"
	realS3SecretKeyEnv   = "GALPI_TEST_REAL_S3_SECRET_KEY"
	realS3CrashDirEnv    = "GALPI_TEST_REAL_S3_CRASH_DIR"
	realS3CrashBucketEnv = "GALPI_TEST_REAL_S3_CRASH_BUCKET"
	realS3CrashPrefixEnv = "GALPI_TEST_REAL_S3_CRASH_PREFIX"
	realS3CrashModeEnv   = "GALPI_TEST_REAL_S3_CRASH_MODE"
)

type realS3PendingFaults struct {
	revisionObjects
	failBeforeWrite bool
	loseWriteACK    bool
}

func (o *realS3PendingFaults) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, "pending/") && o.failBeforeWrite {
		o.failBeforeWrite = false
		return errors.New("injected pending write failure")
	}
	if err := o.revisionObjects.PutIfAbsent(ctx, key, data); err != nil {
		return err
	}
	if strings.HasPrefix(key, "pending/") && o.loseWriteACK {
		o.loseWriteACK = false
		return errors.New("injected pending acknowledgement loss")
	}
	return nil
}

type realS3ReleaseCrash struct{ revisionObjects }

func (o realS3ReleaseCrash) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if err := o.revisionObjects.PutIfAbsent(ctx, key, data); err != nil {
		return err
	}
	if strings.HasPrefix(key, artifactReleasePendingKind+"/") {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	return nil
}

type realS3CompactionCrash struct{ revisionObjects }

func (o realS3CompactionCrash) Delete(ctx context.Context, key string) error {
	if err := o.revisionObjects.Delete(ctx, key); err != nil {
		return err
	}
	if strings.HasPrefix(key, artifactReleasePendingKind+"/") {
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	}
	return nil
}

// TestArtifactRealS3Recovery uses a caller-provided, loopback-only S3 service.
// It creates and removes its own bucket and never logs its credentials.
func TestArtifactRealS3Recovery(t *testing.T) {
	endpoint, accessKey, secretKey, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, accessKey, secretKey)
	root := t.TempDir()
	data := filepath.Join(root, "rhiza")
	prefix := "artifact-real-s3-recovery-" + realS3Suffix(t)
	cfg := realS3RecoveryConfig(t, data, bucket, prefix, endpoint, accessKey, secretKey)

	if err := realS3CrashAtReleaseIntent(ctx, data, bucket, prefix, "intent"); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(data); err != nil {
		t.Fatalf("remove only test Rhiza data: %v", err)
	}
	revisions, release, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
	closed := false
	t.Cleanup(func() {
		if !closed {
			closeRuntime()
		}
	})
	crashRelease, err := release.ReadRelease(ctx, "w", "pages", "crash")
	if err != nil || crashRelease.ID != "crash" || crashRelease.References == nil || len(crashRelease.References) != 0 {
		t.Fatalf("recover SIGKILL release=%+v err=%v", crashRelease, err)
	}
	closeRuntime()
	closed = true
	if err := realS3CrashAtReleaseIntent(ctx, data, bucket, prefix, "compaction"); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(data); err != nil {
		t.Fatalf("remove only test Rhiza data after compaction crash: %v", err)
	}
	revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
	closed = false
	if got, err := release.ReadRelease(ctx, "w", "pages", "gc-crash"); err != nil || got.References == nil || len(got.References) != 0 {
		t.Fatalf("recover SIGKILL during journal compaction: %+v err=%v", got, err)
	}
	if _, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "gc-crash", References: []ArtifactReleaseReference{}}); err != nil {
		t.Fatalf("retry after compaction crash: %v", err)
	}
	closeRuntime()
	closed = true
	if err := realS3CrashAtReleaseIntent(ctx, data, bucket, prefix, "ledger"); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(data); err != nil {
		t.Fatal(err)
	}
	revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
	closed = false
	if got, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "ledger-crash", References: []ArtifactReleaseReference{}}); err != nil || got.ID != "ledger-crash" {
		t.Fatalf("ledger retry after SIGKILL: %+v %v", got, err)
	}
	// Seed the old flat paired journal and null empty-release representation,
	// then prove migration from the real archive without editing its bytes.
	legacy, legacyData := pendingReleaseForTest(t, "w", "pages", artifactReleaseManifest{ID: "legacy-empty", References: nil})
	result, err := release.index.db.Execute(ctx, legacy.Request)
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed legacy release: status=%s err=%v", result.Status, err)
	}
	legacyKey := revisionHash([]byte(legacy.Request.RequestID))
	for _, kind := range []string{artifactReleasePendingKind, artifactReleaseResolvedKind} {
		if err := revisions.objects.PutIfAbsent(ctx, kind+"/"+legacyKey, legacyData); err != nil {
			t.Fatalf("seed legacy journal: %v", err)
		}
	}
	closeRuntime()
	closed = true
	if err := os.RemoveAll(data); err != nil {
		t.Fatalf("remove test data for legacy migration: %v", err)
	}
	revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
	closed = false
	if got, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "legacy-empty", References: []ArtifactReleaseReference{}}); err != nil || got.References == nil || len(got.References) != 0 {
		t.Fatalf("retry migrated empty release=%+v err=%v", got, err)
	}
	if oldBinary := os.Getenv("GALPI_TEST_OLD_BINARY"); oldBinary != "" {
		closeRuntime()
		closed = true
		oldConfig := filepath.Join(root, "old-object-store.json")
		raw, err := json.Marshal(map[string]any{"ObjStoreProvider": "s3", "ObjStoreEndpoint": endpoint.Host, "ObjStoreBucket": bucket, "ObjStorePrefix": prefix, "ObjStoreRegion": "us-east-1", "ObjStoreInsecure": true, "ObjStoreAccessKey": accessKey, "ObjStoreSecretKey": secretKey})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(oldConfig, raw, 0600); err != nil {
			t.Fatal(err)
		}
		oldCtx, cancelOld := context.WithTimeout(ctx, 30*time.Second)
		cmd := exec.CommandContext(oldCtx, oldBinary)
		cmd.Env = append(os.Environ(), "ARTIFACT_LISTEN=127.0.0.1:0", "ARTIFACT_RHIZA_DIR="+filepath.Join(root, "old-data"), "ARTIFACT_RHIZA_OBJECT_CONFIG="+oldConfig, "ARTIFACT_OBJECT_PREFIX=artifact-recovery-content")
		out, err := cmd.CombinedOutput()
		cancelOld()
		if oldCtx.Err() == context.DeadlineExceeded || err == nil || !strings.Contains(string(out), "read pending intent for resolved revision") {
			t.Fatal("v0.1.0 did not fail closed at the journal downgrade fence")
		}
		t.Log("v0.1.0 failed closed at the journal downgrade fence")
		revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
		closed = false
	}

	artifacts := artifactStore{index: revisions}
	baseObjects := revisions.objects
	faults := &realS3PendingFaults{revisionObjects: baseObjects, failBeforeWrite: true}
	revisions.objects, release.objects = faults, faults
	if _, err := artifacts.append(ctx, "w", "pages", "draft", "", "pending-before", "alice", []byte("draft")); err == nil {
		t.Fatal("accepted an unpersisted pending revision")
	}
	revisions.objects, release.objects = baseObjects, baseObjects
	if _, err := artifacts.append(ctx, "w", "pages", "draft", "", "pending-before", "alice", []byte("draft")); err != nil {
		t.Fatalf("retry after pending write failure: %v", err)
	}

	first, err := artifacts.append(ctx, "w", "pages", "home", "", "home-v1", "alice", []byte("home version one"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := artifacts.append(ctx, "w", "pages", "home", first, "home-v2", "alice", []byte("home version two"))
	if err != nil {
		t.Fatal(err)
	}
	about, err := artifacts.append(ctx, "w", "pages", "about", "", "about-v1", "alice", []byte("about version one"))
	if err != nil {
		t.Fatal(err)
	}
	faults = &realS3PendingFaults{revisionObjects: baseObjects, loseWriteACK: true}
	revisions.objects, release.objects = faults, faults
	if _, err := artifacts.append(ctx, "w", "pages", "lost", "", "pending-lost-ack", "alice", []byte("lost acknowledgement")); err == nil {
		t.Fatal("accepted a lost pending acknowledgement")
	}
	revisions.objects, release.objects = baseObjects, baseObjects
	if _, err := artifacts.append(ctx, "w", "pages", "lost", "", "pending-lost-ack", "alice", []byte("lost acknowledgement")); err != nil {
		t.Fatalf("retry after pending acknowledgement loss: %v", err)
	}

	empty, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "empty", References: []ArtifactReleaseReference{}})
	if err != nil || empty.References == nil || len(empty.References) != 0 {
		t.Fatalf("create empty release=%+v err=%v", empty, err)
	}
	r1, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: first}, {Name: "about", Revision: about}}})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r2", References: []ArtifactReleaseReference{{Name: "home", Revision: second}, {Name: "about", Revision: about}}})
	if err != nil {
		t.Fatal(err)
	}
	firstActivation, err := release.ActivateRelease(ctx, "w", "pages", "r1", 0, "activate-r1")
	if err != nil || firstActivation.Generation != 1 {
		t.Fatalf("activate r1=%+v err=%v", firstActivation, err)
	}
	secondActivation, err := release.ActivateRelease(ctx, "w", "pages", "r2", 1, "activate-r2")
	if err != nil || secondActivation.Generation != 2 {
		t.Fatalf("activate r2=%+v err=%v", secondActivation, err)
	}
	rollback, err := release.ActivateRelease(ctx, "w", "pages", "r1", 2, "rollback-r1")
	if err != nil || rollback.Generation != 3 {
		t.Fatalf("rollback=%+v err=%v", rollback, err)
	}
	execute := release.execute
	release.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		response, err := execute(ctx, request)
		if err != nil {
			return response, err
		}
		return response, errors.New("injected SQL acknowledgement loss")
	}
	release.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{}, errors.New("simulated confirmation unavailable")
	}
	if _, err := release.ActivateRelease(ctx, "w", "pages", "r2", 3, "lost-sql-ack"); err == nil {
		t.Fatal("accepted a lost SQL acknowledgement")
	}
	lostSQLACK := ArtifactReleaseActivation{ReleaseID: "r2", Generation: 4, Operation: "lost-sql-ack"}
	closeRuntime()
	closed = true
	if err := os.RemoveAll(data); err != nil {
		t.Fatalf("remove only test Rhiza data: %v", err)
	}

	revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
	closed = false
	artifacts = artifactStore{index: revisions}
	if got, err := artifacts.head(ctx, "w", "pages", "home"); err != nil || got != second {
		t.Fatalf("recovered home head=%q want=%q err=%v", got, second, err)
	}
	if _, body, err := artifacts.read(ctx, "w", "pages", "home", first); err != nil || string(body) != "home version one" {
		t.Fatalf("recovered historical bytes=%q err=%v", body, err)
	}
	if got, err := artifacts.head(ctx, "w", "pages", "lost"); err != nil || got == "" {
		t.Fatalf("recovered lost-ack revision=%q err=%v", got, err)
	}
	for _, want := range []artifactReleaseManifest{empty, r1, r2} {
		got, err := release.ReadRelease(ctx, "w", "pages", want.ID)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("recovered release %s=%+v want=%+v err=%v", want.ID, got, want, err)
		}
	}
	wantHistory := []ArtifactReleaseActivation{firstActivation, secondActivation, rollback, lostSQLACK}
	if got, err := release.ActivationHistory(ctx, "w", "pages"); err != nil || !reflect.DeepEqual(got, wantHistory) {
		t.Fatalf("recovered history=%+v want=%+v err=%v", got, wantHistory, err)
	}
	if retry, err := artifacts.append(ctx, "w", "pages", "home", first, "home-v2", "alice", []byte("home version two")); err != nil || retry != second {
		t.Fatalf("revision retry=%q want=%q err=%v", retry, second, err)
	}
	if retry, err := release.ActivateRelease(ctx, "w", "pages", "r1", 2, "rollback-r1"); err != nil || retry != rollback {
		t.Fatalf("rollback retry=%+v want=%+v err=%v", retry, rollback, err)
	}
	if retry, err := release.ActivateRelease(ctx, "w", "pages", "r2", 3, "lost-sql-ack"); err != nil || retry != lostSQLACK {
		t.Fatalf("lost ACK retry=%+v want=%+v err=%v", retry, lostSQLACK, err)
	}
	third, err := artifacts.append(ctx, "w", "pages", "home", second, "home-v3", "alice", []byte("home version three"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := artifacts.head(ctx, "w", "pages", "home"); err != nil || got != third {
		t.Fatalf("post-recovery head=%q want=%q err=%v", got, third, err)
	}
	if after, err := release.ActivateRelease(ctx, "w", "pages", "r2", 4, "activate-r2-after-recovery"); err != nil || after.Generation != 5 {
		t.Fatalf("post-recovery activation=%+v err=%v", after, err)
	}
	for _, kind := range []string{"pending", "resolved", artifactReleasePendingKind, artifactReleaseResolvedKind} {
		keys, err := revisions.objects.List(ctx, kind)
		if err != nil {
			t.Fatalf("list %s: %v", kind, err)
		}
		if kind == "resolved" && onlyDowngradeFenceKeys(keys) {
			continue
		}
		if len(keys) != 0 {
			t.Fatalf("compacted journal %s still has %d objects", kind, len(keys))
		}
	}
}

func TestArtifactRealS3RecoveryCrashProcess(t *testing.T) {
	data, bucket, prefix := os.Getenv(realS3CrashDirEnv), os.Getenv(realS3CrashBucketEnv), os.Getenv(realS3CrashPrefixEnv)
	if data == "" || bucket == "" || prefix == "" {
		t.Skip("crash helper")
	}
	endpoint, accessKey, secretKey, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	cfg := realS3RecoveryConfig(t, data, bucket, prefix, endpoint, accessKey, secretKey)
	revisions, release, closeRuntime := artifactRecoveryRuntime(t, context.Background(), cfg)
	defer closeRuntime()
	mode := os.Getenv(realS3CrashModeEnv)
	id := "crash"
	switch mode {
	case "intent":
		release.objects = realS3ReleaseCrash{revisionObjects: revisions.objects}
	case "compaction":
		release.objects = realS3CompactionCrash{revisionObjects: revisions.objects}
		id = "gc-crash"
	case "ledger":
		id = "ledger-crash"
		execute := release.execute
		release.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
			result, err := execute(ctx, request)
			if err == nil && result.Status == rhiza.MutationCommitted {
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			}
			return result, err
		}
	default:
		t.Fatal("invalid crash helper mode")
	}
	if mode == "ledger" {
		_, _ = release.CreateRelease(context.Background(), "w", "pages", artifactReleaseManifest{ID: id, References: []ArtifactReleaseReference{}})
	} else {
		_, _ = createLegacyReleaseForTest(t, context.Background(), release, "w", "pages", artifactReleaseManifest{ID: id, References: []ArtifactReleaseReference{}})
	}
	t.Fatal("crash helper did not stop at the durable boundary")
}

func realS3CrashAtReleaseIntent(ctx context.Context, data, bucket, prefix, mode string) error {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestArtifactRealS3RecoveryCrashProcess$")
	cmd.Env = append(os.Environ(), realS3CrashDirEnv+"="+data, realS3CrashBucketEnv+"="+bucket, realS3CrashPrefixEnv+"="+prefix, realS3CrashModeEnv+"="+mode)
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

func realS3TestSettings(t *testing.T) (*url.URL, string, string, bool) {
	t.Helper()
	endpoint, accessKey, secretKey := strings.TrimSpace(os.Getenv(realS3EndpointEnv)), os.Getenv(realS3AccessKeyEnv), os.Getenv(realS3SecretKeyEnv)
	if endpoint == "" || accessKey == "" || secretKey == "" {
		t.Skip("requires GALPI_TEST_REAL_S3_ENDPOINT, GALPI_TEST_REAL_S3_ACCESS_KEY, and GALPI_TEST_REAL_S3_SECRET_KEY")
		return nil, "", "", false
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Port() == "" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		t.Fatal("GALPI_TEST_REAL_S3_ENDPOINT must be a loopback HTTP endpoint with a port")
	}
	return u, accessKey, secretKey, true
}

func realS3Bucket(t *testing.T, ctx context.Context, endpoint *url.URL, accessKey, secretKey string) string {
	t.Helper()
	client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Secure: false, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	bucket := "galpi-recovery-" + realS3Suffix(t)
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatalf("create test bucket: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for object := range client.ListObjects(cleanupCtx, bucket, minio.ListObjectsOptions{Recursive: true}) {
			if object.Err != nil {
				t.Errorf("list test bucket objects: %v", object.Err)
				return
			}
			if err := client.RemoveObject(cleanupCtx, bucket, object.Key, minio.RemoveObjectOptions{}); err != nil {
				t.Errorf("remove test object: %v", err)
				return
			}
		}
		if err := client.RemoveBucket(cleanupCtx, bucket); err != nil {
			t.Errorf("remove test bucket: %v", err)
		}
	})
	return bucket
}

func realS3RecoveryConfig(t *testing.T, data, bucket, prefix string, endpoint *url.URL, accessKey, secretKey string) rhiza.Config {
	t.Helper()
	cfg, err := rhizaConfigForPaths(data, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ObjStoreProvider = "s3"
	cfg.ObjStoreEndpoint = endpoint.Host
	cfg.ObjStoreBucket = bucket
	cfg.ObjStorePrefix = prefix
	cfg.ObjStoreRegion = "us-east-1"
	cfg.ObjStoreInsecure = true
	cfg.ObjStoreAccessKey = accessKey
	cfg.ObjStoreSecretKey = secretKey
	cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
	return cfg
}

func realS3Suffix(t *testing.T) string {
	t.Helper()
	var random [6]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x-%d", random, time.Now().UnixNano())
}
