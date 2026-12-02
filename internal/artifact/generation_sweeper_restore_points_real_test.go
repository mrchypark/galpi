package artifact

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/galpi/internal/revision"
)

type generationSweeperRestorePointsMatureObservation struct{}

func (generationSweeperRestorePointsMatureObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func copyGenerationSweeperArchivePrefix(ctx context.Context, client *minio.Client, bucket, source, destination string) (int, error) {
	source = strings.Trim(source, "/")
	destination = strings.Trim(destination, "/")
	if source == "" || destination == "" || source == destination {
		return 0, errors.New("invalid archive snapshot prefixes")
	}
	count := 0
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Prefix: source + "/", Recursive: true}) {
		if object.Err != nil {
			return 0, object.Err
		}
		relative, ok := strings.CutPrefix(object.Key, source+"/")
		if !ok || relative == "" {
			return 0, fmt.Errorf("invalid archive object %q", object.Key)
		}
		if _, err := client.CopyObject(ctx, minio.CopyDestOptions{Bucket: bucket, Object: destination + "/" + relative}, minio.CopySrcOptions{Bucket: bucket, Object: object.Key}); err != nil {
			return 0, err
		}
		count++
	}
	if count == 0 {
		return 0, errors.New("archive prefix has no objects to snapshot")
	}
	return count, nil
}

func TestGenerationSweeperRestorePointsRealS3(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4(access, secret, ""), Secure: false, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	livePrefix := "generation-sweeper-restore-live-" + realS3Suffix(t)
	snapshotA := livePrefix + "-snapshot-a"
	snapshotB := livePrefix + "-snapshot-b"
	sourceCfg := realS3RecoveryConfig(t, filepath.Join(root, "source"), bucket, livePrefix, endpoint, access, secret)

	_, _, closeSource := artifactRecoveryRuntime(t, ctx, sourceCfg)
	closeSource()
	if _, err := copyGenerationSweeperArchivePrefix(ctx, client, bucket, livePrefix, snapshotA); err != nil {
		t.Fatalf("snapshot Rhiza archive A: %v", err)
	}

	source, _, closeSource := artifactRecoveryRuntime(t, ctx, sourceCfg)
	bodyB := []byte("committed protected body B")
	recordB := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "body-b", Operation: "body-b", Action: "artifact.write", Actor: "tester"}
	idB, err := source.Append(ctx, recordB, bodyB)
	if err != nil {
		closeSource()
		t.Fatalf("append body B: %v", err)
	}
	_, storedB, _, err := source.Operation(ctx, recordB.Workspace, recordB.Product, recordB.Document, recordB.Operation)
	if err != nil {
		closeSource()
		t.Fatal(err)
	}
	protector, ok := source.objects.(generationBodyProtector)
	if !ok {
		closeSource()
		t.Fatal("production S3 adapter has no generation protector")
	}
	if protected, err := protector.GenerationBodyProtected(ctx, storedB.BodyKey); err != nil || !protected {
		closeSource()
		t.Fatalf("body B marker=%t err=%v", protected, err)
	}
	closeSource()
	if _, err := copyGenerationSweeperArchivePrefix(ctx, client, bucket, livePrefix, snapshotB); err != nil {
		t.Fatalf("snapshot Rhiza archive B: %v", err)
	}

	restoreACfg := sourceCfg
	restoreACfg.DataDir = filepath.Join(root, "restore-a")
	restoreACfg.ObjStorePrefix = snapshotA
	restoredA, _, closeRestoreA := artifactRecoveryRuntime(t, ctx, restoreACfg)
	defer closeRestoreA()
	for i := 0; i < 5; i++ {
		if _, err := restoredA.uploadGeneration.Advance(ctx, fmt.Sprintf("restore-a-generation-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(restoredA, generationSweeperRestorePointsMatureObservation{})
	if err != nil {
		t.Fatal(err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 0 {
		t.Fatalf("sweep restored archive A=%+v err=%v", result, err)
	}
	objectsA, ok := restoredA.objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("restored archive A did not use the S3 adapter")
	}
	if body, err := objectsA.Get(ctx, storedB.BodyKey); err != nil || string(body) != string(bodyB) {
		t.Fatalf("body B after restore A sweep=%q err=%v", body, err)
	}

	restoreBCfg := sourceCfg
	restoreBCfg.DataDir = filepath.Join(root, "restore-b")
	restoreBCfg.ObjStorePrefix = snapshotB
	restoredB, _, closeRestoreB := artifactRecoveryRuntime(t, ctx, restoreBCfg)
	defer closeRestoreB()
	_, body, err := (artifactStore{index: restoredB}).read(ctx, "w", "c", "body-b", idB)
	if err != nil || string(body) != string(bodyB) {
		t.Fatalf("restore archive B body=%q err=%v", body, err)
	}
}
