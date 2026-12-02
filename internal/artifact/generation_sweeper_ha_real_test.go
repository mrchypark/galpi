package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/galpi/internal/revision"
)

type generationSweeperHAMatureObservation struct{}

func (generationSweeperHAMatureObservation) Mature(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func generationSweeperHAKey(t *testing.T, generation int64, record revision.RevisionRecord) string {
	t.Helper()
	key, err := newGeneratedRevisionBodyObjectKey(generation, record)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Replace(key, "enroute/v1/", "enroute/v2/", 1)
}

func TestGenerationSweeperHARealS3ConcurrentWritesAndFailover(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires ARTIFACT_TEST_CLOUD_CONTRACT=1 and ARTIFACT_TEST_S3_ENDPOINT; run scripts/rhiza-cloud-contract.sh")
	}
	endpoint := artifactHAFlociEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	access, secret := "test", "test"
	if os.Getenv("ARTIFACT_TEST_HA_REAL_S3") == "1" {
		access, secret = os.Getenv("GALPI_TEST_REAL_S3_ACCESS_KEY"), os.Getenv("GALPI_TEST_REAL_S3_SECRET_KEY")
		if access == "" || secret == "" {
			t.Fatal("real HA storage credentials are required")
		}
	}
	client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4(access, secret, ""), Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	bucket := fmt.Sprintf("artifact-generation-sweeper-ha-%d", time.Now().UnixNano())
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatalf("create isolated S3 bucket: %v", err)
	}
	t.Cleanup(func() { artifactHACleanupBucket(t, client, bucket) })

	stores, configs := openArtifactHAQuorumStores(t, ctx, endpoint, bucket)
	objects, closer, err := newRevisionObjects(ctx, configs[0], "ha-generation-sweeper-content")
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	s3, ok := objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("HA test did not use the S3 object adapter")
	}
	revisions := make([]*revisionStore, len(stores))
	for i, store := range stores {
		revisions[i], err = newRevisionStore(ctx, store, objects)
		if err != nil {
			t.Fatalf("open revision store on node %d: %v", i+1, err)
		}
	}

	committedBody := []byte("committed body")
	committed := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "committed", Operation: "committed", Action: "artifact.write", Actor: "tester"}
	committedID, err := revisions[0].Append(ctx, committed, committedBody)
	if err != nil {
		t.Fatalf("append committed body: %v", err)
	}
	_, committedRecord, _, err := revisions[0].Operation(ctx, committed.Workspace, committed.Product, committed.Document, committed.Operation)
	if err != nil {
		t.Fatal(err)
	}
	protector, ok := objects.(generationBodyProtector)
	if !ok {
		t.Fatal("S3 adapter has no generation protector")
	}
	if protected, err := protector.GenerationBodyProtected(ctx, committedRecord.BodyKey); err != nil || !protected {
		t.Fatalf("committed protection marker=%t err=%v", protected, err)
	}

	markedBody := []byte("marked unreferenced body")
	markedRecord := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "restore", Operation: "restore", BodyHash: revisionHash(markedBody)}
	markedKey := generationSweeperHAKey(t, 0, markedRecord)
	if err := s3.PutIfAbsent(ctx, markedKey, markedBody); err != nil {
		t.Fatal(err)
	}
	if err := protector.ProtectGenerationBody(ctx, markedKey); err != nil {
		t.Fatal(err)
	}
	if protected, err := protector.GenerationBodyProtected(ctx, markedKey); err != nil || !protected {
		t.Fatalf("unreferenced protection marker=%t err=%v", protected, err)
	}

	orphanBody := []byte("expired orphan body")
	orphanRecord := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "orphan", Operation: "orphan", BodyHash: revisionHash(orphanBody)}
	orphanKey := generationSweeperHAKey(t, 0, orphanRecord)
	if err := s3.PutIfAbsent(ctx, orphanKey, orphanBody); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := revisions[0].uploadGeneration.Advance(ctx, fmt.Sprintf("ha-generation-advance-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	listed, next, err := s3.ListBodyMetadata(ctx, "", 10)
	if err != nil || next != "" {
		t.Fatalf("list S3 candidates=%+v next=%q err=%v", listed, next, err)
	}
	candidates := map[string]bool{}
	for _, candidate := range listed {
		candidates[candidate.Key] = true
	}
	if !candidates[committedRecord.BodyKey] || !candidates[markedKey] || !candidates[orphanKey] || len(candidates) != 3 {
		t.Fatalf("S3 candidates=%v", candidates)
	}

	sweepers := make([]*generationSweeper, len(revisions))
	for i, index := range revisions {
		sweepers[i], err = newRuntimeGenerationSweeper(index, generationSweeperHAMatureObservation{})
		if err != nil {
			t.Fatalf("create node %d sweeper: %v", i+1, err)
		}
	}
	start := make(chan struct{})
	results := make(chan error, len(revisions)*2)
	var wg sync.WaitGroup
	for i := range revisions {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			<-start
			_, err := sweepers[i].Sweep(ctx, "", 100)
			results <- err
		}(i)
		go func(i int) {
			defer wg.Done()
			<-start
			record := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: fmt.Sprintf("live-%d", i), Operation: fmt.Sprintf("live-%d", i), Action: "artifact.write", Actor: "tester"}
			_, err := revisions[i].Append(ctx, record, []byte(fmt.Sprintf("live body %d", i)))
			results <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("concurrent sweep or write: %v", err)
		}
	}
	if _, err := s3.Get(ctx, orphanKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("orphan remains after concurrent sweep: %v", err)
	}
	if body, err := s3.Get(ctx, markedKey); err != nil || string(body) != string(markedBody) {
		t.Fatalf("marked body=%q err=%v", body, err)
	}
	for i, index := range revisions {
		_, body, err := (artifactStore{index: index}).read(ctx, "ha", "c", "committed", committedID)
		if err != nil || string(body) != string(committedBody) {
			t.Fatalf("node %d committed body=%q err=%v", i+1, body, err)
		}
	}

	if err := stores[2].Close(); err != nil {
		t.Fatalf("close node 3 for failover: %v", err)
	}
	waitForArtifactHAQuorum(t, ctx, stores[0], stores[1])
	failoverBody := []byte("failover orphan body")
	failoverRecord := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "failover", Operation: "failover", BodyHash: revisionHash(failoverBody)}
	failoverKey := generationSweeperHAKey(t, 0, failoverRecord)
	if err := s3.PutIfAbsent(ctx, failoverKey, failoverBody); err != nil {
		t.Fatal(err)
	}
	result, err := sweepers[0].Sweep(ctx, "", 100)
	if err != nil || result.Deleted < 1 {
		t.Fatalf("sweep after failover=%+v err=%v", result, err)
	}
	if _, err := s3.Get(ctx, failoverKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("failover orphan remains: %v", err)
	}
	for i := 0; i < 2; i++ {
		_, body, err := (artifactStore{index: revisions[i]}).read(ctx, "ha", "c", "committed", committedID)
		if err != nil || string(body) != string(committedBody) {
			t.Fatalf("node %d committed body after failover=%q err=%v", i+1, body, err)
		}
	}

	if err := stores[1].Close(); err != nil {
		t.Fatalf("close node 2 for quorum loss: %v", err)
	}
	noQuorumBody := []byte("no quorum orphan body")
	noQuorumRecord := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "no-quorum", Operation: "no-quorum", BodyHash: revisionHash(noQuorumBody)}
	noQuorumKey := generationSweeperHAKey(t, 0, noQuorumRecord)
	if err := s3.PutIfAbsent(ctx, noQuorumKey, noQuorumBody); err != nil {
		t.Fatal(err)
	}
	noQuorumCtx, noQuorumCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer noQuorumCancel()
	if _, err := sweepers[0].Sweep(noQuorumCtx, "", 100); err == nil {
		t.Fatal("sweeper ran without quorum")
	}
	if body, err := s3.Get(ctx, noQuorumKey); err != nil || string(body) != string(noQuorumBody) {
		t.Fatalf("sweeper deleted orphan without quorum: %q err=%v", body, err)
	}

	stores[1], err = openRhizaConfigured(ctx, configs[1])
	if err != nil {
		t.Fatalf("restart node 2 after quorum loss: %v", err)
	}
	waitForArtifactHAQuorum(t, ctx, stores[0], stores[1])
	revisions[1], err = newRevisionStore(ctx, stores[1], objects)
	if err != nil {
		t.Fatalf("recover revision store on node 2: %v", err)
	}
	for i := 0; i < 2; i++ {
		_, body, err := (artifactStore{index: revisions[i]}).read(ctx, "ha", "c", "committed", committedID)
		if err != nil || string(body) != string(committedBody) {
			t.Fatalf("node %d committed body after quorum recovery=%q err=%v", i+1, body, err)
		}
	}
	for attempt := 0; attempt < 3; attempt++ {
		if _, err := sweepers[0].Sweep(ctx, "", 100); err != nil {
			t.Fatalf("sweep after quorum recovery: %v", err)
		}
		if _, err := s3.Get(ctx, noQuorumKey); errors.Is(err, errRevisionObjectNotFound) {
			return
		}
	}
	t.Fatal("sweeper did not collect the orphan after quorum recovery")
}
