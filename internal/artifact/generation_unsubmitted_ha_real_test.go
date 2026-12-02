package artifact

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func TestGenerationUnsubmittedHARealS3DelayedWriterRetriesAfterSweep(t *testing.T) {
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
	bucket := fmt.Sprintf("artifact-unsubmitted-ha-%d", time.Now().UnixNano())
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatalf("create isolated S3 bucket: %v", err)
	}
	t.Cleanup(func() { artifactHACleanupBucket(t, client, bucket) })

	stores, configs := openArtifactHAQuorumStores(t, ctx, endpoint, bucket)
	objects, closer, err := newRevisionObjects(ctx, configs[0], "ha-unsubmitted-content")
	if err != nil {
		t.Fatalf("open S3 revision objects: %v", err)
	}
	if closer != nil {
		t.Cleanup(func() {
			if err := closer.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	base, ok := objects.(*s3RevisionObjects)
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

	delayed := &delayedProtectionRealS3{s3RevisionObjects: base, started: make(chan string, 1), release: make(chan struct{})}
	revisions[0].objects = delayed
	releaseWriter := func() {
		select {
		case <-delayed.release:
		default:
			close(delayed.release)
		}
	}
	defer releaseWriter()

	record := revision.RevisionRecord{Workspace: "ha", Product: "artifact:c", Document: "unsubmitted", Operation: "unsubmitted", Action: "artifact.write", Actor: "tester"}
	body := []byte("retried HA body")
	type appendResult struct {
		id  string
		err error
	}
	finished := make(chan appendResult, 1)
	go func() {
		id, err := revisions[0].Append(ctx, record, body)
		finished <- appendResult{id: id, err: err}
	}()

	var oldKey string
	select {
	case oldKey = <-delayed.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for i := 0; i < 3; i++ {
		if _, err := revisions[1].uploadGeneration.Advance(ctx, fmt.Sprintf("unsubmitted-ha-advance-%d", i)); err != nil {
			t.Fatalf("advance generation from node B: %v", err)
		}
	}
	sweeper, err := newRuntimeGenerationSweeper(revisions[2], generationSweeperHAMatureObservation{})
	if err != nil {
		t.Fatalf("create node C sweeper: %v", err)
	}
	result, err := sweeper.Sweep(ctx, "", 100)
	if err != nil || result.Deleted != 1 {
		t.Fatalf("node C sweep=%+v err=%v", result, err)
	}
	if _, err := base.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("old unsubmitted body remains: %v", err)
	}
	oldLifecycle, err := revisions[2].lifecycle.get(ctx, oldKey)
	if err != nil || oldLifecycle.State != objectPending {
		t.Fatalf("old lifecycle=%+v err=%v", oldLifecycle, err)
	}
	if protected, err := base.GenerationBodyProtected(ctx, oldKey); err != nil || protected {
		t.Fatalf("collected marker protected=%v err=%v", protected, err)
	}
	pendingBefore, err := base.List(ctx, "pending")
	if err != nil || len(pendingBefore) != 1 {
		t.Fatalf("pending before peer recovery=%v err=%v", pendingBefore, err)
	}
	if _, err := newRevisionStore(ctx, stores[1], base); err != nil {
		t.Fatalf("recover peer journal: %v", err)
	}
	pendingAfter, err := base.List(ctx, "pending")
	if err != nil || len(pendingAfter) != 0 {
		t.Fatalf("pending after peer recovery=%v err=%v", pendingAfter, err)
	}

	releaseWriter()
	var appended appendResult
	select {
	case appended = <-finished:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if appended.err != nil || appended.id == "" {
		t.Fatalf("node A delayed append=%+v", appended)
	}
	oldLifecycle, err = revisions[2].lifecycle.get(ctx, oldKey)
	if err != nil || oldLifecycle.State != objectAbandoned {
		t.Fatalf("retired lifecycle=%+v err=%v", oldLifecycle, err)
	}
	_, stored, _, err := revisions[1].Operation(ctx, record.Workspace, record.Product, record.Document, record.Operation)
	if err != nil || stored.BodyKey == oldKey || !strings.HasPrefix(stored.BodyKey, "enroute/v2/") {
		t.Fatalf("node B retried body key=%q old=%q err=%v", stored.BodyKey, oldKey, err)
	}
	rows, err := stores[1].db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT record FROM operable_revision_history WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: stores[1].readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		t.Fatalf("revision history rows=%v err=%v", rows.Rows, err)
	}
	history, ok := rows.Rows[0][0].(string)
	if !ok || strings.Contains(history, oldKey) {
		t.Fatalf("revision history=%q", history)
	}
	_, got, err := (artifactStore{index: revisions[1]}).read(ctx, record.Workspace, "c", record.Document, appended.id)
	if err != nil || string(got) != string(body) {
		t.Fatalf("node B read retried body=%q err=%v", got, err)
	}
}
