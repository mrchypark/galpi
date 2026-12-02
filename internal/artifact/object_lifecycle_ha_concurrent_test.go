package artifact

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

func TestObjectLifecycleHAConcurrentFailover(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires ARTIFACT_TEST_CLOUD_CONTRACT=1 and ARTIFACT_TEST_S3_ENDPOINT; run scripts/rhiza-cloud-contract.sh")
	}
	endpoint := artifactHAFlociEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	bucket := fmt.Sprintf("artifact-lifecycle-ha-concurrent-%d", time.Now().UnixNano())
	accessKey, secretKey := "test", "test"
	if os.Getenv("ARTIFACT_TEST_HA_REAL_S3") == "1" {
		accessKey, secretKey = os.Getenv("GALPI_TEST_REAL_S3_ACCESS_KEY"), os.Getenv("GALPI_TEST_REAL_S3_SECRET_KEY")
		if accessKey == "" || secretKey == "" {
			t.Fatal("real HA storage credentials are required")
		}
	}
	client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatalf("create isolated Floci S3 bucket: %v", err)
	}
	t.Cleanup(func() { artifactHACleanupBucket(t, client, bucket) })

	stores, configs := openArtifactHAQuorumStores(t, ctx, endpoint, bucket)
	objects, closer, err := newRevisionObjects(ctx, configs[0], "ha-lifecycle-content")
	if err != nil {
		t.Fatalf("open Floci S3 revision objects: %v", err)
	}
	if closer != nil {
		t.Cleanup(func() {
			if err := closer.Close(); err != nil {
				t.Error(err)
			}
		})
	}

	revisions := make([]*revisionStore, len(stores))
	for i, store := range stores {
		revisions[i], err = newRevisionStore(ctx, store, objects)
		if err != nil {
			t.Fatalf("open revision store on node %d: %v", i+1, err)
		}
	}

	// A writer's reference commit and a tombstone claim must have one winner.
	body := []byte("racing writer")
	key, hash := lifecycleBodyKey(body)
	key = "body/" + strings.Repeat("f", 64) + "/" + hash
	if _, err := revisions[0].lifecycle.Reserve(ctx, key, hash, "ha-race-reserve"); err != nil {
		t.Fatalf("reserve racing body: %v", err)
	}
	if err := objects.PutIfAbsent(ctx, key, body); err != nil {
		t.Fatalf("put racing body: %v", err)
	}
	record := revision.RevisionRecord{Workspace: "ha", Product: "artifact:lifecycle", Document: "race", Operation: "ha-race-write", Action: "artifact.write", Actor: "tester", BodyHash: hash, BodyKey: key}
	raw := []byte(`{"workspace":"ha","product":"artifact:lifecycle","document":"race","operation":"ha-race-write","body_hash":"` + hash + `","body_key":"` + key + `"}`)
	id := revisionHash(raw)
	guard, guardArgs, err := revisions[2].lifecycle.ReferenceGuard(key)
	if err != nil {
		t.Fatal(err)
	}
	marker, err := revisions[2].lifecycle.ReferenceCommitStatement(key, "ha-race-reference", id, record)
	if err != nil {
		t.Fatal(err)
	}
	request := rhiza.ExecuteRequest{RequestID: "ha-race-reference", Statements: []rhiza.SQLStatement{
		{SQL: `INSERT INTO operable_revision_head(workspace,product,document,revision,parent,operation,record) SELECT ?,?,?,?,?,?,? WHERE ` + guard, Args: append([]any{"ha", "artifact:lifecycle", "race", id, "", "ha-race-write", string(raw)}, guardArgs...)},
		marker,
	}}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var claimed bool
	var claimErr, writeErr error
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		claimed, claimErr = revisions[1].lifecycle.ClaimDeletion(ctx, key, "ha-race-delete")
	}()
	go func() {
		defer wg.Done()
		<-start
		_, writeErr = stores[2].db.Execute(ctx, request)
	}()
	close(start)
	wg.Wait()
	if claimErr != nil || writeErr != nil {
		t.Fatalf("racing tombstone and writer: claim=%v write=%v", claimErr, writeErr)
	}
	state, err := revisions[0].lifecycle.get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := stores[0].db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace='ha' AND product='artifact:lifecycle' AND document='race'`, Consistency: stores[0].readConsistency()})
	if err != nil {
		t.Fatal(err)
	}
	if claimed {
		if state.State != objectDeleting || len(rows.Rows) != 0 {
			t.Fatalf("tombstone won with state=%q heads=%d", state.State, len(rows.Rows))
		}
		if ok, err := revisions[0].lifecycle.ClaimDeletion(ctx, key, "ha-race-delete"); err != nil || !ok {
			t.Fatalf("retry tombstone after race: %v %v", ok, err)
		}
	} else if state.State != objectReferenced || len(rows.Rows) != 1 {
		t.Fatalf("writer won with state=%q heads=%d", state.State, len(rows.Rows))
	}

}
