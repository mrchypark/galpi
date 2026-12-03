package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
)

func TestArtifactRevisionHAQuorumIntegration(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires ARTIFACT_TEST_CLOUD_CONTRACT=1 and ARTIFACT_TEST_S3_ENDPOINT; run scripts/rhiza-cloud-contract.sh")
	}
	endpoint := artifactHAFlociEndpoint(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	bucket := fmt.Sprintf("artifact-ha-quorum-%d", time.Now().UnixNano())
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
	if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
		t.Fatalf("create isolated Floci S3 bucket: %v", err)
	}
	t.Cleanup(func() { artifactHACleanupBucket(t, client, bucket) })

	stores, configs := openArtifactHAQuorumStores(t, ctx, endpoint, bucket)
	objects, closer, err := newRevisionObjects(ctx, configs[0], "ha-revision-content")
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
	indexes := make([]*revisionStore, len(stores))
	indexErrs := make([]error, len(stores))
	var indexWG sync.WaitGroup
	for i, store := range stores {
		indexWG.Add(1)
		go func(i int, store *rhizaStore) {
			defer indexWG.Done()
			indexes[i], indexErrs[i] = newRevisionStore(ctx, store, objects)
		}(i, store)
	}
	indexWG.Wait()
	for i, err := range indexErrs {
		if err != nil {
			t.Fatalf("open revision index %s: %v", stores[i].nodeID, err)
		}
	}
	artifacts := make([]artifactStore, len(indexes))
	for i, index := range indexes {
		artifacts[i] = artifactStore{index: index}
	}

	// Operator recovery uses the live cluster and refuses active identities.
	maintenance := peerRecoveryHTTPHandler(indexes[0])
	callRecovery := func(peer string) int {
		request := httptest.NewRequest(http.MethodPost, "/api/v1/maintenance/peers/"+peer+"/recover", strings.NewReader(`{"writer_fenced":true}`)).WithContext(ctx)
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		maintenance.ServeHTTP(response, request)
		return response.Code
	}
	if status := callRecovery(stores[1].nodeID); status != http.StatusConflict {
		t.Fatalf("active peer recovery status=%d", status)
	}
	var retired pendingRevision
	if err := json.Unmarshal(historicalGenerationPending, &retired); err != nil {
		t.Fatal(err)
	}
	retired.NodeID = "retired-peer"
	if _, err := indexes[0].lifecycle.Reserve(ctx, retired.Record.BodyKey, retired.Record.BodyHash, retired.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	if err := objects.PutIfAbsent(ctx, retired.Record.BodyKey, []byte("historic generation body")); err != nil {
		t.Fatal(err)
	}
	result, err := stores[0].db.Execute(ctx, retired.Request)
	if err != nil || result.Status != rhiza.MutationCommitted {
		t.Fatalf("seed retired peer: %s %v", result.Status, err)
	}
	journal, err := json.Marshal(retired)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(retired.Request.RequestID)), journal); err != nil {
		t.Fatal(err)
	}
	if status := callRecovery(retired.NodeID); status != http.StatusNoContent {
		t.Fatalf("retired peer recovery status=%d, retry detail: %v", status, indexes[0].RecoverPeerNode(ctx, retired.NodeID))
	}
	if _, err := objects.Get(ctx, "pending/"+revisionHash([]byte(retired.Request.RequestID))); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("retired journal was not compacted: %v", err)
	}

	// Identical retries sent to different voters must return one revision.
	type writeResult struct {
		id  string
		err error
	}
	retries := make(chan writeResult, len(artifacts))
	startRetries := make(chan struct{})
	for _, artifact := range artifacts {
		go func(artifact artifactStore) {
			<-startRetries
			id, err := artifact.append(ctx, "ha-workspace", "ha-collection", "same-request", "", "same-operation", "tester", []byte("same body"))
			retries <- writeResult{id, err}
		}(artifact)
	}
	close(startRetries)
	var retryID string
	for range artifacts {
		result := <-retries
		if result.err != nil || result.id == "" || (retryID != "" && result.id != retryID) {
			t.Fatalf("cross-node retry: id=%q err=%v, first=%q", result.id, result.err, retryID)
		}
		retryID = result.id
	}

	const workspace, collection, name = "ha-workspace", "ha-collection", "ha-artifact"
	seed, err := artifacts[0].append(ctx, workspace, collection, name, "", "seed", "tester", []byte("version-1"))
	if err != nil {
		t.Fatalf("seed artifact: %v", err)
	}
	for i := 1; i < len(artifacts); i++ {
		head, err := artifacts[i].head(ctx, workspace, collection, name)
		if err != nil || head != seed {
			t.Fatalf("node %d head = %q, %v; want %q", i+1, head, err, seed)
		}
		_, body, err := artifacts[i].read(ctx, workspace, collection, name, seed)
		if err != nil || string(body) != "version-1" {
			t.Fatalf("node %d read = %q, %v", i+1, body, err)
		}
	}
	// Concurrent advances from the same parent must commit exactly one version.
	results := make(chan error, len(artifacts))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, artifact := range artifacts {
		wg.Add(1)
		go func(i int, artifact artifactStore) {
			defer wg.Done()
			<-start
			_, err := artifact.append(ctx, workspace, collection, name, seed, fmt.Sprintf("advance-%d", i+1), "tester", []byte(fmt.Sprintf("version-2-%d", i+1)))
			results <- err
		}(i, artifact)
	}
	close(start)
	wg.Wait()
	close(results)
	wins, conflicts := 0, 0
	for err := range results {
		switch {
		case err == nil:
			wins++
		case errors.Is(err, errRevisionConflict):
			conflicts++
		default:
			t.Fatalf("concurrent version advance: %v", err)
		}
	}
	if wins != 1 || conflicts != len(artifacts)-1 {
		t.Fatalf("concurrent version advances: wins=%d conflicts=%d", wins, conflicts)
	}

	releases := make([]*artifactReleaseStore, len(stores))
	releaseErrs := make([]error, len(stores))
	var releaseWG sync.WaitGroup
	for i := range stores {
		releaseWG.Add(1)
		go func(i int) {
			defer releaseWG.Done()
			releases[i], releaseErrs[i] = newArtifactReleaseStore(ctx, artifacts[i], stores[i])
		}(i)
	}
	releaseWG.Wait()
	for i, err := range releaseErrs {
		if err != nil {
			t.Fatalf("open release store %d: %v", i, err)
		}
	}
	current, err := artifacts[1].head(ctx, workspace, collection, name)
	if err != nil {
		t.Fatal(err)
	}
	for _, release := range []artifactReleaseManifest{
		{ID: "release-1", References: []ArtifactReleaseReference{{Name: name, Revision: seed}}},
		{ID: "release-2", References: []ArtifactReleaseReference{{Name: name, Revision: current}}},
	} {
		if _, err := releases[0].CreateRelease(ctx, workspace, collection, release); err != nil {
			t.Fatalf("create release: %v", err)
		}
	}
	for i, activation := range []struct{ id, operation string }{{"release-1", "activate-1"}, {"release-2", "activate-2"}, {"release-1", "rollback"}} {
		out, err := releases[i].ActivateRelease(ctx, workspace, collection, activation.id, int64(i), activation.operation)
		if err != nil || out.Generation != int64(i+1) {
			t.Fatalf("activation %d: %+v %v", i, out, err)
		}
	}
	active, err := releases[0].ActiveRelease(ctx, workspace, collection)
	if err != nil || active.ReleaseID != "release-1" || active.Generation != 3 {
		t.Fatalf("cross-node rollback: %+v %v", active, err)
	}
	if _, err := releases[2].CreateRelease(ctx, workspace, collection, artifactReleaseManifest{ID: "release-1", References: []ArtifactReleaseReference{{Name: name, Revision: seed}}}); err != nil {
		t.Fatalf("retry release creation on another voter: %v", err)
	}
	if retry, err := releases[0].ActivateRelease(ctx, workspace, collection, "release-1", 2, "rollback"); err != nil || retry.Generation != 3 {
		t.Fatalf("retry activation on another voter: %+v %v", retry, err)
	}
	if _, err := releases[0].ActivateRelease(ctx, workspace, collection, "release-2", 2, "rollback"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("accepted a different activation for the same operation: %v", err)
	}
	if _, err := releases[0].ActivateRelease(ctx, workspace, collection, "release-2", 0, "stale-retry"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale activation did not conflict: %v", err)
	}
	if _, err := releases[1].ActivateRelease(ctx, workspace, collection, "release-2", 0, "stale-retry"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("stale activation retry on another voter did not conflict: %v", err)
	}
	originalNode := releases[0].nodeID
	releases[0].nodeID = "operable-1"
	legacy := artifactReleaseManifest{ID: "local-origin", References: []ArtifactReleaseReference{{Name: name, Revision: seed}}}
	if _, err := releases[0].CreateRelease(ctx, workspace, collection, legacy); err != nil {
		t.Fatalf("create release with Local node identity: %v", err)
	}
	releases[0].nodeID = originalNode
	if _, err := releases[1].CreateRelease(ctx, workspace, collection, legacy); err != nil {
		t.Fatalf("retry Local-origin release on HA voter: %v", err)
	}

	// The write commits, but the originating node loses the acknowledgement.
	execute := indexes[2].execute
	indexes[2].execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		result, err := execute(ctx, request)
		if err != nil {
			return result, err
		}
		return result, errors.New("simulated lost acknowledgement")
	}
	if _, err := artifacts[2].append(ctx, workspace, collection, "lost-ack", "", "lost-ack-operation", "tester", []byte("durable")); err == nil {
		t.Fatal("accepted a write with a lost acknowledgement")
	}
	if _, err := newRevisionStore(ctx, stores[0], objects); err != nil {
		t.Fatalf("foreign peer confirm and compact lost acknowledgement: %v", err)
	}
	if err := indexes[2].Ready(ctx); err != nil {
		t.Fatalf("owner recovered after foreign journal compaction: %v", err)
	}

	if err := stores[2].Close(); err != nil {
		t.Fatalf("close node 3: %v", err)
	}
	waitForArtifactHAQuorum(t, ctx, stores[0], stores[1])
	retried, err := artifacts[0].append(ctx, workspace, collection, "lost-ack", "", "lost-ack-operation", "tester", []byte("durable"))
	if err != nil || retried == "" {
		t.Fatalf("retry committed write on another voter: %q %v", retried, err)
	}
	active, err = releases[1].ActiveRelease(ctx, workspace, collection)
	if err != nil || active.ReleaseID != "release-1" || active.Generation != 3 {
		t.Fatalf("rollback after one-node failover: %+v %v", active, err)
	}

	head, err := artifacts[0].head(ctx, workspace, collection, name)
	if err != nil {
		t.Fatalf("read head after one-node failover: %v", err)
	}
	advanced, err := artifacts[1].append(ctx, workspace, collection, name, head, "after-failover", "tester", []byte("version-after-failover"))
	if err != nil {
		t.Fatalf("write after one-node failover: %v", err)
	}
	if got, body, err := artifacts[0].read(ctx, workspace, collection, name, advanced); err != nil || got.Parent != head || string(body) != "version-after-failover" {
		t.Fatalf("read after one-node failover = %+v, %q, %v", got, body, err)
	}
	stores[2], err = openRhizaConfigured(ctx, configs[2])
	if err != nil {
		t.Fatalf("restart node with unacknowledged write: %v", err)
	}
	if _, err := newRevisionStore(ctx, stores[2], objects); err != nil {
		t.Fatalf("recover unacknowledged committed write: %v", err)
	}
	if err := stores[2].Close(); err != nil {
		t.Fatalf("close recovered node 3: %v", err)
	}

	if err := stores[1].Close(); err != nil {
		t.Fatalf("close node 2: %v", err)
	}
	noQuorumCtx, noQuorumCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer noQuorumCancel()
	if err := stores[0].CheckQuorum(noQuorumCtx); err == nil {
		t.Fatal("single remaining node reported quorum")
	}
	readCtx, readCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer readCancel()
	if _, err := artifacts[0].head(readCtx, workspace, collection, name); err == nil {
		t.Fatal("single remaining node served a linearizable revision read")
	}
	releaseCtx, releaseCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer releaseCancel()
	if _, err := releases[0].ActiveRelease(releaseCtx, workspace, collection); err == nil {
		t.Fatal("single remaining node served a linearizable release read")
	}

	stores[1], err = openRhizaConfigured(ctx, configs[1])
	if err != nil {
		t.Fatalf("restart node 2: %v", err)
	}
	waitForArtifactHAQuorum(t, ctx, stores[0], stores[1])
	restartedIndex, err := newRevisionStore(ctx, stores[1], objects)
	if err != nil {
		t.Fatalf("recover restarted node index: %v", err)
	}
	restartedArtifact := artifactStore{index: restartedIndex}
	if _, body, err := restartedArtifact.read(ctx, workspace, collection, name, advanced); err != nil || string(body) != "version-after-failover" {
		t.Fatalf("read recovered revision: %q %v", body, err)
	}
	restartedReleases, err := newArtifactReleaseStore(ctx, restartedArtifact, stores[1])
	if err != nil {
		t.Fatalf("recover restarted node releases: %v", err)
	}
	active, err = restartedReleases.ActiveRelease(ctx, workspace, collection)
	if err != nil || active.ReleaseID != "release-1" || active.Generation != 3 {
		t.Fatalf("recover active rollback: %+v %v", active, err)
	}
}

func openArtifactHAQuorumStores(t *testing.T, ctx context.Context, endpoint *url.URL, bucket string) ([]*rhizaStore, []rhiza.Config) {
	t.Helper()
	const clusterID = "galpi-artifact-ha-quorum"
	ids := []string{"artifact-ha-1", "artifact-ha-2", "artifact-ha-3"}
	addresses := make([]string, len(ids))
	tokens := make([]string, len(ids))
	dataDirs := make([]string, len(ids))
	members := make([]rhiza.Member, len(ids))
	for i, id := range ids {
		addresses[i] = artifactHAFreeUDPAddr(t)
		tokens[i] = "artifact-ha-peer-token-" + id
		dataDirs[i] = filepath.Join(t.TempDir(), id)
		members[i] = rhiza.Member{
			ID:        rhiza.NodeID(id),
			PeerURL:   "quic://" + addresses[i],
			PublicKey: rhiza.PeerPublicKey(clusterID, id, tokens[i]),
		}
	}
	configs := make([]rhiza.Config, len(ids))
	accessKey, secretKey := "test", "test"
	if os.Getenv("ARTIFACT_TEST_HA_REAL_S3") == "1" {
		accessKey, secretKey = os.Getenv("GALPI_TEST_REAL_S3_ACCESS_KEY"), os.Getenv("GALPI_TEST_REAL_S3_SECRET_KEY")
		if accessKey == "" || secretKey == "" {
			t.Fatal("real HA storage credentials are required")
		}
	}
	durability, err := artifactRhizaDurability()
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		configs[i] = rhiza.Config{
			ClusterID:             clusterID,
			NodeID:                id,
			DataDir:               dataDirs[i],
			PeerAddr:              addresses[i],
			PeerToken:             tokens[i],
			AdminToken:            "artifact-ha-admin-token",
			EnableReconfiguration: true,
			Members:               members,
			ObjStoreProvider:      rhiza.ObjectStoreProviderS3,
			ObjStoreEndpoint:      endpoint.Host,
			ObjStoreBucket:        bucket,
			ObjStorePrefix:        "ha-quorum-archive",
			ObjStoreRegion:        "us-east-1",
			ObjStoreInsecure:      true,
			ObjStoreAccessKey:     accessKey,
			ObjStoreSecretKey:     secretKey,
			ObjStoreDurability:    durability,
		}
		if err := validateArtifactRuntimeConfig(configs[i], "ha-revision-content"); err != nil {
			t.Fatalf("validate HA node %s: %v", id, err)
		}
	}

	stores := make([]*rhizaStore, len(ids))
	errs := make([]error, len(ids))
	var wg sync.WaitGroup
	for i := range ids {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			stores[i], errs[i] = openRhizaConfigured(ctx, configs[i])
		}(i)
	}
	wg.Wait()
	t.Cleanup(func() {
		for _, store := range stores {
			if store != nil {
				_ = store.Close()
			}
		}
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("open HA node %s: %v", ids[i], err)
		}
	}
	waitForArtifactHAQuorum(t, ctx, stores...)
	return stores, configs
}

func artifactHAFlociEndpoint(t *testing.T) *url.URL {
	t.Helper()
	endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_S3_ENDPOINT"))
	if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
		t.Fatal("ARTIFACT_TEST_S3_ENDPOINT must be a loopback HTTP endpoint with a port")
	}
	return endpoint
}

func artifactHACleanupBucket(t *testing.T, client *minio.Client, bucket string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for object := range client.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
		if object.Err != nil {
			t.Errorf("list isolated Floci S3 bucket: %v", object.Err)
			return
		}
		if err := client.RemoveObject(ctx, bucket, object.Key, minio.RemoveObjectOptions{}); err != nil {
			t.Errorf("remove isolated Floci S3 object %q: %v", object.Key, err)
			return
		}
	}
	if err := client.RemoveBucket(ctx, bucket); err != nil {
		t.Errorf("remove isolated Floci S3 bucket: %v", err)
	}
}

func artifactHAFreeUDPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.LocalAddr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func waitForArtifactHAQuorum(t *testing.T, parent context.Context, stores ...*rhizaStore) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready := true
		for _, store := range stores {
			probeCtx, probeCancel := context.WithTimeout(ctx, time.Second)
			err := store.CheckQuorum(probeCtx)
			probeCancel()
			if err != nil {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("HA quorum did not become ready: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}
