package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

// TestDriveBodiesCloudContract uses the native S3, GCS, and Azure SDK control
// stores with a local Drive protocol boundary. It does not establish parity
// with the live Google Drive service.
func TestDriveBodiesCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
	}
	endpoints := map[string]*url.URL{}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
		if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
			t.Fatalf("%s endpoint must be loopback HTTP with port", provider)
		}
		endpoints[provider] = endpoint
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], fmt.Sprintf("artifact-drive-%d", time.Now().UnixNano()))
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := rhizaConfigForPaths(t.TempDir()+"/rhiza", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
			control, closer, err := newRevisionObjects(ctx, cfg, "drive-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			fake := newDriveTestServer(t)
			binding, _ := json.Marshal(struct {
				Provider string `json:"provider"`
				Folder   string `json:"folder_id"`
				Account  string `json:"account_id"`
			}{"drive", "folder-1", "account-1"})
			bindingStore, err := revisionControlRecord(control, "drive-contract/body-backend-v1")
			if err != nil {
				t.Fatal(err)
			}
			nativeBody := []byte("native body blocks unmarked Drive upgrade")
			nativeKey := driveBodyKey(nativeBody)
			if err := control.PutIfAbsent(ctx, nativeKey, nativeBody); err != nil {
				t.Fatal(err)
			}
			if err := ensureDrivePrefixAvailable(ctx, control, "drive-contract", bindingStore); err == nil {
				t.Fatal("accepted an old native prefix without a backend marker")
			}
			if _, err := bindingStore.Load(ctx); !errors.Is(err, errSweepObservationNotFound) {
				t.Fatalf("upgrade guard created binding marker: %v", err)
			}
			if err := control.Delete(ctx, nativeKey); err != nil {
				t.Fatal(err)
			}
			if err := ensureDrivePrefixAvailable(ctx, control, "drive-contract", bindingStore); err != nil {
				t.Fatalf("empty prefix rejected: %v", err)
			}
			if err := bindRevisionBodyBackend(ctx, bindingStore, binding); err != nil {
				t.Fatal(err)
			}
			if err := bindRevisionBodyBackend(ctx, bindingStore, []byte(`{"provider":"native"}`)); err == nil {
				t.Fatal("accepted a native binding after Drive binding")
			}
			objects, err := newDriveRevisionObjects(control, "drive-contract", "folder-1", "account-1", fake.service(t), fake.server.Client())
			if err != nil {
				t.Fatal(err)
			}

			index, err := openRhizaConfigured(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := ensureEmptyDriveMetadata(ctx, index); err != nil {
				_ = index.Close()
				t.Fatalf("fresh metadata rejected: %v", err)
			}
			revisions, err := newRevisionStore(ctx, index, objects)
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			releases, err := newArtifactReleaseStore(ctx, artifactStore{index: revisions}, index)
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			artifacts := artifactStore{index: revisions}
			body := []byte("Drive body version one survives Rhiza metadata recovery")
			revision, err := artifacts.append(ctx, "w", "pages", "home", "", "create-home-v1", "tester", body)
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			if err := ensureEmptyDriveMetadata(ctx, index); err == nil {
				_ = index.Close()
				t.Fatal("new Drive namespace accepted existing revisions")
			}
			manifest, err := releases.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: revision}}})
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			if _, err := releases.ActivateRelease(ctx, "w", "pages", "r1", 0, "activate-r1"); err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			newBody := []byte("Drive body version two survives Rhiza metadata recovery")
			second, err := artifacts.append(ctx, "w", "pages", "home", revision, "create-home-v2", "tester", newBody)
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			secondManifest, err := releases.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r2", References: []ArtifactReleaseReference{{Name: "home", Revision: second}}})
			if err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			if _, err := releases.ActivateRelease(ctx, "w", "pages", "r2", 1, "activate-r2"); err != nil {
				_ = index.Close()
				t.Fatal(err)
			}
			if rollback, err := releases.ActivateRelease(ctx, "w", "pages", "r1", 2, "rollback-r1"); err != nil || rollback.Generation != 3 {
				_ = index.Close()
				t.Fatalf("rollback=%+v err=%v", rollback, err)
			}
			if err := index.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(cfg.DataDir); err != nil {
				t.Fatal(err)
			}

			// A new Rhiza metadata store reads its durable archive while a fresh
			// Drive adapter resolves the same mapping from the control provider.
			restoredIndex, err := openRhizaConfigured(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer restoredIndex.Close()
			fresh, err := newDriveRevisionObjects(control, "drive-contract", "folder-1", "account-1", fake.service(t), fake.server.Client())
			if err != nil {
				t.Fatal(err)
			}
			restored, err := newRevisionStore(ctx, restoredIndex, fresh)
			if err != nil {
				t.Fatal(err)
			}
			restoredReleases, err := newArtifactReleaseStore(ctx, artifactStore{index: restored}, restoredIndex)
			if err != nil {
				t.Fatal(err)
			}
			restoredArtifacts := artifactStore{index: restored}
			if head, err := restoredArtifacts.head(ctx, "w", "pages", "home"); err != nil || head != second {
				t.Fatalf("restored head=%q want=%q err=%v", head, second, err)
			}
			if _, got, err := restoredArtifacts.read(ctx, "w", "pages", "home", revision); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("restored body=%q err=%v", got, err)
			}
			if _, got, err := restoredArtifacts.read(ctx, "w", "pages", "home", second); err != nil || !bytes.Equal(got, newBody) {
				t.Fatalf("restored new body=%q err=%v", got, err)
			}
			if got, err := restoredReleases.ReadRelease(ctx, "w", "pages", "r1"); err != nil || got.ID != manifest.ID {
				t.Fatalf("restored release=%+v err=%v", got, err)
			}
			if got, err := restoredReleases.ReadRelease(ctx, "w", "pages", "r2"); err != nil || got.ID != secondManifest.ID {
				t.Fatalf("restored r2=%+v err=%v", got, err)
			}
			if active, err := restoredReleases.ActiveRelease(ctx, "w", "pages"); err != nil || active.ReleaseID != "r1" || active.Generation != 3 {
				t.Fatalf("restored active=%+v err=%v", active, err)
			}
			if history, err := restoredReleases.ActivationHistory(ctx, "w", "pages"); err != nil || len(history) != 3 || history[2].ReleaseID != "r1" || history[2].Generation != 3 {
				t.Fatalf("restored history=%+v err=%v", history, err)
			}
			if retry, err := restoredArtifacts.append(ctx, "w", "pages", "home", "", "create-home-v1", "tester", body); err != nil || retry != revision {
				t.Fatalf("retry revision=%q want=%q err=%v", retry, revision, err)
			}
			if retry, err := restoredArtifacts.append(ctx, "w", "pages", "home", revision, "create-home-v2", "tester", newBody); err != nil || retry != second {
				t.Fatalf("retry second=%q want=%q err=%v", retry, second, err)
			}
		})
	}
}
