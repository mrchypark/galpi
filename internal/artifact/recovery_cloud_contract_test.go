package artifact

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
	"google.golang.org/api/option"
)

// TestArtifactCloudProxy exposes isolated emulators on loopback.
// The contract runner reaches them through this bridge.
func TestArtifactCloudProxy(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_PROXY") != "1" {
		t.Skip("emulator proxy helper")
	}
	pairs := [][2]string{{"4588", os.Getenv("ARTIFACT_TEST_GCS_IP")}, {"4577", os.Getenv("ARTIFACT_TEST_AZURE_IP")}}
	if s3IP := os.Getenv("ARTIFACT_TEST_S3_IP"); s3IP != "" {
		pairs = append(pairs, [2]string{"4566", s3IP})
	}
	for _, pair := range pairs {
		pair := pair
		ip := net.ParseIP(pair[1])
		if ip == nil || !ip.IsPrivate() {
			t.Fatalf("invalid internal emulator address %q", pair[1])
		}
		listener, err := net.Listen("tcp", "127.0.0.1:"+pair[0])
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		go func() {
			for {
				client, err := listener.Accept()
				if err != nil {
					return
				}
				go func() {
					defer client.Close()
					upstream, err := net.DialTimeout("tcp", net.JoinHostPort(pair[1], pair[0]), 5*time.Second)
					if err != nil {
						return
					}
					defer upstream.Close()
					go io.Copy(upstream, client)
					_, _ = io.Copy(client, upstream)
				}()
			}
		}()
	}
	select {}
}

// TestArtifactRecoveryCloudContract restores only data created by this test
// through the production Rhiza and revision-object startup paths.
func TestArtifactRecoveryCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
	}
	endpoints := map[string]*url.URL{}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		u, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
		if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() || u.Port() == "" {
			t.Fatalf("%s endpoint must be loopback HTTP with port", provider)
		}
		endpoints[provider] = u
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("artifact-service-recovery-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoints[provider], bucket)
			root := t.TempDir()
			data, config := filepath.Join(root, "data"), filepath.Join(root, "object.json")
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(config, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("ARTIFACT_RHIZA_DIR", data)
			t.Setenv(rhizaBackupDirEnv, "")
			t.Setenv(rhizaObjectConfigEnv, config)
			cfg, err := rhizaConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			cfg.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
			revisions, release, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
			closed := false
			t.Cleanup(func() {
				if !closed {
					closeRuntime()
				}
			})

			artifacts := artifactStore{index: revisions}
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
				t.Fatalf("activate r1: %+v: %v", firstActivation, err)
			}
			secondActivation, err := release.ActivateRelease(ctx, "w", "pages", "r2", 1, "activate-r2")
			if err != nil || secondActivation.Generation != 2 {
				t.Fatalf("activate r2: %+v: %v", secondActivation, err)
			}
			rollback, err := release.ActivateRelease(ctx, "w", "pages", "r1", 2, "rollback-r1")
			if err != nil || rollback.Generation != 3 {
				t.Fatalf("rollback r1: %+v: %v", rollback, err)
			}
			history, err := release.ActivationHistory(ctx, "w", "pages")
			if err != nil || !reflect.DeepEqual(history, []ArtifactReleaseActivation{firstActivation, secondActivation, rollback}) {
				t.Fatalf("source history: %+v: %v", history, err)
			}
			// The write commits, but its acknowledgement is lost before the caller receives it.
			execute := release.execute
			release.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				result, err := execute(ctx, request)
				if err != nil {
					return result, err
				}
				return result, errors.New("simulated lost acknowledgement")
			}
			release.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
				return rhiza.ResolveExecuteResult{}, errors.New("simulated confirmation unavailable")
			}
			if _, err := release.ActivateRelease(ctx, "w", "pages", "r2", 3, "lost-ack"); err == nil {
				t.Fatal("accepted an activation without acknowledgement")
			}
			lostAck := ArtifactReleaseActivation{ReleaseID: "r2", Generation: 4, Operation: "lost-ack"}
			history = append(history, lostAck)
			closeRuntime()
			closed = true
			if err := os.RemoveAll(data); err != nil {
				t.Fatalf("remove disposable local Rhiza data: %v", err)
			}
			if _, err := os.Stat(data); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("disposable local Rhiza data remains: %v", err)
			}

			revisions, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
			closed = false
			artifacts = artifactStore{index: revisions}
			for _, want := range []struct{ name, revision string }{{"home", second}, {"about", about}} {
				got, err := artifacts.head(ctx, "w", "pages", want.name)
				if err != nil || got != want.revision {
					t.Fatalf("recovered %s head=%q want=%q err=%v", want.name, got, want.revision, err)
				}
			}
			if _, body, err := artifacts.read(ctx, "w", "pages", "home", first); err != nil || string(body) != "home version one" {
				t.Fatalf("recovered old body=%q err=%v", body, err)
			}
			for _, want := range []artifactReleaseManifest{r1, r2} {
				got, err := release.ReadRelease(ctx, "w", "pages", want.ID)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("recovered release %s=%+v want=%+v err=%v", want.ID, got, want, err)
				}
			}
			active, err := release.ActiveRelease(ctx, "w", "pages")
			if err != nil || active.ReleaseID != lostAck.ReleaseID || active.Generation != lostAck.Generation {
				t.Fatalf("recovered active=%+v want release=%q generation=%d err=%v", active, lostAck.ReleaseID, lostAck.Generation, err)
			}
			gotHistory, err := release.ActivationHistory(ctx, "w", "pages")
			if err != nil || !reflect.DeepEqual(gotHistory, history) {
				t.Fatalf("recovered history=%+v want=%+v err=%v", gotHistory, history, err)
			}
			if retry, err := artifacts.append(ctx, "w", "pages", "home", first, "home-v2", "alice", []byte("home version two")); err != nil || retry != second {
				t.Fatalf("recovered revision idempotency=%q want=%q err=%v", retry, second, err)
			}
			if retry, err := release.ActivateRelease(ctx, "w", "pages", "r1", 2, "rollback-r1"); err != nil || retry != rollback {
				t.Fatalf("recovered activation idempotency=%+v want=%+v err=%v", retry, rollback, err)
			}
			if retry, err := release.ActivateRelease(ctx, "w", "pages", "r2", 3, "lost-ack"); err != nil || retry != lostAck {
				t.Fatalf("recovered unacknowledged activation=%+v want=%+v err=%v", retry, lostAck, err)
			}
			third, err := artifacts.append(ctx, "w", "pages", "home", second, "home-v3", "alice", []byte("home version three"))
			if err != nil {
				t.Fatal(err)
			}
			if got, err := artifacts.head(ctx, "w", "pages", "home"); err != nil || got != third {
				t.Fatalf("head after recovery write=%q want=%q err=%v", got, third, err)
			}
			if _, err := release.CreateRelease(ctx, "w", "pages", artifactReleaseManifest{ID: "r3", References: []ArtifactReleaseReference{{Name: "home", Revision: third}, {Name: "about", Revision: about}}}); err != nil {
				t.Fatal(err)
			}
			if after, err := release.ActivateRelease(ctx, "w", "pages", "r3", 4, "activate-r3"); err != nil || after.Generation != 5 {
				t.Fatalf("activate after recovery=%+v err=%v", after, err)
			}
			closeRuntime()
			closed = true
		})
	}
}

func TestArtifactAsyncArchiveGracefulRecovery(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
			if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
				t.Fatal("endpoint must be loopback HTTP with port")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("artifact-async-recovery-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, bucket)
			root := t.TempDir()
			data, config := filepath.Join(root, "data"), filepath.Join(root, "object.json")
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(config, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("ARTIFACT_RHIZA_DIR", data)
			t.Setenv(rhizaBackupDirEnv, "")
			t.Setenv(rhizaObjectConfigEnv, config)
			t.Setenv("RHIZA_OBJSTORE_DURABILITY", "async")
			cfg, err := rhizaConfigFromEnv()
			if err != nil || cfg.ObjStoreDurability != rhiza.ObjectStoreDurabilityAsync {
				t.Fatalf("async config: %v", err)
			}
			revisions, releases, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
			artifacts := artifactStore{index: revisions}
			id, err := artifacts.append(ctx, "w", "c", "item", "", "op", "tester", []byte("body"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := releases.CreateRelease(ctx, "w", "c", artifactReleaseManifest{ID: "r1", References: []ArtifactReleaseReference{{Name: "item", Revision: id}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := releases.ActivateRelease(ctx, "w", "c", "r1", 0, "activate"); err != nil {
				t.Fatal(err)
			}
			closeRuntime()
			if err := os.RemoveAll(data); err != nil {
				t.Fatal(err)
			}
			strict := cfg
			strict.ObjStoreDurability = rhiza.ObjectStoreDurabilityBeforeAck
			revisions, releases, closeRuntime = artifactRecoveryRuntime(t, ctx, strict)
			artifacts = artifactStore{index: revisions}
			if got, err := artifacts.head(ctx, "w", "c", "item"); err != nil || got != id {
				t.Fatalf("head=%q err=%v", got, err)
			}
			if active, err := releases.ActiveRelease(ctx, "w", "c"); err != nil || active.ReleaseID != "r1" || active.Generation != 1 {
				t.Fatalf("active=%+v err=%v", active, err)
			}
			if retry, err := artifacts.append(ctx, "w", "c", "item", "", "op", "tester", []byte("body")); err != nil || retry != id {
				t.Fatalf("retry=%q err=%v", retry, err)
			}
			closeRuntime()
			if err := os.RemoveAll(data); err != nil {
				t.Fatal(err)
			}
			revisions, _, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
			defer closeRuntime()
			if got, err := (artifactStore{index: revisions}).head(ctx, "w", "c", "item"); err != nil || got != id {
				t.Fatalf("head after switching back to async=%q err=%v", got, err)
			}
		})
	}
}

func artifactRecoveryRuntime(t *testing.T, ctx context.Context, cfg rhiza.Config) (*revisionStore, *artifactReleaseStore, func()) {
	t.Helper()
	store, err := openRhizaConfigured(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	revisions, closer, err := newSharedRevisionStore(ctx, store, cfg, "artifact-recovery-content")
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	release, err := newArtifactReleaseStore(ctx, artifactStore{index: revisions}, store)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		_ = store.Close()
		t.Fatal(err)
	}
	return revisions, release, func() {
		if closer != nil {
			_ = closer.Close()
		}
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}
}

func artifactRecoveryCloudConfig(t *testing.T, ctx context.Context, provider string, endpoint *url.URL, bucket string) map[string]any {
	t.Helper()
	fields := map[string]any{"ObjStoreProvider": map[string]string{"S3": "s3", "GCS": "gcs", "AZURE": "azure"}[provider], "ObjStoreBucket": bucket, "ObjStorePrefix": "artifact-recovery"}
	switch provider {
	case "S3":
		client, err := minio.New(endpoint.Host, &minio.Options{Creds: credentials.NewStaticV4("test", "test", ""), Region: "us-east-1"})
		if err != nil {
			t.Fatal(err)
		}
		if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{Region: "us-east-1"}); err != nil {
			t.Fatal(err)
		}
		fields["ObjStoreEndpoint"], fields["ObjStoreRegion"], fields["ObjStoreInsecure"] = endpoint.Host, "us-east-1", true
		fields["ObjStoreAccessKey"], fields["ObjStoreSecretKey"] = "test", "test"
	case "GCS":
		t.Setenv("STORAGE_EMULATOR_HOST", endpoint.String())
		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if err := client.Bucket(bucket).Create(ctx, "artifact-service-test", nil); err != nil {
			t.Fatal(err)
		}
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		creds, err := json.Marshal(map[string]string{"type": "service_account", "project_id": "artifact-service-test", "private_key_id": "test", "private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "client_email": "test@artifact-service-test.iam.gserviceaccount.com", "client_id": "123", "token_uri": endpoint.String() + "/token"})
		if err != nil {
			t.Fatal(err)
		}
		fields["ObjStoreServiceAccount"] = string(creds)
	case "AZURE":
		connection := "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=" + endpoint.String() + "/devstoreaccount1;"
		client, err := azblob.NewClientFromConnectionString(connection, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.CreateContainer(ctx, bucket, nil); err != nil {
			t.Fatal(err)
		}
		fields["ObjStoreAzureConnectionString"], fields["ObjStoreAzureStorageAccount"] = connection, "devstoreaccount1"
	}
	return fields
}
