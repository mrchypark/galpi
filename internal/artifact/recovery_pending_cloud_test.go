package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

type cloudFailReleaseIntent struct {
	revisionObjects
	fail bool
}

func (o *cloudFailReleaseIntent) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if o.fail && strings.HasPrefix(key, artifactReleasePendingKind+"/") {
		o.fail = false
		return errors.New("injected failure before release intent upload")
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, data)
}

func TestArtifactRecoveryPendingFaultsCloud(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
			if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
				t.Fatal("explicit loopback HTTP endpoint required")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("galpi-pending-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, bucket)
			root := t.TempDir()
			data, config := filepath.Join(root, "data"), filepath.Join(root, "object.json")
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(config, raw, 0600); err != nil {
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
			idx, release, closeRuntime := artifactRecoveryRuntime(t, ctx, cfg)
			closed := false
			t.Cleanup(func() {
				if !closed {
					closeRuntime()
				}
			})
			artifacts := artifactStore{index: idx}
			base := idx.objects
			fault := &realS3PendingFaults{revisionObjects: base, failBeforeWrite: true}
			idx.objects = fault
			release.objects = fault
			if _, err := artifacts.append(ctx, "w", "c", "home", "", "v1", "actor", []byte("one")); err == nil {
				t.Fatal("expected pre-write failure")
			}
			idx.objects = base
			release.objects = base
			first, err := artifacts.append(ctx, "w", "c", "home", "", "v1", "actor", []byte("one"))
			if err != nil {
				t.Fatalf("retry unpersisted intent: %v", err)
			}
			fault = &realS3PendingFaults{revisionObjects: base, loseWriteACK: true}
			idx.objects = fault
			release.objects = fault
			if _, err := artifacts.append(ctx, "w", "c", "home", first, "v2", "actor", []byte("two")); err == nil {
				t.Fatal("expected pending acknowledgement loss")
			}
			idx.objects = base
			release.objects = base
			second, err := artifacts.append(ctx, "w", "c", "home", first, "v2", "actor", []byte("two"))
			if err != nil {
				t.Fatalf("retry lost intent acknowledgement: %v", err)
			}
			rf := &cloudFailReleaseIntent{revisionObjects: base, fail: true}
			release.objects = rf
			if _, err := createLegacyReleaseForTest(t, ctx, release, "w", "c", artifactReleaseManifest{ID: "before", References: []ArtifactReleaseReference{}}); err == nil {
				t.Fatal("expected pre-write release failure")
			}
			release.objects = base
			if _, err := release.ReadRelease(ctx, "w", "c", "before"); err != nil {
				t.Fatalf("recover unpersisted release intent: %v", err)
			}
			lost := &releaseLostAckObjects{revisionObjects: base}
			release.objects = lost
			if _, err := createLegacyReleaseForTest(t, ctx, release, "w", "c", artifactReleaseManifest{ID: "lost", References: []ArtifactReleaseReference{{Name: "home", Revision: second}}}); err == nil {
				t.Fatal("expected lost release acknowledgement")
			}
			closeRuntime()
			closed = true
			if err := os.RemoveAll(data); err != nil {
				t.Fatal(err)
			}
			idx, release, closeRuntime = artifactRecoveryRuntime(t, ctx, cfg)
			closed = false
			artifacts = artifactStore{index: idx}
			if got, err := release.ReadRelease(ctx, "w", "c", "lost"); err != nil || len(got.References) != 1 || got.References[0].Revision != second {
				t.Fatalf("recovered release=%+v err=%v", got, err)
			}
			if got, _, err := artifacts.read(ctx, "w", "c", "home", first); err != nil || got.Operation != "v1" {
				t.Fatalf("recovered old revision=%+v err=%v", got, err)
			}
			if retry, err := artifacts.append(ctx, "w", "c", "home", first, "v2", "actor", []byte("two")); err != nil || retry != second {
				t.Fatalf("retry revision=%q err=%v", retry, err)
			}
			if _, err := release.ActivateRelease(ctx, "w", "c", "lost", 0, "activate"); err != nil {
				t.Fatal(err)
			}
			if _, err := release.ActivateRelease(ctx, "w", "c", "before", 1, "rollback"); err != nil {
				t.Fatal(err)
			}
			for _, kind := range []string{"pending", "resolved", artifactReleasePendingKind, artifactReleaseResolvedKind} {
				keys, err := idx.objects.List(ctx, kind)
				if err != nil {
					t.Fatal(err)
				}
				if kind == "resolved" && onlyDowngradeFenceKeys(keys) {
					continue
				}
				if len(keys) != 0 {
					t.Fatalf("journal %s still contains %d objects", kind, len(keys))
				}
			}
		})
	}
}
