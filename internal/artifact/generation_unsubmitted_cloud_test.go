package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type cloudUnsubmittedFault struct {
	revisionObjects
	generationBodyProtector
	revisionBodyMetadataLister
	failPending bool
	loseProtect bool
	loseRetire  bool
	lastBody    string
}

func (o *cloudUnsubmittedFault) RetireUnreferencedBody(ctx context.Context, key string) error {
	if err := o.generationBodyProtector.RetireUnreferencedBody(ctx, key); err != nil {
		return err
	}
	if o.loseRetire {
		o.loseRetire = false
		return errors.New("injected retirement acknowledgement loss")
	}
	return nil
}

func (o *cloudUnsubmittedFault) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	if strings.HasPrefix(key, "enroute/v2/") {
		o.lastBody = key
	}
	if o.failPending && strings.HasPrefix(key, "pending/") {
		o.failPending = false
		return errors.New("injected pending write failure")
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, body)
}

func (o *cloudUnsubmittedFault) ProtectGenerationBody(ctx context.Context, key string) error {
	if err := o.generationBodyProtector.ProtectGenerationBody(ctx, key); err != nil {
		return err
	}
	if o.loseProtect {
		o.loseProtect = false
		return errors.New("injected protection acknowledgement loss")
	}
	return nil
}

func TestGenerationUnsubmittedCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			endpoint := bodyMetadataCloudEndpoint(t, provider)
			bucket := fmt.Sprintf("artifact-unsubmitted-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			for _, mode := range []string{"pending", "protection-ack", "conflict", "conflict-ack"} {
				t.Run(mode, func(t *testing.T) {
					base, closer, err := newRevisionObjects(ctx, cfg, "unsubmitted-"+mode)
					if err != nil {
						t.Fatal(err)
					}
					if closer != nil {
						t.Cleanup(func() { _ = closer.Close() })
					}
					protector, ok := base.(generationBodyProtector)
					if !ok {
						t.Fatal("provider lacks generation protection")
					}
					lister, ok := base.(revisionBodyMetadataLister)
					if !ok {
						t.Fatal("provider lacks metadata listing")
					}
					objects := &cloudUnsubmittedFault{revisionObjects: base, generationBodyProtector: protector, revisionBodyMetadataLister: lister}
					index, _, _ := newGenerationSweepRhiza(t)
					store, err := newRevisionStore(ctx, index, objects)
					if err != nil {
						t.Fatal(err)
					}
					record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", Action: "write", Actor: "test"}
					var parent string
					if strings.HasPrefix(mode, "conflict") {
						seed := record
						seed.Operation = "seed"
						parent, err = store.Append(ctx, seed, []byte("committed"))
						if err != nil {
							t.Fatal(err)
						}
						record.Parent = "stale"
					}
					objects.failPending, objects.loseProtect = mode == "pending", mode == "protection-ack"
					objects.loseRetire = mode == "conflict-ack"
					_, err = store.Append(ctx, record, []byte("retry body"))
					if err == nil || (mode == "conflict" && !errors.Is(err, errRevisionConflict)) {
						t.Fatalf("failed append=%v", err)
					}
					oldKey := objects.lastBody
					if err := store.Ready(ctx); err != nil {
						t.Fatal(err)
					}
					if protected, err := protector.GenerationBodyProtected(ctx, oldKey); err != nil || protected {
						t.Fatalf("retired protection=%v err=%v", protected, err)
					}
					for i := 0; i < 3; i++ {
						if _, err := store.uploadGeneration.Advance(ctx, fmt.Sprintf("unsubmitted-advance-%d", i)); err != nil {
							t.Fatal(err)
						}
					}
					sweeper, err := newRuntimeGenerationSweeper(store, generationSweeperIntegrationObservation{})
					if err != nil {
						t.Fatal(err)
					}
					if result, err := sweeper.Sweep(ctx, "", 100); err != nil || result.Deleted != 1 {
						t.Fatalf("sweep=%+v err=%v", result, err)
					}
					if _, err := base.Get(ctx, oldKey); !errors.Is(err, errRevisionObjectNotFound) {
						t.Fatalf("body remains: %v", err)
					}
					if strings.HasPrefix(mode, "conflict") {
						record.Parent = parent
					}
					if _, err := store.Append(ctx, record, []byte("retry body")); err != nil {
						t.Fatalf("retry: %v", err)
					}
					if objects.lastBody == oldKey {
						t.Fatal("retry reused deleted key")
					}
				})
			}
		})
	}
}
