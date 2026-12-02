package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestRevisionBodyMetadataCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			endpoint := bodyMetadataCloudEndpoint(t, provider)
			bucket := fmt.Sprintf("artifact-body-metadata-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjects(ctx, cfg, "body-metadata-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			lister, ok := objects.(revisionBodyMetadataLister)
			if !ok {
				t.Fatal("revision object provider does not list body metadata")
			}
			protector, ok := objects.(generationBodyProtector)
			if !ok {
				t.Fatal("revision object provider does not protect recovery bodies")
			}

			const count = 9
			for i := 0; i < count; i++ {
				body := []byte(fmt.Sprintf("generation body %d", i))
				key := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", i, count-i, revisionHash(body))
				if err := objects.PutIfAbsent(ctx, key, body); err != nil {
					t.Fatalf("put Enroute body %d: %v", i, err)
				}
			}
			if err := objects.PutIfAbsent(ctx, "body/"+strings.Repeat("b", 64)+"/"+strings.Repeat("c", 64), []byte("legacy")); err != nil {
				t.Fatalf("put legacy body: %v", err)
			}
			legacy := fmt.Sprintf("enroute/v1/7/%064x/%064x/%s", 0, count, revisionHash([]byte("generation body 0")))
			if err := objects.PutIfAbsent(ctx, legacy, []byte("generation body 0")); err != nil {
				t.Fatal(err)
			}
			key := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 0, count, revisionHash([]byte("generation body 0")))
			if protected, err := protector.GenerationBodyProtected(ctx, key); err != nil || protected {
				t.Fatalf("before protection: %v %v", protected, err)
			}
			if err := protector.ProtectGenerationBody(ctx, key); err != nil {
				t.Fatal(err)
			}
			if err := protector.ProtectGenerationBody(ctx, key); err != nil {
				t.Fatal(err)
			}
			if protected, err := protector.GenerationBodyProtected(ctx, key); err != nil || !protected {
				t.Fatalf("after protection: %v %v", protected, err)
			}
			if claimed, err := protector.ClaimGenerationBody(ctx, key); err != nil || claimed {
				t.Fatalf("claimed protected body: %v %v", claimed, err)
			}
			if err := protector.ProtectGenerationBody(ctx, legacy); err == nil {
				t.Fatal("accepted legacy key")
			}
			unsubmitted := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 93, 94, revisionHash([]byte("unsubmitted")))
			if err := protector.ProtectGenerationBody(ctx, unsubmitted); err != nil {
				t.Fatal(err)
			}
			if err := protector.RetireUnreferencedBody(ctx, unsubmitted); err != nil {
				t.Fatal(err)
			}
			if err := protector.RetireUnreferencedBody(ctx, unsubmitted); err != nil {
				t.Fatal(err)
			}
			if claimed, err := protector.ClaimGenerationBody(ctx, unsubmitted); err != nil || !claimed {
				t.Fatalf("retired claim: %v %v", claimed, err)
			}
			if err := protector.ProtectGenerationBody(ctx, unsubmitted); !errors.Is(err, errGenerationBodyCollected) {
				t.Fatalf("retired protection: %v", err)
			}
			unprotected := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 95, 96, revisionHash([]byte("no-marker")))
			if err := protector.RetireUnreferencedBody(ctx, unprotected); err != nil {
				t.Fatal(err)
			}
			if err := protector.ProtectGenerationBody(ctx, unprotected); !errors.Is(err, errGenerationBodyCollected) {
				t.Fatalf("unprotected retirement: %v", err)
			}
			raceKey := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 91, 92, revisionHash([]byte("race")))
			start := make(chan struct{})
			protectResult := make(chan error, 1)
			type claimResult struct {
				claimed bool
				err     error
			}
			claimResults := make(chan claimResult, 1)
			go func() { <-start; protectResult <- protector.ProtectGenerationBody(ctx, raceKey) }()
			go func() {
				<-start
				claimed, err := protector.ClaimGenerationBody(ctx, raceKey)
				claimResults <- claimResult{claimed, err}
			}()
			close(start)
			protectErr, claim := <-protectResult, <-claimResults
			if claim.err != nil || (protectErr == nil) == claim.claimed {
				t.Fatalf("protection/collection race: protect=%v claimed=%v err=%v", protectErr, claim.claimed, claim.err)
			}
			if err := objects.PutIfAbsent(ctx, "pending/"+strings.Repeat("d", 64), []byte("journal")); err != nil {
				t.Fatalf("put journal: %v", err)
			}

			seen := map[string]bool{}
			cursor := ""
			for pages := 0; ; pages++ {
				if pages > count {
					t.Fatal("metadata cursor did not finish")
				}
				metadata, next, err := lister.ListBodyMetadata(ctx, cursor, 2)
				if err != nil {
					t.Fatalf("list metadata: %v", err)
				}
				if len(metadata) > 2 {
					t.Fatalf("metadata count=%d", len(metadata))
				}
				for _, object := range metadata {
					if !strings.HasPrefix(object.Key, "enroute/v2/") || object.LastModified.IsZero() || seen[object.Key] {
						t.Fatalf("metadata=%+v", object)
					}
					seen[object.Key] = true
				}
				if next == "" {
					break
				}
				cursor = next
			}
			if len(seen) != count {
				t.Fatalf("metadata count=%d, want=%d", len(seen), count)
			}
			index, generation, state := newGenerationSweepRhiza(t)
			pacer := pacedGenerationState{generationSweepState: state, observation: providerGenerationSweepObservation{open: protector.GenerationAdvanceObservation}, epoch: revisionHash([]byte("test-pacing-epoch"))}
			for i := 0; i < 2; i++ {
				if advanced, err := pacer.AdvanceIfCurrent(ctx, fmt.Sprintf("cloud-paced-%d", i), 0); err != nil || advanced {
					t.Fatalf("generation advanced before shared interval: %v %v", advanced, err)
				}
			}
			oldEpoch := revisionHash([]byte("old-cloud-pacing-epoch"))
			oldKey := fmt.Sprintf("enroute/v2/0/%s/%064d/%064d", oldEpoch, 0, 0)
			oldMarker, err := protector.GenerationAdvanceObservation(oldKey)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := oldMarker.CompareAndSwap(ctx, "", generationSweepObservationBody(providerGenerationSweepRecord{Key: oldKey, FirstObservedAt: time.Unix(1, 0), Mature: true})); err != nil {
				t.Fatal(err)
			}
			oldPacer := pacedGenerationState{generationSweepState: state, observation: providerGenerationSweepObservation{open: protector.GenerationAdvanceObservation}, epoch: oldEpoch}
			if advanced, err := oldPacer.AdvanceIfCurrent(ctx, "old-cloud-pacer", 0); err != nil || !advanced {
				t.Fatalf("mature old generation: %v %v", advanced, err)
			}
			if _, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: "cloud-rewind-pacer", SQL: "UPDATE galpi_upload_generation SET generation=0 WHERE id=1"}); err != nil {
				t.Fatal(err)
			}
			newPacer := pacedGenerationState{generationSweepState: state, observation: providerGenerationSweepObservation{open: protector.GenerationAdvanceObservation}, epoch: revisionHash([]byte("new-cloud-pacing-epoch"))}
			if advanced, err := newPacer.AdvanceIfCurrent(ctx, "new-cloud-pacer", 0); err != nil || advanced {
				t.Fatalf("restored generation reused old pacing marker: %v %v", advanced, err)
			}
			for i := 0; i < 11; i++ {
				if _, err := generation.Advance(ctx, fmt.Sprintf("cloud-sweep-generation-%d", i)); err != nil {
					t.Fatal(err)
				}
			}
			sweeper, err := newRuntimeGenerationSweeper(&revisionStore{index: index, objects: objects}, &generationSweepTestObservation{mature: true})
			if err != nil {
				t.Fatal(err)
			}
			result, err := sweeper.Sweep(ctx, "", 100)
			if err != nil || result.Deleted != count-1 {
				t.Fatalf("cloud sweep: %+v %v", result, err)
			}
			if _, err := objects.Get(ctx, key); err != nil {
				t.Fatalf("protected body lost: %v", err)
			}
			orphan := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 1, count-1, revisionHash([]byte("generation body 1")))
			if _, err := objects.Get(ctx, orphan); !errors.Is(err, errRevisionObjectNotFound) {
				t.Fatalf("orphan remains: %v", err)
			}
			if claimed, err := protector.ClaimGenerationBody(ctx, orphan); err != nil || !claimed {
				t.Fatalf("retry collection claim: %v %v", claimed, err)
			}
			if err := protector.ProtectGenerationBody(ctx, orphan); !errors.Is(err, errGenerationBodyCollected) {
				t.Fatalf("delayed writer protection: %v", err)
			}
			if _, err := objects.Get(ctx, legacy); err != nil {
				t.Fatalf("legacy body lost: %v", err)
			}
			// Seed a provider-timestamped observation to simulate the six-hour wait.
			autoBody := []byte("automatic orphan")
			autoKey := fmt.Sprintf("enroute/v2/7/%064x/%064x/%s", 101, 102, revisionHash(autoBody))
			if err := objects.PutIfAbsent(ctx, autoKey, autoBody); err != nil {
				t.Fatal(err)
			}
			observation, err := protector.GenerationObservation(autoKey)
			if err != nil {
				t.Fatal(err)
			}
			created, err := observation.CompareAndSwap(ctx, "", generationSweepObservationBody(providerGenerationSweepRecord{Key: autoKey}))
			if err != nil {
				t.Fatal(err)
			}
			_, err = observation.CompareAndSwap(ctx, created.Token, generationSweepObservationBody(providerGenerationSweepRecord{Key: autoKey, FirstObservedAt: created.ModifiedAt.Add(-generationSweepRetention - time.Hour)}))
			if err != nil {
				t.Fatal(err)
			}
			scheduler, err := startGenerationScheduler(ctx, &revisionStore{index: index, objects: objects}, MaintenanceGCConfig{Interval: 100 * time.Millisecond, Limit: 2})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := scheduler.Stop(stop); err != nil {
					t.Error(err)
				}
			})
			deadline := time.After(15 * time.Second)
			for {
				_, err := objects.Get(ctx, autoKey)
				if errors.Is(err, errRevisionObjectNotFound) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				select {
				case <-deadline:
					t.Fatal("automatic scheduler did not delete orphan")
				case <-time.After(50 * time.Millisecond):
				}
			}
			if _, _, err := lister.ListBodyMetadata(ctx, "", 0); err == nil {
				t.Fatal("accepted zero metadata limit")
			}
			if _, _, err := lister.ListBodyMetadata(ctx, "", revisionBodyMetadataPageMaximum+1); err == nil {
				t.Fatal("accepted oversized metadata limit")
			}
			canceled, cancelList := context.WithCancel(context.Background())
			cancelList()
			if _, _, err := lister.ListBodyMetadata(canceled, "", 1); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled list error=%v", err)
			}
		})
	}
}

func bodyMetadataCloudEndpoint(t *testing.T, provider string) *url.URL {
	t.Helper()
	endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
	if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
		t.Fatalf("%s endpoint must be loopback HTTP with port", provider)
	}
	return endpoint
}
