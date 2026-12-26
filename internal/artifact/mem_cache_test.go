package artifact

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestSingleflightLeaderCancelDoesNotPoisonWaiter(t *testing.T) {
	var sf singleflightGroup[string]
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	errChA := make(chan error, 1)
	go func() {
		_, err := sf.Do(ctxA, "k", func(flightCtx context.Context) (string, error) {
			calls.Add(1)
			close(started)
			<-release
			if err := flightCtx.Err(); err != nil {
				return "", err
			}
			return "ok-value", nil
		})
		errChA <- err
	}()

	<-started

	resChB := make(chan string, 1)
	errChB := make(chan error, 1)
	go func() {
		v, err := sf.Do(context.Background(), "k", func(context.Context) (string, error) {
			calls.Add(1)
			return "should-not-run", nil
		})
		resChB <- v
		errChB <- err
	}()

	// Let waiter B attach to the in-flight call, then cancel leader A.
	time.Sleep(25 * time.Millisecond)
	cancelA()

	if err := <-errChA; !errors.Is(err, context.Canceled) {
		t.Fatalf("leader A err = %v, want context.Canceled", err)
	}
	close(release)

	if err := <-errChB; err != nil {
		t.Fatalf("waiter B err = %v, want nil", err)
	}
	if got := <-resChB; got != "ok-value" {
		t.Fatalf("waiter B val = %q, want ok-value", got)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("fn calls = %d, want 1", got)
	}
}

func TestCollectionStoreDoesNotCacheNegativeLookupsAndGuardsABA(t *testing.T) {
	ctx := context.Background()
	store, err := openRhizaStore(ctx, t.TempDir())
	if err != nil {
		t.Fatalf("openRhizaStore: %v", err)
	}
	defer store.Close()
	cs, err := newArtifactCollectionStore(ctx, store)
	if err != nil {
		t.Fatalf("newArtifactCollectionStore: %v", err)
	}

	if _, err := cs.GetCollection(ctx, "ws1", "missing"); !errors.Is(err, errRevisionNotFound) {
		t.Fatalf("missing err = %v, want errRevisionNotFound", err)
	}
	cs.cacheMu.RLock()
	n := len(cs.cache)
	cs.cacheMu.RUnlock()
	if n != 0 {
		t.Fatalf("negative lookup cached %d entries, want 0", n)
	}

	// Verify ABA epoch guard: an invalidation before putCache prevents stale repopulation.
	cs.cacheMu.RLock()
	staleEpoch := cs.cacheEpoch
	cs.cacheMu.RUnlock()
	cs.invalidateCache()
	cs.putCache(collectionCacheKey("ws1", "c1"), staleEpoch, ArtifactCollectionView{Workspace: "ws1", Collection: "c1", BlobEnabled: false})
	cs.cacheMu.RLock()
	_, exists := cs.cache[collectionCacheKey("ws1", "c1")]
	cs.cacheMu.RUnlock()
	if exists {
		t.Fatal("stale epoch repopulated invalidated collection cache")
	}
}
