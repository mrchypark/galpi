package artifact

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
)

type forbiddenReleaseJournals struct{ revisionObjects }

func (o forbiddenReleaseJournals) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	if strings.HasPrefix(key, artifactReleasePendingKind+"/") || strings.HasPrefix(key, artifactReleaseResolvedKind+"/") {
		return errors.New("new releases must not write object journals")
	}
	return o.revisionObjects.PutIfAbsent(ctx, key, body)
}

func TestReleaseLedgerWorksWithoutObjectJournalsOrEngineReceiptCache(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	index := newRevisionTestStore(t, objects)
	store, err := newArtifactReleaseStore(ctx, artifactStore{index: index}, index.index)
	if err != nil {
		t.Fatal(err)
	}
	store.objects = forbiddenReleaseJournals{objects}
	execute := store.execute
	// A fresh transport ID forces actual SQL execution on every retry. Engine
	// receipt retention cannot mask a broken application idempotency condition.
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		request.RequestID = rhizaRequestID("fresh-ledger", "attempt")
		return execute(ctx, request)
	}
	release := artifactReleaseManifest{ID: "first", References: []ArtifactReleaseReference{}}
	if _, err := store.CreateRelease(ctx, "w", "c", release); err != nil {
		t.Fatal(err)
	}
	first, err := store.ActivateRelease(ctx, "w", "c", "first", 0, "activate")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.ActivateRelease(ctx, "w", "c", "later", 1, "rejected"); !errors.Is(err, errRevisionConflict) {
		t.Fatalf("initial rejection: %v", err)
	}
	if _, err := store.CreateRelease(ctx, "w", "c", artifactReleaseManifest{ID: "later", References: []ArtifactReleaseReference{}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := store.CreateRelease(ctx, "w", "c", release); err != nil {
			t.Fatal(err)
		}
		if got, err := store.ActivateRelease(ctx, "w", "c", "first", 0, "activate"); err != nil || got != first {
			t.Fatalf("retry=%+v err=%v", got, err)
		}
		if _, err := store.ActivateRelease(ctx, "w", "c", "later", 1, "rejected"); !errors.Is(err, errRevisionConflict) {
			t.Fatalf("replayed rejection became success: %v", err)
		}
	}
	history, err := store.ActivationHistory(ctx, "w", "c")
	if err != nil || len(history) != 1 {
		t.Fatalf("history=%+v err=%v", history, err)
	}
}
