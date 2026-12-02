package artifact

import (
	"context"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
)

type collectedOnceObjects struct {
	*revisionTestObjects
	keys []string
}

func (o *collectedOnceObjects) ProtectGenerationBody(_ context.Context, key string) error {
	o.keys = append(o.keys, key)
	if len(o.keys) == 1 {
		return errGenerationBodyCollected
	}
	return nil
}
func (*collectedOnceObjects) RetireUnreferencedBody(context.Context, string) error { return nil }
func (*collectedOnceObjects) GenerationBodyProtected(context.Context, string) (bool, error) {
	return false, nil
}
func (*collectedOnceObjects) GenerationBodyCollected(context.Context, string) (bool, error) {
	return false, nil
}
func (*collectedOnceObjects) ClaimGenerationBody(context.Context, string) (bool, error) {
	return false, nil
}
func (*collectedOnceObjects) GenerationObservation(string) (*sweepObservationStore, error) {
	return nil, nil
}
func (*collectedOnceObjects) GenerationAdvanceObservation(string) (*sweepObservationStore, error) {
	return nil, nil
}

func TestRevisionRetriesCollectedBodyWithFreshKey(t *testing.T) {
	ctx := context.Background()
	index, _, _ := newGenerationSweepRhiza(t)
	objects := &collectedOnceObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	store, err := newRevisionStore(ctx, index, objects)
	if err != nil {
		t.Fatal(err)
	}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:c", Document: "d", Operation: "op", Action: "write", Actor: "test"}
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatal(err)
	}
	if len(objects.keys) != 2 || objects.keys[0] == objects.keys[1] {
		t.Fatalf("retry keys = %v", objects.keys)
	}
}
