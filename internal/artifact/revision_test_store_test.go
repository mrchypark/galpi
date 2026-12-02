package artifact

import (
	"context"
	"path/filepath"
	"testing"
)

func newRevisionTestStore(t *testing.T, objects revisionObjects) *revisionStore {
	t.Helper()
	ctx := context.Background()
	index, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	store, err := newRevisionStore(ctx, index, objects)
	if err != nil {
		t.Fatal(err)
	}
	return store
}
