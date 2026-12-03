package artifact

import (
	"context"
	"testing"
)

// Exercise journals emitted before the release ledger, including crashes during
// intent persistence and compaction. New public writes must not use this path.
func createLegacyReleaseForTest(t *testing.T, ctx context.Context, store *artifactReleaseStore, workspace, collection string, release artifactReleaseManifest) (artifactReleaseManifest, error) {
	t.Helper()
	pending, _ := pendingReleaseForTest(t, workspace, collection, release)
	pending.NodeID = store.nodeID
	result, err := store.executeConfirmed(ctx, pending)
	if err != nil {
		return artifactReleaseManifest{}, err
	}
	return store.releaseAfterMutation(ctx, workspace, collection, pending.ReleaseID, pending.Manifest, result)
}
