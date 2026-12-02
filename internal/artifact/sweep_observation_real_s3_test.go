package artifact

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSweepObservationStoreRealS3(t *testing.T) {
	endpoint, access, secret, ok := realS3TestSettings(t)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	bucket := realS3Bucket(t, ctx, endpoint, access, secret)
	cfg := realS3RecoveryConfig(t, t.TempDir(), bucket, "sweep-observation-real", endpoint, access, secret)
	objects, closer, err := newRevisionObjects(ctx, cfg, "sweep-observation-real")
	if err != nil {
		t.Fatal(err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}
	s3, ok := objects.(*s3RevisionObjects)
	if !ok {
		t.Fatal("expected S3 adapter")
	}
	store, err := newS3SweepObservationStore(s3.client, bucket, "test/sweep-observation")
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.CompareAndSwap(ctx, "", []byte("same"))
	if err != nil || first.Token == "" || first.ModifiedAt.IsZero() {
		t.Fatalf("first observation: %+v %v", first, err)
	}
	second, err := store.CompareAndSwap(ctx, first.Token, []byte("same"))
	if err != nil || second.Token == first.Token || second.ModifiedAt.Before(first.ModifiedAt) {
		t.Fatalf("second observation: %+v %v", second, err)
	}
	if _, err := store.CompareAndSwap(ctx, first.Token, []byte("stale")); !errors.Is(err, errSweepObservationConflict) {
		t.Fatalf("stale token: %v", err)
	}
	observed, err := store.Load(ctx)
	if err != nil || string(observed.Body) != "same" || observed.Token != second.Token {
		t.Fatalf("observation readback: %+v %v", observed, err)
	}
}
