package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
)

func TestS3ObservationConcurrentUpdateDuringRead(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"old-version"`)
			w.Header().Set("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte(`<Error><Code>PreconditionFailed</Code><Message>changed</Message></Error>`))
	}))
	defer server.Close()
	client, err := minio.New(strings.TrimPrefix(server.URL, "http://"), &minio.Options{Creds: credentials.NewStaticV4("test", "test", ""), Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	backend := s3SweepObservationBackend{client: client, bucket: "bucket", name: "object"}
	if _, err := backend.load(context.Background()); !errors.Is(err, errSweepObservationConflict) {
		t.Fatalf("concurrent update error=%v", err)
	}
}

func TestS3ObservationConflict(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
		want   bool
	}{
		{412, "PreconditionFailed", true},
		{409, "ConditionalRequestConflict", true},
		{409, "OtherConflict", false},
		{500, "InternalError", false},
	} {
		if got := isS3ObservationConflict(minio.ErrorResponse{StatusCode: tc.status, Code: tc.code}); got != tc.want {
			t.Fatalf("status=%d code=%s: got %v, want %v", tc.status, tc.code, got, tc.want)
		}
	}
}

func TestSweepObservationStoreRejectsLostAcknowledgement(t *testing.T) {
	lost := errors.New("lost acknowledgement")
	backend := &sweepObservationTestBackend{loadValue: sweepObservation{Token: "token", ModifiedAt: time.Unix(1, 0)}, storeErr: lost}
	store := &sweepObservationStore{backend: backend}
	got, err := store.CompareAndSwap(context.Background(), "token", []byte("next"))
	if !errors.Is(err, lost) || got.Token != "" || !got.ModifiedAt.IsZero() || got.Body != nil {
		t.Fatalf("lost acknowledgement=%+v %v", got, err)
	}
	if backend.storeCalls != 1 {
		t.Fatalf("store calls=%d want 1", backend.storeCalls)
	}
}

func TestSweepObservationStoreRejectsUnconfirmedWrite(t *testing.T) {
	backend := &sweepObservationTestBackend{loadValue: sweepObservation{Token: "token", ModifiedAt: time.Unix(1, 0)}, storeValue: sweepObservation{Body: []byte("different"), Token: "new", ModifiedAt: time.Unix(1, 0)}}
	store := &sweepObservationStore{backend: backend}
	if got, err := store.CompareAndSwap(context.Background(), "token", []byte("next")); !errors.Is(err, errSweepObservationUnconfirmed) || got.Token != "" {
		t.Fatalf("unconfirmed write=%+v %v", got, err)
	}
}

func TestSweepObservationStoreRejectsStaleTokenBeforeWrite(t *testing.T) {
	backend := &sweepObservationTestBackend{loadValue: sweepObservation{Token: "current", ModifiedAt: time.Unix(1, 0)}}
	store := &sweepObservationStore{backend: backend}
	if _, err := store.CompareAndSwap(context.Background(), "stale", []byte("next")); !errors.Is(err, errSweepObservationConflict) {
		t.Fatalf("stale token error=%v", err)
	}
	if backend.storeCalls != 0 {
		t.Fatalf("called provider conditional write %d times", backend.storeCalls)
	}
}

func TestSweepObservationStoreRejectsOversizedEncodedPayload(t *testing.T) {
	backend := &sweepObservationTestBackend{loadValue: sweepObservation{Token: "token", ModifiedAt: time.Unix(1, 0)}}
	store := &sweepObservationStore{backend: backend}
	// The envelope expands bytes with base64; never write a value Load cannot read.
	if _, err := store.CompareAndSwap(context.Background(), "token", make([]byte, sweepObservationLimit)); err == nil {
		t.Fatal("accepted an envelope larger than the read limit")
	}
	if backend.storeCalls != 0 {
		t.Fatal("oversized envelope reached provider")
	}
}

func TestSweepObservationStoreCloudContract(t *testing.T) {
	if os.Getenv("ARTIFACT_TEST_CLOUD_CONTRACT") != "1" {
		t.Skip("requires all three isolated Floci endpoints")
	}
	for _, provider := range []string{"S3", "GCS", "AZURE"} {
		t.Run(provider, func(t *testing.T) {
			endpoint, err := url.Parse(os.Getenv("ARTIFACT_TEST_" + provider + "_ENDPOINT"))
			if err != nil || endpoint.Scheme != "http" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" || net.ParseIP(endpoint.Hostname()) == nil || !net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Port() == "" {
				t.Fatal("endpoint must be loopback HTTP with port")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("artifact-sweep-observation-%d", time.Now().UnixNano())
			fields := artifactRecoveryCloudConfig(t, ctx, provider, endpoint, bucket)
			raw, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			var cfg rhiza.Config
			if err := json.Unmarshal(raw, &cfg); err != nil {
				t.Fatal(err)
			}
			objects, closer, err := newRevisionObjects(ctx, cfg, "sweep-observation-contract")
			if err != nil {
				t.Fatal(err)
			}
			if closer != nil {
				t.Cleanup(func() { _ = closer.Close() })
			}
			store := cloudSweepObservationStore(t, objects, "sweep-observation/state")

			first, err := store.CompareAndSwap(ctx, "", []byte("first"))
			if err != nil || first.Token == "" || first.ModifiedAt.IsZero() {
				t.Fatalf("create=%+v err=%v", first, err)
			}
			loaded, err := store.Load(ctx)
			if err != nil || !bytes.Equal(loaded.Body, []byte("first")) || loaded.Token == "" || loaded.ModifiedAt.IsZero() {
				t.Fatalf("load=%+v err=%v", loaded, err)
			}
			second, err := store.CompareAndSwap(ctx, first.Token, []byte("first"))
			if err != nil || second.Token == first.Token {
				t.Fatalf("same-payload update=%+v err=%v", second, err)
			}
			loaded, err = store.Load(ctx)
			if err != nil || !bytes.Equal(loaded.Body, []byte("first")) || loaded.Token != second.Token {
				t.Fatalf("same-payload load=%+v err=%v", loaded, err)
			}
			if _, err := store.CompareAndSwap(ctx, first.Token, []byte("stale")); !errors.Is(err, errSweepObservationConflict) {
				t.Fatalf("stale conditional update error=%v", err)
			}

			start := make(chan struct{})
			results := make(chan error, 2)
			for _, body := range [][]byte{[]byte("concurrent-a"), []byte("concurrent-b")} {
				go func(body []byte) {
					<-start
					_, err := store.CompareAndSwap(ctx, loaded.Token, body)
					results <- err
				}(body)
			}
			close(start)
			var successes, conflicts int
			for range 2 {
				err := <-results
				if err == nil {
					successes++
				} else if errors.Is(err, errSweepObservationConflict) {
					conflicts++
				} else {
					t.Fatalf("concurrent conditional update: %v", err)
				}
			}
			if successes != 1 || conflicts != 1 {
				t.Fatalf("concurrent updates successes=%d conflicts=%d", successes, conflicts)
			}
			if _, err := store.CompareAndSwap(ctx, second.Token, []byte("second")); err == nil {
				t.Fatal("accepted stale token after concurrent update")
			}
			if _, err := store.CompareAndSwap(ctx, "", []byte("duplicate create")); !errors.Is(err, errSweepObservationConflict) {
				t.Fatalf("duplicate create error=%v", err)
			}
			loaded, err = store.Load(ctx)
			if err != nil || (!bytes.Equal(loaded.Body, []byte("concurrent-a")) && !bytes.Equal(loaded.Body, []byte("concurrent-b"))) || loaded.Token == second.Token || loaded.ModifiedAt.IsZero() {
				t.Fatalf("final load=%+v err=%v", loaded, err)
			}
		})
	}
}

func cloudSweepObservationStore(t *testing.T, objects revisionObjects, name string) *sweepObservationStore {
	t.Helper()
	switch objects := objects.(type) {
	case *s3RevisionObjects:
		store, err := newS3SweepObservationStore(objects.client, objects.bucket, name)
		if err != nil {
			t.Fatal(err)
		}
		return store
	case *gcsRevisionObjects:
		store, err := newGCSSweepObservationStore(objects.client, objects.bucket, name)
		if err != nil {
			t.Fatal(err)
		}
		return store
	case *azureRevisionObjects:
		store, err := newAzureSweepObservationStore(objects.client, objects.bucket, name)
		if err != nil {
			t.Fatal(err)
		}
		return store
	default:
		t.Fatalf("unexpected sweep observation provider %T", objects)
		return nil
	}
}

type sweepObservationTestBackend struct {
	storeCalls int
	storeErr   error
	storeValue sweepObservation
	loadErr    error
	loadValue  sweepObservation
}

func (b *sweepObservationTestBackend) load(context.Context) (sweepObservation, error) {
	return b.loadValue, b.loadErr
}

func (b *sweepObservationTestBackend) store(context.Context, string, []byte) (sweepObservation, error) {
	b.storeCalls++
	return b.storeValue, b.storeErr
}
