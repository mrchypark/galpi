package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

type closeErrorRevisionObjects struct {
	*revisionTestObjects
	data     []byte
	closeErr error
}

func (o *closeErrorRevisionObjects) OpenReader(context.Context, string) (io.ReadCloser, error) {
	return &trackedRevisionReader{Reader: bytes.NewReader(o.data), closeErr: o.closeErr}, nil
}

func TestSameRevisionBodyRewindsAndRejectsCorruptStoredBody(t *testing.T) {
	ctx := context.Background()
	data := []byte("streamed revision")
	body, err := stageRevisionBody(ctx, bytes.NewReader(data), revisionObjectLimit)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	key := revisionHash(data)
	record := revision.RevisionRecord{BodyHash: key, BodyKey: key}
	objects := &revisionTestObjects{objects: map[string][]byte{key: bytes.Clone(data)}}
	store := &revisionStore{objects: objects}
	if err := store.sameRevisionBody(ctx, record, body); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("rewound body=%q err=%v", got, err)
	}
	objects.objects[key] = []byte("corrupt")
	if err := store.sameRevisionBody(ctx, record, body); err == nil || err.Error() != "invalid revision object digest" {
		t.Fatalf("corrupt object error=%v", err)
	}
}

func TestRevisionStreamVerificationRejectsCloseError(t *testing.T) {
	ctx := context.Background()
	data := []byte("streamed revision")
	closeErr := errors.New("close failed")
	objects := &closeErrorRevisionObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, data: data, closeErr: closeErr}
	store := &revisionStore{objects: objects}
	hash := revisionHash(data)
	if err := store.verifyRevisionObject(ctx, hash, hash); !errors.Is(err, closeErr) {
		t.Fatalf("verify error=%v", err)
	}
	body, err := stageRevisionBody(ctx, bytes.NewReader(data), revisionObjectLimit)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if err := store.sameRevisionBody(ctx, revision.RevisionRecord{BodyHash: hash, BodyKey: hash}, body); !errors.Is(err, closeErr) {
		t.Fatalf("compare error=%v", err)
	}
}

func TestArtifactStreamRetrySurvivesAdvancedHead(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	index, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	store := artifactStore{index: index}
	first, err := store.appendReaderWithMetadata(ctx, "w", "pages", "home", "", "op-1", "artifact.write", "alice", bytes.NewReader([]byte("one")))
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := store.appendReaderWithMetadata(ctx, "w", "pages", "home", "", "op-1", "artifact.write", "alice", bytes.NewReader([]byte("one"))); err != nil || retry != first {
		t.Fatalf("immediate retry=%q err=%v", retry, err)
	}
	if _, err := store.appendReaderWithMetadata(ctx, "w", "pages", "home", first, "op-2", "artifact.write", "alice", bytes.NewReader([]byte("two"))); err != nil {
		t.Fatal(err)
	}
	if retry, err := store.appendReaderWithMetadata(ctx, "w", "pages", "home", "", "op-1", "artifact.write", "alice", bytes.NewReader([]byte("one"))); err != nil || retry != first {
		t.Fatalf("historical retry=%q err=%v", retry, err)
	}
}

func TestOpenOperationFailedRecoveryReleasesFlightReference(t *testing.T) {
	ctx := context.Background()
	db, err := openRhizaStore(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := newRevisionStore(ctx, db, &revisionTestObjects{objects: map[string][]byte{}})
	if err != nil {
		t.Fatal(err)
	}
	record := revision.RevisionRecord{Workspace: "w", Product: "artifact:pages", Document: "home", Operation: "missing"}
	key := revisionOperationFor(record)
	flight := &revisionFlight{record: record, uncertain: errors.New("recover failed")}
	store.flights = map[revisionOperationKey]*revisionFlight{key: flight}
	for i := 0; i < 2; i++ {
		if _, _, _, _, err := store.OpenOperation(ctx, record.Workspace, record.Product, record.Document, record.Operation); err == nil {
			t.Fatal("missing operation recovered")
		}
	}
	store.flightsMu.Lock()
	users := flight.users
	store.flightsMu.Unlock()
	if users != 0 {
		t.Fatalf("retained flight users=%d", users)
	}
}

func TestRevisionConcurrentNodeRetryAfterUploadReturnsCommittedID(t *testing.T) {
	for _, change := range []string{"identical", "body", "actor", "action"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			objects := &revisionTestObjects{objects: map[string][]byte{}}
			loser := newRevisionPendingRecoveryStore(t, objects)
			winner, err := newRevisionStore(ctx, loser.index, objects)
			if err != nil {
				t.Fatal(err)
			}
			record := revisionPendingRecoveryRecord("concurrent-stream")
			winnerRecord := record
			winnerBody := []byte("same body")
			switch change {
			case "body":
				winnerBody = []byte("different body")
			case "actor":
				winnerRecord.Actor = "another"
			case "action":
				winnerRecord.Action = "another.action"
			}
			execute := loser.execute
			var winnerID string
			loser.execute = func(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				var err error
				winnerID, err = winner.AppendReader(ctx, winnerRecord, bytes.NewReader(winnerBody))
				if err != nil {
					t.Fatalf("winning append: %v", err)
				}
				return execute(ctx, req)
			}
			id, err := loser.AppendReader(ctx, record, bytes.NewReader([]byte("same body")))
			if change == "identical" {
				if err != nil || id != winnerID || id == "" {
					t.Fatalf("retry id=%q winner=%q err=%v", id, winnerID, err)
				}
			} else if !errors.Is(err, errRevisionConflict) {
				t.Fatalf("different %s err=%v", change, err)
			}
			if err := loser.Ready(ctx); err != nil {
				t.Fatalf("losing attempt cleanup: %v", err)
			}
			rows, err := loser.index.db.Query(ctx, revisionHistoryOperationQuery(loser, record))
			if err != nil || len(rows.Rows) != 1 {
				t.Fatalf("history rows=%v err=%v", rows.Rows, err)
			}
		})
	}
}
