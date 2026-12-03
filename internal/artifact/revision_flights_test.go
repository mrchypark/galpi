package artifact

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

type blockedRevisionBodies struct {
	*revisionTestObjects
	started chan struct{}
	release chan struct{}
	blocked bool
}

func (o *blockedRevisionBodies) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	if strings.HasPrefix(key, "enroute/") && !o.blocked {
		o.blocked = true
		close(o.started)
		select {
		case <-o.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return o.revisionTestObjects.PutIfAbsent(ctx, key, body)
}

func TestRevisionFlightsDoNotBlockIndependentOperations(t *testing.T) {
	objects := &blockedRevisionBodies{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, started: make(chan struct{}), release: make(chan struct{})}
	store := newRevisionPendingRecoveryStore(t, objects)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first := revisionPendingRecoveryRecord("first")
	firstDone := make(chan error, 1)
	go func() { _, err := store.Append(ctx, first, []byte("one")); firstDone <- err }()
	select {
	case <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second := revisionPendingRecoveryRecord("second")
	second.Document = "other"
	if _, err := store.Append(ctx, second, []byte("two")); err != nil {
		t.Fatalf("independent append blocked or failed: %v", err)
	}
	if _, err := store.Head(ctx, second.Workspace, second.Product, second.Document); err != nil {
		t.Fatalf("independent head read: %v", err)
	}
	close(objects.release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first append: %v", err)
	}
}

func TestRevisionFlightsSerializeSameOperation(t *testing.T) {
	objects := &blockedRevisionBodies{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, started: make(chan struct{}), release: make(chan struct{})}
	store := newRevisionPendingRecoveryStore(t, objects)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	record := revisionPendingRecoveryRecord("same")
	type outcome struct {
		id  string
		err error
	}
	first := make(chan outcome, 1)
	second := make(chan outcome, 1)
	go func() { id, err := store.Append(ctx, record, []byte("body")); first <- outcome{id, err} }()
	select {
	case <-objects.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() { id, err := store.Append(ctx, record, []byte("body")); second <- outcome{id, err} }()
	close(objects.release)
	a, b := <-first, <-second
	if a.err != nil || b.err != nil || a.id == "" || a.id != b.id {
		t.Fatalf("same operation outcomes: first=%+v second=%+v", a, b)
	}
	rows, err := store.index.db.Query(ctx, revisionHistoryOperationQuery(store, record))
	if err != nil || len(rows.Rows) != 1 {
		t.Fatalf("same operation history rows=%v err=%v", rows.Rows, err)
	}
}

func TestRevisionRecoveryHandlesMultipleOwnPendingOperations(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	store := newRevisionPendingRecoveryStore(t, objects)
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		return rhiza.ExecuteResponse{}, context.DeadlineExceeded
	}
	first := revisionPendingRecoveryRecord("first-pending")
	second := revisionPendingRecoveryRecord("second-pending")
	second.Document = "other"
	if _, err := store.Append(ctx, first, []byte("one")); err == nil {
		t.Fatal("accepted uncertain first append")
	}
	if _, err := store.Append(ctx, second, []byte("two")); err == nil {
		t.Fatal("accepted uncertain second append")
	}
	recovered, err := newRevisionStoreWithResolver(ctx, store.index, objects, func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	})
	if err != nil {
		t.Fatalf("recover multiple pending operations: %v", err)
	}
	if err := recovered.Ready(ctx); err != nil {
		t.Fatalf("ready after multiple recovery: %v", err)
	}
}

func TestRevisionReadyReleasesEveryFlightSnapshotReference(t *testing.T) {
	store := newRevisionPendingRecoveryStore(t, &revisionTestObjects{objects: map[string][]byte{}})
	first := revisionPendingRecoveryRecord("ready-first")
	second := revisionPendingRecoveryRecord("ready-second")
	second.Document = "other"
	firstFlight := &revisionFlight{record: first, uncertain: errors.New("first unresolved")}
	secondFlight := &revisionFlight{record: second, uncertain: errors.New("second unresolved")}
	store.flightsMu.Lock()
	store.flights = map[revisionOperationKey]*revisionFlight{
		revisionOperationFor(first):  firstFlight,
		revisionOperationFor(second): secondFlight,
	}
	store.flightsMu.Unlock()
	for i := 0; i < 3; i++ {
		if err := store.Ready(context.Background()); err == nil {
			t.Fatal("ready accepted unresolved flights")
		}
		store.flightsMu.Lock()
		firstUsers, secondUsers := firstFlight.users, secondFlight.users
		store.flightsMu.Unlock()
		if firstUsers != 0 || secondUsers != 0 {
			t.Fatalf("ready leaked snapshot refs: first=%d second=%d", firstUsers, secondUsers)
		}
	}
}

func revisionHistoryOperationQuery(store *revisionStore, record revision.RevisionRecord) rhiza.QueryRequest {
	return rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{record.Workspace, record.Product, record.Document, record.Operation}, Consistency: store.index.readConsistency()}
}
