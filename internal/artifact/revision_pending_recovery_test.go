package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

type revisionPendingRecoveryObjects struct {
	*revisionTestObjects
	failPendingWrites  int
	persistFailedWrite bool
	failGets           int
}

func TestRevisionCommitCanBeConfirmedAfterAnotherWrite(t *testing.T) {
	ctx := context.Background()
	objects := &revisionTestObjects{objects: map[string][]byte{}}
	first := newRevisionPendingRecoveryStore(t, objects)
	second, err := newRevisionStore(ctx, first.index, objects)
	if err != nil {
		t.Fatal(err)
	}
	record := revisionPendingRecoveryRecord("first")
	var want string
	execute := first.execute
	first.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		var head *rhiza.SQLStatement
		for i := range request.Statements {
			if strings.Contains(request.Statements[i].SQL, "INSERT INTO operable_revision_head") {
				head = &request.Statements[i]
				break
			}
		}
		if head == nil || len(head.Args) <= 6 {
			t.Fatal("first append has no head statement")
		}
		raw, ok := head.Args[6].(string)
		if !ok {
			t.Fatal("first append has no revision record")
		}
		var persisted revision.RevisionRecord
		if json.Unmarshal([]byte(raw), &persisted) != nil || persisted.BodyKey == "" {
			t.Fatal("first append has invalid revision record")
		}
		want = revisionHash([]byte(raw))
		result, err := execute(ctx, request)
		if err != nil {
			return result, err
		}
		next := revisionPendingRecoveryRecord("second")
		next.Parent = want
		if _, err := second.Append(ctx, next, []byte("two")); err != nil {
			t.Fatalf("concurrent next revision: %v", err)
		}
		return result, nil
	}
	got, err := first.Append(ctx, record, []byte("one"))
	if err != nil || got != want {
		t.Fatalf("first committed write=%q err=%v", got, err)
	}
	if err := first.Ready(ctx); err != nil {
		t.Fatalf("ready after head advanced: %v", err)
	}
}

func (o *revisionPendingRecoveryObjects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, "pending/") && o.failPendingWrites > 0 {
		o.failPendingWrites--
		if o.persistFailedWrite {
			if err := o.revisionTestObjects.PutIfAbsent(ctx, key, data); err != nil {
				return err
			}
		}
		return errors.New("pending write acknowledgement lost")
	}
	return o.revisionTestObjects.PutIfAbsent(ctx, key, data)
}

func (o *revisionPendingRecoveryObjects) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, "pending/") && o.failGets > 0 {
		o.failGets--
		return nil, errors.New("transient object read failure")
	}
	return o.revisionTestObjects.Get(ctx, key)
}

func (o *revisionPendingRecoveryObjects) Delete(ctx context.Context, key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.objects, key)
	return nil
}

func newRevisionPendingRecoveryStore(t *testing.T, objects revisionObjects) *revisionStore {
	t.Helper()
	db, err := openRhizaStore(context.Background(), filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store, err := newRevisionStore(context.Background(), db, objects)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func revisionPendingRecoveryRecord(operation string) revision.RevisionRecord {
	return revision.RevisionRecord{Workspace: "w", Product: "artifact:pages", Document: "home", Operation: operation, Action: "write", Actor: "alice"}
}

func TestRevisionReadyRetriesUnexecutedPendingIntent(t *testing.T) {
	ctx := context.Background()
	objects := &revisionPendingRecoveryObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, failPendingWrites: 1}
	store := newRevisionPendingRecoveryStore(t, objects)
	executeCalls := 0
	execute := store.execute
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		executeCalls++
		return execute(ctx, request)
	}
	record := revisionPendingRecoveryRecord("pending-before-write")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted a failed pending write")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("recover unexecuted pending intent: %v", err)
	}
	if executeCalls != 0 {
		t.Fatalf("executed unacknowledged request %d times", executeCalls)
	}
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatalf("retry after unexecuted recovery: %v", err)
	}
}

func TestRevisionReadyDoesNotReadPendingIntentBeforeExecution(t *testing.T) {
	ctx := context.Background()
	objects := &revisionPendingRecoveryObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, failPendingWrites: 1, failGets: 1}
	store := newRevisionPendingRecoveryStore(t, objects)
	if _, err := store.Append(ctx, revisionPendingRecoveryRecord("pending-transient-read"), []byte("body")); err == nil {
		t.Fatal("accepted a failed pending write")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("recover despite transient read error: %v", err)
	}
	if objects.failGets != 1 {
		t.Fatal("recovery read an ambiguous pending intent")
	}
}

func TestRevisionReadyConfirmsStoredPendingIntentWithoutRead(t *testing.T) {
	ctx := context.Background()
	objects := &revisionPendingRecoveryObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, failPendingWrites: 1, persistFailedWrite: true, failGets: 1}
	store := newRevisionPendingRecoveryStore(t, objects)
	record := revisionPendingRecoveryRecord("pending-lost-ack")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted a pending write with a lost acknowledgement")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("confirm stored pending intent: %v", err)
	}
	if objects.failGets != 1 {
		t.Fatal("stored pending confirmation read an ambiguous object")
	}
	objects.failGets = 0
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatalf("retry after stored pending confirmation: %v", err)
	}
}

func TestRevisionReadyRecoversExecutionFailureForRetry(t *testing.T) {
	ctx := context.Background()
	objects := &revisionPendingRecoveryObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	store := newRevisionPendingRecoveryStore(t, objects)
	actualExecute := store.execute
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		return rhiza.ExecuteResponse{}, errors.New("execution failed before commit")
	}
	store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	}
	record := revisionPendingRecoveryRecord("execution-failure")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted an execution failure")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("recover failed execution: %v", err)
	}
	store.execute = actualExecute
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatalf("retry after execution failure: %v", err)
	}
}
