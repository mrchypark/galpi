package artifact

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

type preexecuteRetireObjects struct {
	*revisionTestObjects
	failPendingWrites  int
	failResolvedWrites int
	persistFailedWrite bool
	retireErrors       []error
	loseRetireAck      bool
	protectErrors      []error
	protected          []string
	bodyKeys           []string
	retired            []string
	collected          map[string]bool
}

func (o *preexecuteRetireObjects) PutIfAbsent(ctx context.Context, key string, data []byte) error {
	if strings.HasPrefix(key, "enroute/v2/") {
		o.bodyKeys = append(o.bodyKeys, key)
	}
	if len(key) >= len("pending/") && key[:len("pending/")] == "pending/" && o.failPendingWrites > 0 {
		o.failPendingWrites--
		if o.persistFailedWrite {
			if err := o.revisionTestObjects.PutIfAbsent(ctx, key, data); err != nil {
				return err
			}
		}
		return errors.New("pending write acknowledgement lost")
	}
	if strings.HasPrefix(key, "resolved/") && o.failResolvedWrites > 0 && !isTestRevisionFence(key) {
		o.failResolvedWrites--
		return errors.New("resolved write unavailable")
	}
	return o.revisionTestObjects.PutIfAbsent(ctx, key, data)
}

func isTestRevisionFence(key string) bool {
	return key == "resolved/"+bodyKeyFenceKey || key == "resolved/"+journalFenceKey
}

func (o *preexecuteRetireObjects) ProtectGenerationBody(_ context.Context, key string) error {
	o.protected = append(o.protected, key)
	if len(o.protectErrors) > 0 {
		err := o.protectErrors[0]
		o.protectErrors = o.protectErrors[1:]
		return err
	}
	return nil
}

func TestRevisionReadyRetiresAmbiguousProtectionBeforeExecute(t *testing.T) {
	ctx := context.Background()
	objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, protectErrors: []error{errors.New("lost protection acknowledgement")}}
	store := newRevisionPendingRecoveryStore(t, objects)
	called := false
	execute := store.execute
	store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		called = true
		return execute(ctx, request)
	}
	record := revisionPendingRecoveryRecord("lost-protection-ack")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil || called {
		t.Fatalf("expected unsubmitted failure: err=%v execute=%v", err, called)
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if called || len(objects.retired) != 1 || objects.retired[0] != objects.bodyKeys[0] {
		t.Fatalf("execute=%v retired=%v", called, objects.retired)
	}
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatal(err)
	}
	if !called || len(objects.bodyKeys) != 2 || objects.bodyKeys[0] == objects.bodyKeys[1] {
		t.Fatalf("execute=%v body keys=%v", called, objects.bodyKeys)
	}
}

func (o *preexecuteRetireObjects) RetireUnreferencedBody(_ context.Context, key string) error {
	o.retired = append(o.retired, key)
	if len(o.retireErrors) > 0 {
		err := o.retireErrors[0]
		o.retireErrors = o.retireErrors[1:]
		if err != nil {
			return err
		}
	}
	if o.collected == nil {
		o.collected = map[string]bool{}
	}
	o.collected[key] = true
	if o.loseRetireAck {
		o.loseRetireAck = false
		return errors.New("lost retirement acknowledgement")
	}
	return nil
}

func (o *preexecuteRetireObjects) GenerationBodyProtected(context.Context, string) (bool, error) {
	return true, nil
}
func (o *preexecuteRetireObjects) GenerationBodyCollected(_ context.Context, key string) (bool, error) {
	return o.collected[key], nil
}

func (o *preexecuteRetireObjects) ClaimGenerationBody(context.Context, string) (bool, error) {
	return false, nil
}

func (o *preexecuteRetireObjects) GenerationObservation(string) (*sweepObservationStore, error) {
	return nil, errors.New("not used")
}

func (o *preexecuteRetireObjects) GenerationAdvanceObservation(string) (*sweepObservationStore, error) {
	return nil, errors.New("not used")
}

func TestRevisionReadyRetiresKnownUnsubmittedGenerationBody(t *testing.T) {
	for _, tc := range []struct {
		name               string
		persistFailedWrite bool
	}{
		{name: "pending write failed", persistFailedWrite: false},
		{name: "pending write lost acknowledgement", persistFailedWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			objects := &preexecuteRetireObjects{
				revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}},
				failPendingWrites:   1,
				persistFailedWrite:  tc.persistFailedWrite,
			}
			store := newRevisionPendingRecoveryStore(t, objects)
			executeCalls := 0
			execute := store.execute
			store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				executeCalls++
				return execute(ctx, request)
			}
			record := revisionPendingRecoveryRecord("retire-" + tc.name)
			if _, err := store.Append(ctx, record, []byte("body")); err == nil {
				t.Fatal("accepted failed pending write")
			}
			if len(objects.bodyKeys) != 1 || len(objects.protected) != 0 {
				t.Fatalf("body keys=%v protected=%v", objects.bodyKeys, objects.protected)
			}
			firstKey := objects.bodyKeys[0]
			if err := store.Ready(ctx); err != nil {
				t.Fatalf("ready after pending failure: %v", err)
			}
			if executeCalls != 0 {
				t.Fatalf("execute calls before retry = %d", executeCalls)
			}
			if len(objects.retired) != 1 || objects.retired[0] != firstKey {
				t.Fatalf("retired keys = %v, want %q", objects.retired, firstKey)
			}
			if _, err := store.Append(ctx, record, []byte("body")); err != nil {
				t.Fatalf("retry after retirement: %v", err)
			}
			if executeCalls != 1 {
				t.Fatalf("execute calls after retry = %d", executeCalls)
			}
			if len(objects.protected) != 1 || objects.protected[0] == firstKey {
				t.Fatalf("retry protected keys = %v", objects.protected)
			}
		})
	}
}

func TestRevisionReadyRetriesRetirementBeforeFreshGenerationBody(t *testing.T) {
	ctx := context.Background()
	retireErr := errors.New("retire unavailable")
	objects := &preexecuteRetireObjects{
		revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}},
		failPendingWrites:   1,
		retireErrors:        []error{retireErr},
	}
	store := newRevisionPendingRecoveryStore(t, objects)
	record := revisionPendingRecoveryRecord("retire-error")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted failed pending write")
	}
	firstKey := objects.bodyKeys[0]
	if err := store.Ready(ctx); err == nil || !strings.Contains(err.Error(), retireErr.Error()) {
		t.Fatalf("ready retirement error = %v, want %v", err, retireErr)
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("ready retirement retry: %v", err)
	}
	if len(objects.retired) != 2 || objects.retired[0] != firstKey || objects.retired[1] != firstKey {
		t.Fatalf("retirement retries = %v, want two calls for %q", objects.retired, firstKey)
	}
	if _, err := store.Append(ctx, record, []byte("body")); err != nil {
		t.Fatalf("retry after retired body: %v", err)
	}
	if len(objects.protected) != 1 || objects.protected[0] == firstKey {
		t.Fatalf("retry protected keys = %v", objects.protected)
	}
}

func TestRevisionReadyNeverRetiresAfterExecuteWasInvoked(t *testing.T) {
	ctx := context.Background()
	objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
	store := newRevisionPendingRecoveryStore(t, objects)
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		return rhiza.ExecuteResponse{}, errors.New("execute acknowledgement lost")
	}
	store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{State: network.ResolveExecuteUnknownOrExpired}, nil
	}
	record := revisionPendingRecoveryRecord("execute-uncertain")
	if _, err := store.Append(ctx, record, []byte("body")); err == nil {
		t.Fatal("accepted uncertain execute")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("ready after unknown execute: %v", err)
	}
	if len(objects.retired) != 0 {
		t.Fatalf("retired after execute: %v", objects.retired)
	}
}

func TestRevisionRetiresDefinitiveNoopAndRejectedAttempts(t *testing.T) {
	t.Run("parent conflict", func(t *testing.T) {
		ctx := context.Background()
		objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
		store := newRevisionPendingRecoveryStore(t, objects)
		first := revisionPendingRecoveryRecord("first")
		if _, err := store.Append(ctx, first, []byte("first")); err != nil {
			t.Fatal(err)
		}
		conflict := revisionPendingRecoveryRecord("conflict")
		conflict.Parent = "not-current"
		if _, err := store.Append(ctx, conflict, []byte("conflict")); !errors.Is(err, errRevisionConflict) {
			t.Fatalf("conflict=%v", err)
		}
		if len(objects.protected) != 2 || len(objects.retired) != 1 || objects.retired[0] != objects.protected[1] || objects.retired[0] == objects.protected[0] {
			t.Fatalf("protected=%v retired=%v", objects.protected, objects.retired)
		}
	})
	t.Run("expired generation", func(t *testing.T) {
		ctx := context.Background()
		objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
		store := newRevisionPendingRecoveryStore(t, objects)
		original := store.execute
		calls := 0
		store.execute = func(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
			calls++
			if calls == 1 {
				return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
			}
			return original(ctx, req)
		}
		if _, err := store.Append(ctx, revisionPendingRecoveryRecord("stale"), []byte("body")); err != nil {
			t.Fatal(err)
		}
		if len(objects.protected) != 2 || len(objects.retired) != 1 || objects.retired[0] != objects.protected[0] || objects.protected[0] == objects.protected[1] {
			t.Fatalf("protected=%v retired=%v", objects.protected, objects.retired)
		}
	})
}

func TestRevisionRecoveryUsesDefinitiveCollectionClaim(t *testing.T) {
	ctx := context.Background()
	objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, failResolvedWrites: 1}
	store := newRevisionPendingRecoveryStore(t, objects)
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
	}
	store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
		return rhiza.ResolveExecuteResult{}, errors.New("receipt unavailable")
	}
	if _, err := store.Append(ctx, revisionPendingRecoveryRecord("rejected-resolve"), []byte("body")); err == nil {
		t.Fatal("accepted failed resolved journal")
	}
	if len(objects.retired) != 1 {
		t.Fatalf("retired=%v", objects.retired)
	}
	store.flightsMu.Lock()
	for _, flight := range store.flights {
		flight.pendingKnownNoop = false // A restarted process cannot retain the live proof.
	}
	store.flightsMu.Unlock()
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("recover collection claim: %v", err)
	}
}

func TestRevisionRetriesUnacknowledgedRetirement(t *testing.T) {
	ctx := context.Background()
	objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, retireErrors: []error{errors.New("retirement temporarily unavailable")}}
	store := newRevisionPendingRecoveryStore(t, objects)
	calls := 0
	store.execute = func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
		calls++
		return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
	}
	if _, err := store.Append(ctx, revisionPendingRecoveryRecord("retirement-retry"), []byte("body")); err == nil {
		t.Fatal("expected retirement failure")
	}
	if err := store.Ready(ctx); err != nil {
		t.Fatalf("retry retirement: %v", err)
	}
	if calls != 1 || len(objects.retired) != 2 || objects.retired[0] != objects.retired[1] || !objects.collected[objects.retired[0]] {
		t.Fatalf("calls=%d retired=%v", calls, objects.retired)
	}
}

func TestRevisionRecoversLostRetirementAcknowledgement(t *testing.T) {
	for _, mode := range []string{"rejected", "noop"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			objects := &preexecuteRetireObjects{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}}
			store := newRevisionPendingRecoveryStore(t, objects)
			record := revisionPendingRecoveryRecord("attempt")
			if mode == "noop" {
				seed := revisionPendingRecoveryRecord("seed")
				if _, err := store.Append(ctx, seed, []byte("seed")); err != nil {
					t.Fatal(err)
				}
				record.Parent = "stale"
			}
			calls := 0
			original := store.execute
			store.execute = func(ctx context.Context, request rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
				calls++
				if mode == "rejected" {
					return rhiza.ExecuteResponse{MutationReceipt: rhiza.MutationReceipt{Status: rhiza.MutationRejected, ErrorCode: rhiza.MutationErrorCodePreconditionFailed}}, nil
				}
				return original(ctx, request)
			}
			store.resolve = func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error) {
				return rhiza.ResolveExecuteResult{}, errors.New("receipt unavailable")
			}
			objects.loseRetireAck = true
			if _, err := store.Append(ctx, record, []byte("body")); err == nil {
				t.Fatal("accepted lost retirement acknowledgement")
			}
			if calls != 1 || len(objects.retired) != 1 || !objects.collected[objects.retired[0]] {
				t.Fatalf("calls=%d retired=%v", calls, objects.retired)
			}
			if err := store.Ready(ctx); err != nil {
				t.Fatalf("recover retired marker: %v", err)
			}
			if calls != 1 {
				t.Fatalf("re-executed request: %d", calls)
			}
		})
	}
}

var _ generationBodyProtector = (*preexecuteRetireObjects)(nil)
var _ revisionObjects = (*preexecuteRetireObjects)(nil)
