package artifact

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

// objectLifecycleState is deliberately small. Deleting is a permanent
// tombstone: a delayed object PUT can recreate bytes, but can never make the
// key eligible for another reference commit.
type objectLifecycleState string

const (
	objectPending    objectLifecycleState = "pending"
	objectReferenced objectLifecycleState = "referenced"
	objectDeleting   objectLifecycleState = "deleting"
	objectAbandoned  objectLifecycleState = "abandoned"
)

type objectLifecycleRecord struct {
	BodyKey            string
	BodyHash           string
	ReservationRequest string
	State              objectLifecycleState
	DeletionRequest    string
	ReferenceRequest   string
	AbandonRequest     string
}

// objectLifecycle owns protocol-generation body keys. It intentionally does
// not accept legacy hash-only keys: those were not reserved before their PUT
// and must not be collected by this protocol.
type objectLifecycle struct {
	index           *rhizaStore
	executeMutation func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	resolveMutation func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
}

func newObjectLifecycle(ctx context.Context, index *rhizaStore) (*objectLifecycle, error) {
	if index == nil || index.db == nil {
		return nil, errors.New("object lifecycle requires an open rhiza store")
	}
	l := &objectLifecycle{index: index, executeMutation: index.db.Execute, resolveMutation: index.db.ResolveExecute}
	if ok, err := index.hasSchemaObjects(ctx, "galpi_object_lifecycle"); err == nil && ok {
		return l, nil
	}
	request := rhiza.ExecuteRequest{RequestID: rhizaRequestID("object-lifecycle-schema", "v1"), SQL: `CREATE TABLE IF NOT EXISTS galpi_object_lifecycle (
		body_key TEXT PRIMARY KEY,
		body_hash TEXT NOT NULL,
		reservation_request TEXT NOT NULL UNIQUE,
		state TEXT NOT NULL CHECK(state IN ('pending','referenced','deleting','abandoned')),
		deletion_request TEXT NOT NULL DEFAULT '',
		reference_request TEXT NOT NULL DEFAULT '',
		abandon_request TEXT NOT NULL DEFAULT ''
	)`}
	if err := l.execute(ctx, request); err != nil {
		return nil, fmt.Errorf("initialize object lifecycle: %w", err)
	}
	return l, nil
}

func validLifecycleObject(bodyKey, bodyHash, request string) error {
	if !validLifecycleBodyKey(bodyKey) || revisionStoredKeyHash(bodyKey) != bodyHash {
		return errors.New("object lifecycle requires a protocol body key matching its hash")
	}
	if strings.TrimSpace(request) == "" {
		return errors.New("object lifecycle request is required")
	}
	return nil
}

func validLifecycleBodyKey(key string) bool {
	return validLifecycleRevisionBodyKey(key)
}

func lifecycleRequestID(kind, request string) string {
	return "object-lifecycle-" + kind + "-" + revisionHash([]byte(request))[:32]
}

// Reserve reserves a unique key in Rhiza before the caller issues object PUT.
// Repeating the exact request is safe after an uncertain response. A matching
// reservation is returned; a reused key or request with different intent is an
// error rather than an implicit takeover.
func (l *objectLifecycle) Reserve(ctx context.Context, bodyKey, bodyHash, request string) (objectLifecycleRecord, error) {
	if err := validLifecycleObject(bodyKey, bodyHash, request); err != nil {
		return objectLifecycleRecord{}, err
	}
	mutation := rhiza.ExecuteRequest{RequestID: lifecycleRequestID("reserve", request), SQL: `INSERT INTO galpi_object_lifecycle(body_key,body_hash,reservation_request,state)
		SELECT ?,?,?,'pending'
		WHERE NOT EXISTS (SELECT 1 FROM galpi_object_lifecycle WHERE body_key=?)
		AND NOT EXISTS (SELECT 1 FROM galpi_object_lifecycle WHERE reservation_request=?)`, Args: []any{bodyKey, bodyHash, request, bodyKey, request}}
	inserted, err := l.executeWithRows(ctx, mutation)
	if err != nil {
		return objectLifecycleRecord{}, fmt.Errorf("reserve object body key: %w", err)
	}
	var record objectLifecycleRecord
	if inserted == 1 {
		record, err = l.getLocal(ctx, bodyKey)
		if err != nil {
			record, err = l.get(ctx, bodyKey)
		}
	} else {
		record, err = l.get(ctx, bodyKey)
	}
	if err != nil {
		return objectLifecycleRecord{}, err
	}
	if record.BodyHash != bodyHash || record.ReservationRequest != request {
		return objectLifecycleRecord{}, errors.New("object body key reservation conflicts with existing intent")
	}
	return record, nil
}

// ClaimDeletion atomically changes an unreferenced pending or abandoned key to the
// permanent deleting tombstone. It never uses elapsed time to take ownership.
// A retry with the same request returns true after a committed or uncertain
// result; another claimant returns false.
func (l *objectLifecycle) ClaimDeletion(ctx context.Context, bodyKey, request string) (bool, error) {
	if !validLifecycleBodyKey(bodyKey) || strings.TrimSpace(request) == "" {
		return false, errors.New("valid protocol body key and deletion request are required")
	}
	mutation := rhiza.ExecuteRequest{RequestID: lifecycleRequestID("delete", request), SQL: `UPDATE galpi_object_lifecycle SET state='deleting', deletion_request=?
		WHERE body_key=? AND state IN ('pending','abandoned')`, Args: []any{request, bodyKey}}
	if err := l.execute(ctx, mutation); err != nil {
		return false, fmt.Errorf("claim object deletion: %w", err)
	}
	record, err := l.get(ctx, bodyKey)
	if err != nil {
		return false, err
	}
	return record.State == objectDeleting && record.DeletionRequest == request, nil
}

// MarkAbandoned records an unreferenced failed write. It is intentionally a
// separate, explicit action; it never infers abandonment from wall-clock age.
func (l *objectLifecycle) MarkAbandoned(ctx context.Context, bodyKey, request string) (bool, error) {
	if !validLifecycleBodyKey(bodyKey) || strings.TrimSpace(request) == "" {
		return false, errors.New("valid protocol body key and abandonment request are required")
	}
	mutation := rhiza.ExecuteRequest{RequestID: lifecycleRequestID("abandon", request), SQL: `UPDATE galpi_object_lifecycle SET state='abandoned', abandon_request=?
		WHERE body_key=? AND state='pending'`, Args: []any{request, bodyKey}}
	if err := l.execute(ctx, mutation); err != nil {
		return false, fmt.Errorf("mark abandoned object body key: %w", err)
	}
	record, err := l.get(ctx, bodyKey)
	if err != nil {
		return false, err
	}
	return record.State == objectAbandoned && record.AbandonRequest == request, nil
}

// RecoverAbandoned restores an absent reservation as abandoned after an async
// archive rollback. Its tombstone prevents an old guarded commit from winning.
func (l *objectLifecycle) RecoverAbandoned(ctx context.Context, bodyKey, bodyHash, reservation, request string) error {
	if err := validLifecycleObject(bodyKey, bodyHash, reservation); err != nil || strings.TrimSpace(request) == "" {
		return errors.New("valid lifecycle recovery intent is required")
	}
	mutation := rhiza.ExecuteRequest{RequestID: lifecycleRequestID("recover", request), Statements: []rhiza.SQLStatement{
		{SQL: `INSERT INTO galpi_object_lifecycle(body_key,body_hash,reservation_request,state,abandon_request)
			VALUES(?,?,?,'abandoned',?) ON CONFLICT(body_key) DO NOTHING`, Args: []any{bodyKey, bodyHash, reservation, request}},
		{SQL: `UPDATE galpi_object_lifecycle SET state='abandoned',abandon_request=? WHERE body_key=? AND body_hash=? AND reservation_request=? AND state='pending'`, Args: []any{request, bodyKey, bodyHash, reservation}},
	}}
	if err := l.execute(ctx, mutation); err != nil {
		return fmt.Errorf("recover abandoned object: %w", err)
	}
	record, err := l.get(ctx, bodyKey)
	if err != nil || record.BodyHash != bodyHash || record.ReservationRequest != reservation || record.State != objectAbandoned || record.AbandonRequest != request {
		return errors.New("object lifecycle could not be recovered as abandoned")
	}
	return nil
}

// DeletionMayRemoveBytes is the explicit archive barrier for an irreversible
// body DELETE. ClaimDeletion remains safe with async durability, but callers
// must not remove bytes until the configured Rhiza archive acknowledges writes.
func (l *objectLifecycle) DeletionMayRemoveBytes() error {
	if l == nil || l.index == nil || l.index.durability != rhiza.ObjectStoreDurabilityBeforeAck {
		return errors.New("object deletion requires RHIZA_OBJSTORE_DURABILITY=before-ack")
	}
	return nil
}

// ReferenceGuard returns a SQL predicate and its arguments. Add it to the
// revision-head INSERT/UPDATE WHERE clause, then append
// ReferenceCommitStatement in the same Rhiza ExecuteRequest. SQL zero rows do
// not roll back a batch, so the marker verifies the exact resulting head.
func (l *objectLifecycle) ReferenceGuard(bodyKey string) (string, []any, error) {
	if !validLifecycleBodyKey(bodyKey) {
		return "", nil, errors.New("reference guard requires a protocol body key")
	}
	return `EXISTS (SELECT 1 FROM galpi_object_lifecycle WHERE body_key=? AND state='pending')`, []any{bodyKey}, nil
}

// ReferenceCommitStatement marks a key referenced only when the preceding
// guarded revision-head statement produced this exact head. This is safe in a
// single Rhiza batch: a deleting claim either wins before the guard, or loses
// after this marker moves the key out of pending.
func (l *objectLifecycle) ReferenceCommitStatement(bodyKey, referenceRequest, revisionID string, record revision.RevisionRecord) (rhiza.SQLStatement, error) {
	if err := validLifecycleObject(bodyKey, record.BodyHash, referenceRequest); err != nil || record.BodyKey != bodyKey || strings.TrimSpace(revisionID) == "" {
		return rhiza.SQLStatement{}, errors.New("invalid object reference commit")
	}
	return rhiza.SQLStatement{SQL: `UPDATE galpi_object_lifecycle SET state='referenced', reference_request=?
		WHERE body_key=? AND state='pending' AND EXISTS (
			SELECT 1 FROM galpi_revision_head WHERE workspace=? AND product=? AND document=? AND revision=? AND operation=?
		)`, Args: []any{referenceRequest, bodyKey, record.Workspace, record.Product, record.Document, revisionID, record.Operation}}, nil
}

func (l *objectLifecycle) get(ctx context.Context, bodyKey string) (objectLifecycleRecord, error) {
	return l.getWithConsistency(ctx, bodyKey, l.index.readConsistency())
}

func (l *objectLifecycle) getLocal(ctx context.Context, bodyKey string) (objectLifecycleRecord, error) {
	return l.getWithConsistency(ctx, bodyKey, rhiza.ConsistencyLocal)
}

func (l *objectLifecycle) getWithConsistency(ctx context.Context, bodyKey string, consistency string) (objectLifecycleRecord, error) {
	rows, err := l.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT body_key,body_hash,reservation_request,state,deletion_request,reference_request,abandon_request FROM galpi_object_lifecycle WHERE body_key=?`, Args: []any{bodyKey}, Consistency: consistency})
	if err != nil {
		return objectLifecycleRecord{}, fmt.Errorf("read object lifecycle: %w", err)
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 7 {
		return objectLifecycleRecord{}, errors.New("object lifecycle record not found")
	}
	values := rows.Rows[0]
	toString := func(v any) (string, bool) { value, ok := v.(string); return value, ok }
	key, ok1 := toString(values[0])
	hash, ok2 := toString(values[1])
	reserve, ok3 := toString(values[2])
	state, ok4 := toString(values[3])
	deletion, ok5 := toString(values[4])
	reference, ok6 := toString(values[5])
	abandon, ok7 := toString(values[6])
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7) {
		return objectLifecycleRecord{}, errors.New("invalid object lifecycle record")
	}
	return objectLifecycleRecord{BodyKey: key, BodyHash: hash, ReservationRequest: reserve, State: objectLifecycleState(state), DeletionRequest: deletion, ReferenceRequest: reference, AbandonRequest: abandon}, nil
}

func (l *objectLifecycle) execute(ctx context.Context, request rhiza.ExecuteRequest) error {
	_, err := l.executeWithRows(ctx, request)
	return err
}

func (l *objectLifecycle) executeWithRows(ctx context.Context, request rhiza.ExecuteRequest) (int64, error) {
	response, err := l.executeMutation(ctx, request)
	if err == nil && response.Status == rhiza.MutationCommitted {
		return response.RowsAffected, nil
	}
	if err == nil {
		return 0, fmt.Errorf("mutation status %q", response.Status)
	}
	resolved, resolveErr := l.resolveMutation(ctx, request)
	if resolveErr == nil && l.index.usableResolution(resolved) {
		return 0, nil
	}
	return 0, err
}
