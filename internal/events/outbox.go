package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// ErrConflict indicates an event_id already exists with a different digest.
var ErrConflict = errors.New("event digest conflict")

// Statement represents a parameterized SQL statement executed against the outbox store.
type Statement struct {
	SQL  string
	Args []any
}

// ExecResult reports the row count affected by a single SQL statement.
type ExecResult struct {
	RowsAffected int64
}

// SQLExecutor abstracts Rhiza/SQLite execution so internal/events stays DB-driver agnostic.
type SQLExecutor interface {
	Exec(ctx context.Context, stmts []Statement) ([]ExecResult, error)
	Query(ctx context.Context, sql string, args ...any) ([][]any, error)
}

// OutboxStore prepares and persists transactional outbox events.
type OutboxStore struct {
	exec SQLExecutor
}

// NewOutboxStore creates an OutboxStore backed by exec.
func NewOutboxStore(exec SQLExecutor) *OutboxStore {
	return &OutboxStore{exec: exec}
}

// BuildDomainGuardAndOutboxSQL prepares the domain-statement digest guard and the
// conditional outbox INSERT statement (only inserting when committedCond holds).
func (s *OutboxStore) BuildDomainGuardAndOutboxSQL(r EventRecord, committedCond string, committedArgs []any) (guardCond string, guardArgs []any, outboxStmt Statement, err error) {
	prep, err := Prepare(r)
	if err != nil {
		return "", nil, Statement{}, err
	}
	payload, err := json.Marshal(prep)
	if err != nil {
		return "", nil, Statement{}, err
	}
	nowStr := FormatTimestamp(prep.CreatedAt)
	guardCond = "NOT EXISTS (SELECT 1 FROM operable_outbox WHERE event_id=? AND digest<>?)"
	guardArgs = []any{prep.EventID, prep.Digest}
	whereClause := ""
	if committedCond != "" {
		whereClause = " WHERE " + committedCond
	}
	args := []any{
		prep.EventID,
		string(prep.Kind),
		prep.EventType,
		prep.WorkspaceID,
		prep.SourceRef.ResourceID,
		prep.OperationID,
		prep.Digest,
		string(payload),
		nowStr,
		nowStr,
	}
	args = append(args, committedArgs...)
	outboxStmt = Statement{
		SQL: `INSERT INTO operable_outbox(event_id,kind,event_type,workspace_id,resource_id,operation_id,digest,payload,status,attempts,locked_by,lease_until,next_retry_at,last_error,created_at,published_at)
SELECT ?,?,?,?,?,?,?,?,'pending',0,'','',?,'',?,''` + whereClause + ` ON CONFLICT(event_id) DO NOTHING`,
		Args: args,
	}
	return guardCond, guardArgs, outboxStmt, nil
}

// Record persists a standalone EventRecord into operable_outbox idempotently,
// returning ErrConflict if the same event_id already exists with a different digest.
func (s *OutboxStore) Record(ctx context.Context, r EventRecord) error {
	if s == nil || s.exec == nil {
		return errors.New("outbox store is not initialized")
	}
	prep, err := Prepare(r)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(prep)
	if err != nil {
		return err
	}
	nowStr := FormatTimestamp(prep.CreatedAt)
	res, err := s.exec.Exec(ctx, []Statement{{
		SQL: `INSERT INTO operable_outbox(event_id,kind,event_type,workspace_id,resource_id,operation_id,digest,payload,status,attempts,locked_by,lease_until,next_retry_at,last_error,created_at,published_at)
VALUES(?,?,?,?,?,?,?,?,'pending',0,'','',?,'',?,'') ON CONFLICT(event_id) DO NOTHING`,
		Args: []any{
			prep.EventID,
			string(prep.Kind),
			prep.EventType,
			prep.WorkspaceID,
			prep.SourceRef.ResourceID,
			prep.OperationID,
			prep.Digest,
			string(payload),
			nowStr,
			nowStr,
		},
	}})
	if err != nil {
		return err
	}
	if len(res) > 0 && res[0].RowsAffected > 0 {
		return nil
	}
	rows, err := s.exec.Query(ctx, `SELECT digest FROM operable_outbox WHERE event_id=?`, prep.EventID)
	if err != nil {
		return err
	}
	if len(rows) == 1 && len(rows[0]) == 1 {
		if existingDigest, ok := rows[0][0].(string); ok && existingDigest != prep.Digest {
			return fmt.Errorf("%w: event_id=%s", ErrConflict, prep.EventID)
		}
	}
	return nil
}
