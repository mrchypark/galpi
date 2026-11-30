package artifact

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/rhiza"
)

type rhizaOutboxExecutor struct {
	store *rhizaStore
}

func newRhizaOutboxStore(store *rhizaStore) *events.OutboxStore {
	if store == nil || store.db == nil {
		return nil
	}
	return events.NewOutboxStore(&rhizaOutboxExecutor{store: store})
}

func (e *rhizaOutboxExecutor) Exec(ctx context.Context, stmts []events.Statement) ([]events.ExecResult, error) {
	if e == nil || e.store == nil || e.store.db == nil {
		return nil, errors.New("rhiza store is not open")
	}
	rhizaStmts := make([]rhiza.SQLStatement, len(stmts))
	for i, s := range stmts {
		rhizaStmts[i] = rhiza.SQLStatement{SQL: s.SQL, Args: s.Args}
	}
	resp, err := e.store.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID:  randomOutboxRequestID(),
		Statements: rhizaStmts,
	})
	if err != nil {
		return nil, err
	}
	if resp.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("outbox execute: %s", resp.Status)
	}
	if len(resp.Statements) == 0 {
		if len(stmts) == 1 {
			return []events.ExecResult{{RowsAffected: resp.RowsAffected}}, nil
		}
		return make([]events.ExecResult, len(stmts)), nil
	}
	out := make([]events.ExecResult, len(resp.Statements))
	for i, r := range resp.Statements {
		out[i] = events.ExecResult{RowsAffected: r.RowsAffected}
	}
	return out, nil
}

func (e *rhizaOutboxExecutor) Query(ctx context.Context, sql string, args ...any) ([][]any, error) {
	if e == nil || e.store == nil || e.store.db == nil {
		return nil, errors.New("rhiza store is not open")
	}
	resp, err := e.store.db.Query(ctx, rhiza.QueryRequest{
		SQL:         sql,
		Args:        args,
		Consistency: e.store.readConsistency(),
	})
	if err != nil {
		return nil, err
	}
	return resp.Rows, nil
}

func randomOutboxRequestID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "outbox-" + hex.EncodeToString(b[:])
}

func toRhizaStatement(s events.Statement) rhiza.SQLStatement {
	return rhiza.SQLStatement{SQL: s.SQL, Args: s.Args}
}
