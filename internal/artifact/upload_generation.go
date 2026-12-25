package artifact

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/mrchypark/rhiza"
)

var errInvalidUploadGeneration = errors.New("invalid upload generation")

// uploadGenerationStore records the shared generation that bounds an upload.
// It is deliberately separate from current upload callers until their protocol
// is ready to use it.
type uploadGenerationStore struct {
	index *rhizaStore
}

func newUploadGenerationStore(ctx context.Context, index *rhizaStore) (*uploadGenerationStore, error) {
	if index == nil || index.db == nil {
		return nil, errors.New("upload generation requires an open rhiza store")
	}
	if ok, err := index.hasSchemaObjects(ctx, "galpi_upload_generation"); err == nil && ok {
		rows, err := index.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT 1 FROM galpi_upload_generation WHERE id=1`,
			Consistency: index.readConsistency(),
		})
		if err == nil && len(rows.Rows) == 1 {
			return &uploadGenerationStore{index: index}, nil
		}
	}
	result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("upload-generation-schema", "v1"),
		Statements: []rhiza.SQLStatement{
			{SQL: `CREATE TABLE IF NOT EXISTS galpi_upload_generation (id INTEGER PRIMARY KEY CHECK(id=1), generation INTEGER NOT NULL CHECK(generation >= 0))`},
			{SQL: `INSERT INTO galpi_upload_generation(id,generation) VALUES(1,0) ON CONFLICT(id) DO NOTHING`},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("initialize upload generation: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("initialize upload generation: mutation status %q", result.Status)
	}
	return &uploadGenerationStore{index: index}, nil
}

// Advance assigns the next shared generation. Rhiza deduplicates requestID
// only while its receipt is retained; callers must resolve uncertain results.
func (s *uploadGenerationStore) Advance(ctx context.Context, requestID string) (int64, error) {
	if s == nil || s.index == nil || s.index.db == nil || strings.TrimSpace(requestID) == "" {
		return 0, errInvalidUploadGeneration
	}
	one := int64(1)
	result, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID,
		Statements: []rhiza.SQLStatement{{
			SQL:                  `UPDATE galpi_upload_generation SET generation=generation+1 WHERE id=1 AND generation<? RETURNING generation`,
			Args:                 []any{int64(math.MaxInt64)},
			WantRows:             true,
			ExpectedReturnedRows: &one,
		}},
	})
	if err != nil {
		return 0, fmt.Errorf("advance upload generation: %w", err)
	}
	if result.Status != rhiza.MutationCommitted || len(result.Statements) != 1 || len(result.Statements[0].Rows) != 1 || len(result.Statements[0].Rows[0]) != 1 {
		return 0, fmt.Errorf("advance upload generation: mutation status %q", result.Status)
	}
	generation, ok := result.Statements[0].Rows[0][0].(int64)
	if !ok || generation < 1 {
		return 0, errors.New("advance upload generation: invalid returned generation")
	}
	return generation, nil
}

func (s *uploadGenerationStore) Generation(ctx context.Context) (int64, error) {
	return s.readGeneration(ctx, s.index.readConsistency())
}

// GenerationHint reads the local SQLite generation without a ReadIndex quorum
// round-trip. Callers enforce the exact generation window atomically inside
// GuardedHeadCommit and fall back to linearizable Generation on rejection.
func (s *uploadGenerationStore) GenerationHint(ctx context.Context) (int64, error) {
	return s.readGeneration(ctx, rhiza.ConsistencyLocal)
}

func (s *uploadGenerationStore) readGeneration(ctx context.Context, consistency string) (int64, error) {
	if s == nil || s.index == nil || s.index.db == nil {
		return 0, errInvalidUploadGeneration
	}
	result, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT generation FROM galpi_upload_generation WHERE id=1`, Consistency: consistency})
	if err != nil {
		return 0, fmt.Errorf("read upload generation: %w", err)
	}
	if len(result.Rows) != 1 || len(result.Rows[0]) != 1 {
		return 0, errors.New("read upload generation: invalid result shape")
	}
	generation, ok := result.Rows[0][0].(int64)
	if !ok || generation < 0 {
		return 0, errors.New("read upload generation: invalid stored generation")
	}
	return generation, nil
}

// AdvanceIfCurrent prevents competing sweepers from advancing the same
// observed generation more than once.
func (s *uploadGenerationStore) AdvanceIfCurrent(ctx context.Context, requestID string, expected int64) (bool, error) {
	if s == nil || s.index == nil || s.index.db == nil || strings.TrimSpace(requestID) == "" || expected < 0 || expected == math.MaxInt64 {
		return false, errInvalidUploadGeneration
	}
	result, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID,
		SQL:       `UPDATE galpi_upload_generation SET generation=generation+1 WHERE id=1 AND generation=?`,
		Args:      []any{expected},
	})
	if err != nil {
		return false, fmt.Errorf("advance observed upload generation: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return false, fmt.Errorf("advance observed upload generation: mutation status %q", result.Status)
	}
	return result.RowsAffected == 1, nil
}

// GuardedHeadCommit commits head in the same Rhiza transaction only while
// generation remains within window of the shared counter. head keeps its own
// CAS behavior, including a committed zero-row no-op.
func (s *uploadGenerationStore) GuardedHeadCommit(ctx context.Context, requestID string, generation, window int64, head rhiza.SQLStatement) (rhiza.ExecuteResponse, error) {
	if s == nil || s.index == nil || s.index.db == nil || strings.TrimSpace(requestID) == "" || generation < 0 || window < 0 || strings.TrimSpace(head.SQL) == "" || head.WantRows || head.ExpectedRowsAffected != nil || head.ExpectedReturnedRows != nil {
		return rhiza.ExecuteResponse{}, errInvalidUploadGeneration
	}
	one := int64(1)
	return s.index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID,
		Statements: []rhiza.SQLStatement{
			{
				SQL:                  `UPDATE galpi_upload_generation SET generation=generation WHERE id=1 AND generation>=? AND generation-?<=?`,
				Args:                 []any{generation, generation, window},
				ExpectedRowsAffected: &one,
			},
			head,
		},
	})
}
