package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

const generationReferencePageSize = 128

// hasCommittedGenerationReference reports whether committed history refers to
// bodyKey. This check alone does not authorize deletion.
//
// Before using a false result to delete bytes, the caller must prove that the
// key's generation is outside the accepted write window and ensure the
// generation guard is enforced on every writer. Under those conditions,
// history is append-only and keyset pagination cannot skip a reference that
// could authorize a write after the cursor advances.
func (s *revisionStore) hasCommittedGenerationReference(ctx context.Context, bodyKey string) (bool, error) {
	references, err := s.committedGenerationReferences(ctx, []string{bodyKey})
	if err != nil {
		return false, err
	}
	return references[bodyKey], nil
}

// A negative lookup authorizes deletion only after the entire history and
// projection have passed validation at the current mutation epoch.
func (s *revisionStore) committedGenerationReferences(ctx context.Context, bodyKeys []string) (map[string]bool, error) {
	if s == nil || s.index == nil || s.index.db == nil {
		return nil, errors.New("revision history is unavailable")
	}
	references := make(map[string]bool, len(bodyKeys))
	for _, key := range bodyKeys {
		if _, ok := revisionBodyGeneration(key); !ok {
			return nil, errors.New("invalid generated revision body key")
		}
		references[key] = false
	}
	s.index.ensureReferenceAuditWatch()
	s.index.referenceAuditMu.Lock()
	defer s.index.referenceAuditMu.Unlock()
	epoch, err := referenceEpoch(ctx, s.index)
	if err != nil {
		return nil, err
	}
	if !s.index.referenceAuditValid || s.index.referenceAuditEpoch != epoch {
		if err := s.auditGenerationReferences(ctx); err != nil {
			return nil, err
		}
		current, err := referenceEpoch(ctx, s.index)
		if err != nil {
			return nil, err
		}
		if current != epoch {
			return nil, errors.New("revision history changed during reference audit; retain objects and retry")
		}
		s.index.referenceAuditEpoch = epoch
		s.index.referenceAuditValid = true
	}
	for offset := 0; offset < len(bodyKeys); offset += generationReferencePageSize {
		end := offset + generationReferencePageSize
		if end > len(bodyKeys) {
			end = len(bodyKeys)
		}
		args := make([]any, end-offset)
		for i, key := range bodyKeys[offset:end] {
			args[i] = key
		}
		placeholders := strings.TrimSuffix(strings.Repeat("?,", len(args)), ",")
		rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT DISTINCT body_key FROM galpi_revision_body_reference WHERE body_key IN (` + placeholders + `)`, Args: args, Consistency: s.index.readConsistency()})
		if err != nil {
			return nil, fmt.Errorf("read body reference index: %w", err)
		}
		for _, row := range rows.Rows {
			if len(row) != 1 {
				return nil, errors.New("invalid body reference index")
			}
			key, ok := row[0].(string)
			if !ok {
				return nil, errors.New("invalid body reference index")
			}
			if _, ok := references[key]; !ok {
				return nil, errors.New("unexpected body reference index key")
			}
			references[key] = true
		}
	}
	current, err := referenceEpoch(ctx, s.index)
	if err != nil {
		return nil, err
	}
	if current != epoch {
		return nil, errors.New("revision history changed during reference lookup; retain objects and retry")
	}
	return references, nil
}

func (s *revisionStore) auditGenerationReferences(ctx context.Context) error {
	var after [4]string
	first := true
	for {
		query := rhiza.QueryRequest{Consistency: s.index.readConsistency()}
		query.SQL = `SELECT h.workspace,h.product,h.document,h.revision,h.record,r.body_key FROM galpi_revision_history h LEFT JOIN galpi_revision_body_reference r ON h.workspace=r.workspace AND h.product=r.product AND h.document=r.document AND h.revision=r.revision`
		if !first {
			query.SQL += ` WHERE h.workspace>? OR (h.workspace=? AND h.product>?) OR (h.workspace=? AND h.product=? AND h.document>?) OR (h.workspace=? AND h.product=? AND h.document=? AND h.revision>?)`
			query.Args = []any{after[0], after[0], after[1], after[0], after[1], after[2], after[0], after[1], after[2], after[3]}
		}
		query.SQL += ` ORDER BY h.workspace,h.product,h.document,h.revision LIMIT ?`
		query.Args = append(query.Args, int64(generationReferencePageSize))
		rows, err := s.index.db.Query(ctx, query)
		if err != nil {
			return fmt.Errorf("audit committed revision history: %w", err)
		}
		for _, row := range rows.Rows {
			if len(row) != 6 {
				return errors.New("invalid revision reference projection")
			}
			workspace, product, document, id, record, err := generationReferenceRecord(row[:5])
			if err != nil {
				return err
			}
			bodyKey, err := revisionBodyObjectKey(record)
			if err != nil {
				return err
			}
			projected, ok := row[5].(string)
			if !ok || projected != bodyKey {
				return errors.New("revision reference projection is missing or mismatched")
			}
			after = [4]string{workspace, product, document, id}
		}
		if len(rows.Rows) < generationReferencePageSize {
			return nil
		}
		first = false
	}
}

func generationReferenceRecord(row []any) (string, string, string, string, revision.RevisionRecord, error) {
	if len(row) != 5 {
		return "", "", "", "", revision.RevisionRecord{}, errors.New("invalid revision history record")
	}
	workspace, workspaceOK := row[0].(string)
	product, productOK := row[1].(string)
	document, documentOK := row[2].(string)
	id, idOK := row[3].(string)
	raw, rawOK := row[4].(string)
	var record revision.RevisionRecord
	if !(workspaceOK && productOK && documentOK && idOK && rawOK) ||
		!validRevisionHash(id) || revisionHash([]byte(raw)) != id ||
		json.Unmarshal([]byte(raw), &record) != nil ||
		record.Workspace != workspace || record.Product != product || record.Document != document {
		return "", "", "", "", revision.RevisionRecord{}, errors.New("invalid revision history record")
	}
	if _, err := revisionBodyObjectKey(record); err != nil {
		return "", "", "", "", revision.RevisionRecord{}, errors.New("invalid revision history record")
	}
	return workspace, product, document, id, record, nil
}
