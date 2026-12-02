package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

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

// committedGenerationReferences validates all committed history before it
// reports which requested body keys are referenced. A false result can lead to
// deletion, so filtering the query by key would allow unrelated corruption to
// go unnoticed.
func (s *revisionStore) committedGenerationReferences(ctx context.Context, bodyKeys []string) (map[string]bool, error) {
	if s == nil || s.index == nil || s.index.db == nil {
		return nil, errors.New("revision history is unavailable")
	}
	references := make(map[string]bool, len(bodyKeys))
	for _, bodyKey := range bodyKeys {
		if _, ok := revisionBodyGeneration(bodyKey); !ok {
			return nil, errors.New("invalid generated revision body key")
		}
		references[bodyKey] = false
	}

	var after [4]string
	first := true
	for {
		query := rhiza.QueryRequest{Consistency: s.index.readConsistency()}
		if first {
			query.SQL = `SELECT workspace, product, document, revision, record FROM operable_revision_history ORDER BY workspace, product, document, revision LIMIT ?`
			query.Args = []any{int64(generationReferencePageSize)}
		} else {
			query.SQL = `SELECT workspace, product, document, revision, record FROM operable_revision_history
				WHERE workspace>? OR (workspace=? AND product>?) OR (workspace=? AND product=? AND document>?) OR (workspace=? AND product=? AND document=? AND revision>?)
				ORDER BY workspace, product, document, revision LIMIT ?`
			query.Args = []any{after[0], after[0], after[1], after[0], after[1], after[2], after[0], after[1], after[2], after[3], int64(generationReferencePageSize)}
		}
		rows, err := s.index.db.Query(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("read committed revision history: %w", err)
		}
		for _, row := range rows.Rows {
			workspace, product, document, id, record, err := generationReferenceRecord(row)
			if err != nil {
				return nil, err
			}
			after = [4]string{workspace, product, document, id}
			if _, ok := references[record.BodyKey]; ok {
				references[record.BodyKey] = true
			}
		}
		if len(rows.Rows) < generationReferencePageSize {
			return references, nil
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
