package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"regexp"

	"github.com/mrchypark/rhiza"

	revisioncontract "github.com/mrchypark/galpi/internal/revision"
)

var artifactIdentifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
var artifactMetadata = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@/-]*$`)
var artifactActor = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@+-]{0,255}$`)

// artifactStore uses the revision index for immutable bodies and head CAS.
type artifactStore struct {
	index revisioncontract.RevisionIndex
}

func artifactProduct(collection string) string { return "artifact:" + collection }

func validArtifactScope(workspace, collection, name string) bool {
	return artifactIdentifier.MatchString(workspace) && artifactIdentifier.MatchString(collection) && artifactIdentifier.MatchString(name)
}

func (s artifactStore) append(ctx context.Context, workspace, collection, name, parent, operation, actor string, body []byte) (string, error) {
	return s.appendWithMetadata(ctx, workspace, collection, name, parent, operation, "artifact.write", actor, body)
}

func (s artifactStore) appendWithMetadata(ctx context.Context, workspace, collection, name, parent, operation, action, actor string, body []byte) (string, error) {
	return s.appendReaderWithMetadata(ctx, workspace, collection, name, parent, operation, action, actor, bytes.NewReader(body))
}

func (s artifactStore) appendReaderWithMetadata(ctx context.Context, workspace, collection, name, parent, operation, action, actor string, body io.Reader) (string, error) {
	if s.index == nil || !validArtifactScope(workspace, collection, name) || !artifactHTTPRevision(parent) || !artifactHTTPMetadata(operation) || !artifactHTTPMetadata(action) || !artifactHTTPActor(actor) {
		return "", errors.New("invalid artifact input")
	}
	product := artifactProduct(collection)
	record := revisioncontract.RevisionRecord{Workspace: workspace, Product: product, Document: name, Parent: parent, Operation: operation, Action: action, Actor: actor}
	check := func() (string, error) {
		index, ok := s.index.(interface {
			operationRecord(context.Context, string, string, string, string) (string, revisioncontract.RevisionRecord, error)
		})
		if !ok {
			return "", errRevisionNotFound
		}
		id, previous, err := index.operationRecord(ctx, workspace, product, name, operation)
		if err != nil {
			return "", err
		}
		if previous.Parent != parent || previous.Actor != actor || previous.Action != record.Action {
			return "", errRevisionConflict
		}
		return id, nil
	}
	if _, err := check(); err == nil {
		// AppendReader compares the staged request stream with the durable body.
		// It returns a conflict for a different payload without reading it twice here.
		return s.index.AppendReader(ctx, record, body)
	} else if !errors.Is(err, errRevisionNotFound) {
		return "", err
	}
	// Avoid uploading a body for a parent that is already known to be stale.
	// AppendReader still checks the parent atomically because it can change here.
	head, headErr := s.index.Head(ctx, workspace, product, name)
	if headErr != nil && !errors.Is(headErr, errRevisionNotFound) {
		return "", headErr
	}
	if errors.Is(headErr, errRevisionNotFound) {
		head = ""
	}
	if head != parent {
		if _, err := check(); err == nil {
			return s.index.AppendReader(ctx, record, body)
		} else if !errors.Is(err, errRevisionNotFound) {
			return "", err
		}
		return "", errRevisionConflict
	}
	return s.index.AppendReader(ctx, record, body)
}

func (s artifactStore) operation(ctx context.Context, workspace, collection, name, operation string) (string, revisioncontract.RevisionRecord, []byte, error) {
	if s.index == nil || !validArtifactScope(workspace, collection, name) || !artifactHTTPMetadata(operation) {
		return "", revisioncontract.RevisionRecord{}, nil, errors.New("invalid artifact input")
	}
	return s.index.Operation(ctx, workspace, artifactProduct(collection), name, operation)
}

func (s artifactStore) read(ctx context.Context, workspace, collection, name, revision string) (revisioncontract.RevisionRecord, []byte, error) {
	if s.index == nil || !validArtifactScope(workspace, collection, name) || len(revision) != 64 {
		return revisioncontract.RevisionRecord{}, nil, errors.New("invalid artifact input")
	}
	return s.index.Read(ctx, workspace, artifactProduct(collection), name, revision)
}

func (s artifactStore) head(ctx context.Context, workspace, collection, name string) (string, error) {
	if s.index == nil || !validArtifactScope(workspace, collection, name) {
		return "", errors.New("invalid artifact input")
	}
	return s.index.Head(ctx, workspace, artifactProduct(collection), name)
}

// versions walks the immutable parent chain from start (or the current head).
// The returned cursor is the next revision to read.
func (s artifactStore) versions(ctx context.Context, workspace, collection, name, start string, limit int) ([]artifactVersion, string, error) {
	if s.index == nil || !validArtifactScope(workspace, collection, name) || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid artifact versions input")
	}
	if start == "" {
		var err error
		start, err = s.head(ctx, workspace, collection, name)
		if err != nil {
			return nil, "", err
		}
	}
	versions := make([]artifactVersion, 0, limit)
	seen := make(map[string]bool)
	for start != "" && len(versions) < limit {
		if len(start) != 64 || seen[start] {
			return nil, "", errors.New("invalid artifact revision chain")
		}
		seen[start] = true
		var record revisioncontract.RevisionRecord
		var err error
		if index, ok := s.index.(interface {
			metadata(context.Context, string, string, string, string) (revisioncontract.RevisionRecord, error)
		}); ok {
			record, err = index.metadata(ctx, workspace, artifactProduct(collection), name, start)
		} else {
			record, _, err = s.read(ctx, workspace, collection, name, start)
		}
		if err != nil {
			return nil, "", err
		}
		versions = append(versions, artifactVersion{ID: start, Record: record})
		start = record.Parent
	}
	return versions, start, nil
}

type artifactVersion struct {
	ID     string                          `json:"id"`
	Record revisioncontract.RevisionRecord `json:"record"`
}

// artifactDocuments pages the index without the revision document count limit.
func artifactDocuments(ctx context.Context, index *revisionStore, workspace, collection, after string, limit int) ([]string, string, error) {
	if index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || (after != "" && !artifactIdentifier.MatchString(after)) || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid artifact list input")
	}
	rows, err := index.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT document FROM operable_revision_head WHERE workspace=? AND product=? AND document>? ORDER BY document LIMIT ?`, Args: []any{workspace, artifactProduct(collection), after, limit + 1}, Consistency: index.index.readConsistency()})
	if err != nil {
		return nil, "", err
	}
	ids := make([]string, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		if len(row) != 1 {
			return nil, "", errors.New("invalid artifact list record")
		}
		id, ok := row[0].(string)
		if !ok || !artifactIdentifier.MatchString(id) {
			return nil, "", errors.New("invalid artifact list record")
		}
		ids = append(ids, id)
	}
	next := ""
	if len(ids) > limit {
		ids = ids[:limit]
		next = ids[len(ids)-1]
	}
	return ids, next, nil
}
