package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mrchypark/rhiza"
)

const (
	releaseRequestKindCreate   = "create"
	releaseRequestKindActivate = "activate"
	releaseRequestSuccess      = "success"
	releaseRequestConflict     = "conflict"
)

type releaseRequestIntent struct {
	Kind               string `json:"kind"`
	Workspace          string `json:"workspace"`
	Collection         string `json:"collection"`
	BusinessID         string `json:"business_id"`
	ReleaseID          string `json:"release_id"`
	Manifest           string `json:"manifest,omitempty"`
	ExpectedGeneration int64  `json:"expected_generation,omitempty"`
}

func releaseRequestDigest(intent releaseRequestIntent) (string, error) {
	raw, err := json.Marshal(intent)
	if err != nil {
		return "", err
	}
	return revisionHash(raw), nil
}

func releaseLedgerRequestID(digest string) string {
	return revisionHash([]byte("release-ledger-v1\x00" + digest))
}

// legacyReleaseReceipt is retained only for requests created before the Rhiza
// request ledger. Compact legacy journals keep only this receipt, so it must
// remain a sticky outcome for retries that use the same old business key.
func (s *artifactReleaseStore) legacyReleaseReceipt(ctx context.Context, kind, workspace, collection, value string) (bool, error) {
	key := revisionHash([]byte(artifactReleaseRequestID(kind, workspace, collection, value)))
	_, found, err := journalReceipt(ctx, s.index, artifactReleasePendingKind, key)
	return found, err
}

func releaseLedgerSchema() rhiza.SQLStatement {
	return rhiza.SQLStatement{SQL: `CREATE TABLE IF NOT EXISTS galpi_release_request (
		kind TEXT NOT NULL CHECK(kind IN ('create','activate')),
		workspace TEXT NOT NULL,
		collection TEXT NOT NULL,
		business_id TEXT NOT NULL,
		intent_digest TEXT NOT NULL,
		release_id TEXT NOT NULL,
		manifest TEXT NOT NULL DEFAULT '',
		expected_generation INTEGER NOT NULL DEFAULT 0,
		generation INTEGER NOT NULL DEFAULT 0,
		outcome TEXT NOT NULL CHECK(outcome IN ('success','conflict')),
		PRIMARY KEY(kind,workspace,collection,business_id)
	)`}
}

func (s *artifactReleaseStore) executeLedgerCreate(ctx context.Context, workspace, collection, id, manifest string) error {
	legacy, err := s.legacyReleaseReceipt(ctx, releaseRequestKindCreate, workspace, collection, id)
	if err != nil {
		return err
	}
	if legacy {
		_, err := s.releaseAfterMutation(ctx, workspace, collection, id, manifest, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted})
		return err
	}
	intent := releaseRequestIntent{Kind: releaseRequestKindCreate, Workspace: workspace, Collection: collection, BusinessID: id, ReleaseID: id, Manifest: manifest}
	digest, err := releaseRequestDigest(intent)
	if err != nil {
		return err
	}
	request := rhiza.ExecuteRequest{RequestID: releaseLedgerRequestID(digest), Statements: []rhiza.SQLStatement{
		{SQL: `INSERT INTO galpi_release_request(kind,workspace,collection,business_id,intent_digest,release_id,manifest,outcome)
			SELECT ?,?,?,?,?,?,?,CASE WHEN EXISTS (SELECT 1 FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=? AND manifest<>?) THEN 'conflict' ELSE 'success' END
			ON CONFLICT(kind,workspace,collection,business_id) DO NOTHING`, Args: []any{releaseRequestKindCreate, workspace, collection, id, digest, id, manifest, workspace, collection, id, manifest}},
		{SQL: `INSERT INTO operable_artifact_release(workspace,collection,id,manifest)
			SELECT ?,?,?,? WHERE EXISTS (SELECT 1 FROM galpi_release_request WHERE kind=? AND workspace=? AND collection=? AND business_id=? AND intent_digest=? AND outcome='success')
			ON CONFLICT(workspace,collection,id) DO NOTHING`, Args: []any{workspace, collection, id, manifest, releaseRequestKindCreate, workspace, collection, id, digest}},
	}}
	result, executeErr := s.execute(ctx, request)
	if executeErr != nil {
		if err := s.confirmLedgerExecution(ctx, request); err != nil {
			return fmt.Errorf("artifact release mutation uncertain after execute error %v: %w", executeErr, err)
		}
	} else if result.Status != rhiza.MutationCommitted {
		return fmt.Errorf("artifact release mutation uncertain: status %q code %q", result.Status, result.ErrorCode)
	}
	return s.resolveLedgerCreate(ctx, workspace, collection, id, manifest, digest)
}

func (s *artifactReleaseStore) resolveLedgerCreate(ctx context.Context, workspace, collection, id, manifest, digest string) error {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT intent_digest,outcome FROM galpi_release_request WHERE kind=? AND workspace=? AND collection=? AND business_id=?`, Args: []any{releaseRequestKindCreate, workspace, collection, id}, Consistency: s.index.readConsistency()})
	if err != nil {
		return fmt.Errorf("read artifact release request: %w", err)
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 {
		return errors.New("artifact release mutation uncertain: request record missing")
	}
	gotDigest, okDigest := rows.Rows[0][0].(string)
	outcome, okOutcome := rows.Rows[0][1].(string)
	if !okDigest || !okOutcome || gotDigest != digest || outcome != releaseRequestSuccess {
		return errRevisionConflict
	}
	_, err = s.releaseAfterMutation(ctx, workspace, collection, id, manifest, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted})
	return err
}

func (s *artifactReleaseStore) executeLedgerActivation(ctx context.Context, workspace, collection, operation, releaseID string, expected int64) (ArtifactReleaseActivation, error) {
	legacy, err := s.legacyReleaseReceipt(ctx, releaseRequestKindActivate, workspace, collection, operation)
	if err != nil {
		return ArtifactReleaseActivation{}, err
	}
	if legacy {
		return s.activationAfterMutation(ctx, workspace, collection, operation, releaseID, expected, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted})
	}
	intent := releaseRequestIntent{Kind: releaseRequestKindActivate, Workspace: workspace, Collection: collection, BusinessID: operation, ReleaseID: releaseID, ExpectedGeneration: expected}
	digest, err := releaseRequestDigest(intent)
	if err != nil {
		return ArtifactReleaseActivation{}, err
	}
	generation := expected + 1
	request := rhiza.ExecuteRequest{RequestID: releaseLedgerRequestID(digest), Statements: []rhiza.SQLStatement{
		{SQL: `INSERT INTO galpi_release_request(kind,workspace,collection,business_id,intent_digest,release_id,expected_generation,generation,outcome)
			SELECT ?,?,?,?,?,?,?,?,'success' WHERE EXISTS (SELECT 1 FROM operable_artifact_release_operation WHERE workspace=? AND collection=? AND operation=? AND release_id=? AND expected_generation=?)
			OR (NOT EXISTS (SELECT 1 FROM operable_artifact_release_operation WHERE workspace=? AND collection=? AND operation=?)
			AND EXISTS (SELECT 1 FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?)
			AND ((?=0 AND NOT EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=?)) OR EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=? AND generation=?)))
			ON CONFLICT(kind,workspace,collection,business_id) DO NOTHING`, Args: []any{releaseRequestKindActivate, workspace, collection, operation, digest, releaseID, expected, generation, workspace, collection, operation, releaseID, expected, workspace, collection, operation, workspace, collection, releaseID, expected, workspace, collection, workspace, collection, expected}},
		{SQL: `INSERT INTO galpi_release_request(kind,workspace,collection,business_id,intent_digest,release_id,expected_generation,generation,outcome)
			VALUES(?,?,?,?,?,?,?,?, 'conflict') ON CONFLICT(kind,workspace,collection,business_id) DO NOTHING`, Args: []any{releaseRequestKindActivate, workspace, collection, operation, digest, releaseID, expected, generation}},
		{SQL: `INSERT INTO operable_artifact_release_operation(workspace,collection,operation,release_id,expected_generation,generation)
			SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM galpi_release_request WHERE kind=? AND workspace=? AND collection=? AND business_id=? AND intent_digest=? AND outcome='success')
			AND NOT EXISTS (SELECT 1 FROM operable_artifact_release_operation WHERE workspace=? AND collection=? AND operation=?)
			ON CONFLICT(workspace,collection,operation) DO NOTHING`, Args: []any{workspace, collection, operation, releaseID, expected, generation, releaseRequestKindActivate, workspace, collection, operation, digest, workspace, collection, operation}},
	}}
	result, executeErr := s.execute(ctx, request)
	if executeErr != nil {
		if err := s.confirmLedgerExecution(ctx, request); err != nil {
			return ArtifactReleaseActivation{}, fmt.Errorf("artifact release mutation uncertain after execute error %v: %w", executeErr, err)
		}
	} else if result.Status != rhiza.MutationCommitted {
		return ArtifactReleaseActivation{}, fmt.Errorf("artifact release mutation uncertain: status %q code %q", result.Status, result.ErrorCode)
	}
	return s.resolveLedgerActivation(ctx, workspace, collection, operation, releaseID, expected, digest)
}

// confirmLedgerExecution accepts an execution error only when Rhiza retains a
// committed receipt at the configured archive durability. A later retry always
// executes the same ledger request again, so it also acts as the archive barrier
// after a locally committed but unacknowledged mutation.
func (s *artifactReleaseStore) confirmLedgerExecution(ctx context.Context, request rhiza.ExecuteRequest) error {
	if s.resolve == nil {
		return errors.New("artifact release mutation uncertain: resolver unavailable")
	}
	if !s.index.local {
		if err := s.index.CheckQuorum(ctx); err != nil {
			return fmt.Errorf("quorum barrier before artifact release confirmation: %w", err)
		}
	}
	resolved, err := s.resolve(ctx, request)
	if err != nil {
		return fmt.Errorf("resolve artifact release mutation: %w", err)
	}
	if !s.index.usableResolution(resolved) {
		return errors.New("artifact release mutation uncertain: request not durably confirmed")
	}
	return nil
}

func (s *artifactReleaseStore) resolveLedgerActivation(ctx context.Context, workspace, collection, operation, releaseID string, expected int64, digest string) (ArtifactReleaseActivation, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT intent_digest,release_id,expected_generation,generation,outcome FROM galpi_release_request WHERE kind=? AND workspace=? AND collection=? AND business_id=?`, Args: []any{releaseRequestKindActivate, workspace, collection, operation}, Consistency: s.index.readConsistency()})
	if err != nil {
		return ArtifactReleaseActivation{}, fmt.Errorf("read artifact release request: %w", err)
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 5 {
		return ArtifactReleaseActivation{}, errors.New("artifact release mutation uncertain: request record missing")
	}
	gotDigest, okDigest := rows.Rows[0][0].(string)
	gotID, okID := rows.Rows[0][1].(string)
	gotExpected, okExpected := rows.Rows[0][2].(int64)
	_, okGeneration := rows.Rows[0][3].(int64)
	outcome, okOutcome := rows.Rows[0][4].(string)
	if !(okDigest && okID && okExpected && okGeneration && okOutcome) || gotDigest != digest || gotID != releaseID || gotExpected != expected || outcome != releaseRequestSuccess {
		return ArtifactReleaseActivation{}, errRevisionConflict
	}
	return s.activationAfterMutation(ctx, workspace, collection, operation, releaseID, expected, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted})
}
