package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

// ArtifactReleaseReference names one immutable artifact revision in a release.
type ArtifactReleaseReference struct {
	Name     string `json:"name"`
	Revision string `json:"revision"`
}

// artifactReleaseManifest is an immutable collection-scoped artifact manifest.
// It is intentionally distinct from the HTTP response type.
type artifactReleaseManifest struct {
	ID         string                     `json:"id"`
	Workspace  string                     `json:"workspace"`
	Collection string                     `json:"collection"`
	References []ArtifactReleaseReference `json:"references"`
}

// ArtifactReleaseActivation is one successful active-release generation.
type ArtifactReleaseActivation struct {
	ReleaseID  string `json:"release_id"`
	Generation int64  `json:"generation"`
	Operation  string `json:"operation"`
}

// artifactReleaseStore stores immutable release manifests and a CAS-protected
// active release for each workspace and collection.
type artifactReleaseStore struct {
	artifacts               artifactStore
	index                   *rhizaStore
	objects                 revisionObjects
	nodeID                  string
	mu                      sync.Mutex
	uncertain               error
	pending                 *pendingArtifactRelease
	pendingExecutionStarted bool
	execute                 func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	resolve                 func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
}

type pendingArtifactRelease struct {
	NodeID             string               `json:"node_id"`
	Request            rhiza.ExecuteRequest `json:"request"`
	Workspace          string               `json:"workspace"`
	Collection         string               `json:"collection"`
	ReleaseID          string               `json:"release_id"`
	Manifest           string               `json:"manifest,omitempty"`
	Operation          string               `json:"operation,omitempty"`
	ExpectedGeneration int64                `json:"expected_generation"`
}

const artifactReleasePendingKind = "artifact-release-pending"
const artifactReleaseResolvedKind = "artifact-release-resolved"

func newArtifactReleaseStore(ctx context.Context, artifacts artifactStore, index *rhizaStore) (*artifactReleaseStore, error) {
	if artifacts.index == nil || index == nil || index.db == nil {
		return nil, errors.New("artifact release store requires artifact and rhiza indexes")
	}
	revisions, ok := artifacts.index.(*revisionStore)
	if !ok || revisions.objects == nil {
		return nil, errors.New("artifact release store requires durable revision journal")
	}
	nodeID := strings.TrimSpace(index.nodeID)
	if nodeID == "" {
		nodeID = rhizaNodeID
	}
	s := &artifactReleaseStore{artifacts: artifacts, index: index, objects: revisions.objects, nodeID: nodeID, execute: index.db.Execute, resolve: index.db.ResolveExecute}
	if err := s.recoverDurable(ctx); err != nil {
		return nil, err
	}
	result, err := s.execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("artifact-release-schema", "v1"), Statements: []rhiza.SQLStatement{
		{SQL: `CREATE TABLE IF NOT EXISTS operable_artifact_release (workspace TEXT NOT NULL, collection TEXT NOT NULL, id TEXT NOT NULL, manifest TEXT NOT NULL, PRIMARY KEY(workspace,collection,id))`},
		{SQL: `CREATE TABLE IF NOT EXISTS operable_artifact_release_active (workspace TEXT NOT NULL, collection TEXT NOT NULL, release_id TEXT NOT NULL, generation INTEGER NOT NULL, PRIMARY KEY(workspace,collection))`},
		{SQL: `CREATE TABLE IF NOT EXISTS operable_artifact_release_operation (workspace TEXT NOT NULL, collection TEXT NOT NULL, operation TEXT NOT NULL, release_id TEXT NOT NULL, expected_generation INTEGER NOT NULL, generation INTEGER NOT NULL, PRIMARY KEY(workspace,collection,operation))`},
		{SQL: `CREATE TABLE IF NOT EXISTS operable_artifact_release_history (workspace TEXT NOT NULL, collection TEXT NOT NULL, generation INTEGER NOT NULL, release_id TEXT NOT NULL, operation TEXT NOT NULL, PRIMARY KEY(workspace,collection,generation))`},
		{SQL: `CREATE TRIGGER IF NOT EXISTS operable_artifact_release_activate AFTER INSERT ON operable_artifact_release_operation BEGIN INSERT INTO operable_artifact_release_active(workspace,collection,release_id,generation) VALUES(NEW.workspace,NEW.collection,NEW.release_id,NEW.generation) ON CONFLICT(workspace,collection) DO UPDATE SET release_id=excluded.release_id,generation=excluded.generation WHERE operable_artifact_release_active.generation=NEW.expected_generation; INSERT INTO operable_artifact_release_history(workspace,collection,generation,release_id,operation) VALUES(NEW.workspace,NEW.collection,NEW.generation,NEW.release_id,NEW.operation); END`},
	}})
	if err != nil || result.Status != rhiza.MutationCommitted {
		if err != nil {
			return nil, fmt.Errorf("initialize artifact release store: %w", err)
		}
		return nil, fmt.Errorf("initialize artifact release store: mutation status %q", result.Status)
	}
	return s, nil
}

func validArtifactReleaseID(id string) bool { return artifactIdentifier.MatchString(id) }

func canonicalRelease(workspace, collection string, release artifactReleaseManifest) (artifactReleaseManifest, string, error) {
	if !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || !validArtifactReleaseID(release.ID) || len(release.References) > 100 {
		return artifactReleaseManifest{}, "", errors.New("invalid artifact release input")
	}
	release.Workspace, release.Collection = workspace, collection
	var refs []ArtifactReleaseReference
	if release.References != nil {
		refs = make([]ArtifactReleaseReference, len(release.References))
		copy(refs, release.References)
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Name < refs[j].Name })
	for i, ref := range refs {
		if !artifactIdentifier.MatchString(ref.Name) || len(ref.Revision) != 64 || (i > 0 && refs[i-1].Name == ref.Name) {
			return artifactReleaseManifest{}, "", errors.New("invalid artifact release reference")
		}
	}
	release.References = refs
	raw, err := json.Marshal(release)
	if err != nil {
		return artifactReleaseManifest{}, "", err
	}
	return release, string(raw), nil
}

// CreateRelease stores a manifest once. Each reference must be a revision in
// artifact:<collection> in the same workspace.
func (s *artifactReleaseStore) CreateRelease(ctx context.Context, workspace, collection string, release artifactReleaseManifest) (artifactReleaseManifest, error) {
	if s == nil || s.index == nil {
		return artifactReleaseManifest{}, errors.New("artifact release store is not open")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return artifactReleaseManifest{}, err
	}
	release, manifest, err := canonicalRelease(workspace, collection, release)
	if err != nil {
		return artifactReleaseManifest{}, err
	}
	// Older empty manifests persisted references as null. Treat an identical
	// empty retry as the same immutable release without changing stored bytes.
	if release.References != nil && len(release.References) == 0 {
		rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT manifest FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?`, Args: []any{workspace, collection, release.ID}, Consistency: s.index.readConsistency()})
		if err != nil {
			return artifactReleaseManifest{}, err
		}
		if len(rows.Rows) == 1 && len(rows.Rows[0]) == 1 {
			if raw, ok := rows.Rows[0][0].(string); ok {
				var prior artifactReleaseManifest
				if json.Unmarshal([]byte(raw), &prior) == nil && prior.ID == release.ID && prior.Workspace == workspace && prior.Collection == collection && prior.References == nil {
					prior.References = []ArtifactReleaseReference{}
					return prior, nil
				}
			}
		}
	}
	for _, ref := range release.References {
		if _, _, err := s.artifacts.read(ctx, workspace, collection, ref.Name, ref.Revision); err != nil {
			return artifactReleaseManifest{}, fmt.Errorf("validate artifact release reference %q: %w", ref.Name, err)
		}
	}
	request := rhiza.ExecuteRequest{RequestID: artifactReleaseRequestID("create", workspace, collection, release.ID), SQL: `INSERT INTO operable_artifact_release(workspace,collection,id,manifest) VALUES(?,?,?,?) ON CONFLICT(workspace,collection,id) DO NOTHING`, Args: []any{workspace, collection, release.ID, manifest}}
	result, err := s.executeConfirmed(ctx, pendingArtifactRelease{NodeID: s.nodeID, Request: request, Workspace: workspace, Collection: collection, ReleaseID: release.ID, Manifest: manifest})
	if err != nil {
		return artifactReleaseManifest{}, err
	}
	return s.releaseAfterMutation(ctx, workspace, collection, release.ID, manifest, result)
}

func (s *artifactReleaseStore) releaseAfterMutation(ctx context.Context, workspace, collection, id, manifest string, result rhiza.ExecuteResponse) (artifactReleaseManifest, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT manifest FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?`, Args: []any{workspace, collection, id}, Consistency: s.index.readConsistency()})
	if err == nil && len(rows.Rows) == 1 && len(rows.Rows[0]) == 1 {
		raw, ok := rows.Rows[0][0].(string)
		var release artifactReleaseManifest
		if ok && raw == manifest && json.Unmarshal([]byte(raw), &release) == nil {
			return release, nil
		}
		return artifactReleaseManifest{}, errRevisionConflict
	}
	if result.Status != rhiza.MutationCommitted {
		return artifactReleaseManifest{}, fmt.Errorf("artifact release mutation uncertain: status %q", result.Status)
	}
	if err != nil {
		return artifactReleaseManifest{}, fmt.Errorf("read artifact release receipt: %w", err)
	}
	return artifactReleaseManifest{}, errors.New("artifact release mutation uncertain: receipt missing")
}

// ActivateRelease advances the active generation only when expectedGeneration
// matches. operation is a durable idempotency key scoped to the collection.
func (s *artifactReleaseStore) ActivateRelease(ctx context.Context, workspace, collection, releaseID string, expectedGeneration int64, operation string) (ArtifactReleaseActivation, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || !validArtifactReleaseID(releaseID) || !artifactIdentifier.MatchString(operation) || expectedGeneration < 0 {
		return ArtifactReleaseActivation{}, errors.New("invalid artifact release activation")
	}
	if expectedGeneration == math.MaxInt64 {
		return ArtifactReleaseActivation{}, errors.New("artifact release generation overflow")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return ArtifactReleaseActivation{}, err
	}
	generation := expectedGeneration + 1
	request := rhiza.ExecuteRequest{RequestID: artifactReleaseRequestID("activate", workspace, collection, operation), SQL: `INSERT INTO operable_artifact_release_operation(workspace,collection,operation,release_id,expected_generation,generation) SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?) AND ((?=0 AND NOT EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=?)) OR EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=? AND generation=?)) ON CONFLICT(workspace,collection,operation) DO NOTHING`, Args: []any{workspace, collection, operation, releaseID, expectedGeneration, generation, workspace, collection, releaseID, expectedGeneration, workspace, collection, workspace, collection, expectedGeneration}}
	result, err := s.executeConfirmed(ctx, pendingArtifactRelease{NodeID: s.nodeID, Request: request, Workspace: workspace, Collection: collection, ReleaseID: releaseID, Operation: operation, ExpectedGeneration: expectedGeneration})
	if err != nil {
		return ArtifactReleaseActivation{}, err
	}
	return s.activationAfterMutation(ctx, workspace, collection, operation, releaseID, expectedGeneration, result)
}

func artifactReleaseRequestID(kind, workspace, collection, value string) string {
	return revisionHash([]byte(kind + "\x00" + workspace + "\x00" + collection + "\x00" + value))
}

func validatePendingArtifactRelease(pending pendingArtifactRelease) error {
	if !artifactIdentifier.MatchString(pending.Workspace) || !artifactIdentifier.MatchString(pending.Collection) || !validArtifactReleaseID(pending.ReleaseID) {
		return errors.New("invalid durable pending artifact release")
	}
	var expected rhiza.ExecuteRequest
	if pending.Manifest != "" {
		var release artifactReleaseManifest
		if json.Unmarshal([]byte(pending.Manifest), &release) != nil {
			return errors.New("invalid durable pending artifact release")
		}
		canonical, manifest, err := canonicalRelease(pending.Workspace, pending.Collection, release)
		if err != nil || manifest != pending.Manifest || canonical.ID != pending.ReleaseID {
			return errors.New("invalid durable pending artifact release")
		}
		expected = rhiza.ExecuteRequest{RequestID: artifactReleaseRequestID("create", pending.Workspace, pending.Collection, pending.ReleaseID), SQL: `INSERT INTO operable_artifact_release(workspace,collection,id,manifest) VALUES(?,?,?,?) ON CONFLICT(workspace,collection,id) DO NOTHING`, Args: []any{pending.Workspace, pending.Collection, pending.ReleaseID, pending.Manifest}}
	} else {
		if !artifactIdentifier.MatchString(pending.Operation) || pending.ExpectedGeneration < 0 || pending.ExpectedGeneration == math.MaxInt64 {
			return errors.New("invalid durable pending artifact release")
		}
		generation := pending.ExpectedGeneration + 1
		expected = rhiza.ExecuteRequest{RequestID: artifactReleaseRequestID("activate", pending.Workspace, pending.Collection, pending.Operation), SQL: `INSERT INTO operable_artifact_release_operation(workspace,collection,operation,release_id,expected_generation,generation) SELECT ?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?) AND ((?=0 AND NOT EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=?)) OR EXISTS (SELECT 1 FROM operable_artifact_release_active WHERE workspace=? AND collection=? AND generation=?)) ON CONFLICT(workspace,collection,operation) DO NOTHING`, Args: []any{pending.Workspace, pending.Collection, pending.Operation, pending.ReleaseID, pending.ExpectedGeneration, generation, pending.Workspace, pending.Collection, pending.ReleaseID, pending.ExpectedGeneration, pending.Workspace, pending.Collection, pending.Workspace, pending.Collection, pending.ExpectedGeneration}}
	}
	if !sameArtifactReleaseRequest(pending.Request, expected) {
		return errors.New("invalid durable pending artifact release")
	}
	return nil
}

func sameArtifactReleaseRequest(got, expected rhiza.ExecuteRequest) bool {
	return sameArtifactReleaseJSON(got, expected)
}

func samePendingArtifactRelease(got, expected pendingArtifactRelease) bool {
	return sameArtifactReleaseJSON(got, expected)
}

func sameArtifactReleaseJSON(got, expected any) bool {
	gotJSON, gotErr := json.Marshal(got)
	expectedJSON, expectedErr := json.Marshal(expected)
	return gotErr == nil && expectedErr == nil && string(gotJSON) == string(expectedJSON)
}

func (s *artifactReleaseStore) activationAfterMutation(ctx context.Context, workspace, collection, operation, releaseID string, expected int64, result rhiza.ExecuteResponse) (ArtifactReleaseActivation, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT release_id, expected_generation, generation FROM operable_artifact_release_operation WHERE workspace=? AND collection=? AND operation=?`, Args: []any{workspace, collection, operation}, Consistency: s.index.readConsistency()})
	if err == nil && len(rows.Rows) == 1 && len(rows.Rows[0]) == 3 {
		gotID, okID := rows.Rows[0][0].(string)
		gotExpected, okExpected := rows.Rows[0][1].(int64)
		generation, okGeneration := rows.Rows[0][2].(int64)
		if okID && okExpected && okGeneration && gotID == releaseID && gotExpected == expected {
			return ArtifactReleaseActivation{ReleaseID: gotID, Generation: generation, Operation: operation}, nil
		}
		return ArtifactReleaseActivation{}, errRevisionConflict
	}
	if result.Status != rhiza.MutationCommitted {
		return ArtifactReleaseActivation{}, fmt.Errorf("artifact release activation uncertain: status %q", result.Status)
	}
	if err != nil {
		return ArtifactReleaseActivation{}, fmt.Errorf("read artifact release activation receipt: %w", err)
	}
	return ArtifactReleaseActivation{}, errRevisionConflict
}

func (s *artifactReleaseStore) executeConfirmed(ctx context.Context, pending pendingArtifactRelease) (rhiza.ExecuteResponse, error) {
	data, err := json.Marshal(pending)
	if err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	if len(data) > 64<<10 {
		return rhiza.ExecuteResponse{}, errors.New("artifact release intent exceeds limit")
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	_, found, err := journalReceipt(ctx, s.index, artifactReleasePendingKind, key)
	if err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	if found {
		// A receipt records a proven outcome, which may be a conflict. Query
		// canonical state rather than executing the same ID with new contents.
		// NodeID is included in old receipt digests, so a matching canonical
		// result must also allow a retry through a different voter.
		result := rhiza.ExecuteResponse{Status: rhiza.MutationCommitted}
		if pending.Manifest != "" {
			_, err = s.releaseAfterMutation(ctx, pending.Workspace, pending.Collection, pending.ReleaseID, pending.Manifest, result)
		} else {
			_, err = s.activationAfterMutation(ctx, pending.Workspace, pending.Collection, pending.Operation, pending.ReleaseID, pending.ExpectedGeneration, result)
		}
		return result, err
	}
	s.pending = &pending
	s.pendingExecutionStarted = false
	defer func() {
		if s.uncertain == nil {
			s.pending = nil
			s.pendingExecutionStarted = false
		}
	}()
	if err := s.objects.PutIfAbsent(ctx, artifactReleasePendingKind+"/"+key, data); err != nil {
		existing, readErr := s.objects.Get(ctx, artifactReleasePendingKind+"/"+key)
		if readErr == nil && !bytes.Equal(existing, data) {
			var other pendingArtifactRelease
			if json.Unmarshal(existing, &other) == nil {
				other.NodeID = pending.NodeID
				if reflect.DeepEqual(other, pending) {
					return rhiza.ExecuteResponse{}, errors.New("artifact release operation is in progress on another voter")
				}
			}
			return rhiza.ExecuteResponse{}, errRevisionConflict
		}
		s.uncertain = fmt.Errorf("write durable pending artifact release: %w", err)
		return rhiza.ExecuteResponse{}, s.uncertain
	}
	s.pendingExecutionStarted = true
	result, executeErr := s.execute(ctx, pending.Request)
	if executeErr != nil || result.Status != rhiza.MutationCommitted {
		if executeErr != nil {
			s.uncertain = fmt.Errorf("artifact release mutation uncertain: %w", executeErr)
		} else {
			s.uncertain = fmt.Errorf("artifact release mutation uncertain: status %q", result.Status)
		}
		return rhiza.ExecuteResponse{}, s.uncertain
	}
	if err := s.confirmAndMarkResolved(ctx, pending, result); err != nil {
		if errors.Is(err, errRevisionConflict) {
			return result, err
		}
		s.uncertain = err
		return rhiza.ExecuteResponse{}, err
	}
	return result, nil
}

func (s *artifactReleaseStore) markResolved(ctx context.Context, pending pendingArtifactRelease) error {
	data, err := json.Marshal(pending)
	if err != nil {
		return err
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	if err := s.objects.PutIfAbsent(ctx, artifactReleaseResolvedKind+"/"+key, data); err != nil {
		return err
	}
	return compactResolvedJournal(ctx, s.index, s.objects, artifactReleasePendingKind, artifactReleaseResolvedKind, key, data)
}

func (s *artifactReleaseStore) confirmAndMarkResolved(ctx context.Context, pending pendingArtifactRelease, receipt rhiza.ExecuteResponse) error {
	if pending.Manifest != "" {
		rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT manifest FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?`, Args: []any{pending.Workspace, pending.Collection, pending.ReleaseID}, Consistency: s.index.readConsistency()})
		if err != nil {
			return errors.New("artifact release durability is uncertain: manifest receipt mismatch")
		}
		if len(rows.Rows) == 1 && len(rows.Rows[0]) == 1 && rows.Rows[0][0] == pending.Manifest {
			return s.markResolved(ctx, pending)
		}
	} else {
		rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT release_id, expected_generation FROM operable_artifact_release_operation WHERE workspace=? AND collection=? AND operation=?`, Args: []any{pending.Workspace, pending.Collection, pending.Operation}, Consistency: s.index.readConsistency()})
		if err != nil {
			return errors.New("artifact release durability is uncertain: activation receipt mismatch")
		}
		if len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] == pending.ReleaseID && rows.Rows[0][1] == pending.ExpectedGeneration {
			return s.markResolved(ctx, pending)
		}
	}
	if firstStatementRowsAffected(receipt) != 0 {
		return errors.New("artifact release durability is uncertain: committed receipt mismatch")
	}
	if err := s.markResolved(ctx, pending); err != nil {
		return fmt.Errorf("write resolved artifact release conflict: %w", err)
	}
	return errRevisionConflict
}

func (s *artifactReleaseStore) recoverDurable(ctx context.Context) error {
	pending, err := s.objects.List(ctx, artifactReleasePendingKind)
	if err != nil {
		return fmt.Errorf("list pending artifact releases: %w", err)
	}
	resolved, err := s.objects.List(ctx, artifactReleaseResolvedKind)
	if err != nil {
		return fmt.Errorf("list resolved artifact releases: %w", err)
	}
	done := make(map[string]bool, len(resolved))
	for _, key := range resolved {
		done[key] = true
	}
	seen := make(map[string]bool, len(pending))
	for _, key := range pending {
		if seen[key] {
			return errors.New("duplicate pending artifact release")
		}
		seen[key] = true
		data, err := s.objects.Get(ctx, artifactReleasePendingKind+"/"+key)
		if err != nil {
			return fmt.Errorf("read pending artifact release: %w", err)
		}
		var item pendingArtifactRelease
		if len(data) > 64<<10 || json.Unmarshal(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
			return errors.New("invalid durable pending artifact release")
		}
		if err := validatePendingArtifactRelease(item); err != nil {
			return err
		}
		if done[key] {
			completion, err := s.objects.Get(ctx, artifactReleaseResolvedKind+"/"+key)
			if err != nil || !reflect.DeepEqual(data, completion) {
				return errors.New("invalid durable resolved artifact release")
			}
			if err := compactResolvedJournal(ctx, s.index, s.objects, artifactReleasePendingKind, artifactReleaseResolvedKind, key, data); err != nil {
				return fmt.Errorf("compact resolved artifact release: %w", err)
			}
			continue
		}
		if err := s.resolvePending(ctx, item); err != nil && !errors.Is(err, errRevisionConflict) {
			return err
		}
	}
	for key := range done {
		if seen[key] {
			continue
		}
		data, err := s.objects.Get(ctx, artifactReleaseResolvedKind+"/"+key)
		if err != nil {
			return fmt.Errorf("read orphaned resolved artifact release: %w", err)
		}
		var item pendingArtifactRelease
		if len(data) > 64<<10 || json.Unmarshal(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
			return errors.New("invalid orphaned resolved artifact release")
		}
		if err := validatePendingArtifactRelease(item); err != nil {
			return err
		}
		digest, found, err := journalReceipt(ctx, s.index, artifactReleasePendingKind, key)
		if err != nil {
			return err
		}
		if !found || digest != revisionHash(data) {
			return errors.New("resolved artifact release has no pending intent or matching receipt")
		}
		deleteResolvedJournal(ctx, s.objects, artifactReleasePendingKind, artifactReleaseResolvedKind, key)
	}

	return nil
}

func (s *artifactReleaseStore) resolvePending(ctx context.Context, pending pendingArtifactRelease) error {
	if s.resolve == nil {
		return errors.New("artifact release mutation uncertain: resolver unavailable")
	}
	if !s.index.local {
		if err := s.index.CheckQuorum(ctx); err != nil {
			return fmt.Errorf("quorum barrier before artifact release recovery: %w", err)
		}
	}
	resolved, err := s.resolve(ctx, pending.Request)
	if err != nil {
		return fmt.Errorf("resolve artifact release mutation: %w", err)
	}
	if !s.index.usableResolution(resolved) {
		if resolved.State == network.ResolveExecuteUnknownOrExpired {
			return s.retryExpiredPending(ctx, pending)
		}
		return errors.New("artifact release mutation uncertain: request not durably confirmed")
	}
	return s.confirmAndMarkResolved(ctx, pending, rhiza.ExecuteResponse{Status: resolved.Receipt.Status, RowsAffected: resolved.Receipt.RowsAffected})
}

// retryExpiredPending replays the exact durable request. The canonical state
// check in confirmAndMarkResolved prevents an acknowledgement without proof.
func (s *artifactReleaseStore) retryExpiredPending(ctx context.Context, pending pendingArtifactRelease) error {
	if s.execute == nil {
		return errors.New("artifact release mutation uncertain: executor unavailable")
	}
	result, err := s.execute(ctx, pending.Request)
	if err != nil {
		return fmt.Errorf("retry expired artifact release mutation: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return fmt.Errorf("artifact release mutation uncertain: retry status %q", result.Status)
	}
	return s.confirmAndMarkResolved(ctx, pending, result)
}

func (s *artifactReleaseStore) ready(ctx context.Context) error {
	if s.uncertain == nil {
		return nil
	}
	if s.pending == nil {
		return fmt.Errorf("%w: pending artifact release intent unavailable", s.uncertain)
	}
	if err := validatePendingArtifactRelease(*s.pending); err != nil {
		return fmt.Errorf("%w: %v", s.uncertain, err)
	}
	if !s.pendingExecutionStarted {
		if err := s.resumeUnstartedPending(ctx, *s.pending); err != nil {
			if errors.Is(err, errRevisionConflict) {
				return err
			}
			return fmt.Errorf("%w: %v", s.uncertain, err)
		}
		return nil
	}
	key := revisionHash([]byte(s.pending.Request.RequestID))
	data, err := s.objects.Get(ctx, artifactReleasePendingKind+"/"+key)
	if err != nil {
		if !errors.Is(err, errRevisionObjectNotFound) {
			return fmt.Errorf("%w: durable pending artifact release is missing", s.uncertain)
		}
		expected, marshalErr := json.Marshal(s.pending)
		digest, found, receiptErr := journalReceipt(ctx, s.index, artifactReleasePendingKind, key)
		if marshalErr != nil || receiptErr != nil || !found || digest != revisionHash(expected) {
			return fmt.Errorf("%w: durable pending artifact release is missing", s.uncertain)
		}
		if err := s.confirmAndMarkResolved(ctx, *s.pending, rhiza.ExecuteResponse{Status: rhiza.MutationCommitted}); err != nil {
			if errors.Is(err, errRevisionConflict) {
				s.uncertain = nil
				s.pending = nil
				s.pendingExecutionStarted = false
				return err
			}
			return fmt.Errorf("%w: %v", s.uncertain, err)
		}
		s.uncertain = nil
		s.pending = nil
		s.pendingExecutionStarted = false
		return nil
	}
	if len(data) > 64<<10 {
		return fmt.Errorf("%w: durable pending artifact release is missing", s.uncertain)
	}
	var durable pendingArtifactRelease
	if json.Unmarshal(data, &durable) != nil || !samePendingArtifactRelease(durable, *s.pending) {
		return fmt.Errorf("%w: durable pending artifact release is mismatched", s.uncertain)
	}
	if err := validatePendingArtifactRelease(durable); err != nil {
		return fmt.Errorf("%w: %v", s.uncertain, err)
	}
	if err := s.resolvePending(ctx, *s.pending); err != nil {
		if errors.Is(err, errRevisionConflict) {
			s.uncertain = nil
			s.pending = nil
			s.pendingExecutionStarted = false
			return err
		}
		return fmt.Errorf("%w: %v", s.uncertain, err)
	}
	s.uncertain = nil
	s.pending = nil
	s.pendingExecutionStarted = false
	return nil
}

// resumeUnstartedPending persists the exact intent before it can execute.
func (s *artifactReleaseStore) resumeUnstartedPending(ctx context.Context, pending pendingArtifactRelease) error {
	data, err := json.Marshal(pending)
	if err != nil || len(data) > 64<<10 {
		return errors.New("invalid durable pending artifact release")
	}
	key := artifactReleasePendingKind + "/" + revisionHash([]byte(pending.Request.RequestID))
	if err := s.objects.PutIfAbsent(ctx, key, data); err != nil {
		existing, readErr := s.objects.Get(ctx, key)
		if readErr != nil {
			return fmt.Errorf("write durable pending artifact release: %w", err)
		}
		if !bytes.Equal(existing, data) {
			return errRevisionConflict
		}
	}
	if s.execute == nil {
		return errors.New("artifact release mutation uncertain: executor unavailable")
	}
	s.pendingExecutionStarted = true
	result, err := s.execute(ctx, pending.Request)
	if err != nil {
		s.uncertain = fmt.Errorf("artifact release mutation uncertain: %w", err)
		return s.uncertain
	}
	if result.Status != rhiza.MutationCommitted {
		s.uncertain = fmt.Errorf("artifact release mutation uncertain: status %q", result.Status)
		return s.uncertain
	}
	if err := s.confirmAndMarkResolved(ctx, pending, result); err != nil {
		if errors.Is(err, errRevisionConflict) {
			s.uncertain = nil
			s.pending = nil
			s.pendingExecutionStarted = false
			return err
		}
		s.uncertain = err
		return err
	}
	s.uncertain = nil
	s.pending = nil
	s.pendingExecutionStarted = false
	return nil
}

// ReadRelease returns a scoped immutable release manifest.
func (s *artifactReleaseStore) ReadRelease(ctx context.Context, workspace, collection, id string) (artifactReleaseManifest, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || !validArtifactReleaseID(id) {
		return artifactReleaseManifest{}, errors.New("invalid artifact release scope")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return artifactReleaseManifest{}, err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT manifest FROM operable_artifact_release WHERE workspace=? AND collection=? AND id=?`, Args: []any{workspace, collection, id}, Consistency: s.index.readConsistency()})
	if err != nil {
		return artifactReleaseManifest{}, err
	}
	if len(rows.Rows) == 0 {
		return artifactReleaseManifest{}, errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return artifactReleaseManifest{}, errors.New("invalid artifact release record")
	}
	raw, ok := rows.Rows[0][0].(string)
	var release artifactReleaseManifest
	if !ok || json.Unmarshal([]byte(raw), &release) != nil || release.ID != id || release.Workspace != workspace || release.Collection != collection {
		return artifactReleaseManifest{}, errors.New("invalid artifact release record")
	}
	return release, nil
}

// ListReleaseIDs returns immutable release IDs in lexical order. It does not
// read release manifests.
func (s *artifactReleaseStore) ListReleaseIDs(ctx context.Context, workspace, collection, cursor string, limit int) ([]string, string, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || (cursor != "" && !validArtifactReleaseID(cursor)) || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid artifact release list")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return nil, "", err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT id FROM operable_artifact_release WHERE workspace=? AND collection=? AND id>? ORDER BY id LIMIT ?`, Args: []any{workspace, collection, cursor, limit + 1}, Consistency: s.index.readConsistency()})
	if err != nil {
		return nil, "", err
	}
	ids := make([]string, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		if len(row) != 1 {
			return nil, "", errors.New("invalid artifact release record")
		}
		id, ok := row[0].(string)
		if !ok || !validArtifactReleaseID(id) {
			return nil, "", errors.New("invalid artifact release record")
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

func (s *artifactReleaseStore) ActiveRelease(ctx context.Context, workspace, collection string) (ArtifactReleaseActivation, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) {
		return ArtifactReleaseActivation{}, errors.New("invalid artifact release scope")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return ArtifactReleaseActivation{}, err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT release_id, generation FROM operable_artifact_release_active WHERE workspace=? AND collection=?`, Args: []any{workspace, collection}, Consistency: s.index.readConsistency()})
	if err != nil {
		return ArtifactReleaseActivation{}, err
	}
	if len(rows.Rows) == 0 {
		return ArtifactReleaseActivation{}, errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 {
		return ArtifactReleaseActivation{}, errors.New("invalid artifact release active record")
	}
	id, okID := rows.Rows[0][0].(string)
	generation, okGeneration := rows.Rows[0][1].(int64)
	if !okID || !okGeneration {
		return ArtifactReleaseActivation{}, errors.New("invalid artifact release active record")
	}
	return ArtifactReleaseActivation{ReleaseID: id, Generation: generation}, nil
}

// ActivationHistory returns every successful activation, including rollbacks.
func (s *artifactReleaseStore) ActivationHistory(ctx context.Context, workspace, collection string) ([]ArtifactReleaseActivation, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) {
		return nil, errors.New("invalid artifact release scope")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT release_id, generation, operation FROM operable_artifact_release_history WHERE workspace=? AND collection=? ORDER BY generation`, Args: []any{workspace, collection}, Consistency: s.index.readConsistency()})
	if err != nil {
		return nil, err
	}
	history := make([]ArtifactReleaseActivation, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		if len(row) != 3 {
			return nil, errors.New("invalid artifact release history record")
		}
		id, okID := row[0].(string)
		generation, okGeneration := row[1].(int64)
		op, okOperation := row[2].(string)
		if !okID || !okGeneration || !okOperation || strings.TrimSpace(op) == "" {
			return nil, errors.New("invalid artifact release history record")
		}
		history = append(history, ArtifactReleaseActivation{ReleaseID: id, Generation: generation, Operation: op})
	}
	return history, nil
}

// ActivationHistoryPage returns successful activations after generation.
func (s *artifactReleaseStore) ActivationHistoryPage(ctx context.Context, workspace, collection string, after int64, limit int) ([]ArtifactReleaseActivation, int64, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) || after < 0 || limit < 1 || limit > 100 {
		return nil, 0, errors.New("invalid artifact release history page")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return nil, 0, err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT release_id, generation, operation FROM operable_artifact_release_history WHERE workspace=? AND collection=? AND generation > ? ORDER BY generation LIMIT ?`, Args: []any{workspace, collection, after, limit + 1}, Consistency: s.index.readConsistency()})
	if err != nil {
		return nil, 0, err
	}
	history := make([]ArtifactReleaseActivation, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		if len(row) != 3 {
			return nil, 0, errors.New("invalid artifact release history record")
		}
		id, okID := row[0].(string)
		generation, okGeneration := row[1].(int64)
		op, okOperation := row[2].(string)
		if !okID || !okGeneration || !okOperation || strings.TrimSpace(op) == "" {
			return nil, 0, errors.New("invalid artifact release history record")
		}
		history = append(history, ArtifactReleaseActivation{ReleaseID: id, Generation: generation, Operation: op})
	}
	next := int64(0)
	if len(history) > limit {
		history = history[:limit]
		next = history[len(history)-1].Generation
	}
	return history, next, nil
}
