package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

var (
	errRevisionConflict        = errors.New("revision conflict")
	errRevisionNotFound        = errors.New("revision not found")
	errRevisionGenerationStale = errors.New("revision generation stale")
)

// revisionObjects must create objects only if absent and reject an existing
// key whose bytes differ. A successful call makes the bytes durable.
type revisionObjects interface {
	PutIfAbsent(context.Context, string, []byte) error
	Get(context.Context, string) ([]byte, error)
	List(context.Context, string) ([]string, error)
	Delete(context.Context, string) error
}

type revisionStore struct {
	index     *rhizaStore
	objects   revisionObjects
	bodyLimit int64
	outbox    *events.OutboxStore
	nodeID    string
	mu        sync.Mutex
	uncertain error
	pending   *pendingRevision
	// pendingBeforeExecute is true only while Append has not called execute.
	// A failed intent write can be retried safely with the same immutable bytes.
	pendingBeforeExecute bool
	// pendingKnownNoop is set only by the live owner after a definitive result
	// and successful lifecycle abandonment; recovery cannot infer it.
	pendingKnownNoop bool
	execute          func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	resolve          func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
	lifecycle        *objectLifecycle
	uploadGeneration *uploadGenerationStore
}

func (s *revisionStore) revisionBodyLimit() int64 {
	if s == nil || s.bodyLimit <= 0 {
		return revisionObjectLimit
	}
	return s.bodyLimit
}

type pendingRevision struct {
	NodeID           string                  `json:"node_id,omitempty"`
	Request          rhiza.ExecuteRequest    `json:"request"`
	Record           revision.RevisionRecord `json:"record"`
	Revision         string                  `json:"revision"`
	CreatedAt        string                  `json:"created_at,omitempty"`
	AttemptID        string                  `json:"attempt_id,omitempty"`
	CausationEventID string                  `json:"causation_event_id,omitempty"`
	LifecycleVersion int                     `json:"lifecycle_version,omitempty"`
	UploadGeneration int64                   `json:"upload_generation,omitempty"`
}

const (
	revisionLifecycleVersion               = 1
	revisionGenerationJournalVersion       = 2
	revisionEnrouteJournalVersion          = 3
	revisionGenerationWindow         int64 = 2
)

func newRevisionStore(ctx context.Context, index *rhizaStore, objects revisionObjects) (*revisionStore, error) {
	if index == nil || index.db == nil {
		return nil, errors.New("revision index and object store are required")
	}
	return newRevisionStoreWithResolver(ctx, index, objects, index.db.ResolveExecute)
}

func newRevisionStoreWithResolver(ctx context.Context, index *rhizaStore, objects revisionObjects, resolve func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)) (*revisionStore, error) {
	if index == nil || index.db == nil || objects == nil {
		return nil, errors.New("revision index and object store are required")
	}
	nodeID := strings.TrimSpace(index.nodeID)
	if nodeID == "" {
		nodeID = rhizaNodeID
	}
	// The standalone service has no event consumer. Preserve old outbox rows
	// for recovery, but do not create new undeliverable events.
	store := &revisionStore{index: index, objects: objects, nodeID: nodeID, execute: index.db.Execute, resolve: resolve}
	if err := ensureJournalReceipts(ctx, index); err != nil {
		return nil, err
	}
	result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision-schema", "v1"), Statements: []rhiza.SQLStatement{
		{SQL: `CREATE TABLE IF NOT EXISTS operable_revision_head (workspace TEXT NOT NULL, product TEXT NOT NULL, document TEXT NOT NULL, revision TEXT NOT NULL, parent TEXT NOT NULL, operation TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(workspace,product,document))`},
		{SQL: `CREATE TABLE IF NOT EXISTS operable_revision_history (workspace TEXT NOT NULL, product TEXT NOT NULL, document TEXT NOT NULL, revision TEXT NOT NULL, parent TEXT NOT NULL, operation TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(workspace,product,document,revision), UNIQUE(workspace,product,document,operation))`},
		{SQL: `CREATE TRIGGER IF NOT EXISTS operable_revision_insert AFTER INSERT ON operable_revision_head BEGIN INSERT INTO operable_revision_history VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,NEW.parent,NEW.operation,NEW.record); END`},
		{SQL: `CREATE TRIGGER IF NOT EXISTS operable_revision_update AFTER UPDATE ON operable_revision_head BEGIN INSERT INTO operable_revision_history VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,NEW.parent,NEW.operation,NEW.record); END`},
	}})
	if err != nil {
		return nil, fmt.Errorf("initialize revision index: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("initialize revision index: mutation status %q", result.Status)
	}
	uploadGeneration, err := newUploadGenerationStore(ctx, index)
	if err != nil {
		return nil, err
	}
	store.uploadGeneration = uploadGeneration
	lifecycle, err := newObjectLifecycle(ctx, index)
	if err != nil {
		return nil, err
	}
	store.lifecycle = lifecycle
	if err := store.recoverDurable(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

func revisionHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func revisionBodyObjectKey(record revision.RevisionRecord) (string, error) {
	if !validRevisionHash(record.BodyHash) {
		return "", errors.New("invalid revision body hash")
	}
	if record.BodyKey == "" {
		return record.BodyHash, nil
	}
	if !validRevisionStoredKey(record.BodyKey) {
		return "", errors.New("invalid revision body key")
	}
	if revisionStoredKeyHash(record.BodyKey) != record.BodyHash {
		return "", errors.New("revision body key hash does not match body hash")
	}
	return record.BodyKey, nil
}

func newRevisionBodyObjectKey(hash string) (string, error) {
	if !validRevisionHash(hash) {
		return "", errors.New("invalid revision body hash")
	}
	generation := make([]byte, 32)
	if _, err := rand.Read(generation); err != nil {
		return "", fmt.Errorf("generate revision body key: %w", err)
	}
	return "body/" + hex.EncodeToString(generation) + "/" + hash, nil
}

func revisionGenerationIdentity(record revision.RevisionRecord) string {
	return revisionHash([]byte(strings.Join([]string{
		strconv.Itoa(len(record.Workspace)), record.Workspace,
		strconv.Itoa(len(record.Product)), record.Product,
		strconv.Itoa(len(record.Document)), record.Document,
		strconv.Itoa(len(record.Operation)), record.Operation,
	}, "\x00")))
}

func newGeneratedRevisionBodyObjectKey(generation int64, record revision.RevisionRecord) (string, error) {
	if generation < 0 || !validRevisionHash(record.BodyHash) {
		return "", errors.New("invalid revision body generation")
	}
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("generate revision body nonce: %w", err)
	}
	return "enroute/v1/" + strconv.FormatInt(generation, 10) + "/" + revisionGenerationIdentity(record) + "/" + hex.EncodeToString(nonce) + "/" + record.BodyHash, nil
}

func legacyRevisionBodyGeneration(key string) (int64, bool) {
	generation, _, ok := strings.Cut(strings.TrimPrefix(key, "body/"), "/")
	if !ok || !strings.HasPrefix(key, "body/") || generation == "" || strings.HasPrefix(generation, "0") {
		return 0, false
	}
	value, err := strconv.ParseInt(generation, 10, 64)
	return value, err == nil && value > 0
}

const revisionAppendSQL = `INSERT INTO operable_revision_head(workspace,product,document,revision,parent,operation,record)
		SELECT ?,?,?,?,?,?,? WHERE ?='' OR EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=?)
		ON CONFLICT(workspace,product,document) DO UPDATE SET revision=excluded.revision,parent=excluded.parent,operation=excluded.operation,record=excluded.record WHERE operable_revision_head.revision=excluded.parent`

func revisionAppendRequest(record revision.RevisionRecord, raw []byte, id string) rhiza.ExecuteRequest {
	return rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision", id[:16]), SQL: revisionAppendSQL,
		Args: []any{record.Workspace, record.Product, record.Document, id, record.Parent, record.Operation, string(raw), record.Parent, record.Workspace, record.Product, record.Document}}
}

func revisionAppendEvent(record revision.RevisionRecord, id, createdAtStr, attemptID, causationEventID string) (events.EventRecord, error) {
	createdAt, err := events.ParseTimestamp(createdAtStr)
	if err != nil {
		return events.EventRecord{}, err
	}
	opID := record.Operation
	if opID == "" {
		opID = record.Product + ":" + record.Document + ":" + id
	}
	if attemptID == "" {
		attemptID = opID
	}
	collection, ok := strings.CutPrefix(record.Product, "artifact:")
	if !ok || collection == "" {
		return events.EventRecord{}, errors.New("artifact revision product is required")
	}
	return events.EventRecord{
		Kind:        events.KindDomain,
		EventType:   "artifact.version.created",
		Phase:       "committed",
		Outcome:     events.OutcomeCommitted,
		WorkspaceID: record.Workspace,
		Actor:       record.Actor,
		Action:      "artifact.write",
		OperationID: opID,
		Causation:   events.Causation{Source: "http", AttemptID: attemptID, EventID: causationEventID},
		SourceRef:   events.SourceRef{Provider: "artifact", ResourceType: "artifact", ResourceID: artifactHTTPArtifact(record.Workspace, collection, record.Document), Version: id, Digest: record.BodyHash},
		CreatedAt:   createdAt,
	}, nil
}

func revisionAppendRequestWithOutbox(outbox *events.OutboxStore, record revision.RevisionRecord, raw []byte, id, createdAt, attemptID, causationEventID string) (rhiza.ExecuteRequest, error) {
	ev, err := revisionAppendEvent(record, id, createdAt, attemptID, causationEventID)
	if err != nil {
		return rhiza.ExecuteRequest{}, err
	}
	guardCond, guardArgs, outboxStmt, err := outbox.BuildDomainGuardAndOutboxSQL(
		ev,
		`EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=? AND revision=? AND operation=?)`,
		[]any{record.Workspace, record.Product, record.Document, id, record.Operation},
	)
	if err != nil {
		return rhiza.ExecuteRequest{}, err
	}
	guardedSQL := `INSERT INTO operable_revision_head(workspace,product,document,revision,parent,operation,record)
		SELECT ?,?,?,?,?,?,? WHERE (?='' OR EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=?)) AND ` + guardCond + `
		ON CONFLICT(workspace,product,document) DO UPDATE SET revision=excluded.revision,parent=excluded.parent,operation=excluded.operation,record=excluded.record WHERE operable_revision_head.revision=excluded.parent`
	args := []any{record.Workspace, record.Product, record.Document, id, record.Parent, record.Operation, string(raw), record.Parent, record.Workspace, record.Product, record.Document}
	args = append(args, guardArgs...)
	return rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("revision", id[:16]),
		Statements: []rhiza.SQLStatement{
			{SQL: guardedSQL, Args: args},
			toRhizaStatement(outboxStmt),
		},
	}, nil
}

func revisionAppendRequestWithLifecycle(lifecycle *objectLifecycle, request rhiza.ExecuteRequest, record revision.RevisionRecord, id string) (rhiza.ExecuteRequest, error) {
	guard, guardArgs, err := lifecycle.ReferenceGuard(record.BodyKey)
	if err != nil {
		return rhiza.ExecuteRequest{}, err
	}
	marker, err := lifecycle.ReferenceCommitStatement(record.BodyKey, request.RequestID, id, record)
	if err != nil {
		return rhiza.ExecuteRequest{}, err
	}
	statements := request.Statements
	if request.SQL != "" {
		statements = []rhiza.SQLStatement{{SQL: request.SQL, Args: request.Args}}
	}
	if len(statements) == 0 {
		return rhiza.ExecuteRequest{}, errors.New("revision request has no head statement")
	}
	head := statements[0]
	head.SQL = strings.Replace(head.SQL,
		"WHERE ?='' OR EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=?)",
		"WHERE (?='' OR EXISTS (SELECT 1 FROM operable_revision_head WHERE workspace=? AND product=? AND document=?))", 1)
	needle := "\n\t\tON CONFLICT"
	position := strings.Index(head.SQL, needle)
	if position < 0 {
		return rhiza.ExecuteRequest{}, errors.New("revision request has no guardable head statement")
	}
	head.SQL = head.SQL[:position] + " AND " + guard + head.SQL[position:]
	head.Args = append(append([]any(nil), head.Args...), guardArgs...)
	statements = append([]rhiza.SQLStatement{head, marker}, statements[1:]...)
	return rhiza.ExecuteRequest{RequestID: request.RequestID, Statements: statements}, nil
}

// revisionAppendRequestWithGeneration puts an upload-generation precondition
// before the head CAS and lifecycle reference marking in one Rhiza mutation.
func revisionAppendRequestWithGeneration(request rhiza.ExecuteRequest, generation, window int64) (rhiza.ExecuteRequest, error) {
	if generation < 0 || window < 0 {
		return rhiza.ExecuteRequest{}, errors.New("invalid revision upload generation")
	}
	if len(request.Statements) == 0 {
		return rhiza.ExecuteRequest{}, errors.New("revision request has no head statement")
	}
	one := int64(1)
	request.Statements = append([]rhiza.SQLStatement{{
		SQL:                  `UPDATE galpi_upload_generation SET generation=generation WHERE id=1 AND generation>=? AND generation-?<=?`,
		Args:                 []any{generation, generation, window},
		ExpectedRowsAffected: &one,
	}}, request.Statements...)
	request.SQL = ""
	request.Args = nil
	return request, nil
}

func revisionGenerationRejected(result rhiza.ExecuteResponse) bool {
	return result.Status == rhiza.MutationRejected && result.ErrorCode == rhiza.MutationErrorCodePreconditionFailed
}

func validatePendingRevision(pending pendingRevision) ([]byte, error) {
	if _, err := revisionBodyObjectKey(pending.Record); err != nil {
		return nil, errors.New("invalid pending revision request")
	}
	raw, err := json.Marshal(pending.Record)
	if err != nil || len(pending.Revision) != 64 || revisionHash(raw) != pending.Revision {
		return nil, errors.New("invalid pending revision request")
	}
	var expected rhiza.ExecuteRequest
	if pending.CreatedAt != "" {
		expected, err = revisionAppendRequestWithOutbox(&events.OutboxStore{}, pending.Record, raw, pending.Revision, pending.CreatedAt, pending.AttemptID, pending.CausationEventID)
		if err != nil {
			return nil, errors.New("invalid pending revision request")
		}
	} else {
		expected = revisionAppendRequest(pending.Record, raw, pending.Revision)
	}
	if pending.LifecycleVersion == revisionLifecycleVersion || pending.LifecycleVersion == revisionGenerationJournalVersion || pending.LifecycleVersion == revisionEnrouteJournalVersion {
		expected.RequestID = pending.Request.RequestID
		expected, err = revisionAppendRequestWithLifecycle(&objectLifecycle{}, expected, pending.Record, pending.Revision)
		if err != nil {
			return nil, errors.New("invalid lifecycle pending revision request")
		}
		if pending.LifecycleVersion == revisionGenerationJournalVersion {
			generation, ok := legacyRevisionBodyGeneration(pending.Record.BodyKey)
			if !ok || generation != pending.UploadGeneration {
				return nil, errors.New("invalid revision upload generation")
			}
			expected, err = revisionAppendRequestWithGeneration(expected, pending.UploadGeneration, 0)
			if err != nil {
				return nil, errors.New("invalid generation pending revision request")
			}
		}
		if pending.LifecycleVersion == revisionEnrouteJournalVersion {
			generation, ok := revisionBodyGeneration(pending.Record.BodyKey)
			if !ok || generation != pending.UploadGeneration || !strings.Contains(pending.Record.BodyKey, "/"+revisionGenerationIdentity(pending.Record)+"/") {
				return nil, errors.New("invalid enroute revision upload generation")
			}
			expected, err = revisionAppendRequestWithGeneration(expected, pending.UploadGeneration, revisionGenerationWindow)
			if err != nil {
				return nil, errors.New("invalid generation pending revision request")
			}
		}
	} else if pending.LifecycleVersion != 0 {
		return nil, errors.New("unknown pending revision lifecycle version")
	}
	if !strings.HasPrefix(pending.Request.RequestID, "revision-"+pending.Revision[:16]+"-") {
		return nil, errors.New("invalid pending revision request ID")
	}
	expected.RequestID = pending.Request.RequestID
	storedRequest, storedErr := json.Marshal(pending.Request)
	expectedRequest, expectedErr := json.Marshal(expected)
	if storedErr != nil || expectedErr != nil || !bytes.Equal(storedRequest, expectedRequest) {
		return nil, errors.New("invalid pending revision request")
	}
	return raw, nil
}

func (s *revisionStore) confirmLifecycleReference(ctx context.Context, pending pendingRevision) error {
	if pending.LifecycleVersion == 0 {
		return nil
	}
	if s.lifecycle == nil {
		return errors.New("revision lifecycle is unavailable")
	}
	record, err := s.lifecycle.get(ctx, pending.Record.BodyKey)
	if err != nil || record.BodyHash != pending.Record.BodyHash || record.ReservationRequest != pending.Request.RequestID || record.State != objectReferenced || record.ReferenceRequest != pending.Request.RequestID {
		return errors.New("revision lifecycle reference is not durable")
	}
	return nil
}

func (s *revisionStore) abandonLifecycle(ctx context.Context, pending pendingRevision) error {
	if pending.LifecycleVersion == 0 {
		return nil
	}
	if s.lifecycle == nil {
		return errors.New("revision lifecycle is unavailable")
	}
	return s.lifecycle.RecoverAbandoned(ctx, pending.Record.BodyKey, pending.Record.BodyHash, pending.Request.RequestID, "revision-abandon-"+pending.Request.RequestID)
}

// The live owner calls this only after proving that its exact attempt did not
// commit and fencing its lifecycle. Recovery never infers this from old state.
func (s *revisionStore) retireUnreferencedRevision(ctx context.Context, pending pendingRevision) error {
	if !strings.HasPrefix(pending.Record.BodyKey, "enroute/v2/") {
		return nil
	}
	protector, ok := s.objects.(generationBodyProtector)
	if !ok {
		return errors.New("revision recovery protection is unavailable")
	}
	return protector.RetireUnreferencedBody(ctx, pending.Record.BodyKey)
}

func (s *revisionStore) markResolved(ctx context.Context, pending pendingRevision) error {
	data, err := json.Marshal(pending)
	if err != nil {
		return err
	}
	key := revisionHash([]byte(pending.Request.RequestID))
	if err := s.objects.PutIfAbsent(ctx, "resolved/"+key, data); err != nil {
		return err
	}
	return compactResolvedJournal(ctx, s.index, s.objects, "pending", "resolved", key, data)
}

func (s *revisionStore) recoverDurable(ctx context.Context) error {
	pending, err := s.objects.List(ctx, "pending")
	if err != nil {
		return fmt.Errorf("list pending revisions: %w", err)
	}
	resolved, err := s.objects.List(ctx, "resolved")
	if err != nil {
		return fmt.Errorf("list resolved revisions: %w", err)
	}
	done := make(map[string]bool, len(resolved))
	for _, key := range resolved {
		if key == journalFenceKey || key == bodyKeyFenceKey {
			data, err := s.objects.Get(ctx, "resolved/"+key)
			if err != nil || !isDowngradeFence(key, data) {
				return errors.New("invalid downgrade fence")
			}
			continue
		}
		if done[key] {
			return errors.New("duplicate resolved revision")
		}
		done[key] = true
	}
	seen := make(map[string]bool, len(pending))
	var own []pendingRevision
	var foreign []pendingRevision
	for _, key := range pending {
		if seen[key] {
			return errors.New("duplicate pending revision")
		}
		seen[key] = true
		data, err := s.objects.Get(ctx, "pending/"+key)
		if err != nil {
			return fmt.Errorf("read pending revision: %w", err)
		}
		var item pendingRevision
		if len(data) > 64<<10 || json.Unmarshal(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
			return errors.New("invalid durable pending revision")
		}
		if _, err := validatePendingRevision(item); err != nil {
			return err
		}
		if done[key] {
			completion, err := s.objects.Get(ctx, "resolved/"+key)
			if err != nil || !bytes.Equal(data, completion) {
				return errors.New("invalid durable resolved revision")
			}
			raw, err := validatePendingRevision(item)
			if err != nil {
				return err
			}
			// A restored index can predate durable journal objects. Confirm the
			// canonical index and body before compacting the matched pair.
			if err := s.confirmAndMarkResolved(ctx, item, raw, rhiza.ResolveExecuteResult{}); err != nil {
				return fmt.Errorf("confirm resolved revision: %w", err)
			}
			continue
		}
		if item.NodeID == "" || item.NodeID == s.nodeID {
			own = append(own, item)
		} else {
			foreign = append(foreign, item)
		}
	}
	for key := range done {
		if seen[key] {
			continue
		}
		data, err := s.objects.Get(ctx, "resolved/"+key)
		if err != nil {
			return fmt.Errorf("read orphaned resolved revision: %w", err)
		}
		var item pendingRevision
		if len(data) > 64<<10 || json.Unmarshal(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
			return errors.New("invalid orphaned resolved revision")
		}
		if _, err := validatePendingRevision(item); err != nil {
			return err
		}
		digest, found, err := journalReceipt(ctx, s.index, "pending", key)
		if err != nil {
			return err
		}
		if !found || digest != revisionHash(data) {
			return errors.New("resolved revision has no pending intent or matching receipt")
		}
		deleteResolvedJournal(ctx, s.objects, "pending", "resolved", key)
	}

	if len(own) > 1 {
		return errors.New("multiple unresolved revision mutations for node")
	}
	if len(own) == 1 {
		if err := s.recoverItem(ctx, own[0]); err != nil {
			return err
		}
	}
	if !s.index.local {
		for _, item := range foreign {
			if err := s.index.CheckQuorum(ctx); err != nil {
				continue
			}
			if strings.HasPrefix(item.Record.BodyKey, "enroute/v2/") {
				if protector, ok := s.objects.(generationBodyProtector); ok {
					if collected, err := protector.GenerationBodyCollected(ctx, item.Record.BodyKey); err == nil && collected {
						_ = s.recoverItem(ctx, item)
						continue
					}
				}
			}
			resolved, err := s.resolve(ctx, item.Request)
			if err != nil || !s.index.usableResolution(resolved) {
				continue
			}
			raw, err := validatePendingRevision(item)
			if err != nil {
				continue
			}
			_ = s.confirmAndMarkResolved(ctx, item, raw, resolved)
		}
	}
	return nil
}

func (s *revisionStore) recoverItem(ctx context.Context, pending pendingRevision) error {
	raw, err := validatePendingRevision(pending)
	if err != nil {
		return err
	}
	if !s.index.local {
		if err := s.index.CheckQuorum(ctx); err != nil {
			return fmt.Errorf("quorum barrier before revision recovery: %w", err)
		}
	}
	if strings.HasPrefix(pending.Record.BodyKey, "enroute/v2/") {
		protector, ok := s.objects.(generationBodyProtector)
		if !ok {
			return errors.New("revision recovery protection is unavailable")
		}
		collected, err := protector.GenerationBodyCollected(ctx, pending.Record.BodyKey)
		if err != nil {
			return fmt.Errorf("read revision collection claim: %w", err)
		}
		if collected {
			if err := s.abandonLifecycle(ctx, pending); err != nil {
				return err
			}
			return s.markResolved(ctx, pending)
		}
	}
	resolved, err := s.resolve(ctx, pending.Request)
	if err != nil {
		return fmt.Errorf("resolve pending revision: %w", err)
	}
	if !s.index.usableResolution(resolved) {
		if (pending.LifecycleVersion == revisionGenerationJournalVersion || pending.LifecycleVersion == revisionEnrouteJournalVersion) && resolved.State == network.ResolveExecuteRetained && resolved.Receipt != nil && resolved.Receipt.Status == rhiza.MutationRejected && resolved.Receipt.ErrorCode == rhiza.MutationErrorCodePreconditionFailed && (resolved.Durability == network.ResolveExecuteDurabilityConfirmed || (s.index.durability == rhiza.ObjectStoreDurabilityAsync && resolved.Durability == network.ResolveExecuteDurabilityNotConfigured)) {
			if err := s.abandonLifecycle(ctx, pending); err != nil {
				return err
			}
			return s.markResolved(ctx, pending)
		}
		if resolved.State == network.ResolveExecuteUnknownOrExpired {
			return s.recoverExpiredByState(ctx, pending, raw)
		}
		return errors.New("revision durability is uncertain: request not durably confirmed")
	}
	return s.confirmAndMarkResolved(ctx, pending, raw, resolved)
}

func (s *revisionStore) recordResolvedEvent(ctx context.Context, pending pendingRevision) {
	if s == nil || s.outbox == nil {
		return
	}
	opID := pending.Record.Operation
	if opID == "" {
		opID = pending.Record.Product + ":" + pending.Record.Document + ":" + pending.Revision
	}
	opID += ":resolved"
	_ = s.outbox.Record(ctx, events.EventRecord{
		Kind:        events.KindDomain,
		EventType:   "revision.resolved",
		Phase:       "committed",
		Outcome:     events.OutcomeCommitted,
		WorkspaceID: pending.Record.Workspace,
		Actor:       pending.Record.Actor,
		Action:      "artifact.revision.resolve",
		OperationID: opID,
		Causation:   events.Causation{Source: "system", AttemptID: opID},
		SourceRef:   events.SourceRef{Provider: "artifact", ResourceType: "artifact", ResourceID: artifactHTTPArtifact(pending.Record.Workspace, strings.TrimPrefix(pending.Record.Product, "artifact:"), pending.Record.Document), Version: pending.Revision},
	})
}

func firstStatementRowsAffected(resp rhiza.ExecuteResponse) int64 {
	if len(resp.Statements) > 0 {
		return resp.Statements[0].RowsAffected
	}
	return resp.RowsAffected
}

func validRevisionHead(rows [][]any) bool {
	if len(rows) != 1 || len(rows[0]) != 1 {
		return false
	}
	id, ok := rows[0][0].(string)
	return ok && len(id) == 64
}

func (s *revisionStore) confirmAndMarkResolved(ctx context.Context, pending pendingRevision, raw []byte, resolved rhiza.ResolveExecuteResult) error {
	consistency := s.index.readConsistency()
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision, record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document, pending.Record.Operation}, Consistency: consistency})
	if err != nil {
		return fmt.Errorf("verify pending revision receipt: %w", err)
	}
	if len(rows.Rows) == 0 || (len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] != pending.Revision) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document}, Consistency: consistency})
		if err != nil || len(head.Rows) > 1 || (len(head.Rows) == 1 && (len(head.Rows[0]) != 1 || head.Rows[0][0] == pending.Revision)) {
			return errors.New("revision durability is uncertain: no-op state mismatch")
		}
		if err := s.abandonLifecycle(ctx, pending); err != nil {
			return fmt.Errorf("mark lifecycle no-op abandoned: %w", err)
		}
		if err := s.markResolved(ctx, pending); err != nil {
			return fmt.Errorf("write resolved no-op: %w", err)
		}
		return nil
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 || rows.Rows[0][0] != pending.Revision || rows.Rows[0][1] != string(raw) {
		return errors.New("revision durability is uncertain: canonical receipt mismatch")
	}
	if err := s.confirmLifecycleReference(ctx, pending); err != nil {
		return err
	}
	// A different writer can advance the head after this revision commits.
	head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document}, Consistency: consistency})
	if err != nil || !validRevisionHead(head.Rows) {
		return errors.New("revision durability is uncertain: canonical head mismatch")
	}
	bodyKey, err := revisionBodyObjectKey(pending.Record)
	if err != nil {
		return errors.New("revision durability is uncertain: object key is invalid")
	}
	body, err := s.objects.Get(ctx, bodyKey)
	if err != nil || revisionHash(body) != pending.Record.BodyHash {
		return errors.New("revision durability is uncertain: object missing or invalid")
	}
	if err := s.markResolved(ctx, pending); err != nil {
		return fmt.Errorf("write resolved revision: %w", err)
	}
	s.recordResolvedEvent(ctx, pending)
	return nil
}

func (s *revisionStore) recoverExpiredByState(ctx context.Context, pending pendingRevision, raw []byte) error {
	consistency := s.index.readConsistency()
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT revision, record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?", Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document, pending.Record.Operation}, Consistency: consistency})
	if err != nil {
		return fmt.Errorf("inspect expired revision: %w", err)
	}
	head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?", Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document}, Consistency: consistency})
	if err != nil {
		return fmt.Errorf("inspect revision head: %w", err)
	}
	switch len(rows.Rows) {
	case 0:
		if len(head.Rows) == 0 || (len(head.Rows) == 1 && len(head.Rows[0]) == 1 && head.Rows[0][0] == pending.Record.Parent) {
			if err := s.abandonLifecycle(ctx, pending); err != nil {
				return fmt.Errorf("mark lifecycle expired no-op abandoned: %w", err)
			}
			if err := s.markResolved(ctx, pending); err != nil {
				return fmt.Errorf("write resolved no-op: %w", err)
			}
			return nil
		}
		return errors.New("revision durability is uncertain: expired request has no matching index state")
	case 1:
		if len(rows.Rows[0]) != 2 || rows.Rows[0][0] != pending.Revision || rows.Rows[0][1] != string(raw) {
			return errors.New("revision durability is uncertain: expired request record mismatch")
		}
		if !validRevisionHead(head.Rows) {
			return errors.New("revision durability is uncertain: expired request has no head")
		}
		if err := s.confirmLifecycleReference(ctx, pending); err != nil {
			return err
		}
		bodyKey, err := revisionBodyObjectKey(pending.Record)
		if err != nil {
			return errors.New("revision durability is uncertain: expired request object key is invalid")
		}
		body, err := s.objects.Get(ctx, bodyKey)
		if err != nil || revisionHash(body) != pending.Record.BodyHash {
			return errors.New("revision durability is uncertain: expired request object mismatch")
		}
		if err := s.markResolved(ctx, pending); err != nil {
			return fmt.Errorf("write resolved revision: %w", err)
		}
		s.recordResolvedEvent(ctx, pending)
		return nil
	default:
		return errors.New("revision durability is uncertain: duplicate expired operation")
	}
}

// RecoverPeerNode resolves unresolved durable pending intents belonging to a
// permanently retired peer voter. It refuses while the peer remains an active
// cluster voter.
func (s *revisionStore) RecoverPeerNode(ctx context.Context, peerNodeID string) error {
	if peerNodeID == "" || peerNodeID == s.nodeID {
		return errors.New("peer recovery requires a distinct peer node ID")
	}
	if !s.index.local {
		status, err := s.index.db.MembershipStatus()
		if err != nil {
			return fmt.Errorf("check membership before peer recovery: %w", err)
		}
		for _, voter := range status.Voters {
			if string(voter) == peerNodeID {
				return fmt.Errorf("peer %q is still an active cluster voter", peerNodeID)
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return err
	}
	pending, err := s.objects.List(ctx, "pending")
	if err != nil {
		return fmt.Errorf("list pending revisions: %w", err)
	}
	resolved, err := s.objects.List(ctx, "resolved")
	if err != nil {
		return fmt.Errorf("list resolved revisions: %w", err)
	}
	done := make(map[string]bool, len(resolved))
	for _, key := range resolved {
		done[key] = true
	}
	for _, key := range pending {
		if done[key] {
			continue
		}
		data, err := s.objects.Get(ctx, "pending/"+key)
		if err != nil {
			return fmt.Errorf("read pending revision: %w", err)
		}
		var item pendingRevision
		if len(data) > 64<<10 || json.Unmarshal(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
			return errors.New("invalid durable pending revision")
		}
		if item.NodeID != peerNodeID {
			continue
		}
		if err := s.recoverItem(ctx, item); err != nil {
			return err
		}
	}
	return nil
}

// Ready verifies that this node has no unresolved uncertain revision mutation.
func (s *revisionStore) Ready(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ready(ctx)
}

func (s *revisionStore) ready(ctx context.Context) error {
	if s.uncertain == nil {
		return nil
	}
	if s.pending == nil {
		return fmt.Errorf("%w: pending revision intent unavailable", s.uncertain)
	}
	if s.pendingBeforeExecute {
		data, err := json.Marshal(s.pending)
		if err != nil {
			return fmt.Errorf("%w: encode pending revision: %v", s.uncertain, err)
		}
		if err := s.objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(s.pending.Request.RequestID)), data); err != nil {
			return fmt.Errorf("%w: confirm durable pending revision: %v", s.uncertain, err)
		}
		if err := s.abandonLifecycle(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: abandon unsubmitted revision: %v", s.uncertain, err)
		}
		if err := s.retireUnreferencedRevision(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: retire unsubmitted revision: %v", s.uncertain, err)
		}
		if err := s.markResolved(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: resolve unexecuted revision: %v", s.uncertain, err)
		}
		s.uncertain = nil
		s.pending = nil
		s.pendingBeforeExecute = false
		return nil
	}
	if s.pendingKnownNoop {
		if err := s.retireUnreferencedRevision(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: retire known no-op revision: %v", s.uncertain, err)
		}
		if err := s.markResolved(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: resolve known no-op revision: %v", s.uncertain, err)
		}
		s.uncertain = nil
		s.pending = nil
		s.pendingKnownNoop = false
		return nil
	}
	key := revisionHash([]byte(s.pending.Request.RequestID))
	durable, err := s.objects.Get(ctx, "pending/"+key)
	if err != nil {
		expected, marshalErr := json.Marshal(s.pending)
		digest, found, receiptErr := journalReceipt(ctx, s.index, "pending", key)
		if marshalErr == nil && receiptErr == nil && found && digest == revisionHash(expected) {
			s.uncertain = nil
			s.pending = nil
			return nil
		}
		return fmt.Errorf("%w: durable pending revision is missing or mismatched: %v", s.uncertain, err)
	}
	var durablePending pendingRevision
	expectedPending, marshalErr := json.Marshal(s.pending)
	if len(durable) > 64<<10 || marshalErr != nil || json.Unmarshal(durable, &durablePending) != nil || !bytes.Equal(durable, expectedPending) {
		return fmt.Errorf("%w: durable pending revision is missing or mismatched", s.uncertain)
	}
	if err := s.recoverItem(ctx, *s.pending); err != nil {
		return fmt.Errorf("%w: %v", s.uncertain, err)
	}
	s.uncertain = nil
	s.pending = nil
	return nil
}

func (s *revisionStore) CursorKey(ctx context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	const keyID = "revision-cursor-key-v1"
	read := func() ([]byte, error) {
		rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT value FROM operable_core WHERE id=?`, Args: []any{keyID}, Consistency: s.index.readConsistency()})
		if err != nil {
			return nil, fmt.Errorf("read revision cursor key: %w", err)
		}
		if len(rows.Rows) == 0 {
			return nil, errRevisionNotFound
		}
		if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
			return nil, errors.New("invalid revision cursor key")
		}
		value, ok := rows.Rows[0][0].(string)
		if !ok {
			return nil, errors.New("invalid revision cursor key")
		}
		key, err := hex.DecodeString(value)
		if err != nil || len(key) != 32 {
			return nil, errors.New("invalid revision cursor key")
		}
		return key, nil
	}
	key, err := read()
	if !errors.Is(err, errRevisionNotFound) {
		return key, err
	}
	key = make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate revision cursor key: %w", err)
	}
	result, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision-cursor", "v1"), SQL: `INSERT INTO operable_core(id,value,updated_at) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING`, Args: []any{keyID, hex.EncodeToString(key), time.Now().UTC().Format(time.RFC3339Nano)}})
	if err != nil {
		return nil, fmt.Errorf("persist revision cursor key: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("persist revision cursor key: mutation status %q", result.Status)
	}
	return read()
}

// Append writes content before advancing the index. Failed CAS can leave an
// unreferenced immutable object, but never an index pointing at missing bytes.
func (s *revisionStore) Append(ctx context.Context, record revision.RevisionRecord, body []byte) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		id, err := s.append(ctx, record, body)
		if !errors.Is(err, errRevisionGenerationStale) {
			return id, err
		}
	}
}

// append performs one immutable upload attempt while s.mu is held.
func (s *revisionStore) append(ctx context.Context, record revision.RevisionRecord, body []byte) (string, error) {
	if err := s.ready(ctx); err != nil {
		return "", err
	}
	if record.Workspace == "" || record.Product == "" || record.Document == "" || record.Operation == "" || record.Action == "" || record.Actor == "" || int64(len(body)) > s.revisionBodyLimit() {
		return "", errors.New("invalid revision input")
	}
	record.BodyHash = revisionHash(body)
	if id, previous, previousBody, err := s.operation(ctx, record.Workspace, record.Product, record.Document, record.Operation); err == nil {
		if previous.Parent == record.Parent && previous.Action == record.Action && previous.Actor == record.Actor && previous.BodyHash == record.BodyHash && bytes.Equal(previousBody, body) {
			return id, nil
		}
		return "", errRevisionConflict
	} else if !errors.Is(err, errRevisionNotFound) {
		return "", err
	}
	if s.uploadGeneration == nil {
		return "", errors.New("revision upload generation is unavailable")
	}
	generation, err := s.uploadGeneration.Generation(ctx)
	if err != nil {
		return "", err
	}
	bodyKey, err := newGeneratedRevisionBodyObjectKey(generation, record)
	if err != nil {
		return "", err
	}
	protector, protected := s.objects.(generationBodyProtector)
	if protected {
		bodyKey = strings.Replace(bodyKey, "enroute/v1/", "enroute/v2/", 1)
	}
	record.BodyKey = bodyKey
	if err := ensureBodyKeyFence(ctx, s.index, s.objects); err != nil {
		return "", err
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	id := revisionHash(raw)
	var request rhiza.ExecuteRequest
	var createdAtStr, attemptID, causationEventID string
	if s.outbox != nil {
		createdAtStr = events.FormatTimestamp(time.Now().UTC())
		attemptID, causationEventID = events.CausationFromContext(ctx)
		request, err = revisionAppendRequestWithOutbox(s.outbox, record, raw, id, createdAtStr, attemptID, causationEventID)
		if err != nil {
			return "", err
		}
	} else {
		request = revisionAppendRequest(record, raw, id)
	}
	if s.lifecycle == nil {
		return "", errors.New("revision lifecycle is unavailable")
	}
	request, err = revisionAppendRequestWithLifecycle(s.lifecycle, request, record, id)
	if err != nil {
		return "", err
	}
	request, err = revisionAppendRequestWithGeneration(request, generation, revisionGenerationWindow)
	if err != nil {
		return "", err
	}
	if _, err := s.lifecycle.Reserve(ctx, record.BodyKey, record.BodyHash, request.RequestID); err != nil {
		return "", fmt.Errorf("reserve revision object: %w", err)
	}
	if err := s.objects.PutIfAbsent(ctx, record.BodyKey, body); err != nil {
		_, _ = s.lifecycle.MarkAbandoned(ctx, record.BodyKey, "revision-abandon-"+request.RequestID)
		return "", fmt.Errorf("write revision object: %w", err)
	}
	pending := pendingRevision{
		NodeID:           s.nodeID,
		Request:          request,
		Record:           record,
		Revision:         id,
		CreatedAt:        createdAtStr,
		AttemptID:        attemptID,
		CausationEventID: causationEventID,
		LifecycleVersion: revisionEnrouteJournalVersion,
		UploadGeneration: generation,
	}
	pendingData, err := json.Marshal(pending)
	if err != nil {
		return "", err
	}
	s.pending = &pending
	s.pendingBeforeExecute = true
	defer func() {
		if s.uncertain == nil {
			s.pending = nil
			s.pendingBeforeExecute = false
			s.pendingKnownNoop = false
		}
	}()
	if err := s.objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(request.RequestID)), pendingData); err != nil {
		s.uncertain = fmt.Errorf("write durable pending revision: %w", err)
		return "", s.uncertain
	}
	if protected {
		if err := protector.ProtectGenerationBody(ctx, record.BodyKey); err != nil {
			s.uncertain = fmt.Errorf("protect revision object for recovery: %w", err)
			if errors.Is(err, errGenerationBodyCollected) {
				if readyErr := s.ready(ctx); readyErr != nil {
					return "", readyErr
				}
				return "", errRevisionGenerationStale
			}
			return "", s.uncertain
		}
	}
	s.pendingBeforeExecute = false
	result, executeErr := s.execute(ctx, request)
	if executeErr != nil {
		s.uncertain = fmt.Errorf("revision durability is uncertain: %w", executeErr)
		return "", s.uncertain
	}
	if revisionGenerationRejected(result) {
		if err := s.abandonLifecycle(ctx, pending); err != nil {
			s.uncertain = err
			return "", err
		}
		s.pendingKnownNoop = true
		if err := s.retireUnreferencedRevision(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("retire rejected revision: %w", err)
			return "", s.uncertain
		}
		if err := s.markResolved(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("write resolved stale upload: %w", err)
			return "", s.uncertain
		}
		return "", errRevisionGenerationStale
	}
	if result.Status != rhiza.MutationCommitted {
		s.uncertain = fmt.Errorf("revision durability is uncertain: mutation status %q", result.Status)
		return "", s.uncertain
	}
	consistency := s.index.readConsistency()
	rows, queryErr := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision, record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{record.Workspace, record.Product, record.Document, record.Operation}, Consistency: consistency})
	if queryErr != nil {
		s.uncertain = fmt.Errorf("read acknowledged revision receipt: %w", queryErr)
		return "", fmt.Errorf("read revision receipt: %w", queryErr)
	}
	if len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] == id && rows.Rows[0][1] == string(raw) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: consistency})
		bodyRead, bodyErr := s.objects.Get(ctx, record.BodyKey)
		if err != nil || !validRevisionHead(head.Rows) || bodyErr != nil || revisionHash(bodyRead) != record.BodyHash {
			s.uncertain = errors.New("revision durability is uncertain: acknowledged state mismatch")
			return "", s.uncertain
		}
		if err := s.confirmLifecycleReference(ctx, pending); err != nil {
			s.uncertain = err
			return "", err
		}
		if err := s.markResolved(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("write resolved revision: %w", err)
			return "", s.uncertain
		}
		return id, nil
	}
	if len(rows.Rows) == 0 || (len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] != id) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: consistency})
		if err != nil || len(head.Rows) > 1 || (len(head.Rows) == 1 && (len(head.Rows[0]) != 1 || head.Rows[0][0] == id)) {
			s.uncertain = errors.New("revision durability is uncertain: acknowledged no-op state mismatch")
			return "", s.uncertain
		}
		if err := s.abandonLifecycle(ctx, pending); err != nil {
			s.uncertain = err
			return "", err
		}
		s.pendingKnownNoop = true
		if err := s.retireUnreferencedRevision(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("retire no-op revision: %w", err)
			return "", s.uncertain
		}
		if err := s.markResolved(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("write resolved no-op: %w", err)
			return "", s.uncertain
		}
		return "", errRevisionConflict
	}
	s.uncertain = errors.New("revision durability is uncertain: acknowledged receipt mismatch")
	return "", s.uncertain
}

// Read only resolves revisions indexed under the requested document scope.
func (s *revisionStore) Read(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	return s.read(ctx, workspace, product, document, revisionID)
}

func (s *revisionStore) read(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, []byte, error) {
	record, err := s.readRecord(ctx, workspace, product, document, revisionID)
	if err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	bodyKey, err := revisionBodyObjectKey(record)
	if err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	body, err := s.objects.Get(ctx, bodyKey)
	if err != nil {
		return revision.RevisionRecord{}, nil, fmt.Errorf("read revision object: %w", err)
	}
	if revisionHash(body) != record.BodyHash {
		return revision.RevisionRecord{}, nil, errors.New("invalid revision object digest")
	}
	return record, body, nil
}

func (s *revisionStore) metadata(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return revision.RevisionRecord{}, err
	}
	return s.readRecord(ctx, workspace, product, document, revisionID)
}

func (s *revisionStore) readRecord(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, error) {
	var record revision.RevisionRecord
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND revision=?`, Args: []any{workspace, product, document, revisionID}, Consistency: s.index.readConsistency()})
	if err != nil {
		return record, fmt.Errorf("read revision index: %w", err)
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return record, errRevisionNotFound
	}
	raw, ok := rows.Rows[0][0].(string)
	if !ok || revisionHash([]byte(raw)) != revisionID || json.Unmarshal([]byte(raw), &record) != nil || record.Workspace != workspace || record.Product != product || record.Document != document {
		return revision.RevisionRecord{}, errors.New("invalid revision record")
	}
	if _, err := revisionBodyObjectKey(record); err != nil {
		return revision.RevisionRecord{}, errors.New("invalid revision record")
	}
	return record, nil
}

func (s *revisionStore) Head(ctx context.Context, workspace, product, document string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return "", err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{workspace, product, document}, Consistency: s.index.readConsistency()})
	if err != nil {
		return "", fmt.Errorf("read revision head: %w", err)
	}
	if len(rows.Rows) == 0 {
		return "", errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return "", errors.New("invalid revision head")
	}
	id, ok := rows.Rows[0][0].(string)
	if !ok || len(id) != 64 {
		return "", errors.New("invalid revision head")
	}
	return id, nil
}

func (s *revisionStore) Documents(ctx context.Context, workspace, product string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT document FROM operable_revision_head WHERE workspace=? AND product=? ORDER BY document LIMIT 1001`, Args: []any{workspace, product}, Consistency: s.index.readConsistency()})
	if err != nil {
		return nil, fmt.Errorf("list revision documents: %w", err)
	}
	if len(rows.Rows) > 1000 {
		return nil, errors.New("revision document limit exceeded")
	}
	ids := make([]string, 0, len(rows.Rows))
	for _, row := range rows.Rows {
		if len(row) != 1 {
			return nil, errors.New("invalid revision document")
		}
		id, ok := row[0].(string)
		if !ok || id == "" {
			return nil, errors.New("invalid revision document")
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func (s *revisionStore) Operation(ctx context.Context, workspace, product, document, operation string) (string, revision.RevisionRecord, []byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(ctx); err != nil {
		return "", revision.RevisionRecord{}, nil, err
	}
	return s.operation(ctx, workspace, product, document, operation)
}

func (s *revisionStore) operation(ctx context.Context, workspace, product, document, operation string) (string, revision.RevisionRecord, []byte, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{workspace, product, document, operation}, Consistency: s.index.readConsistency()})
	if err != nil {
		return "", revision.RevisionRecord{}, nil, fmt.Errorf("read revision operation: %w", err)
	}
	if len(rows.Rows) == 0 {
		return "", revision.RevisionRecord{}, nil, errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return "", revision.RevisionRecord{}, nil, errors.New("invalid revision operation")
	}
	id, ok := rows.Rows[0][0].(string)
	if !ok {
		return "", revision.RevisionRecord{}, nil, errors.New("invalid revision operation")
	}
	record, body, err := s.read(ctx, workspace, product, document, id)
	return id, record, body, err
}

var _ revision.RevisionIndex = (*revisionStore)(nil)
