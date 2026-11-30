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
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

var (
	errRevisionConflict = errors.New("revision conflict")
	errRevisionNotFound = errors.New("revision not found")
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
	outbox    *events.OutboxStore
	nodeID    string
	mu        sync.Mutex
	uncertain error
	pending   *pendingRevision
	// pendingBeforeExecute is true only while Append has not called execute.
	// A failed intent write can be retried safely with the same immutable bytes.
	pendingBeforeExecute bool
	execute              func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	resolve              func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
}

type pendingRevision struct {
	NodeID           string                  `json:"node_id,omitempty"`
	Request          rhiza.ExecuteRequest    `json:"request"`
	Record           revision.RevisionRecord `json:"record"`
	Revision         string                  `json:"revision"`
	CreatedAt        string                  `json:"created_at,omitempty"`
	AttemptID        string                  `json:"attempt_id,omitempty"`
	CausationEventID string                  `json:"causation_event_id,omitempty"`
}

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
	store := &revisionStore{index: index, objects: objects, outbox: newRhizaOutboxStore(index), nodeID: nodeID, execute: index.db.Execute, resolve: resolve}
	if err := ensureJournalReceipts(ctx, index); err != nil {
		return nil, err
	}
	if err := store.recoverDurable(ctx); err != nil {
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
	return store, nil
}

func revisionHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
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

func validatePendingRevision(pending pendingRevision) ([]byte, error) {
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
	if !strings.HasPrefix(pending.Request.RequestID, "revision-"+pending.Revision[:16]+"-") {
		return nil, errors.New("invalid pending revision request ID")
	}
	expected.RequestID = pending.Request.RequestID
	if !reflect.DeepEqual(pending.Request, expected) {
		return nil, errors.New("invalid pending revision request")
	}
	return raw, nil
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
		if key == journalFenceKey {
			data, err := s.objects.Get(ctx, "resolved/"+key)
			if err != nil || !bytes.Equal(data, journalFenceData) {
				return errors.New("invalid journal format fence")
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
			if err := compactResolvedJournal(ctx, s.index, s.objects, "pending", "resolved", key, data); err != nil {
				return fmt.Errorf("compact resolved revision: %w", err)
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
			resolved, err := s.resolve(ctx, item.Request)
			if err != nil || resolved.State != network.ResolveExecuteRetained || resolved.Durability != network.ResolveExecuteDurabilityConfirmed || resolved.Receipt == nil || resolved.Receipt.Status != rhiza.MutationCommitted {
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
	resolved, err := s.resolve(ctx, pending.Request)
	if err != nil {
		return fmt.Errorf("resolve pending revision: %w", err)
	}
	if resolved.State != network.ResolveExecuteRetained || resolved.Durability != network.ResolveExecuteDurabilityConfirmed || resolved.Receipt == nil || resolved.Receipt.Status != rhiza.MutationCommitted {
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

func (s *revisionStore) confirmAndMarkResolved(ctx context.Context, pending pendingRevision, raw []byte, resolved rhiza.ResolveExecuteResult) error {
	consistency := s.index.readConsistency()
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision, record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document, pending.Record.Operation}, Consistency: consistency})
	if err != nil {
		return fmt.Errorf("verify pending revision receipt: %w", err)
	}
	if resolved.Receipt.RowsAffected == 0 && (len(rows.Rows) == 0 || (len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] != pending.Revision)) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document}, Consistency: consistency})
		if err != nil || len(head.Rows) > 1 || (len(head.Rows) == 1 && (len(head.Rows[0]) != 1 || head.Rows[0][0] == pending.Revision)) {
			return errors.New("revision durability is uncertain: no-op state mismatch")
		}
		if err := s.markResolved(ctx, pending); err != nil {
			return fmt.Errorf("write resolved no-op: %w", err)
		}
		return nil
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 2 || rows.Rows[0][0] != pending.Revision || rows.Rows[0][1] != string(raw) {
		return errors.New("revision durability is uncertain: canonical receipt mismatch")
	}
	head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{pending.Record.Workspace, pending.Record.Product, pending.Record.Document}, Consistency: consistency})
	if err != nil || len(head.Rows) != 1 || len(head.Rows[0]) != 1 || head.Rows[0][0] != pending.Revision {
		return errors.New("revision durability is uncertain: canonical head mismatch")
	}
	body, err := s.objects.Get(ctx, pending.Record.BodyHash)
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
		if len(head.Rows) != 1 || len(head.Rows[0]) != 1 || head.Rows[0][0] != pending.Revision {
			return errors.New("revision durability is uncertain: expired request is not the current head")
		}
		body, err := s.objects.Get(ctx, pending.Record.BodyHash)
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
		if err := s.markResolved(ctx, *s.pending); err != nil {
			return fmt.Errorf("%w: resolve unexecuted revision: %v", s.uncertain, err)
		}
		s.uncertain = nil
		s.pending = nil
		s.pendingBeforeExecute = false
		return nil
	}
	durable, err := s.objects.Get(ctx, "pending/"+revisionHash([]byte(s.pending.Request.RequestID)))
	if err != nil {
		return fmt.Errorf("%w: durable pending revision is missing or mismatched: %v", s.uncertain, err)
	}
	var durablePending pendingRevision
	if len(durable) > 64<<10 || json.Unmarshal(durable, &durablePending) != nil || !reflect.DeepEqual(durablePending, *s.pending) {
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
	if err := s.ready(ctx); err != nil {
		return "", err
	}
	if record.Workspace == "" || record.Product == "" || record.Document == "" || record.Operation == "" || record.Action == "" || record.Actor == "" || len(body) > revisionObjectLimit {
		return "", errors.New("invalid revision input")
	}
	record.BodyHash = revisionHash(body)
	raw, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	id := revisionHash(raw)
	if err := s.objects.PutIfAbsent(ctx, record.BodyHash, body); err != nil {
		return "", fmt.Errorf("write revision object: %w", err)
	}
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
	pending := pendingRevision{
		NodeID:           s.nodeID,
		Request:          request,
		Record:           record,
		Revision:         id,
		CreatedAt:        createdAtStr,
		AttemptID:        attemptID,
		CausationEventID: causationEventID,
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
		}
	}()
	if err := s.objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(request.RequestID)), pendingData); err != nil {
		s.uncertain = fmt.Errorf("write durable pending revision: %w", err)
		return "", s.uncertain
	}
	s.pendingBeforeExecute = false
	result, executeErr := s.execute(ctx, request)
	if executeErr != nil {
		s.uncertain = fmt.Errorf("revision durability is uncertain: %w", executeErr)
		return "", s.uncertain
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
		bodyRead, bodyErr := s.objects.Get(ctx, record.BodyHash)
		if err != nil || len(head.Rows) != 1 || len(head.Rows[0]) != 1 || head.Rows[0][0] != id || bodyErr != nil || revisionHash(bodyRead) != record.BodyHash {
			s.uncertain = errors.New("revision durability is uncertain: acknowledged state mismatch")
			return "", s.uncertain
		}
		if err := s.markResolved(ctx, pending); err != nil {
			s.uncertain = fmt.Errorf("write resolved revision: %w", err)
			return "", s.uncertain
		}
		return id, nil
	}
	if firstStatementRowsAffected(result) == 0 && (len(rows.Rows) == 0 || (len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] != id)) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM operable_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: consistency})
		if err != nil || len(head.Rows) > 1 || (len(head.Rows) == 1 && (len(head.Rows[0]) != 1 || head.Rows[0][0] == id)) {
			s.uncertain = errors.New("revision durability is uncertain: acknowledged no-op state mismatch")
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
	var record revision.RevisionRecord
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT record FROM operable_revision_history WHERE workspace=? AND product=? AND document=? AND revision=?`, Args: []any{workspace, product, document, revisionID}, Consistency: s.index.readConsistency()})
	if err != nil {
		return record, nil, fmt.Errorf("read revision index: %w", err)
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return record, nil, errRevisionNotFound
	}
	raw, ok := rows.Rows[0][0].(string)
	if !ok || revisionHash([]byte(raw)) != revisionID || json.Unmarshal([]byte(raw), &record) != nil || record.Workspace != workspace || record.Product != product || record.Document != document {
		return revision.RevisionRecord{}, nil, errors.New("invalid revision record")
	}
	body, err := s.objects.Get(ctx, record.BodyHash)
	if err != nil {
		return revision.RevisionRecord{}, nil, fmt.Errorf("read revision object: %w", err)
	}
	if revisionHash(body) != record.BodyHash {
		return revision.RevisionRecord{}, nil, errors.New("invalid revision object digest")
	}
	return record, body, nil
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
