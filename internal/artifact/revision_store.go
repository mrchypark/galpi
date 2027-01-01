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
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/galpi/internal/revision"
	"github.com/mrchypark/rhiza"
)

var (
	errRevisionConflict        = errors.New("revision conflict")
	errRevisionNotFound        = errors.New("revision not found")
	errRevisionGenerationStale = errors.New("revision generation stale")
)

// revisionObjects must create objects only if absent and reject an existing
// key whose bytes differ. A successful call makes the bytes durable.
type revisionObjects interface {
	revisionObjectStreams
	PutIfAbsent(context.Context, string, []byte) error
	Get(context.Context, string) ([]byte, error)
	List(context.Context, string) ([]string, error)
	Delete(context.Context, string) error
}

type revisionStore struct {
	index            *rhizaStore
	objects          revisionObjects
	bodyLimit        int64
	outbox           *events.OutboxStore
	nodeID           string
	flightsMu        sync.Mutex
	flights          map[revisionOperationKey]*revisionFlight
	execute          func(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	resolve          func(context.Context, rhiza.ExecuteRequest) (rhiza.ResolveExecuteResult, error)
	lifecycle        *objectLifecycle
	uploadGeneration *uploadGenerationStore
	cursorKeyMu      sync.RWMutex
	cursorKey        []byte
	recordCache      *memLRU
	bodyCache        *memLRU
	diskCache        *blobCache
	recordFlight     singleflightGroup[revision.RevisionRecord]
	bodyFlight       singleflightGroup[[]byte]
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
	store := &revisionStore{
		index:       index,
		objects:     objects,
		nodeID:      nodeID,
		execute:     index.db.Execute,
		resolve:     resolve,
		recordCache: defaultMemLRU(),
		bodyCache:   defaultMemLRU(),
	}
	if err := ensureJournalReceipts(ctx, index); err != nil {
		return nil, err
	}
	if ok, err := index.hasSchemaObjects(ctx,
		"galpi_revision_head",
		"galpi_revision_history",
		"galpi_revision_insert",
		"galpi_revision_update",
	); err != nil || !ok {
		result, err := index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision-schema", "v1"), Statements: []rhiza.SQLStatement{
			{SQL: `CREATE TABLE IF NOT EXISTS galpi_revision_head (workspace TEXT NOT NULL, product TEXT NOT NULL, document TEXT NOT NULL, revision TEXT NOT NULL, parent TEXT NOT NULL, operation TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(workspace,product,document))`},
			{SQL: `CREATE TABLE IF NOT EXISTS galpi_revision_history (workspace TEXT NOT NULL, product TEXT NOT NULL, document TEXT NOT NULL, revision TEXT NOT NULL, parent TEXT NOT NULL, operation TEXT NOT NULL, record TEXT NOT NULL, PRIMARY KEY(workspace,product,document,revision), UNIQUE(workspace,product,document,operation))`},
			{SQL: `CREATE TRIGGER IF NOT EXISTS galpi_revision_insert AFTER INSERT ON galpi_revision_head BEGIN INSERT INTO galpi_revision_history VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,NEW.parent,NEW.operation,NEW.record); END`},
			{SQL: `CREATE TRIGGER IF NOT EXISTS galpi_revision_update AFTER UPDATE ON galpi_revision_head BEGIN INSERT INTO galpi_revision_history VALUES(NEW.workspace,NEW.product,NEW.document,NEW.revision,NEW.parent,NEW.operation,NEW.record); END`},
		}})
		if err != nil {
			return nil, fmt.Errorf("initialize revision index: %w", err)
		}
		if result.Status != rhiza.MutationCommitted {
			return nil, fmt.Errorf("initialize revision index: mutation status %q", result.Status)
		}
	}
	if err := ensureGenerationReferenceIndex(ctx, index); err != nil {
		return nil, err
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

const revisionHeadInsertSQL = `INSERT INTO galpi_revision_head(workspace,product,document,revision,parent,operation,record)
		SELECT ?,?,?,?,?,?,? WHERE `
const revisionHeadParentSQL = `?='' OR EXISTS (SELECT 1 FROM galpi_revision_head WHERE workspace=? AND product=? AND document=?)`
const revisionHeadConflictSQL = `
		ON CONFLICT(workspace,product,document) DO UPDATE SET revision=excluded.revision,parent=excluded.parent,operation=excluded.operation,record=excluded.record WHERE galpi_revision_head.revision=excluded.parent`
const revisionOutboxGuardSQL = `NOT EXISTS (SELECT 1 FROM galpi_outbox WHERE event_id=? AND digest<>?)`
const revisionAppendSQL = revisionHeadInsertSQL + revisionHeadParentSQL + revisionHeadConflictSQL

// Keep the exact historical SQL bytes: pending journals fingerprint the request.
func revisionHeadSQL(guards ...string) string {
	if len(guards) == 0 {
		return revisionAppendSQL
	}
	return revisionHeadInsertSQL + "(" + revisionHeadParentSQL + ") AND " + strings.Join(guards, " AND ") + revisionHeadConflictSQL
}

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
		`EXISTS (SELECT 1 FROM galpi_revision_head WHERE workspace=? AND product=? AND document=? AND revision=? AND operation=?)`,
		[]any{record.Workspace, record.Product, record.Document, id, record.Operation},
	)
	if err != nil {
		return rhiza.ExecuteRequest{}, err
	}
	guardedSQL := revisionHeadSQL(guardCond)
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
	switch head.SQL {
	case revisionAppendSQL:
		head.SQL = revisionHeadSQL(guard)
	case revisionHeadSQL(revisionOutboxGuardSQL):
		head.SQL = revisionHeadSQL(revisionOutboxGuardSQL, guard)
	default:
		return rhiza.ExecuteRequest{}, errors.New("revision request has an unsupported head statement")
	}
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

// decodePendingJSON preserves JSON number lexemes so recovered ExecuteRequests
// keep integer SQL arguments and match Rhiza's request fingerprint.
func decodePendingJSON(data []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var extra any
	switch err := decoder.Decode(&extra); {
	case errors.Is(err, io.EOF):
		return nil
	case err != nil:
		return err
	default:
		return errors.New("unexpected trailing JSON value")
	}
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

// Ready verifies that this node has no unresolved uncertain revision mutation.
func (s *revisionStore) Ready(ctx context.Context) error {
	s.flightsMu.Lock()
	flights := make([]*revisionFlight, 0, len(s.flights))
	for _, flight := range s.flights {
		flight.users++
		flights = append(flights, flight)
	}
	s.flightsMu.Unlock()
	var firstErr error
	for _, flight := range flights {
		if !flight.mu.TryLock() {
			s.releaseUnheldFlight(flight)
			continue
		}
		err := s.recoverFlight(ctx, flight)
		s.releaseFlight(flight)
		flight.mu.Unlock()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (s *revisionStore) CursorKey(ctx context.Context) ([]byte, error) {
	s.cursorKeyMu.RLock()
	if len(s.cursorKey) == 32 {
		out := make([]byte, 32)
		copy(out, s.cursorKey)
		s.cursorKeyMu.RUnlock()
		return out, nil
	}
	s.cursorKeyMu.RUnlock()

	const keyID = "revision-cursor-key-v1"
	read := func() ([]byte, error) {
		rows, err := s.index.queryImmutable(ctx, `SELECT value FROM galpi_core WHERE id=?`, keyID)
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
	if err == nil {
		s.cursorKeyMu.Lock()
		if len(s.cursorKey) == 0 {
			s.cursorKey = append([]byte(nil), key...)
		}
		s.cursorKeyMu.Unlock()
		return key, nil
	}
	if !errors.Is(err, errRevisionNotFound) {
		return nil, err
	}
	key = make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate revision cursor key: %w", err)
	}
	result, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{RequestID: rhizaRequestID("revision-cursor", "v1"), SQL: `INSERT INTO galpi_core(id,value,updated_at) VALUES(?,?,?) ON CONFLICT(id) DO NOTHING`, Args: []any{keyID, hex.EncodeToString(key), time.Now().UTC().Format(time.RFC3339Nano)}})
	if err != nil {
		return nil, fmt.Errorf("persist revision cursor key: %w", err)
	}
	if result.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("persist revision cursor key: mutation status %q", result.Status)
	}
	key, err = read()
	if err == nil {
		s.cursorKeyMu.Lock()
		if len(s.cursorKey) == 0 {
			s.cursorKey = append([]byte(nil), key...)
		}
		s.cursorKeyMu.Unlock()
	}
	return key, err
}

// Append writes content before advancing the index. Failed CAS can leave an
// unreferenced immutable object, but never an index pointing at missing bytes.
func (s *revisionStore) Append(ctx context.Context, record revision.RevisionRecord, body []byte) (string, error) {
	return s.AppendReader(ctx, record, bytes.NewReader(body))
}

func (s *revisionStore) AppendReader(ctx context.Context, record revision.RevisionRecord, reader io.Reader) (string, error) {
	body, borrowed := reader.(*stagedRevisionBody)
	if !borrowed {
		var err error
		body, err = stageRevisionBody(ctx, reader, s.revisionBodyLimit())
		if err != nil {
			return "", err
		}
		defer body.Close()
	}
	if body == nil || record.Workspace == "" || record.Product == "" || record.Document == "" || record.Operation == "" || record.Action == "" || record.Actor == "" || body.size > s.revisionBodyLimit() || body.hash == "" {
		return "", errors.New("invalid revision input")
	}
	record.BodyHash = body.hash
	flight, err := s.flightFor(record, record.BodyHash)
	if err != nil {
		return "", err
	}
	flight.mu.Lock()
	defer flight.mu.Unlock()
	defer s.releaseFlight(flight)
	linearizableGen := false
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		id, err := s.append(ctx, flight, record, body, linearizableGen)
		if !errors.Is(err, errRevisionGenerationStale) {
			return id, err
		}
		linearizableGen = true
	}
}

// append performs one immutable upload attempt while its operation flight is held.
func (s *revisionStore) append(ctx context.Context, flight *revisionFlight, record revision.RevisionRecord, body *stagedRevisionBody, linearizableGen bool) (string, error) {
	if err := s.recoverFlight(ctx, flight); err != nil {
		return "", err
	}
	if body == nil || record.Workspace == "" || record.Product == "" || record.Document == "" || record.Operation == "" || record.Action == "" || record.Actor == "" || body.size > s.revisionBodyLimit() || body.hash != record.BodyHash {
		return "", errors.New("invalid revision input")
	}
	if id, err := s.committedRevisionRetry(ctx, record, body); !errors.Is(err, errRevisionNotFound) {
		return id, err
	}
	if s.uploadGeneration == nil {
		return "", errors.New("revision upload generation is unavailable")
	}
	var (
		generation int64
		err        error
	)
	if linearizableGen {
		generation, err = s.uploadGeneration.Generation(ctx)
	} else {
		generation, err = s.uploadGeneration.GenerationHint(ctx)
	}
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
	// Reserve only needs quorum/local WAL durability here: the subsequent
	// revision commit runs at the cluster's configured durability (before-ack)
	// at a higher slot, which archives this reservation before HTTP 201 is sent.
	if _, err := s.lifecycle.Reserve(rhiza.WithAsyncWrite(ctx), record.BodyKey, record.BodyHash, request.RequestID); err != nil {
		return "", fmt.Errorf("reserve revision object: %w", err)
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("rewind revision body: %w", err)
	}
	if err := s.objects.PutReaderIfAbsent(ctx, record.BodyKey, body, body.size); err != nil {
		_, _ = s.lifecycle.MarkAbandoned(rhiza.WithAsyncWrite(ctx), record.BodyKey, "revision-abandon-"+request.RequestID)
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
	flight.pending = &pending
	flight.pendingData = append([]byte(nil), pendingData...)
	flight.pendingBeforeExecute = true
	defer func() {
		if flight.uncertain == nil {
			flight.pending = nil
			flight.pendingBeforeExecute = false
			flight.pendingKnownNoop = false
		}
	}()
	if err := s.objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(request.RequestID)), pendingData); err != nil {
		flight.uncertain = fmt.Errorf("write durable pending revision: %w", err)
		return "", flight.uncertain
	}
	if protected {
		if err := protector.ProtectGenerationBody(ctx, record.BodyKey); err != nil {
			flight.uncertain = fmt.Errorf("protect revision object for recovery: %w", err)
			if errors.Is(err, errGenerationBodyCollected) {
				if readyErr := s.recoverFlight(ctx, flight); readyErr != nil {
					return "", readyErr
				}
				return "", errRevisionGenerationStale
			}
			return "", flight.uncertain
		}
	}
	flight.pendingBeforeExecute = false
	result, executeErr := s.execute(ctx, request)
	if executeErr != nil {
		flight.uncertain = fmt.Errorf("revision durability is uncertain: %w", executeErr)
		return "", flight.uncertain
	}
	if revisionGenerationRejected(result) {
		if err := s.abandonLifecycle(ctx, pending); err != nil {
			flight.uncertain = err
			return "", err
		}
		flight.pendingKnownNoop = true
		if err := s.retireUnreferencedRevision(ctx, pending); err != nil {
			flight.uncertain = fmt.Errorf("retire rejected revision: %w", err)
			return "", flight.uncertain
		}
		if err := s.markResolved(ctx, pending); err != nil {
			flight.uncertain = fmt.Errorf("write resolved stale upload: %w", err)
			return "", flight.uncertain
		}
		return "", errRevisionGenerationStale
	}
	if result.Status != rhiza.MutationCommitted {
		flight.uncertain = fmt.Errorf("revision durability is uncertain: mutation status %q", result.Status)
		return "", flight.uncertain
	}
	consistency := s.index.readConsistency()
	rows, queryErr := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision, record FROM galpi_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{record.Workspace, record.Product, record.Document, record.Operation}, Consistency: consistency})
	if queryErr != nil {
		flight.uncertain = fmt.Errorf("read acknowledged revision receipt: %w", queryErr)
		return "", fmt.Errorf("read revision receipt: %w", queryErr)
	}
	if len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] == id && rows.Rows[0][1] == string(raw) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM galpi_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: consistency})
		if err != nil || !validRevisionHead(head.Rows) || s.verifyRevisionObject(ctx, record.BodyKey, record.BodyHash) != nil {
			flight.uncertain = errors.New("revision durability is uncertain: acknowledged state mismatch")
			return "", flight.uncertain
		}
		if err := s.confirmLifecycleReference(ctx, pending); err != nil {
			flight.uncertain = err
			return "", err
		}
		if err := s.markResolved(ctx, pending); err != nil {
			flight.uncertain = fmt.Errorf("write resolved revision: %w", err)
			return "", flight.uncertain
		}
		if s.recordCache != nil {
			s.recordCache.Put(record.Workspace+"\x00"+record.Product+"\x00"+record.Document+"\x00"+id, raw)
		}
		return id, nil
	}
	if len(rows.Rows) == 0 || (len(rows.Rows) == 1 && len(rows.Rows[0]) == 2 && rows.Rows[0][0] != id) {
		head, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM galpi_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{record.Workspace, record.Product, record.Document}, Consistency: consistency})
		if err != nil || len(head.Rows) > 1 || (len(head.Rows) == 1 && (len(head.Rows[0]) != 1 || head.Rows[0][0] == id)) {
			flight.uncertain = errors.New("revision durability is uncertain: acknowledged no-op state mismatch")
			return "", flight.uncertain
		}
		if err := s.abandonLifecycle(ctx, pending); err != nil {
			flight.uncertain = err
			return "", err
		}
		flight.pendingKnownNoop = true
		if err := s.retireUnreferencedRevision(ctx, pending); err != nil {
			flight.uncertain = fmt.Errorf("retire no-op revision: %w", err)
			return "", flight.uncertain
		}
		if err := s.markResolved(ctx, pending); err != nil {
			flight.uncertain = fmt.Errorf("write resolved no-op: %w", err)
			return "", flight.uncertain
		}
		if prior, err := s.committedRevisionRetry(ctx, record, body); !errors.Is(err, errRevisionNotFound) {
			return prior, err
		}
		return "", errRevisionConflict
	}
	flight.uncertain = errors.New("revision durability is uncertain: acknowledged receipt mismatch")
	return "", flight.uncertain
}

// Read only resolves revisions indexed under the requested document scope.
func (s *revisionStore) Read(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, []byte, error) {
	record, body, _, err := s.OpenRevision(ctx, workspace, product, document, revisionID)
	if err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	return record, data, err
}

func (s *revisionStore) read(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, []byte, error) {
	record, err := s.readRecord(ctx, workspace, product, document, revisionID)
	if err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	body, _, err := s.openRevisionBody(ctx, record)
	if err != nil {
		return revision.RevisionRecord{}, nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	return record, data, err
}

func (s *revisionStore) OpenRevision(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, io.ReadCloser, int64, error) {
	record, err := s.readRecord(ctx, workspace, product, document, revisionID)
	if err != nil {
		return revision.RevisionRecord{}, nil, 0, err
	}
	bodyCacheKey := record.BodyKey + "\x00" + record.BodyHash
	if cached, ok := s.bodyCache.Get(bodyCacheKey); ok {
		return record, io.NopCloser(bytes.NewReader(cached)), int64(len(cached)), nil
	}
	if s.diskCache != nil {
		if lease := s.diskCache.tryAcquire("rev/" + bodyCacheKey); lease != nil {
			info, statErr := lease.file.Stat()
			if statErr == nil && info.Size() >= 0 {
				return record, &diskCacheReadCloser{lease: lease}, info.Size(), nil
			}
			_ = lease.Close()
		}
		body, size, err := s.openRevisionBodyDiskCached(ctx, record, bodyCacheKey)
		if err != nil {
			return revision.RevisionRecord{}, nil, 0, err
		}
		return record, body, size, nil
	}
	if s.bodyCache != nil {
		var (
			largeMu    sync.Mutex
			largeBody  io.ReadCloser
			largeSize  int64
			leaderLeft bool
		)
		data, err := s.bodyFlight.Do(ctx, bodyCacheKey, func(flightCtx context.Context) ([]byte, error) {
			if cached, ok := s.bodyCache.Get(bodyCacheKey); ok {
				return cached, nil
			}
			body, size, err := s.openRevisionBody(flightCtx, record)
			if err != nil {
				return nil, err
			}
			if size > 0 && size <= s.bodyCache.maxEntry {
				b, readErr := io.ReadAll(body)
				closeErr := body.Close()
				if readErr != nil {
					return nil, readErr
				}
				if closeErr != nil {
					return nil, closeErr
				}
				s.bodyCache.Put(bodyCacheKey, b)
				return b, nil
			}
			largeMu.Lock()
			if leaderLeft {
				largeMu.Unlock()
				_ = body.Close()
				return nil, nil
			}
			largeBody = body
			largeSize = size
			largeMu.Unlock()
			return nil, nil
		})
		if err != nil {
			largeMu.Lock()
			leaderLeft = true
			lb := largeBody
			largeBody = nil
			largeMu.Unlock()
			if lb != nil {
				_ = lb.Close()
			}
			return revision.RevisionRecord{}, nil, 0, err
		}
		if data != nil {
			return record, io.NopCloser(bytes.NewReader(data)), int64(len(data)), nil
		}
		largeMu.Lock()
		lb := largeBody
		ls := largeSize
		largeBody = nil
		largeMu.Unlock()
		if lb != nil {
			return record, lb, ls, nil
		}
	}
	body, size, err := s.openRevisionBody(ctx, record)
	if err != nil {
		return revision.RevisionRecord{}, nil, 0, err
	}
	return record, body, size, nil
}

func (s *revisionStore) openRevisionBodyDiskCached(ctx context.Context, record revision.RevisionRecord, bodyCacheKey string) (io.ReadCloser, int64, error) {
	lease, err := s.diskCache.acquire(ctx, "rev/"+bodyCacheKey, func(loadCtx context.Context, dir string) (*os.File, int64, error) {
		return s.openRevisionBodyIn(loadCtx, record, dir)
	})
	if err != nil {
		return nil, 0, err
	}
	info, statErr := lease.file.Stat()
	if statErr != nil {
		_ = lease.Close()
		return nil, 0, statErr
	}
	size := info.Size()
	if s.bodyCache != nil && size > 0 && size <= s.bodyCache.maxEntry {
		b, readErr := io.ReadAll(io.LimitReader(lease.file, size))
		if readErr == nil && int64(len(b)) == size {
			s.bodyCache.Put(bodyCacheKey, b)
			_ = lease.Close()
			return io.NopCloser(bytes.NewReader(b)), size, nil
		}
		if _, seekErr := lease.file.Seek(0, io.SeekStart); seekErr != nil {
			_ = lease.Close()
			return nil, 0, seekErr
		}
	}
	return &diskCacheReadCloser{lease: lease}, size, nil
}

func (s *revisionStore) metadata(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, error) {
	return s.readRecord(ctx, workspace, product, document, revisionID)
}

func (s *revisionStore) readRecord(ctx context.Context, workspace, product, document, revisionID string) (revision.RevisionRecord, error) {
	recCacheKey := workspace + "\x00" + product + "\x00" + document + "\x00" + revisionID
	if cached, ok := s.recordCache.Get(recCacheKey); ok {
		var record revision.RevisionRecord
		if json.Unmarshal(cached, &record) == nil && record.Workspace == workspace && record.Product == product && record.Document == document {
			return record, nil
		}
	}
	return s.recordFlight.Do(ctx, recCacheKey, func(flightCtx context.Context) (revision.RevisionRecord, error) {
		var record revision.RevisionRecord
		if cached, ok := s.recordCache.Get(recCacheKey); ok {
			if json.Unmarshal(cached, &record) == nil && record.Workspace == workspace && record.Product == product && record.Document == document {
				return record, nil
			}
		}
		rows, err := s.index.queryImmutable(flightCtx, `SELECT record FROM galpi_revision_history WHERE workspace=? AND product=? AND document=? AND revision=?`, workspace, product, document, revisionID)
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
		s.recordCache.Put(recCacheKey, []byte(raw))
		return record, nil
	})
}

func (s *revisionStore) Head(ctx context.Context, workspace, product, document string) (string, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM galpi_revision_head WHERE workspace=? AND product=? AND document=?`, Args: []any{workspace, product, document}, Consistency: s.index.readConsistency()})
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
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT document FROM galpi_revision_head WHERE workspace=? AND product=? ORDER BY document LIMIT 1001`, Args: []any{workspace, product}, Consistency: s.index.readConsistency()})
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
	id, record, body, _, err := s.OpenOperation(ctx, workspace, product, document, operation)
	if err != nil {
		return "", revision.RevisionRecord{}, nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	return id, record, data, err
}

func (s *revisionStore) OpenOperation(ctx context.Context, workspace, product, document, operation string) (string, revision.RevisionRecord, io.ReadCloser, int64, error) {
	id, record, err := s.operationRecord(ctx, workspace, product, document, operation)
	if !errors.Is(err, errRevisionNotFound) {
		if err != nil {
			return id, record, nil, 0, err
		}
		body, size, err := s.openRevisionBody(ctx, record)
		return id, record, body, size, err
	}
	flight := s.matchingFlight(revisionOperationKey{workspace, product, document, operation})
	if flight == nil {
		return id, record, nil, 0, err
	}
	defer s.releaseRecoveredFlight(flight)
	flight.mu.Lock()
	recoveryErr := s.recoverFlight(ctx, flight)
	flight.mu.Unlock()
	if recoveryErr != nil {
		return "", revision.RevisionRecord{}, nil, 0, recoveryErr
	}
	id, record, err = s.operationRecord(ctx, workspace, product, document, operation)
	if err != nil {
		return id, record, nil, 0, err
	}
	body, size, err := s.openRevisionBody(ctx, record)
	return id, record, body, size, err
}

func (s *revisionStore) operation(ctx context.Context, workspace, product, document, operation string) (string, revision.RevisionRecord, []byte, error) {
	id, record, err := s.operationRecord(ctx, workspace, product, document, operation)
	if err != nil {
		return id, record, nil, err
	}
	_, body, err := s.Read(ctx, workspace, product, document, id)
	return id, record, body, err
}

func (s *revisionStore) operationRecord(ctx context.Context, workspace, product, document, operation string) (string, revision.RevisionRecord, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: `SELECT revision FROM galpi_revision_history WHERE workspace=? AND product=? AND document=? AND operation=?`, Args: []any{workspace, product, document, operation}, Consistency: s.index.readConsistency()})
	if err != nil {
		return "", revision.RevisionRecord{}, fmt.Errorf("read revision operation: %w", err)
	}
	if len(rows.Rows) == 0 {
		return "", revision.RevisionRecord{}, errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		return "", revision.RevisionRecord{}, errors.New("invalid revision operation")
	}
	id, ok := rows.Rows[0][0].(string)
	if !ok {
		return "", revision.RevisionRecord{}, errors.New("invalid revision operation")
	}
	record, err := s.readRecord(ctx, workspace, product, document, id)
	return id, record, err
}

var _ revision.RevisionIndex = (*revisionStore)(nil)
