package events

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"sync"
	"time"
)

// ErrConflict indicates an event_id already exists with a different digest.
var ErrConflict = errors.New("event digest conflict")

const maxLastErrorBytes = 512

var (
	queryStringRe = regexp.MustCompile(`\?[^\s"'<>]+`)
	bearerRe      = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+`)
	authHeaderRe  = regexp.MustCompile(`(?i)\bauthorization:\s*[^\r\n,;]+`)
)

// Statement represents a parameterized SQL statement executed against the outbox store.
type Statement struct {
	SQL  string
	Args []any
}

// ExecResult reports the row count affected by a single SQL statement.
type ExecResult struct {
	RowsAffected int64
}

// SQLExecutor abstracts Rhiza/SQLite execution so internal/events stays DB-driver agnostic.
type SQLExecutor interface {
	Exec(ctx context.Context, stmts []Statement) ([]ExecResult, error)
	Query(ctx context.Context, sql string, args ...any) ([][]any, error)
}

// EventSink receives committed events published by RelayWorker.
type EventSink interface {
	Publish(ctx context.Context, events []EventRecord) error
}

// NoopSink discards published events (used for local dev/demo when no external sink is active).
type NoopSink struct{}

// Publish implements EventSink.
func (NoopSink) Publish(context.Context, []EventRecord) error { return nil }

// MemorySink is a thread-safe in-memory EventSink for tests and local verification.
type MemorySink struct {
	mu      sync.Mutex
	byID    map[string]EventRecord
	ordered []EventRecord
}

// NewMemorySink constructs an empty MemorySink.
func NewMemorySink() *MemorySink {
	return &MemorySink{byID: make(map[string]EventRecord)}
}

// Publish records events idempotently and returns ErrConflict on digest mismatch.
func (m *MemorySink) Publish(_ context.Context, events []EventRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range events {
		if existing, ok := m.byID[ev.EventID]; ok {
			if existing.Digest != ev.Digest {
				return fmt.Errorf("%w: event_id=%s", ErrConflict, ev.EventID)
			}
			continue
		}
		m.byID[ev.EventID] = ev
		m.ordered = append(m.ordered, ev)
	}
	return nil
}

// Events returns a snapshot of all published events in insertion order.
func (m *MemorySink) Events() []EventRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]EventRecord, len(m.ordered))
	copy(out, m.ordered)
	return out
}

// OutboxStore manages transactional outbox persistence and lease-based claiming.
type OutboxStore struct {
	exec SQLExecutor
}

// NewOutboxStore creates an OutboxStore backed by exec.
func NewOutboxStore(exec SQLExecutor) *OutboxStore {
	return &OutboxStore{exec: exec}
}

// BuildDomainGuardAndOutboxSQL prepares the domain-statement digest guard and the
// conditional outbox INSERT statement (only inserting when committedCond holds).
func (s *OutboxStore) BuildDomainGuardAndOutboxSQL(r EventRecord, committedCond string, committedArgs []any) (guardCond string, guardArgs []any, outboxStmt Statement, err error) {
	prep, err := Prepare(r)
	if err != nil {
		return "", nil, Statement{}, err
	}
	payload, err := json.Marshal(prep)
	if err != nil {
		return "", nil, Statement{}, err
	}
	nowStr := FormatTimestamp(prep.CreatedAt)
	guardCond = "NOT EXISTS (SELECT 1 FROM operable_outbox WHERE event_id=? AND digest<>?)"
	guardArgs = []any{prep.EventID, prep.Digest}
	whereClause := ""
	if committedCond != "" {
		whereClause = " WHERE " + committedCond
	}
	args := []any{
		prep.EventID,
		string(prep.Kind),
		prep.EventType,
		prep.WorkspaceID,
		prep.SourceRef.ResourceID,
		prep.OperationID,
		prep.Digest,
		string(payload),
		nowStr,
		nowStr,
	}
	args = append(args, committedArgs...)
	outboxStmt = Statement{
		SQL: `INSERT INTO operable_outbox(event_id,kind,event_type,workspace_id,resource_id,operation_id,digest,payload,status,attempts,locked_by,lease_until,next_retry_at,last_error,created_at,published_at)
SELECT ?,?,?,?,?,?,?,?,'pending',0,'','',?,'',?,''` + whereClause + ` ON CONFLICT(event_id) DO NOTHING`,
		Args: args,
	}
	return guardCond, guardArgs, outboxStmt, nil
}

// Record persists a standalone EventRecord into operable_outbox idempotently,
// returning ErrConflict if the same event_id already exists with a different digest.
func (s *OutboxStore) Record(ctx context.Context, r EventRecord) error {
	if s == nil || s.exec == nil {
		return errors.New("outbox store is not initialized")
	}
	prep, err := Prepare(r)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(prep)
	if err != nil {
		return err
	}
	nowStr := FormatTimestamp(prep.CreatedAt)
	res, err := s.exec.Exec(ctx, []Statement{{
		SQL: `INSERT INTO operable_outbox(event_id,kind,event_type,workspace_id,resource_id,operation_id,digest,payload,status,attempts,locked_by,lease_until,next_retry_at,last_error,created_at,published_at)
VALUES(?,?,?,?,?,?,?,?,'pending',0,'','',?,'',?,'') ON CONFLICT(event_id) DO NOTHING`,
		Args: []any{
			prep.EventID,
			string(prep.Kind),
			prep.EventType,
			prep.WorkspaceID,
			prep.SourceRef.ResourceID,
			prep.OperationID,
			prep.Digest,
			string(payload),
			nowStr,
			nowStr,
		},
	}})
	if err != nil {
		return err
	}
	if len(res) > 0 && res[0].RowsAffected > 0 {
		return nil
	}
	rows, err := s.exec.Query(ctx, `SELECT digest FROM operable_outbox WHERE event_id=?`, prep.EventID)
	if err != nil {
		return err
	}
	if len(rows) == 1 && len(rows[0]) == 1 {
		if existingDigest, ok := rows[0][0].(string); ok && existingDigest != prep.Digest {
			return fmt.Errorf("%w: event_id=%s", ErrConflict, prep.EventID)
		}
	}
	return nil
}

// ClaimBatch acquires exclusive leases for up to limit eligible pending events,
// claiming at most one row per non-empty (workspace_id, resource_id) and respecting
// per-resource ordering without letting dead_letter or empty resource_id block others.
func (s *OutboxStore) ClaimBatch(ctx context.Context, workerID string, limit int, now time.Time, leaseDuration time.Duration) ([]EventRecord, error) {
	if s == nil || s.exec == nil {
		return nil, errors.New("outbox store is not initialized")
	}
	if workerID == "" {
		return nil, errors.New("workerID is required")
	}
	if limit <= 0 {
		limit = 50
	}
	if leaseDuration <= 0 {
		leaseDuration = 30 * time.Second
	}
	nowStr := FormatTimestamp(now)
	leaseUntilStr := FormatTimestamp(now.Add(leaseDuration))

	// Select candidate rows in deterministic (created_at, event_id) order.
	rows, err := s.exec.Query(ctx, `SELECT event_id, workspace_id, resource_id, created_at, payload
FROM operable_outbox
WHERE status='pending' AND next_retry_at <= ? AND (lease_until = '' OR lease_until <= ?)
ORDER BY created_at ASC, event_id ASC
LIMIT ?`, nowStr, nowStr, limit*4)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}

	type candidate struct {
		eventID     string
		workspaceID string
		resourceID  string
		createdAt   string
		payload     string
	}
	seenResource := make(map[string]struct{})
	claimed := make([]EventRecord, 0, min(limit, len(rows)))

	for _, row := range rows {
		if len(claimed) >= limit {
			break
		}
		if len(row) < 5 {
			continue
		}
		c := candidate{
			eventID:     asString(row[0]),
			workspaceID: asString(row[1]),
			resourceID:  asString(row[2]),
			createdAt:   asString(row[3]),
			payload:     asString(row[4]),
		}
		if c.eventID == "" {
			continue
		}
		if c.resourceID != "" {
			rk := c.workspaceID + "\x00" + c.resourceID
			if _, ok := seenResource[rk]; ok {
				continue
			}
			// Ensure no earlier pending row exists for this same resource.
			earlier, err := s.exec.Query(ctx, `SELECT 1 FROM operable_outbox
WHERE workspace_id=? AND resource_id=? AND status='pending'
  AND (created_at < ? OR (created_at = ? AND event_id < ?))
LIMIT 1`, c.workspaceID, c.resourceID, c.createdAt, c.createdAt, c.eventID)
			if err != nil {
				return nil, err
			}
			if len(earlier) > 0 {
				continue
			}
			seenResource[rk] = struct{}{}
		}

		res, err := s.exec.Exec(ctx, []Statement{{
			SQL: `UPDATE operable_outbox SET locked_by=?, lease_until=?
WHERE event_id=? AND status='pending' AND next_retry_at <= ? AND (lease_until = '' OR lease_until <= ?)`,
			Args: []any{workerID, leaseUntilStr, c.eventID, nowStr, nowStr},
		}})
		if err != nil {
			return nil, err
		}
		if len(res) == 0 || res[0].RowsAffected == 0 {
			continue
		}
		var rec EventRecord
		if err := json.Unmarshal([]byte(c.payload), &rec); err != nil {
			return nil, fmt.Errorf("decode outbox payload %s: %w", c.eventID, err)
		}
		claimed = append(claimed, rec)
	}
	return claimed, nil
}

// MarkPublished marks a leased event as published, fenced on locked_by.
func (s *OutboxStore) MarkPublished(ctx context.Context, eventID, workerID string, at time.Time) error {
	if s == nil || s.exec == nil {
		return errors.New("outbox store is not initialized")
	}
	atStr := FormatTimestamp(at)
	_, err := s.exec.Exec(ctx, []Statement{{
		SQL: `UPDATE operable_outbox SET status='published', locked_by='', lease_until='', published_at=?
WHERE event_id=? AND locked_by=? AND status='pending'`,
		Args: []any{atStr, eventID, workerID},
	}})
	return err
}

// MarkRetryOrDeadLetter updates attempts, sanitized last_error, and status, fenced on locked_by.
func (s *OutboxStore) MarkRetryOrDeadLetter(ctx context.Context, eventID, workerID, errMsg string, nextRetryAt time.Time, deadLetter bool) error {
	if s == nil || s.exec == nil {
		return errors.New("outbox store is not initialized")
	}
	status := "pending"
	if deadLetter {
		status = "dead_letter"
	}
	_, err := s.exec.Exec(ctx, []Statement{{
		SQL: `UPDATE operable_outbox SET status=?, attempts=attempts+1, locked_by='', lease_until='', next_retry_at=?, last_error=?
WHERE event_id=? AND locked_by=? AND status='pending'`,
		Args: []any{status, FormatTimestamp(nextRetryAt), SanitizeError(errMsg), eventID, workerID},
	}})
	return err
}

// PrunePublished deletes published outbox rows older than before, bounded by limit.
func (s *OutboxStore) PrunePublished(ctx context.Context, before time.Time, limit int) (int64, error) {
	if s == nil || s.exec == nil {
		return 0, errors.New("outbox store is not initialized")
	}
	if limit <= 0 {
		limit = 500
	}
	res, err := s.exec.Exec(ctx, []Statement{{
		SQL: `DELETE FROM operable_outbox WHERE event_id IN (
SELECT event_id FROM operable_outbox WHERE status='published' AND published_at <> '' AND published_at < ? LIMIT ?
)`,
		Args: []any{FormatTimestamp(before), limit},
	}})
	if err != nil {
		return 0, err
	}
	if len(res) == 0 {
		return 0, nil
	}
	return res[0].RowsAffected, nil
}

// SanitizeError redacts query strings and bearer/authorization tokens and truncates to 512 bytes.
func SanitizeError(raw string) string {
	s := strings.TrimSpace(raw)
	s = bearerRe.ReplaceAllString(s, "Bearer [REDACTED]")
	s = authHeaderRe.ReplaceAllString(s, "Authorization: [REDACTED]")
	s = queryStringRe.ReplaceAllString(s, "?[REDACTED]")
	if len(s) > maxLastErrorBytes {
		s = s[:maxLastErrorBytes]
	}
	return s
}

// RelayConfig configures RelayWorker polling, leasing, retries, and TTL pruning.
type RelayConfig struct {
	PollInterval  time.Duration
	BatchSize     int
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
	MaxRetries    int
	PublishedTTL  time.Duration
	PruneBatch    int
}

// DefaultRelayConfig returns the Stage 1 defaults.
func DefaultRelayConfig() RelayConfig {
	return RelayConfig{
		PollInterval:  time.Second,
		BatchSize:     50,
		LeaseDuration: 30 * time.Second,
		BaseBackoff:   time.Second,
		MaxBackoff:    5 * time.Minute,
		MaxRetries:    10,
		PublishedTTL:  7 * 24 * time.Hour,
		PruneBatch:    500,
	}
}

// RelayWorker claims pending outbox rows and publishes them to an EventSink.
type RelayWorker struct {
	store    *OutboxStore
	sink     EventSink
	workerID string
	cfg      RelayConfig
}

// NewRelayWorker constructs a RelayWorker with DefaultRelayConfig if zero fields are provided.
func NewRelayWorker(store *OutboxStore, sink EventSink, workerID string, cfg RelayConfig) *RelayWorker {
	def := DefaultRelayConfig()
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = def.PollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = def.BatchSize
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = def.LeaseDuration
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = def.BaseBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = def.MaxBackoff
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = def.MaxRetries
	}
	if cfg.PublishedTTL <= 0 {
		cfg.PublishedTTL = def.PublishedTTL
	}
	if cfg.PruneBatch <= 0 {
		cfg.PruneBatch = def.PruneBatch
	}
	if workerID == "" {
		workerID = newWorkerID()
	}
	return &RelayWorker{store: store, sink: sink, workerID: workerID, cfg: cfg}
}

// Run polls and publishes until ctx is canceled.
func (w *RelayWorker) Run(ctx context.Context) error {
	if w == nil || w.store == nil || w.sink == nil {
		return errors.New("relay worker requires store and sink")
	}
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()
	for {
		if err := w.Step(ctx, time.Now().UTC()); err != nil && ctx.Err() == nil {
			// Continue polling on transient errors; Step records per-event failures.
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Step executes one claim-publish-prune cycle at timestamp now.
func (w *RelayWorker) Step(ctx context.Context, now time.Time) error {
	now = now.UTC()
	batch, err := w.store.ClaimBatch(ctx, w.workerID, w.cfg.BatchSize, now, w.cfg.LeaseDuration)
	if err != nil {
		return err
	}
	if len(batch) > 0 {
		if err := w.sink.Publish(ctx, batch); err == nil {
			for _, ev := range batch {
				if mErr := w.store.MarkPublished(ctx, ev.EventID, w.workerID, now); mErr != nil {
					return mErr
				}
			}
		} else {
			// Fall back to per-event publishing so one bad item does not poison the batch.
			for _, ev := range batch {
				if singleErr := w.sink.Publish(ctx, []EventRecord{ev}); singleErr == nil {
					if mErr := w.store.MarkPublished(ctx, ev.EventID, w.workerID, now); mErr != nil {
						return mErr
					}
				} else {
					if rErr := w.recordFailure(ctx, ev.EventID, singleErr.Error(), now); rErr != nil {
						return rErr
					}
				}
			}
		}
	}
	if w.cfg.PublishedTTL > 0 {
		if _, err := w.store.PrunePublished(ctx, now.Add(-w.cfg.PublishedTTL), w.cfg.PruneBatch); err != nil {
			return err
		}
	}
	return nil
}

func (w *RelayWorker) recordFailure(ctx context.Context, eventID, errMsg string, now time.Time) error {
	rows, err := w.store.exec.Query(ctx, `SELECT attempts FROM operable_outbox WHERE event_id=?`, eventID)
	if err != nil {
		return err
	}
	attempts := 0
	if len(rows) == 1 && len(rows[0]) == 1 {
		attempts = asInt(rows[0][0])
	}
	nextAttempt := attempts + 1
	deadLetter := nextAttempt >= w.cfg.MaxRetries
	backoff := w.computeBackoff(attempts)
	return w.store.MarkRetryOrDeadLetter(ctx, eventID, w.workerID, errMsg, now.Add(backoff), deadLetter)
}

func (w *RelayWorker) computeBackoff(attempts int) time.Duration {
	if attempts < 0 {
		attempts = 0
	}
	d := w.cfg.BaseBackoff
	for i := 0; i < attempts && d < w.cfg.MaxBackoff; i++ {
		d *= 2
		if d > w.cfg.MaxBackoff {
			d = w.cfg.MaxBackoff
		}
	}
	// Apply ±20% jitter using crypto/rand.
	jitterRange := int64(d) / 5
	if jitterRange <= 0 {
		return d
	}
	n, err := rand.Int(rand.Reader, big.NewInt(jitterRange*2+1))
	if err != nil {
		return d
	}
	offset := n.Int64() - jitterRange
	return d + time.Duration(offset)
}

func newWorkerID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "worker-" + hex.EncodeToString(b[:])
}

func asString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func asInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}
