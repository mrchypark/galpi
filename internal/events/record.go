package events

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// TimestampLayout is the fixed-width UTC timestamp layout used for SQLite TEXT
// columns so lexicographical ordering matches chronological ordering.
const TimestampLayout = "2006-01-02T15:04:05.000000000Z"

const maxSummaryDetailBytes = 256

// EventKind classifies an event as a committed domain transition or audit evidence.
type EventKind string

const (
	KindDomain EventKind = "domain"
	KindAudit  EventKind = "audit"
)

// EventOutcome captures the confirmed result of an operation or attempt.
type EventOutcome string

const (
	OutcomeCommitted EventOutcome = "committed"
	OutcomeDenied    EventOutcome = "denied"
	OutcomeFailed    EventOutcome = "failed"
	OutcomeUnknown   EventOutcome = "unknown"
)

// SourceRef identifies the authoritative source object without duplicating its body.
type SourceRef struct {
	Provider     string `json:"provider"`
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id"`
	Version      string `json:"version,omitempty"`
	Digest       string `json:"digest,omitempty"`
	ReceiptID    string `json:"receipt_id,omitempty"`
}

// Causation links an event to the request, attempt, or prior event that triggered it.
type Causation struct {
	Source    string `json:"source"`
	AttemptID string `json:"attempt_id,omitempty"`
	EventID   string `json:"event_id,omitempty"`
}

// EventSummary holds bounded, allowlisted summary metadata without secrets or raw bodies.
type EventSummary struct {
	ReasonCode string `json:"reason_code,omitempty"`
	FromState  string `json:"from_state,omitempty"`
	ToState    string `json:"to_state,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

// EventRecord is the unified envelope for domain events and audit evidence.
type EventRecord struct {
	EventID     string        `json:"event_id"`
	Kind        EventKind     `json:"kind"`
	EventType   string        `json:"event_type"`
	Phase       string        `json:"phase"`
	Outcome     EventOutcome  `json:"outcome"`
	OrgID       string        `json:"org_id"`
	WorkspaceID string        `json:"workspace_id"`
	Actor       string        `json:"actor"`
	Action      string        `json:"action"`
	OperationID string        `json:"operation_id"`
	Causation   Causation     `json:"causation"`
	SourceRef   SourceRef     `json:"source_ref"`
	Summary     *EventSummary `json:"summary,omitempty"`
	Digest      string        `json:"digest"`
	CreatedAt   time.Time     `json:"created_at"`
}

// FormatTimestamp formats t in fixed-width UTC layout for SQLite TEXT comparisons.
func FormatTimestamp(t time.Time) string {
	return t.UTC().Format(TimestampLayout)
}

// ParseTimestamp parses a fixed-width UTC timestamp string.
func ParseTimestamp(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, errors.New("empty timestamp")
	}
	t, err := time.Parse(TimestampLayout, raw)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse timestamp %q: %w", raw, err)
	}
	return t.UTC(), nil
}

// ComputeEventID deterministically hashes the 6 identity fields as a canonical JSON array.
func ComputeEventID(r EventRecord) (string, error) {
	if r.OperationID == "" {
		return "", errors.New("operation_id is required to compute event_id")
	}
	if r.EventType == "" || r.Phase == "" {
		return "", errors.New("event_type and phase are required to compute event_id")
	}
	raw, err := json.Marshal([]string{
		r.OrgID,
		r.WorkspaceID,
		r.OperationID,
		r.EventType,
		r.Phase,
		r.Causation.AttemptID,
	})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type canonicalDigestPayload struct {
	Kind        EventKind     `json:"kind"`
	EventType   string        `json:"event_type"`
	Phase       string        `json:"phase"`
	Outcome     EventOutcome  `json:"outcome"`
	OrgID       string        `json:"org_id"`
	WorkspaceID string        `json:"workspace_id"`
	Actor       string        `json:"actor"`
	Action      string        `json:"action"`
	OperationID string        `json:"operation_id"`
	Causation   Causation     `json:"causation"`
	SourceRef   SourceRef     `json:"source_ref"`
	Summary     *EventSummary `json:"summary,omitempty"`
}

// ComputeDigest hashes the 12 immutable EventRecord fields (excluding CreatedAt, EventID, and Digest).
func ComputeDigest(r EventRecord) (string, error) {
	if r.OperationID == "" {
		return "", errors.New("operation_id is required to compute digest")
	}
	payload := canonicalDigestPayload{
		Kind:        r.Kind,
		EventType:   r.EventType,
		Phase:       r.Phase,
		Outcome:     r.Outcome,
		OrgID:       r.OrgID,
		WorkspaceID: r.WorkspaceID,
		Actor:       r.Actor,
		Action:      r.Action,
		OperationID: r.OperationID,
		Causation:   r.Causation,
		SourceRef:   r.SourceRef,
		Summary:     sanitizeSummary(r.Summary),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Prepare normalizes CreatedAt, bounds Summary.Detail, and populates EventID and Digest.
func Prepare(r EventRecord) (EventRecord, error) {
	if r.Kind != KindDomain && r.Kind != KindAudit {
		return EventRecord{}, fmt.Errorf("invalid event kind %q", r.Kind)
	}
	if r.Outcome == "" {
		return EventRecord{}, errors.New("outcome is required")
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Now().UTC()
	} else {
		r.CreatedAt = r.CreatedAt.UTC()
	}
	r.Summary = sanitizeSummary(r.Summary)

	eventID, err := ComputeEventID(r)
	if err != nil {
		return EventRecord{}, err
	}
	digest, err := ComputeDigest(r)
	if err != nil {
		return EventRecord{}, err
	}
	r.EventID = eventID
	r.Digest = digest
	return r, nil
}

func sanitizeSummary(s *EventSummary) *EventSummary {
	if s == nil {
		return nil
	}
	cp := *s
	if len(cp.Detail) > maxSummaryDetailBytes {
		cp.Detail = cp.Detail[:maxSummaryDetailBytes]
	}
	return &cp
}

type causationKey struct{}

type causationValue struct {
	attemptID string
	eventID   string
}

// WithCausation attaches attempt and triggering event IDs to ctx.
func WithCausation(ctx context.Context, attemptID, eventID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, causationKey{}, causationValue{
		attemptID: attemptID,
		eventID:   eventID,
	})
}

// CausationFromContext extracts attempt and triggering event IDs from ctx.
func CausationFromContext(ctx context.Context) (attemptID, eventID string) {
	if ctx == nil {
		return "", ""
	}
	v, ok := ctx.Value(causationKey{}).(causationValue)
	if !ok {
		return "", ""
	}
	return v.attemptID, v.eventID
}
