package events

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestComputeEventIDDeterministicAndSafe(t *testing.T) {
	base := EventRecord{
		Kind:        KindDomain,
		EventType:   "knowledge.binding.written",
		Phase:       "committed",
		Outcome:     OutcomeCommitted,
		OrgID:       "org-1",
		WorkspaceID: "ws-1",
		OperationID: "op-1",
		Causation:   Causation{Source: "http", AttemptID: "att-1"},
	}
	id1, err := ComputeEventID(base)
	if err != nil {
		t.Fatalf("ComputeEventID failed: %v", err)
	}
	if len(id1) != 64 {
		t.Fatalf("expected 64-char hex event_id, got %d (%q)", len(id1), id1)
	}

	// Delimiter-injection check: shifting newline between fields must not collide.
	shifted := base
	shifted.OrgID = "org-1\nws-1"
	shifted.WorkspaceID = ""
	id2, err := ComputeEventID(shifted)
	if err != nil {
		t.Fatalf("ComputeEventID shifted failed: %v", err)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct event_ids for different field boundaries")
	}

	// Empty OperationID must error.
	emptyOp := base
	emptyOp.OperationID = ""
	if _, err := ComputeEventID(emptyOp); err == nil {
		t.Fatalf("expected error for empty OperationID")
	}
}

func TestComputeDigestIgnoresCreatedAtAndSanitizesSummary(t *testing.T) {
	t1 := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)

	r1 := EventRecord{
		Kind:        KindDomain,
		EventType:   "revision.appended",
		Phase:       "committed",
		Outcome:     OutcomeCommitted,
		WorkspaceID: "ws-1",
		Actor:       "user-1",
		Action:      "operable.revision.append",
		OperationID: "op-1",
		Causation:   Causation{Source: "http", AttemptID: "att-1"},
		SourceRef:   SourceRef{Provider: "operable", ResourceType: "revision", ResourceID: "doc-1", Version: "rev-1"},
		Summary:     &EventSummary{Detail: strings.Repeat("a", 300)},
		CreatedAt:   t1,
	}
	r2 := r1
	r2.CreatedAt = t2

	prep1, err := Prepare(r1)
	if err != nil {
		t.Fatalf("Prepare r1 failed: %v", err)
	}
	prep2, err := Prepare(r2)
	if err != nil {
		t.Fatalf("Prepare r2 failed: %v", err)
	}
	if prep1.EventID != prep2.EventID {
		t.Fatalf("expected identical EventID across CreatedAt changes")
	}
	if prep1.Digest != prep2.Digest {
		t.Fatalf("expected identical Digest across CreatedAt changes: %s vs %s", prep1.Digest, prep2.Digest)
	}
	if len(prep1.Summary.Detail) != maxSummaryDetailBytes {
		t.Fatalf("expected Summary.Detail truncated to %d, got %d", maxSummaryDetailBytes, len(prep1.Summary.Detail))
	}
}

func TestFormatAndParseTimestampFixedWidth(t *testing.T) {
	exact := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	frac := time.Date(2026, 11, 18, 12, 0, 0, 999999999, time.UTC)

	sExact := FormatTimestamp(exact)
	sFrac := FormatTimestamp(frac)
	if len(sExact) != len(TimestampLayout) || len(sFrac) != len(TimestampLayout) {
		t.Fatalf("expected fixed-width timestamps, got %q and %q", sExact, sFrac)
	}
	if !(sExact < sFrac) {
		t.Fatalf("expected %q < %q lexicographically", sExact, sFrac)
	}
	parsed, err := ParseTimestamp(sFrac)
	if err != nil || !parsed.Equal(frac) {
		t.Fatalf("ParseTimestamp mismatch: got %v, err=%v", parsed, err)
	}
}

func TestCausationContextRoundTrip(t *testing.T) {
	ctx := WithCausation(context.Background(), "att-123", "ev-456")
	att, ev := CausationFromContext(ctx)
	if att != "att-123" || ev != "ev-456" {
		t.Fatalf("unexpected causation from context: att=%q ev=%q", att, ev)
	}
	att0, ev0 := CausationFromContext(context.Background())
	if att0 != "" || ev0 != "" {
		t.Fatalf("expected empty causation on bare context")
	}
}
