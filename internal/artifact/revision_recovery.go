package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/mrchypark/galpi/internal/events"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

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
		if key == journalFenceKey || key == bodyKeyFenceKey || key == releaseLedgerFenceKey {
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
	type durablePendingRevision struct {
		pending pendingRevision
		data    []byte
	}
	var own []durablePendingRevision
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
			own = append(own, durablePendingRevision{pending: item, data: data})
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

	var recoveryErr error
	for _, item := range own {
		flight, err := s.retainFlight(item.pending, item.data, errors.New("revision durability is uncertain"))
		if err != nil {
			return err
		}
		flight.mu.Lock()
		err = s.recoverFlight(ctx, flight)
		flight.mu.Unlock()
		s.releaseRecoveredFlight(flight)
		if err != nil && recoveryErr == nil {
			recoveryErr = err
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
	return recoveryErr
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
	if err := s.verifyRevisionObject(ctx, bodyKey, pending.Record.BodyHash); err != nil {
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
		if err := s.verifyRevisionObject(ctx, bodyKey, pending.Record.BodyHash); err != nil {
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
		if !s.index.reconfiguration {
			return errors.New("peer recovery requires Rhiza reconfiguration support")
		}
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
		flight, err := s.retainFlight(item, data, errors.New("revision durability is uncertain"))
		if err != nil {
			return err
		}
		flight.mu.Lock()
		err = s.recoverFlight(ctx, flight)
		flight.mu.Unlock()
		s.releaseRecoveredFlight(flight)
		if err != nil {
			return err
		}
	}
	return nil
}
