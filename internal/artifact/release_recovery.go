package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/network"
)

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
		if len(data) > 64<<10 || decodePendingJSON(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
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
		if len(data) > 64<<10 || decodePendingJSON(data, &item) != nil || revisionHash([]byte(item.Request.RequestID)) != key {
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
	if decodePendingJSON(data, &durable) != nil || !samePendingArtifactRelease(durable, *s.pending) {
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
