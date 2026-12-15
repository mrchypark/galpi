package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/mrchypark/galpi/internal/revision"
)

type revisionOperationKey struct {
	workspace string
	product   string
	document  string
	operation string
}

type revisionFlight struct {
	mu                   sync.Mutex
	users                int
	record               revision.RevisionRecord
	bodyHash             string
	uncertain            error
	pending              *pendingRevision
	pendingData          []byte
	pendingBeforeExecute bool
	pendingKnownNoop     bool
}

func revisionOperationFor(record revision.RevisionRecord) revisionOperationKey {
	return revisionOperationKey{record.Workspace, record.Product, record.Document, record.Operation}
}

func (s *revisionStore) flightFor(record revision.RevisionRecord, bodyHash string) (*revisionFlight, error) {
	key := revisionOperationFor(record)
	s.flightsMu.Lock()
	if s.flights == nil {
		s.flights = make(map[revisionOperationKey]*revisionFlight)
	}
	if flight := s.flights[key]; flight != nil {
		flight.users++
		s.flightsMu.Unlock()
		flight.mu.Lock()
		conflict := flight.bodyHash != "" && (flight.bodyHash != bodyHash || flight.record.Parent != record.Parent || flight.record.Action != record.Action || flight.record.Actor != record.Actor)
		flight.mu.Unlock()
		if conflict {
			s.releaseUnheldFlight(flight)
			return nil, errRevisionConflict
		}
		return flight, nil
	}
	flight := &revisionFlight{record: record, bodyHash: bodyHash, users: 1}
	s.flights[key] = flight
	s.flightsMu.Unlock()
	return flight, nil
}

func (s *revisionStore) retainFlight(pending pendingRevision, pendingData []byte, uncertain error) (*revisionFlight, error) {
	key := revisionOperationFor(pending.Record)
	s.flightsMu.Lock()
	if s.flights == nil {
		s.flights = make(map[revisionOperationKey]*revisionFlight)
	}
	if existing := s.flights[key]; existing != nil {
		existing.users++
		s.flightsMu.Unlock()
		existing.mu.Lock()
		matches := existing.pending != nil && existing.pending.Request.RequestID == pending.Request.RequestID
		existing.mu.Unlock()
		if !matches {
			s.releaseUnheldFlight(existing)
			return nil, errors.New("multiple unresolved revision mutations for operation")
		}
		return existing, nil
	}
	copy := pending
	flight := &revisionFlight{record: pending.Record, bodyHash: pending.Record.BodyHash, pending: &copy, pendingData: append([]byte(nil), pendingData...), uncertain: uncertain}
	s.flights[key] = flight
	s.flightsMu.Unlock()
	return flight, nil
}

func (s *revisionStore) matchingFlight(key revisionOperationKey) *revisionFlight {
	s.flightsMu.Lock()
	flight := s.flights[key]
	if flight != nil {
		flight.users++
	}
	s.flightsMu.Unlock()
	return flight
}

func (s *revisionStore) releaseFlight(flight *revisionFlight) {
	// The caller holds flight.mu.
	s.releaseFlightLocked(flight)
}

func (s *revisionStore) releaseFlightLocked(flight *revisionFlight) {
	if flight == nil {
		return
	}
	key := revisionOperationFor(flight.record)
	s.flightsMu.Lock()
	if flight.users > 0 {
		flight.users--
	}
	if flight.users == 0 && flight.uncertain == nil && s.flights[key] == flight {
		delete(s.flights, key)
	}
	s.flightsMu.Unlock()
}

func (s *revisionStore) releaseRecoveredFlight(flight *revisionFlight) {
	if flight == nil {
		return
	}
	flight.mu.Lock()
	defer flight.mu.Unlock()
	s.releaseFlightLocked(flight)
}

func (s *revisionStore) releaseUnheldFlight(flight *revisionFlight) {
	if flight == nil {
		return
	}
	s.flightsMu.Lock()
	if flight.users > 0 {
		flight.users--
	}
	s.flightsMu.Unlock()
}

func (s *revisionStore) recoverFlight(ctx context.Context, flight *revisionFlight) error {
	if flight.uncertain == nil {
		return nil
	}
	if flight.pending == nil {
		return errors.New("pending revision intent unavailable")
	}
	if flight.pendingBeforeExecute {
		data, err := marshalPendingRevision(*flight.pending)
		if err != nil {
			return err
		}
		if err := s.objects.PutIfAbsent(ctx, "pending/"+revisionHash([]byte(flight.pending.Request.RequestID)), data); err != nil {
			return err
		}
		if err := s.abandonLifecycle(ctx, *flight.pending); err != nil {
			return err
		}
		if err := s.retireUnreferencedRevision(ctx, *flight.pending); err != nil {
			return err
		}
		if err := s.markResolved(ctx, *flight.pending); err != nil {
			return err
		}
		flight.uncertain, flight.pending, flight.pendingBeforeExecute = nil, nil, false
		return nil
	}
	if flight.pendingKnownNoop {
		if err := s.retireUnreferencedRevision(ctx, *flight.pending); err != nil {
			return err
		}
		if err := s.markResolved(ctx, *flight.pending); err != nil {
			return err
		}
		flight.uncertain, flight.pending, flight.pendingKnownNoop = nil, nil, false
		return nil
	}
	key := revisionHash([]byte(flight.pending.Request.RequestID))
	expected, err := flight.expectedPendingData()
	if err != nil {
		return err
	}
	durable, err := s.objects.Get(ctx, "pending/"+key)
	if err != nil {
		digest, found, receiptErr := journalReceipt(ctx, s.index, "pending", key)
		if receiptErr == nil && found && digest == revisionHash(expected) {
			flight.uncertain, flight.pending = nil, nil
			return nil
		}
		return err
	}
	var durablePending pendingRevision
	if len(durable) > 64<<10 || decodePendingJSON(durable, &durablePending) != nil || string(durable) != string(expected) {
		return errors.New("durable pending revision is missing or mismatched")
	}
	if err := s.recoverItem(ctx, *flight.pending); err != nil {
		return err
	}
	flight.uncertain, flight.pending = nil, nil
	return nil
}

func (f *revisionFlight) expectedPendingData() ([]byte, error) {
	if len(f.pendingData) != 0 {
		return f.pendingData, nil
	}
	return marshalPendingRevision(*f.pending)
}

func marshalPendingRevision(pending pendingRevision) ([]byte, error) {
	return json.Marshal(pending)
}
