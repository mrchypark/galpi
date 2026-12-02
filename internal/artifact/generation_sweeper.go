package artifact

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
)

const (
	generationSweepWindow    int64         = 2
	generationSweepRetention time.Duration = 6 * time.Hour
)
const generationSweepCursorPrefix = "generation-sweep-v1:"

type generationSweepSnapshot struct {
	Generation int64
	Referenced bool
}

// generationSweepState is the authoritative Rhiza boundary. Snapshot reads
// the generation and treats protected bodies or committed history as
// referenced. A negative result is safe only after the key's generation has
// expired and writers enforce the same generation guard.
type generationSweepState interface {
	Snapshot(context.Context, string) (generationSweepSnapshot, error)
	Snapshots(context.Context, []string) (map[string]generationSweepSnapshot, error)
	AdvanceIfCurrent(context.Context, string, int64) (bool, error)
}

type generationSweepSource interface {
	ListBodyMetadata(context.Context, string, int) ([]revisionBodyMetadata, string, error)
}
type generationSweepDelete interface {
	Delete(context.Context, string) error
}

// generationSweepObservation supplies only provider-issued observation time.
// A missing, conflicted, or unconfirmed provider CAS must return an error.
type generationSweepObservation interface {
	Mature(context.Context, string, time.Duration) (bool, error)
}

// GenerationRecoveryCheck must prove that deleting one body preserves every
// retained recovery point. An error blocks deletion. It has no archive-capture
// or writer-fence requirement.
type GenerationRecoveryCheck func(context.Context, string) error

var errGenerationRecoveryProtected = errors.New("generation body is protected for recovery")

type generationSweeper struct {
	source      generationSweepSource
	objects     generationSweepDelete
	state       generationSweepState
	observation generationSweepObservation
	recovery    GenerationRecoveryCheck
}
type generationSweepResult struct {
	NextCursor string
	Deleted    int
	Advanced   bool
}

func newGenerationSweeper(source generationSweepSource, objects generationSweepDelete, state generationSweepState, observation generationSweepObservation, recovery GenerationRecoveryCheck) (*generationSweeper, error) {
	if source == nil || objects == nil || state == nil || observation == nil || recovery == nil {
		return nil, errors.New("generation sweeper requires source, object store, state, observation, and recovery check")
	}
	return &generationSweeper{source: source, objects: objects, state: state, observation: observation, recovery: recovery}, nil
}

// Sweep handles one external-provider page. Its returned cursor carries a
// bounded cycle flag. The final page advances at most once when any page in
// the cycle required advancement. A restart loses that liveness hint only.
// It never uses mutable body LastModified as age evidence.
func (s *generationSweeper) Sweep(ctx context.Context, cursor string, limit int) (generationSweepResult, error) {
	if s == nil || s.source == nil || s.objects == nil || s.state == nil || s.observation == nil || s.recovery == nil || limit < 1 || limit > revisionBodyMetadataPageMaximum {
		return generationSweepResult{}, errors.New("invalid generation sweeper")
	}
	providerCursor, advanceNeeded, expectedGeneration, err := decodeGenerationSweepCursor(cursor)
	if err != nil {
		return generationSweepResult{}, err
	}
	listed, next, err := s.source.ListBodyMetadata(ctx, providerCursor, limit)
	if err != nil {
		return generationSweepResult{}, fmt.Errorf("list Enroute generation bodies: %w", err)
	}
	keys := make([]string, 0, len(listed))
	for _, object := range listed {
		keys = append(keys, object.Key)
	}
	snapshots, err := s.state.Snapshots(ctx, keys)
	if err != nil {
		return generationSweepResult{}, fmt.Errorf("snapshot generation references: %w", err)
	}
	result := generationSweepResult{}
	ready := make([]revisionBodyMetadata, 0, len(listed))
	for _, object := range listed {
		generation, ok := revisionBodyGeneration(object.Key)
		if !ok {
			return result, errors.New("invalid Enroute generation body key")
		}
		snapshot, ok := snapshots[object.Key]
		if !ok {
			return result, errors.New("missing generation snapshot")
		}
		if snapshot.Generation < 0 {
			return result, errors.New("invalid generation snapshot")
		}
		if snapshot.Referenced {
			continue
		}
		if generation > snapshot.Generation || !generationSweepOldEnough(generation, snapshot.Generation) {
			if !advanceNeeded {
				expectedGeneration = snapshot.Generation
			}
			advanceNeeded = true
			continue
		}
		mature, err := s.observation.Mature(ctx, object.Key, generationSweepRetention)
		if err != nil {
			return result, fmt.Errorf("observe unreferenced generation body: %w", err)
		}
		if !mature {
			continue
		}
		// The generation was retired before this authoritative marker read.
		if err := s.recovery(ctx, object.Key); err != nil {
			if errors.Is(err, errGenerationRecoveryProtected) {
				continue
			}
			return result, fmt.Errorf("generation body is not safe for recovery deletion: %w", err)
		}
		ready = append(ready, object)
	}
	if len(ready) > 0 {
		readyKeys := make([]string, 0, len(ready))
		for _, object := range ready {
			readyKeys = append(readyKeys, object.Key)
		}
		freshSnapshots, err := s.state.Snapshots(ctx, readyKeys)
		if err != nil {
			return result, fmt.Errorf("refresh generation references: %w", err)
		}
		for _, object := range ready {
			generation, _ := revisionBodyGeneration(object.Key)
			fresh, ok := freshSnapshots[object.Key]
			if !ok {
				return result, errors.New("missing refreshed generation snapshot")
			}
			if fresh.Referenced || !generationSweepOldEnough(generation, fresh.Generation) {
				continue
			}
			if err := s.objects.Delete(ctx, object.Key); err != nil {
				return result, fmt.Errorf("delete unreferenced generation body: %w", err)
			}
			result.Deleted++
		}
	}
	if next != "" {
		result.NextCursor, err = encodeGenerationSweepCursor(next, advanceNeeded, expectedGeneration)
		if err != nil {
			return result, err
		}
		return result, nil
	}
	if advanceNeeded {
		result.Advanced, err = s.advance(ctx, expectedGeneration)
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

type generationSweepCursor struct {
	Cursor             string
	AdvanceNeeded      bool
	ExpectedGeneration int64
}

func encodeGenerationSweepCursor(cursor string, advanceNeeded bool, expectedGeneration int64) (string, error) {
	if cursor == "" {
		return "", errors.New("empty provider cursor")
	}
	body, err := json.Marshal(generationSweepCursor{Cursor: cursor, AdvanceNeeded: advanceNeeded, ExpectedGeneration: expectedGeneration})
	if err != nil {
		return "", err
	}
	return generationSweepCursorPrefix + base64.RawURLEncoding.EncodeToString(body), nil
}
func decodeGenerationSweepCursor(cursor string) (string, bool, int64, error) {
	if cursor == "" {
		return "", false, 0, nil
	}
	if !strings.HasPrefix(cursor, generationSweepCursorPrefix) {
		return cursor, false, 0, nil
	}
	body, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(cursor, generationSweepCursorPrefix))
	if err != nil {
		return "", false, 0, errors.New("invalid generation sweep cursor")
	}
	var value generationSweepCursor
	if json.Unmarshal(body, &value) != nil || value.Cursor == "" || value.ExpectedGeneration < 0 {
		return "", false, 0, errors.New("invalid generation sweep cursor")
	}
	return value.Cursor, value.AdvanceNeeded, value.ExpectedGeneration, nil
}

func generationSweepOldEnough(generation, current int64) bool {
	return generation >= 0 && current >= generationSweepWindow && generation < current-generationSweepWindow
}
func (s *generationSweeper) advance(ctx context.Context, expected int64) (bool, error) {
	id, err := generationSweepRequestID()
	if err != nil {
		return false, err
	}
	advanced, err := s.state.AdvanceIfCurrent(ctx, id, expected)
	if err != nil {
		return false, fmt.Errorf("advance generation sweep: %w", err)
	}
	return advanced, nil
}
func generationSweepRequestID() (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", fmt.Errorf("generate generation sweep request ID: %w", err)
	}
	return "generation-sweep-" + hex.EncodeToString(nonce[:]), nil
}

// providerGenerationSweepObservation creates one provider-CAS observation
// object per nonce-bearing body key. The opener must return a distinct helper
// store for that key. Its timestamps come only from sweepObservationStore.
type providerGenerationSweepObservation struct {
	open func(string) (*sweepObservationStore, error)
}
type providerGenerationSweepRecord struct {
	Key             string
	FirstObservedAt time.Time
	Mature          bool
}

func (o providerGenerationSweepObservation) Mature(ctx context.Context, key string, retention time.Duration) (bool, error) {
	if o.open == nil || retention <= 0 {
		return false, errors.New("invalid provider generation observation")
	}
	store, err := o.open(key)
	if err != nil {
		return false, err
	}
	current, err := store.Load(ctx)
	if errors.Is(err, errSweepObservationNotFound) {
		created, err := store.CompareAndSwap(ctx, "", generationSweepObservationBody(providerGenerationSweepRecord{Key: key}))
		if err != nil {
			return false, err
		}
		_, err = store.CompareAndSwap(ctx, created.Token, generationSweepObservationBody(providerGenerationSweepRecord{Key: key, FirstObservedAt: created.ModifiedAt}))
		return false, err
	}
	if err != nil {
		return false, err
	}
	var record providerGenerationSweepRecord
	if json.Unmarshal(current.Body, &record) != nil || record.Key != key {
		return false, errors.New("invalid provider generation observation")
	}
	if record.FirstObservedAt.IsZero() {
		record.FirstObservedAt = current.ModifiedAt
		_, err := store.CompareAndSwap(ctx, current.Token, generationSweepObservationBody(record))
		return false, err
	}
	if record.Mature {
		return true, nil
	}
	next, err := store.CompareAndSwap(ctx, current.Token, generationSweepObservationBody(record))
	if err != nil {
		return false, err
	}
	if next.ModifiedAt.Sub(record.FirstObservedAt) < retention {
		return false, nil
	}
	record.Mature = true
	_, err = store.CompareAndSwap(ctx, next.Token, generationSweepObservationBody(record))
	return err == nil, err
}
func generationSweepObservationBody(record providerGenerationSweepRecord) []byte {
	body, _ := json.Marshal(record)
	return body
}

// rhizaGenerationSweepState checks each candidate against committed history.
type rhizaGenerationSweepState struct {
	index     *rhizaStore
	protector generationBodyProtector
}

func newRhizaGenerationSweepState(index *rhizaStore) (*rhizaGenerationSweepState, error) {
	if index == nil || index.db == nil {
		return nil, errors.New("generation sweeper requires an open Rhiza store")
	}
	return &rhizaGenerationSweepState{index: index}, nil
}
func (s *rhizaGenerationSweepState) Snapshot(ctx context.Context, key string) (generationSweepSnapshot, error) {
	snapshots, err := s.Snapshots(ctx, []string{key})
	if err != nil {
		return generationSweepSnapshot{}, err
	}
	return snapshots[key], nil
}
func (s *rhizaGenerationSweepState) Snapshots(ctx context.Context, keys []string) (map[string]generationSweepSnapshot, error) {
	if s == nil || s.index == nil || s.index.db == nil {
		return nil, errors.New("generation sweep state is unavailable")
	}
	result := make(map[string]generationSweepSnapshot, len(keys))
	for _, key := range keys {
		if _, ok := revisionBodyGeneration(key); !ok {
			return nil, errors.New("invalid Enroute generation body key")
		}
	}
	if len(keys) == 0 {
		return result, nil
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{SQL: "SELECT generation FROM galpi_upload_generation WHERE id=1", Consistency: s.index.readConsistency()})
	if err != nil || len(rows.Rows) != 1 || len(rows.Rows[0]) != 1 {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("invalid generation snapshot")
	}
	generation, ok := rows.Rows[0][0].(int64)
	if !ok || generation < 0 {
		return nil, errors.New("invalid generation snapshot")
	}
	unprotected := make([]string, 0, len(keys))
	for _, key := range keys {
		if s.protector != nil {
			// A positive result avoids scanning history. An absence here does not
			// authorize deletion; the collector reads it again after retirement.
			protected, err := s.protector.GenerationBodyProtected(ctx, key)
			if err != nil {
				return nil, err
			}
			if protected {
				result[key] = generationSweepSnapshot{Generation: generation, Referenced: true}
				continue
			}
		}
		unprotected = append(unprotected, key)
	}
	if len(unprotected) == 0 {
		return result, nil
	}
	references, err := (&revisionStore{index: s.index}).committedGenerationReferences(ctx, unprotected)
	if err != nil {
		return nil, err
	}
	for _, key := range unprotected {
		result[key] = generationSweepSnapshot{Generation: generation, Referenced: references[key]}
	}
	return result, nil
}
func (s *rhizaGenerationSweepState) AdvanceIfCurrent(ctx context.Context, requestID string, expected int64) (bool, error) {
	if s == nil || s.index == nil {
		return false, errors.New("generation sweep state is unavailable")
	}
	return (&uploadGenerationStore{index: s.index}).AdvanceIfCurrent(ctx, requestID, expected)
}
