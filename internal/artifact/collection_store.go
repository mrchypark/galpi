package artifact

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza"
)

// ArtifactCollectionView describes a registered collection's configuration.
type ArtifactCollectionView struct {
	Workspace   string `json:"workspace"`
	Collection  string `json:"collection"`
	BlobEnabled bool   `json:"blob_enabled"`
	CreatedAt   string `json:"created_at,omitempty"`
	UpdatedAt   string `json:"updated_at,omitempty"`
}

// ArtifactCollectionListPage is a cursor-paginated list of registered collections.
type ArtifactCollectionListPage struct {
	Collections []ArtifactCollectionView `json:"collections"`
	NextCursor  string                   `json:"next_cursor,omitempty"`
}

type collectionCacheEntry struct {
	found bool
	view  ArtifactCollectionView
}

// artifactCollectionStore persists explicit collection settings (such as
// blob_enabled) in Rhiza SQLite. Unregistered collections default to
// blob_enabled=false so existing artifact paths stay backward compatible.
const maxCollectionCacheEntries = 4096

type artifactCollectionStore struct {
	index       *rhizaStore
	schemaMu    sync.Mutex
	schemaReady atomic.Bool
	cacheMu     sync.RWMutex
	cacheEpoch  uint64
	cache       map[string]collectionCacheEntry
	getFlight   singleflightGroup[ArtifactCollectionView]
	watchOnce   sync.Once
	watchActive atomic.Bool
}

func newArtifactCollectionStore(ctx context.Context, index *rhizaStore) (*artifactCollectionStore, error) {
	if index == nil || index.db == nil {
		return nil, errors.New("rhiza store is required")
	}
	s := &artifactCollectionStore{
		index: index,
		cache: make(map[string]collectionCacheEntry),
	}
	if err := s.ensureSchema(ctx); err != nil {
		return nil, err
	}
	s.startWatch()
	return s, nil
}

func (s *artifactCollectionStore) startWatch() {
	s.watchOnce.Do(func() {
		ch, _, err := s.index.WatchTables("galpi_collection")
		if err != nil {
			return
		}
		s.watchActive.Store(true)
		go func() {
			for range ch {
				s.invalidateCache()
			}
			s.watchActive.Store(false)
			s.invalidateCache()
		}()
	})
}

func (s *artifactCollectionStore) invalidateCache() {
	s.cacheMu.Lock()
	s.cacheEpoch++
	clear(s.cache)
	s.cacheMu.Unlock()
}

func (s *artifactCollectionStore) localCacheEnabled() bool {
	return s.index != nil && s.index.local && s.watchActive.Load()
}

func (s *artifactCollectionStore) putCache(key string, epoch uint64, v ArtifactCollectionView) {
	if !s.localCacheEnabled() {
		return
	}
	s.cacheMu.Lock()
	if s.cacheEpoch == epoch {
		if len(s.cache) >= maxCollectionCacheEntries {
			clear(s.cache)
		}
		s.cache[key] = collectionCacheEntry{found: true, view: v}
	}
	s.cacheMu.Unlock()
}

func collectionCacheKey(workspace, collection string) string {
	return workspace + "\x00" + collection
}

func (s *artifactCollectionStore) ensureSchema(ctx context.Context) error {
	if s.schemaReady.Load() {
		return nil
	}
	s.schemaMu.Lock()
	defer s.schemaMu.Unlock()
	if s.schemaReady.Load() {
		return nil
	}
	if ok, err := s.index.hasSchemaObjects(ctx, "galpi_collection"); err == nil && ok {
		s.schemaReady.Store(true)
		return nil
	}
	res, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("collection-schema", "v1"),
		SQL: `CREATE TABLE IF NOT EXISTS galpi_collection (
			workspace TEXT NOT NULL,
			collection TEXT NOT NULL,
			blob_enabled INTEGER NOT NULL DEFAULT 0 CHECK(blob_enabled IN (0, 1)),
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL,
			PRIMARY KEY(workspace, collection)
		)`,
	})
	if err != nil {
		return fmt.Errorf("initialize collection store: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return fmt.Errorf("initialize collection store: mutation status %q", res.Status)
	}
	s.schemaReady.Store(true)
	return nil
}

func (s *artifactCollectionStore) UpsertCollection(ctx context.Context, workspace, collection string, blobEnabled bool) (ArtifactCollectionView, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) {
		return ArtifactCollectionView{}, errors.New("invalid artifact collection scope")
	}
	if err := s.ensureSchema(ctx); err != nil {
		return ArtifactCollectionView{}, err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	flag := 0
	if blobEnabled {
		flag = 1
	}
	res, err := s.index.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: rhizaRequestID("collection-upsert", workspace+"-"+collection),
		SQL: `INSERT INTO galpi_collection(workspace, collection, blob_enabled, created_at, updated_at)
			VALUES(?, ?, ?, ?, ?)
			ON CONFLICT(workspace, collection) DO UPDATE SET
				blob_enabled = excluded.blob_enabled,
				updated_at = excluded.updated_at`,
		Args: []any{workspace, collection, flag, now, now},
	})
	if err != nil {
		return ArtifactCollectionView{}, fmt.Errorf("upsert collection: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return ArtifactCollectionView{}, fmt.Errorf("upsert collection: mutation status %q", res.Status)
	}
	s.cacheMu.RLock()
	epoch := s.cacheEpoch
	s.cacheMu.RUnlock()
	v, err := s.queryCollection(ctx, workspace, collection)
	if err == nil {
		s.putCache(collectionCacheKey(workspace, collection), epoch, v)
	}
	return v, err
}

func (s *artifactCollectionStore) GetCollection(ctx context.Context, workspace, collection string) (ArtifactCollectionView, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || !artifactIdentifier.MatchString(collection) {
		return ArtifactCollectionView{}, errors.New("invalid artifact collection scope")
	}
	if err := s.ensureSchema(ctx); err != nil {
		return ArtifactCollectionView{}, err
	}
	key := collectionCacheKey(workspace, collection)
	if s.localCacheEnabled() {
		s.cacheMu.RLock()
		entry, ok := s.cache[key]
		s.cacheMu.RUnlock()
		if ok && entry.found {
			return entry.view, nil
		}
	}
	return s.getFlight.Do(ctx, key, func(flightCtx context.Context) (ArtifactCollectionView, error) {
		var epoch uint64
		if s.localCacheEnabled() {
			s.cacheMu.RLock()
			epoch = s.cacheEpoch
			entry, ok := s.cache[key]
			s.cacheMu.RUnlock()
			if ok && entry.found {
				return entry.view, nil
			}
		}
		v, err := s.queryCollection(flightCtx, workspace, collection)
		if err == nil {
			s.putCache(key, epoch, v)
		}
		return v, err
	})
}

func (s *artifactCollectionStore) queryCollection(ctx context.Context, workspace, collection string) (ArtifactCollectionView, error) {
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT blob_enabled, created_at, updated_at FROM galpi_collection WHERE workspace=? AND collection=?`,
		Args:        []any{workspace, collection},
		Consistency: s.index.readConsistency(),
	})
	if err != nil {
		return ArtifactCollectionView{}, fmt.Errorf("read collection: %w", err)
	}
	if len(rows.Rows) == 0 {
		return ArtifactCollectionView{}, errRevisionNotFound
	}
	if len(rows.Rows) != 1 || len(rows.Rows[0]) != 3 {
		return ArtifactCollectionView{}, errors.New("invalid collection record")
	}
	flag, ok1 := rows.Rows[0][0].(int64)
	createdAt, ok2 := rows.Rows[0][1].(string)
	updatedAt, ok3 := rows.Rows[0][2].(string)
	if !ok1 || !ok2 || !ok3 || (flag != 0 && flag != 1) {
		return ArtifactCollectionView{}, errors.New("invalid collection record")
	}
	return ArtifactCollectionView{
		Workspace:   workspace,
		Collection:  collection,
		BlobEnabled: flag == 1,
		CreatedAt:   createdAt,
		UpdatedAt:   updatedAt,
	}, nil
}

// IsBlobEnabled reports whether the named collection explicitly opted into blob
// storage. Unregistered collections default to false.
func (s *artifactCollectionStore) IsBlobEnabled(ctx context.Context, workspace, collection string) (bool, error) {
	v, err := s.GetCollection(ctx, workspace, collection)
	if errors.Is(err, errRevisionNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v.BlobEnabled, nil
}

// ListCollections returns registered collections in workspace in lexical order.
func (s *artifactCollectionStore) ListCollections(ctx context.Context, workspace, after string, limit int) ([]ArtifactCollectionView, string, error) {
	if s == nil || s.index == nil || !artifactIdentifier.MatchString(workspace) || (after != "" && !artifactIdentifier.MatchString(after)) || limit < 1 || limit > 100 {
		return nil, "", errors.New("invalid collection list")
	}
	if err := s.ensureSchema(ctx); err != nil {
		return nil, "", err
	}
	rows, err := s.index.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT collection, blob_enabled, created_at, updated_at FROM galpi_collection WHERE workspace=? AND collection>? ORDER BY collection LIMIT ?`,
		Args:        []any{workspace, after, limit + 1},
		Consistency: s.index.readConsistency(),
	})
	if err != nil {
		return nil, "", fmt.Errorf("list collections: %w", err)
	}
	items := make([]ArtifactCollectionView, 0, min(len(rows.Rows), limit))
	next := ""
	for _, row := range rows.Rows {
		if len(row) != 4 {
			return nil, "", errors.New("invalid collection record")
		}
		col, ok1 := row[0].(string)
		flag, ok2 := row[1].(int64)
		createdAt, ok3 := row[2].(string)
		updatedAt, ok4 := row[3].(string)
		if !ok1 || !ok2 || !ok3 || !ok4 || !artifactIdentifier.MatchString(col) || (flag != 0 && flag != 1) {
			return nil, "", errors.New("invalid collection record")
		}
		if len(items) == limit {
			next = items[len(items)-1].Collection
			break
		}
		items = append(items, ArtifactCollectionView{
			Workspace:   workspace,
			Collection:  col,
			BlobEnabled: flag == 1,
			CreatedAt:   createdAt,
			UpdatedAt:   updatedAt,
		})
	}
	return items, next, nil
}
