package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
)

type countedBlobStore struct {
	mu      sync.Mutex
	objects map[string][]byte
	opens   int
}

func (s *countedBlobStore) put(context.Context, string, string, *os.File, int64) (bool, error) {
	return false, errors.New("put is not used by cache tests")
}

func (s *countedBlobStore) open(_ context.Context, workspace, hash string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opens++
	data, ok := s.objects[workspace+"/"+hash]
	if !ok {
		return nil, errBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (s *countedBlobStore) reads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opens
}

func newBlobCacheForTest(t *testing.T, capacity int64) *blobCache {
	t.Helper()
	dir := t.TempDir()
	return &blobCache{dir: dir, capacity: capacity, entries: make(map[string]*blobCacheEntry), flights: make(map[string]*blobCacheFlight)}
}

func newCachedBlobHandler(t *testing.T, store blobStore, capacity int64) *blobHTTPHandler {
	t.Helper()
	return &blobHTTPHandler{store: store, limit: 1024, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency), cache: newBlobCacheForTest(t, capacity)}
}

func blobCacheRequest(h http.Handler, hash string, header http.Header) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	r.Header = header
	h.ServeHTTP(w, r)
	return w
}

func TestBlobCacheServesVerifiedRangeWithoutAnotherRemoteRead(t *testing.T) {
	body := []byte("verified cache content")
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	store := &countedBlobStore{objects: map[string][]byte{"alpha/" + hash: body}}
	h := newCachedBlobHandler(t, store, 1024)
	first := blobCacheRequest(h, hash, http.Header{"Range": []string{"bytes=2-8"}})
	if first.Code != http.StatusPartialContent || first.Body.String() != "rified " {
		t.Fatalf("first status=%d body=%q", first.Code, first.Body.String())
	}
	second := blobCacheRequest(h, hash, nil)
	if second.Code != http.StatusOK || !bytes.Equal(second.Body.Bytes(), body) {
		t.Fatalf("second status=%d body=%q", second.Code, second.Body.Bytes())
	}
	if got := store.reads(); got != 1 {
		t.Fatalf("remote reads=%d, want 1", got)
	}
}

func TestBlobCacheDoesNotRetainCorruptObjects(t *testing.T) {
	want := []byte("verified content")
	sum := sha256.Sum256(want)
	hash := hex.EncodeToString(sum[:])
	store := &countedBlobStore{objects: map[string][]byte{"alpha/" + hash: []byte("corrupt content")}}
	h := newCachedBlobHandler(t, store, 1024)
	for range 2 {
		if w := blobCacheRequest(h, hash, nil); w.Code != http.StatusBadGateway {
			t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
		}
	}
	if got := store.reads(); got != 2 {
		t.Fatalf("remote reads=%d, want 2", got)
	}
	if got := len(h.cache.entries); got != 0 {
		t.Fatalf("cached entries=%d, want 0", got)
	}
}

func TestBlobCacheEvictsInactiveEntriesAndKeepsLeasedEntry(t *testing.T) {
	cache := newBlobCacheForTest(t, 6)
	loads := map[string]int{}
	load := func(key string, data string) func(context.Context, string) (*os.File, int64, error) {
		return func(_ context.Context, dir string) (*os.File, int64, error) {
			loads[key]++
			file, err := os.CreateTemp(dir, "cache-test-")
			if err != nil {
				return nil, 0, err
			}
			if _, err := file.WriteString(data); err != nil {
				_ = file.Close()
				return nil, 0, err
			}
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				_ = file.Close()
				return nil, 0, err
			}
			return file, int64(len(data)), nil
		}
	}

	a, err := cache.acquire(context.Background(), "a", load("a", "aaa"))
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := cache.acquire(context.Background(), "b", load("b", "bbb"))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = cache.acquire(context.Background(), "a", load("a", "aaa"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.acquire(context.Background(), "c", load("c", "ccc"))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := cache.entries["a"]; !ok {
		t.Fatal("active entry was evicted")
	}
	if _, ok := cache.entries["b"]; ok {
		t.Fatal("inactive least-recently-used entry was retained")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err = cache.acquire(context.Background(), "b", load("b", "bbb"))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if loads["b"] != 2 {
		t.Fatalf("b loads=%d, want 2 after eviction", loads["b"])
	}
}

func TestBlobCacheDisabledUsesRemoteReadForEachRequest(t *testing.T) {
	body := []byte("uncached")
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	store := &countedBlobStore{objects: map[string][]byte{"alpha/" + hash: body}}
	h := &blobHTTPHandler{store: store, limit: 1024, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency)}
	for range 2 {
		if w := blobCacheRequest(h, hash, nil); w.Code != http.StatusOK {
			t.Fatalf("status=%d", w.Code)
		}
	}
	if got := store.reads(); got != 2 {
		t.Fatalf("remote reads=%d, want 2", got)
	}
}

func TestBlobCacheCloseRemovesPrivateDirectory(t *testing.T) {
	cache := newBlobCacheForTest(t, 8)
	dir := cache.dir
	lease, err := cache.acquire(context.Background(), "active", func(_ context.Context, dir string) (*os.File, int64, error) {
		file, err := os.CreateTemp(dir, "cache-test-")
		if err != nil {
			return nil, 0, err
		}
		if _, err := file.WriteString("data"); err != nil {
			_ = file.Close()
			return nil, 0, err
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			_ = file.Close()
			return nil, 0, err
		}
		return file, 4, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("cache directory stat error=%v, want not exist", err)
	}
	if got, err := io.ReadAll(lease.file); err != nil || string(got) != "data" {
		t.Fatalf("active lease read=%q err=%v", got, err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBlobCacheConcurrentMissCancellationDoesNotLeakFlight(t *testing.T) {
	cache := newBlobCacheForTest(t, 8)
	started := make(chan struct{})
	load := func(ctx context.Context, dir string) (*os.File, int64, error) {
		close(started)
		<-ctx.Done()
		return nil, 0, ctx.Err()
	}
	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := cache.acquire(firstCtx, "same", load)
		firstDone <- err
	}()
	<-started
	secondCtx, cancelSecond := context.WithCancel(context.Background())
	cancelSecond()
	if _, err := cache.acquire(secondCtx, "same", load); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting request error=%v, want canceled", err)
	}
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("loading request error=%v, want canceled", err)
	}
	cache.mu.Lock()
	flights := len(cache.flights)
	entries := len(cache.entries)
	cache.mu.Unlock()
	if flights != 0 || entries != 0 {
		t.Fatalf("flights=%d entries=%d, want 0", flights, entries)
	}
}

func TestBlobCacheCoalescesConcurrentMisses(t *testing.T) {
	cache := newBlobCacheForTest(t, 8)
	started := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	loads := 0
	load := func(_ context.Context, dir string) (*os.File, int64, error) {
		mu.Lock()
		loads++
		mu.Unlock()
		close(started)
		<-release
		file, err := os.CreateTemp(dir, "cache-test-")
		if err != nil {
			return nil, 0, err
		}
		if _, err := file.WriteString("data"); err != nil {
			_ = file.Close()
			return nil, 0, err
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			_ = file.Close()
			return nil, 0, err
		}
		return file, 4, nil
	}
	type result struct {
		lease *blobCacheLease
		err   error
	}
	first := make(chan result, 1)
	second := make(chan result, 1)
	go func() { lease, err := cache.acquire(context.Background(), "same", load); first <- result{lease, err} }()
	<-started
	go func() { lease, err := cache.acquire(context.Background(), "same", load); second <- result{lease, err} }()
	close(release)
	for _, result := range []result{<-first, <-second} {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if err := result.lease.Close(); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	got := loads
	mu.Unlock()
	if got != 1 {
		t.Fatalf("loads=%d, want 1", got)
	}
}

func TestArtifactBlobCacheLimit(t *testing.T) {
	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"0", true},
		{"68719476736", true},
		{"68719476737", false},
		{"-1", false},
		{"wrong", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", tc.value)
			_, err := artifactBlobCacheLimit()
			if (err == nil) != tc.ok {
				t.Fatalf("err=%v ok=%v", err, tc.ok)
			}
		})
	}
}
