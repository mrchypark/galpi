package artifact

import (
	"container/list"
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultMemCacheTotalBytes int64 = 32 << 20 // 32 MiB total budget across the 4 immutable LRU caches
	memCacheInstanceCount     int64 = 4
	defaultMemCacheMaxEntry   int64 = 512 << 10
	singleflightTimeout             = 30 * time.Second
)

type memLRUEntry struct {
	key   string
	value []byte
	size  int64
}

// memLRU is a bounded-byte, thread-safe LRU cache for immutable, verified data
// (content-addressed revision bodies, immutable metadata records, and small
// verified blobs). Values are stored as immutable byte slices.
type memLRU struct {
	mu       sync.Mutex
	maxBytes int64
	maxEntry int64
	used     int64
	order    *list.List
	entries  map[string]*list.Element
}

func newMemLRU(maxBytes, maxEntry int64) *memLRU {
	if maxBytes <= 0 {
		return nil
	}
	if maxEntry <= 0 || maxEntry > maxBytes {
		maxEntry = maxBytes
	}
	return &memLRU{
		maxBytes: maxBytes,
		maxEntry: maxEntry,
		order:    list.New(),
		entries:  make(map[string]*list.Element),
	}
}

func defaultMemLRU() *memLRU {
	// Respect explicit ARTIFACT_MEM_CACHE_BYTES=0 or ARTIFACT_BLOB_CACHE_BYTES=0
	// so uncached storage benchmarks can measure raw backend throughput.
	for _, env := range []string{"ARTIFACT_MEM_CACHE_BYTES", "ARTIFACT_BLOB_CACHE_BYTES"} {
		if raw, ok := os.LookupEnv(env); ok {
			if n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil && n == 0 {
				return nil
			}
		}
	}
	totalBytes := defaultMemCacheTotalBytes
	if raw := strings.TrimSpace(os.Getenv("ARTIFACT_MEM_CACHE_BYTES")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 {
			totalBytes = n
		}
	}
	perCache := totalBytes / memCacheInstanceCount
	if perCache < defaultMemCacheMaxEntry {
		perCache = totalBytes
	}
	return newMemLRU(perCache, defaultMemCacheMaxEntry)
}

func (c *memLRU) Get(key string) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(elem)
	return elem.Value.(*memLRUEntry).value, true
}

func (c *memLRU) Put(key string, value []byte) {
	if c == nil {
		return
	}
	size := int64(len(value))
	if size == 0 || size > c.maxEntry {
		return
	}
	copied := make([]byte, len(value))
	copy(copied, value)

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		entry := elem.Value.(*memLRUEntry)
		c.used -= entry.size
		entry.value = copied
		entry.size = size
		c.used += size
		c.order.MoveToFront(elem)
	} else {
		elem := c.order.PushFront(&memLRUEntry{key: key, value: copied, size: size})
		c.entries[key] = elem
		c.used += size
	}
	for c.used > c.maxBytes {
		back := c.order.Back()
		if back == nil {
			break
		}
		entry := c.order.Remove(back).(*memLRUEntry)
		delete(c.entries, entry.key)
		c.used -= entry.size
	}
}

type sfCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// singleflightGroup deduplicates concurrent in-flight work for the same key so
// thundering-herd cache misses or concurrent readiness probes execute only once.
type singleflightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*sfCall[T]
}

// Do executes fn once per concurrent key using a detached, bounded context so
// a single canceled caller cannot poison healthy coalesced waiters, while each
// caller still respects its own ctx cancellation.
func (g *singleflightGroup[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall[T])
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		}
	}
	c := &sfCall[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	flightCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), singleflightTimeout)
	go func() {
		defer cancel()
		defer func() {
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
			close(c.done)
		}()
		c.val, c.err = fn(flightCtx)
	}()

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}
