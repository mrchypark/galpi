package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxArtifactBlobCacheBytes int64 = 64 << 30
	blobCacheLoadTimeout            = 5 * time.Minute
)

// artifactBlobCacheLimit reads the optional process-local cache capacity.
func artifactBlobCacheLimit() (int64, error) {
	value, present := os.LookupEnv("ARTIFACT_BLOB_CACHE_BYTES")
	if !present {
		return 0, nil
	}
	limit, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || limit < 0 || limit > maxArtifactBlobCacheBytes {
		return 0, fmt.Errorf("ARTIFACT_BLOB_CACHE_BYTES must be an integer from 0 to %d bytes", maxArtifactBlobCacheBytes)
	}
	return limit, nil
}

// artifactDiskCacheDir returns the optional base directory for the local disk
// cache (keeping cached immutable objects separate from /tmp upload spools).
func artifactDiskCacheDir() (string, error) {
	raw, present := os.LookupEnv("ARTIFACT_DISK_CACHE_DIR")
	if !present || raw == "" {
		return "", nil
	}
	dir := strings.TrimSpace(raw)
	if dir == "" {
		return "", errors.New("ARTIFACT_DISK_CACHE_DIR must not be blank when set")
	}
	return filepath.Clean(dir), nil
}

// validateArtifactBlobCacheConfig lets startup reject invalid cache settings.
func validateArtifactBlobCacheConfig() error {
	if _, err := artifactBlobCacheLimit(); err != nil {
		return err
	}
	_, err := artifactDiskCacheDir()
	return err
}

type blobCache struct {
	mu       sync.Mutex
	dir      string
	capacity int64
	used     int64
	clock    uint64
	closed   bool
	entries  map[string]*blobCacheEntry
	flights  map[string]*blobCacheFlight
}

type blobCacheEntry struct {
	path   string
	size   int64
	active int
	used   uint64
}

type blobCacheFlight struct {
	done      chan struct{}
	cancel    context.CancelFunc
	waiters   int
	err       error
	notCached bool
}

type blobCacheLease struct {
	file    *os.File
	cache   *blobCache
	entry   *blobCacheEntry
	cleanup bool
}

func newBlobCacheFromEnv() (*blobCache, error) {
	limit, err := artifactBlobCacheLimit()
	if err != nil || limit == 0 {
		return nil, err
	}
	baseDir, err := artifactDiskCacheDir()
	if err != nil {
		return nil, err
	}
	if baseDir != "" {
		if err := os.MkdirAll(baseDir, 0o700); err != nil {
			return nil, fmt.Errorf("create ARTIFACT_DISK_CACHE_DIR: %w", err)
		}
	}
	dir, err := os.MkdirTemp(baseDir, "galpi-disk-cache-")
	if err != nil {
		return nil, err
	}
	return &blobCache{dir: dir, capacity: limit, entries: make(map[string]*blobCacheEntry), flights: make(map[string]*blobCacheFlight)}, nil
}

func newTransientBlobCacheLease(file *os.File) *blobCacheLease {
	return &blobCacheLease{file: file, cleanup: true}
}

func (l *blobCacheLease) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := l.file.Close()
	if l.cleanup {
		_ = os.Remove(l.file.Name())
	}
	if l.cache != nil {
		l.cache.release(l.entry)
	}
	l.file = nil
	return err
}

func (c *blobCache) acquire(ctx context.Context, key string, load func(context.Context, string) (*os.File, int64, error)) (*blobCacheLease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, errors.New("blob cache is closed")
		}
		if lease, err := c.acquireEntryLocked(key); lease != nil || err != nil {
			c.mu.Unlock()
			return lease, err
		}
		if flight := c.flights[key]; flight != nil {
			flight.waiters++
			c.mu.Unlock()
			select {
			case <-flight.done:
				c.mu.Lock()
				flight.waiters--
				c.mu.Unlock()
				if flight.err != nil {
					return nil, flight.err
				}
				if flight.notCached {
					c.mu.Lock()
					closed := c.closed
					dir := c.dir
					c.mu.Unlock()
					if closed {
						return nil, errors.New("blob cache is closed")
					}
					file, _, err := load(ctx, dir)
					if err != nil {
						return nil, err
					}
					return newTransientBlobCacheLease(file), nil
				}
				continue
			case <-ctx.Done():
				c.mu.Lock()
				flight.waiters--
				shouldCancel := flight.waiters == 0
				c.mu.Unlock()
				if shouldCancel {
					flight.cancel()
				}
				return nil, ctx.Err()
			}
		}
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), blobCacheLoadTimeout)
		flight := &blobCacheFlight{done: make(chan struct{}), cancel: cancel, waiters: 1}
		c.flights[key] = flight
		dir := c.dir
		c.mu.Unlock()

		type loadResult struct {
			lease *blobCacheLease
			err   error
		}
		resCh := make(chan loadResult, 1)
		go func() {
			defer cancel()
			file, size, err := load(loadCtx, dir)
			c.mu.Lock()
			delete(c.flights, key)
			flight.err = err
			if err == nil && !c.closed && c.retainLocked(key, file.Name(), size) {
				lease, openErr := c.acquireEntryLocked(key)
				if openErr == nil && lease != nil {
					close(flight.done)
					c.mu.Unlock()
					_ = file.Close()
					resCh <- loadResult{lease: lease}
					return
				}
			}
			if err == nil {
				flight.notCached = true
			}
			close(flight.done)
			c.mu.Unlock()
			if err != nil {
				resCh <- loadResult{err: err}
				return
			}
			resCh <- loadResult{lease: newTransientBlobCacheLease(file)}
		}()

		select {
		case res := <-resCh:
			c.mu.Lock()
			flight.waiters--
			c.mu.Unlock()
			return res.lease, res.err
		case <-ctx.Done():
			c.mu.Lock()
			flight.waiters--
			shouldCancel := flight.waiters == 0
			c.mu.Unlock()
			if shouldCancel {
				flight.cancel()
				res := <-resCh
				if res.lease != nil {
					_ = res.lease.Close()
				}
			} else {
				go func() {
					if res := <-resCh; res.lease != nil {
						_ = res.lease.Close()
					}
				}()
			}
			return nil, ctx.Err()
		}
	}
}

type diskCacheReadCloser struct {
	lease *blobCacheLease
}

func (d *diskCacheReadCloser) Read(p []byte) (int, error) {
	if d == nil || d.lease == nil || d.lease.file == nil {
		return 0, os.ErrClosed
	}
	return d.lease.file.Read(p)
}

func (d *diskCacheReadCloser) Close() error {
	if d == nil {
		return nil
	}
	return d.lease.Close()
}

func (c *blobCache) tryAcquire(key string) *blobCacheLease {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	lease, _ := c.acquireEntryLocked(key)
	return lease
}

func (c *blobCache) acquireEntryLocked(key string) (*blobCacheLease, error) {
	entry := c.entries[key]
	if entry == nil {
		return nil, nil
	}
	file, err := os.Open(entry.path)
	if err != nil {
		delete(c.entries, key)
		c.used -= entry.size
		_ = os.Remove(entry.path)
		return nil, nil
	}
	entry.active++
	c.clock++
	entry.used = c.clock
	return &blobCacheLease{file: file, cache: c, entry: entry}, nil
}

func (c *blobCache) retainLocked(key, path string, size int64) bool {
	if size <= 0 || size > c.capacity {
		return false
	}
	for c.used+size > c.capacity {
		var oldestKey string
		var oldest *blobCacheEntry
		for candidateKey, entry := range c.entries {
			if entry.active == 0 && (oldest == nil || entry.used < oldest.used) {
				oldestKey, oldest = candidateKey, entry
			}
		}
		if oldest == nil {
			return false
		}
		delete(c.entries, oldestKey)
		c.used -= oldest.size
		_ = os.Remove(oldest.path)
	}
	c.clock++
	c.entries[key] = &blobCacheEntry{path: path, size: size, used: c.clock}
	c.used += size
	return true
}

func (c *blobCache) release(entry *blobCacheEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry != nil && entry.active > 0 {
		entry.active--
	}
}

func (c *blobCache) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	dir := c.dir
	c.entries = nil
	cancels := make([]context.CancelFunc, 0, len(c.flights))
	for _, fl := range c.flights {
		if fl.cancel != nil {
			cancels = append(cancels, fl.cancel)
		}
	}
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	return os.RemoveAll(filepath.Clean(dir))
}

var _ io.Closer = (*blobHTTPHandler)(nil)
