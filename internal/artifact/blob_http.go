package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/minio/minio-go/v7"
)

const blobHTTPPrefix = "/api/v1/blobs/workspaces/"
const blobUploadConcurrency = 32
const blobUploadReadTimeout = 30 * time.Minute

var errBlobNotFound = errors.New("blob not found")

// blobUploadConcurrency bounds concurrent spool operations. Size temporary
// storage according to expected concurrent uploads and downloads.
type blobHTTPHandler struct {
	store          blobStore
	transfer       blobTransferStore
	presign        blobPresigner
	transferConfig blobTransferConfig
	limit          int64
	readLimit      int64
	slots          chan struct{}
	cache          *blobCache
	memCache       *memLRU
	downloadFlight singleflightGroup[[]byte]
	reaperCancel   context.CancelFunc
	reaperDone     chan struct{}
}

type blobStore interface {
	put(context.Context, string, string, *os.File, int64) (bool, error)
	open(context.Context, string, string) (io.ReadCloser, error)
}

// newBlobHTTPHandler serves immutable raw blobs. It stores each workspace below
// a blob namespace that is separate from revision object namespaces.
func newBlobHTTPHandler(objects revisionObjects) (interface {
	http.Handler
	io.Closer
}, error) {
	if objects == nil {
		return nil, errors.New("blob object store is required")
	}
	limit, err := artifactBlobBodyLimit()
	if err != nil {
		return nil, fmt.Errorf("blob body limit: %w", err)
	}
	if limit < 1 {
		return nil, errors.New("blob body limit must be positive")
	}
	store, err := newBlobStore(objects)
	if err != nil {
		return nil, err
	}
	transferConfig, err := blobTransferConfigFromEnv()
	if err != nil {
		return nil, fmt.Errorf("blob transfer config: %w", err)
	}
	transfer, _ := store.(blobTransferStore)
	cache, err := newBlobCacheFromEnv()
	if err != nil {
		return nil, err
	}
	h := &blobHTTPHandler{store: store, transfer: transfer, transferConfig: transferConfig, limit: limit, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency), cache: cache, memCache: defaultMemLRU()}
	if transfer != nil && transferConfig.Direct {
		h.presign, err = newBlobPresigner(store, transferConfig)
		if err != nil {
			if cache != nil {
				_ = cache.Close()
			}
			return nil, err
		}
	}
	if transfer != nil && transferConfig.GCInterval > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		h.reaperCancel = cancel
		h.reaperDone = make(chan struct{})
		go func() {
			defer close(h.reaperDone)
			h.reapUploads(ctx, transferConfig.GCInterval)
		}()
	}
	return h, nil
}

// Close removes this process's private verified blob cache.
func (h *blobHTTPHandler) Close() error {
	if h.reaperCancel != nil {
		h.reaperCancel()
		if h.reaperDone != nil {
			<-h.reaperDone
		}
	}
	if h.cache == nil {
		return nil
	}
	return h.cache.Close()
}

func (h *blobHTTPHandler) diskCache() *blobCache {
	if h == nil {
		return nil
	}
	return h.cache
}

// statBlobCached checks the immutable in-memory size cache before issuing a
// backend HeadObject/Stat call.
func (h *blobHTTPHandler) statBlobCached(ctx context.Context, workspace, hash string) (int64, error) {
	if h.memCache != nil {
		if cached, ok := h.memCache.Get(workspace + "/" + hash); ok {
			return int64(len(cached)), nil
		}
		if raw, ok := h.memCache.Get("blob-size:" + workspace + "/" + hash); ok {
			if sz, err := strconv.ParseInt(string(raw), 10, 64); err == nil && sz > 0 {
				return sz, nil
			}
		}
	}
	size, err := h.transfer.statBlob(ctx, workspace, hash)
	if err != nil {
		return 0, err
	}
	if h.memCache != nil && size > 0 {
		h.memCache.Put("blob-size:"+workspace+"/"+hash, []byte(strconv.FormatInt(size, 10)))
	}
	return size, nil
}

// statBlob verifies that an immutable blob exists in the workspace blob store
// and returns its byte size.
func (h *blobHTTPHandler) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	if h == nil || h.store == nil {
		return 0, errors.New("blob store is not open")
	}
	if cached, ok := h.memCache.Get(workspace + "/" + hash); ok {
		return int64(len(cached)), nil
	}
	if h.transfer != nil {
		return h.transfer.statBlob(ctx, workspace, hash)
	}
	r, err := h.store.open(ctx, workspace, hash)
	if err != nil {
		return 0, err
	}
	defer r.Close()
	return io.Copy(io.Discard, r)
}

func (h *blobHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path || r.URL.ForceQuery {
		http.Error(w, "ambiguous request target", http.StatusBadRequest)
		return
	}
	if strings.HasPrefix(r.URL.Path, blobCapabilityPrefix) {
		h.serveCapability(w, r)
		return
	}
	tail, ok := strings.CutPrefix(r.URL.Path, blobHTTPPrefix)
	if !ok {
		http.NotFound(w, r)
		return
	}
	parts := strings.Split(tail, "/")
	if len(parts) < 1 || !artifactHTTPID(parts[0]) {
		http.NotFound(w, r)
		return
	}
	workspace := parts[0]
	if len(parts) >= 2 && parts[1] == "uploads" {
		h.serveUpload(w, r, workspace, parts[2:])
		return
	}
	hash, ok := blobHashRoute(parts)
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodPost && hash == "":
		h.upload(w, r, workspace)
	case r.Method == http.MethodGet && hash != "" && strings.HasSuffix(r.URL.Path, "/download-url"):
		h.downloadURL(w, r, workspace, hash)
	case r.Method == http.MethodGet && hash != "":
		h.download(w, r, workspace, hash)
	default:
		http.NotFound(w, r)
	}
}

func blobHashRoute(parts []string) (string, bool) {
	switch {
	case len(parts) == 1:
		return "", true
	case len(parts) == 2 && validRevisionHash(parts[1]):
		return parts[1], true
	case len(parts) == 3 && validRevisionHash(parts[1]) && parts[2] == "download-url":
		return parts[1], true
	default:
		return "", false
	}
}

func (h *blobHTTPHandler) upload(w http.ResponseWriter, r *http.Request, workspace string) {
	if r.URL.RawQuery != "" {
		http.Error(w, "unexpected query", http.StatusBadRequest)
		return
	}
	if r.ContentLength == 0 {
		http.Error(w, "blob body is required", http.StatusBadRequest)
		return
	}
	if r.ContentLength > h.limit || r.ContentLength > blobSingleRequestLimit {
		http.Error(w, "blob exceeds the single-request limit; use an upload session", http.StatusRequestEntityTooLarge)
		return
	}
	if err := http.NewResponseController(w).SetReadDeadline(time.Now().Add(blobUploadReadTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "set upload deadline", http.StatusInternalServerError)
		return
	}
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	case <-r.Context().Done():
		return
	}
	limit := h.limit
	if limit > blobSingleRequestLimit {
		limit = blobSingleRequestLimit
	}
	file, size, hash, err := stageBlob(r.Context(), r.Body, limit)
	if err != nil {
		blobUploadError(w, err)
		return
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	created, err := h.store.put(r.Context(), workspace, hash, file, size)
	if err != nil {
		blobStoreError(w, err)
		return
	}
	if h.memCache != nil && size > 0 && size <= h.memCache.maxEntry {
		if _, err := file.Seek(0, io.SeekStart); err == nil {
			if data, err := io.ReadAll(io.LimitReader(file, size)); err == nil && int64(len(data)) == size {
				h.memCache.Put(workspace+"/"+hash, data)
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("ETag", `"`+hash+`"`)
	if created {
		w.WriteHeader(http.StatusCreated)
	}
	_, _ = fmt.Fprintf(w, `{"sha256":%q,"size":%d}`, hash, size)
}

func stageBlob(ctx context.Context, body io.Reader, limit int64) (*os.File, int64, string, error) {
	file, err := os.CreateTemp("", "galpi-blob-*")
	if err != nil {
		return nil, 0, "", err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}()
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(file, h), io.LimitReader(&contextReader{ctx: ctx, r: body}, limit+1))
	if err != nil {
		return nil, 0, "", err
	}
	if n == 0 {
		return nil, 0, "", errBlobEmpty
	}
	if n > limit {
		return nil, 0, "", errBlobSize
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, "", err
	}
	cleanup = false
	return file, n, hex.EncodeToString(h.Sum(nil)), nil
}

var errBlobSize = errors.New("blob size is outside the configured limit")
var errBlobEmpty = errors.New("blob body is required")

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r *contextReader) Read(p []byte) (int, error) {
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	default:
		return r.r.Read(p)
	}
}

func (h *blobHTTPHandler) download(w http.ResponseWriter, r *http.Request, workspace, hash string) {
	if r.URL.RawQuery != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		http.Error(w, "invalid blob request", http.StatusBadRequest)
		return
	}
	if h.memCache != nil {
		key := workspace + "/" + hash
		if cached, ok := h.memCache.Get(key); ok {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("ETag", `"`+hash+`"`)
			http.ServeContent(w, r, hash, time.Time{}, bytes.NewReader(cached))
			return
		}
	}
	if h.cache != nil {
		if lease := h.cache.tryAcquire(workspace + "/" + hash); lease != nil {
			defer lease.Close()
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("ETag", `"`+hash+`"`)
			http.ServeContent(w, r, hash, time.Time{}, lease.file)
			return
		}
	}
	var knownSize int64 = -1
	if h.transfer != nil {
		size, err := h.statBlobCached(r.Context(), workspace, hash)
		if err != nil {
			blobStoreErrorCtx(w, r.Context(), err)
			return
		}
		knownSize = size
		if size > h.readLimit {
			h.streamLargeBlob(w, r, workspace, hash, size)
			return
		}
	}
	if h.memCache != nil && (knownSize < 0 || knownSize <= h.memCache.maxEntry) {
		key := workspace + "/" + hash
		data, err := h.downloadFlight.Do(r.Context(), key, func(flightCtx context.Context) ([]byte, error) {
			if cached, ok := h.memCache.Get(key); ok {
				return cached, nil
			}
			lease, err := h.cachedBlob(flightCtx, workspace, hash)
			if err != nil {
				return nil, err
			}
			defer lease.Close()
			info, statErr := lease.file.Stat()
			if statErr != nil || info.Size() <= 0 || info.Size() > h.memCache.maxEntry {
				return nil, nil
			}
			if _, seekErr := lease.file.Seek(0, io.SeekStart); seekErr != nil {
				return nil, nil
			}
			b, readErr := io.ReadAll(io.LimitReader(lease.file, info.Size()))
			if readErr != nil || int64(len(b)) != info.Size() {
				return nil, nil
			}
			h.memCache.Put(key, b)
			return b, nil
		})
		if err != nil {
			blobStoreErrorCtx(w, r.Context(), err)
			return
		}
		if data != nil {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("ETag", `"`+hash+`"`)
			http.ServeContent(w, r, hash, time.Time{}, bytes.NewReader(data))
			return
		}
	}
	lease, err := h.cachedBlob(r.Context(), workspace, hash)
	if err != nil {
		blobStoreErrorCtx(w, r.Context(), err)
		return
	}
	defer lease.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+hash+`"`)
	http.ServeContent(w, r, hash, time.Time{}, lease.file)
}

// streamLargeBlob serves objects above the verified-read ceiling without
// downloading the whole object to temporary storage. Integrity is checked when
// the upload completes; range reads rely on the provider's object checksums.
func (h *blobHTTPHandler) streamLargeBlob(w http.ResponseWriter, r *http.Request, workspace, hash string, size int64) {
	offset, length := int64(0), size
	status := http.StatusOK
	if value := r.Header.Get("Range"); value != "" {
		var ok, unsatisfiable bool
		offset, length, ok, unsatisfiable = blobByteRange(value, size)
		if unsatisfiable {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		status = http.StatusPartialContent
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, size))
	}
	commit, err := h.loadBlobCommit(r.Context(), workspace, hash)
	if err != nil {
		if verifyErr := verifyBlob(h.store, r.Context(), workspace, hash, size); verifyErr != nil {
			http.Error(w, "blob integrity check failed", http.StatusBadGateway)
			return
		}
		if writeErr := h.writeBlobCommit(r.Context(), workspace, hash); writeErr != nil {
			http.Error(w, "blob commit metadata is unavailable", http.StatusServiceUnavailable)
			return
		}
		commit, err = h.loadBlobCommit(r.Context(), workspace, hash)
		if err != nil {
			http.Error(w, "blob commit metadata is unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	if commit.Size != size {
		if verifyErr := verifyBlob(h.store, r.Context(), workspace, hash, size); verifyErr != nil {
			http.Error(w, "blob integrity check failed", http.StatusBadGateway)
			return
		}
		if writeErr := h.writeBlobCommit(r.Context(), workspace, hash); writeErr != nil {
			http.Error(w, "blob commit metadata is unavailable", http.StatusServiceUnavailable)
			return
		}
		if refreshed, loadErr := h.loadBlobCommit(r.Context(), workspace, hash); loadErr == nil {
			commit = refreshed
		}
	}
	if commit.Size != size {
		http.Error(w, "blob commit size does not match", http.StatusConflict)
		return
	}
	reader, err := h.transfer.openBlobRangeVersioned(r.Context(), workspace, hash, offset, length, commit.ObjectVersion)
	if err != nil {
		if verifyErr := verifyBlob(h.store, r.Context(), workspace, hash, size); verifyErr != nil {
			blobStoreError(w, err)
			return
		}
		if writeErr := h.writeBlobCommit(r.Context(), workspace, hash); writeErr != nil {
			blobStoreError(w, err)
			return
		}
		if refreshed, loadErr := h.loadBlobCommit(r.Context(), workspace, hash); loadErr == nil {
			commit = refreshed
		}
		reader, err = h.transfer.openBlobRangeVersioned(r.Context(), workspace, hash, offset, length, commit.ObjectVersion)
		if err != nil {
			blobStoreError(w, err)
			return
		}
	}
	defer reader.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.Header().Set("ETag", `"`+hash+`"`)
	w.WriteHeader(status)
	_, _ = io.CopyN(w, &contextReader{ctx: r.Context(), r: reader}, length)
}

func blobByteRange(value string, size int64) (offset, length int64, ok, unsatisfiable bool) {
	if size < 1 || !strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",") {
		return 0, 0, false, false
	}
	startText, endText, found := strings.Cut(strings.TrimPrefix(value, "bytes="), "-")
	if !found {
		return 0, 0, false, false
	}
	if startText == "" {
		suffix, err := strconv.ParseInt(endText, 10, 64)
		if err != nil || suffix < 1 {
			return 0, 0, false, false
		}
		if suffix > size {
			suffix = size
		}
		return size - suffix, suffix, true, false
	}
	start, err := strconv.ParseInt(startText, 10, 64)
	if err != nil || start < 0 {
		return 0, 0, false, false
	}
	end := size - 1
	if endText != "" {
		end, err = strconv.ParseInt(endText, 10, 64)
		if err != nil || end < start {
			return 0, 0, false, false
		}
		if end >= size {
			end = size - 1
		}
	}
	if start >= size {
		return 0, 0, false, true
	}
	return start, end - start + 1, true, false
}

func (h *blobHTTPHandler) cachedBlob(ctx context.Context, workspace, hash string) (*blobCacheLease, error) {
	load := func(ctx context.Context, dir string) (*os.File, int64, error) {
		select {
		case h.slots <- struct{}{}:
			defer func() { <-h.slots }()
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
		return h.verifiedBlobIn(ctx, workspace, hash, dir)
	}
	if h.cache == nil {
		file, _, err := load(ctx, "")
		if err != nil {
			return nil, err
		}
		return newTransientBlobCacheLease(file), nil
	}
	return h.cache.acquire(ctx, workspace+"/"+hash, load)
}

func (h *blobHTTPHandler) verifiedBlob(ctx context.Context, workspace, hash string) (*os.File, int64, error) {
	return h.verifiedBlobIn(ctx, workspace, hash, "")
}

func (h *blobHTTPHandler) verifiedBlobIn(ctx context.Context, workspace, hash, dir string) (*os.File, int64, error) {
	r, err := h.store.open(ctx, workspace, hash)
	if err != nil {
		return nil, 0, err
	}
	defer r.Close()
	file, err := os.CreateTemp(dir, "galpi-blob-*")
	if err != nil {
		return nil, 0, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}()
	hashWriter := sha256.New()
	n, err := io.Copy(io.MultiWriter(file, hashWriter), io.LimitReader(&contextReader{ctx: ctx, r: r}, h.readLimit+1))
	if err != nil {
		return nil, 0, err
	}
	if n < 1 || n > h.readLimit || hex.EncodeToString(hashWriter.Sum(nil)) != hash {
		return nil, 0, errors.New("blob integrity check failed")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	cleanup = false
	return file, n, nil
}

func blobUploadError(w http.ResponseWriter, err error) {
	if errors.Is(err, errBlobEmpty) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if errors.Is(err, errBlobSize) {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	http.Error(w, "read blob upload", http.StatusBadRequest)
}

func blobStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, errBlobNotFound) {
		http.Error(w, "blob not found", http.StatusNotFound)
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return
	}
	http.Error(w, "blob storage failure", http.StatusBadGateway)
}

// blobStoreErrorCtx only suppresses error responses when the current request's
// own context was canceled, preventing upstream or singleflight errors from
// turning into silent HTTP 200 empty-body responses.
func blobStoreErrorCtx(w http.ResponseWriter, reqCtx context.Context, err error) {
	if errors.Is(err, errBlobNotFound) {
		http.Error(w, "blob not found", http.StatusNotFound)
		return
	}
	if reqCtx != nil && reqCtx.Err() != nil {
		return
	}
	http.Error(w, "blob storage failure", http.StatusBadGateway)
}

func newBlobStore(objects revisionObjects) (blobStore, error) {
	switch o := objects.(type) {
	case *driveRevisionObjects:
		return driveBlobStore{o}, nil
	case *gcsRevisionObjects:
		return gcsBlobStore{o}, nil
	case *s3RevisionObjects:
		return s3BlobStore{o}, nil
	case *azureRevisionObjects:
		return azureBlobStore{o}, nil
	default:
		return nil, errors.New("blob storage requires a concrete revision object provider")
	}
}

func blobObjectKey(prefix, workspace, hash string) (string, error) {
	if !artifactHTTPID(workspace) || !validRevisionHash(hash) {
		return "", errors.New("invalid blob object key")
	}
	if prefix != "" {
		for _, segment := range strings.Split(prefix, "/") {
			if segment == "" || segment == "." || segment == ".." {
				return "", errors.New("invalid object prefix")
			}
		}
		prefix += "/"
	}
	return prefix + "blobs/workspaces/" + workspace + "/" + hash, nil
}

type gcsBlobStore struct{ *gcsRevisionObjects }

func (s gcsBlobStore) put(ctx context.Context, workspace, hash string, file *os.File, size int64) (bool, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return false, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	w := s.client.Bucket(s.bucket).Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	created, err := writeGCSIfAbsent(ctx, w, file, func(ctx context.Context) error {
		return s.verify(ctx, workspace, hash, size)
	})
	return created, err
}

func (s gcsBlobStore) open(ctx context.Context, workspace, hash string) (io.ReadCloser, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return nil, err
	}
	r, err := s.client.Bucket(s.bucket).Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, errBlobNotFound
	}
	return r, err
}

func (s gcsBlobStore) verify(ctx context.Context, workspace, hash string, size int64) error {
	return verifyBlob(s, ctx, workspace, hash, size)
}

type s3BlobStore struct{ *s3RevisionObjects }

func (s s3BlobStore) put(ctx context.Context, workspace, hash string, file *os.File, size int64) (bool, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return false, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	// S3-compatible multipart completion does not enforce If-None-Match on all
	// providers. A single PUT preserves the immutable create condition for the
	// configured 1 GiB maximum, below S3's 5 GiB single-request limit.
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err = s.client.PutObject(ctx, s.bucket, name, file, size, opts)
	if err == nil {
		return true, nil
	}
	if minio.ToErrorResponse(err).StatusCode != http.StatusPreconditionFailed {
		return false, err
	}
	return false, s.verify(ctx, workspace, hash, size)
}
func (s s3BlobStore) open(ctx context.Context, workspace, hash string) (io.ReadCloser, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	// Peek 1 byte to trigger the GET synchronously and translate NoSuchKey
	// without issuing an extra HeadObject via r.Stat().
	var first [1]byte
	n, readErr := r.Read(first[:])
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		_ = r.Close()
		if minio.ToErrorResponse(readErr).Code == "NoSuchKey" || minio.ToErrorResponse(readErr).StatusCode == http.StatusNotFound {
			return nil, errBlobNotFound
		}
		return nil, readErr
	}
	if n == 0 {
		return r, nil
	}
	return &limitedReadCloser{Reader: io.MultiReader(bytes.NewReader(first[:n]), r), closer: r}, nil
}
func (s s3BlobStore) verify(ctx context.Context, workspace, hash string, size int64) error {
	return verifyBlob(s, ctx, workspace, hash, size)
}

type azureBlobStore struct{ *azureRevisionObjects }

func (s azureBlobStore) put(ctx context.Context, workspace, hash string, file *os.File, size int64) (bool, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return false, err
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	any := azcore.ETagAny
	_, err = s.client.UploadFile(ctx, s.bucket, name, file, &azblob.UploadFileOptions{AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any}}})
	if err == nil {
		return true, nil
	}
	var responseErr *azcore.ResponseError
	if !errors.As(err, &responseErr) || (responseErr.StatusCode != http.StatusPreconditionFailed && !(responseErr.StatusCode == http.StatusConflict && responseErr.ErrorCode == "BlobAlreadyExists")) {
		return false, err
	}
	return false, s.verify(ctx, workspace, hash, size)
}
func (s azureBlobStore) open(ctx context.Context, workspace, hash string) (io.ReadCloser, error) {
	name, err := blobObjectKey(s.prefix, workspace, hash)
	if err != nil {
		return nil, err
	}
	response, err := s.client.DownloadStream(ctx, s.bucket, name, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return nil, errBlobNotFound
	}
	if err != nil {
		return nil, err
	}
	if response.Body == nil {
		return nil, errors.New("blob response has no body")
	}
	return response.Body, nil
}
func (s azureBlobStore) verify(ctx context.Context, workspace, hash string, size int64) error {
	return verifyBlob(s, ctx, workspace, hash, size)
}

func verifyBlob(store interface {
	open(context.Context, string, string) (io.ReadCloser, error)
}, ctx context.Context, workspace, hash string, size int64) error {
	r, err := store.open(ctx, workspace, hash)
	if err != nil {
		return err
	}
	defer r.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(&contextReader{ctx: ctx, r: r}, size+1))
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != hash {
		return errors.New("immutable blob collision")
	}
	return nil
}
