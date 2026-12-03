package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/minio/minio-go/v7"
)

const blobHTTPPrefix = "/api/v1/blobs/workspaces/"
const blobUploadConcurrency = 2
const blobUploadReadTimeout = 30 * time.Minute

var errBlobNotFound = errors.New("blob not found")

// blobUploadConcurrency bounds concurrent spool operations. The process needs
// temporary disk space for two 1 GiB verified reads after a limit reduction.
type blobHTTPHandler struct {
	store     blobStore
	limit     int64
	readLimit int64
	slots     chan struct{}
	cache     *blobCache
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
	cache, err := newBlobCacheFromEnv()
	if err != nil {
		return nil, err
	}
	return &blobHTTPHandler{store: store, limit: limit, readLimit: maxConfiguredBodyBytes, slots: make(chan struct{}, blobUploadConcurrency), cache: cache}, nil
}

// Close removes this process's private verified blob cache.
func (h *blobHTTPHandler) Close() error {
	if h.cache == nil {
		return nil
	}
	return h.cache.Close()
}

func (h *blobHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path || r.URL.ForceQuery {
		http.Error(w, "ambiguous request target", http.StatusBadRequest)
		return
	}
	workspace, hash, ok := blobHTTPPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	switch {
	case r.Method == http.MethodPost && hash == "":
		h.upload(w, r, workspace)
	case r.Method == http.MethodGet && hash != "":
		h.download(w, r, workspace, hash)
	default:
		http.NotFound(w, r)
	}
}

func blobHTTPPath(path string) (workspace, hash string, ok bool) {
	tail, ok := strings.CutPrefix(path, blobHTTPPrefix)
	if !ok {
		return "", "", false
	}
	parts := strings.Split(tail, "/")
	if len(parts) == 1 && artifactHTTPID(parts[0]) {
		return parts[0], "", true
	}
	if len(parts) == 2 && artifactHTTPID(parts[0]) && validRevisionHash(parts[1]) {
		return parts[0], parts[1], true
	}
	return "", "", false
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
	if r.ContentLength > h.limit {
		http.Error(w, "blob size is outside the configured limit", http.StatusRequestEntityTooLarge)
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
	file, size, hash, err := stageBlob(r.Context(), r.Body, h.limit)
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
	lease, err := h.cachedBlob(r.Context(), workspace, hash)
	if err != nil {
		blobStoreError(w, err)
		return
	}
	defer lease.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+hash+`"`)
	http.ServeContent(w, r, hash, time.Time{}, lease.file)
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
	if _, err := r.Stat(); err != nil {
		_ = r.Close()
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			return nil, errBlobNotFound
		}
		return nil, err
	}
	return r, nil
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
