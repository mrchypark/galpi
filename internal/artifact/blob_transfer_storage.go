package artifact

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/iterator"
)

func stagedObjectName(prefix, key string) (string, error) {
	if key == "" || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return "", errors.New("invalid staged object key")
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", errors.New("invalid staged object key")
		}
	}
	if prefix == "" {
		return key, nil
	}
	for _, segment := range strings.Split(prefix, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", errors.New("invalid object prefix")
		}
	}
	return prefix + "/" + key, nil
}

func stagedObjectPrefix(prefix, keyPrefix string) (string, error) {
	if keyPrefix == "" || strings.HasPrefix(keyPrefix, "/") || strings.Contains(keyPrefix, "//") {
		return "", errors.New("invalid staged object prefix")
	}
	for _, segment := range strings.Split(strings.TrimSuffix(keyPrefix, "/"), "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", errors.New("invalid staged object prefix")
		}
	}
	name := keyPrefix
	if prefix != "" {
		name = prefix + "/" + keyPrefix
	}
	return name, nil
}

func stripStagedPrefix(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return strings.TrimPrefix(name, prefix+"/")
}

func (s *gcsRevisionObjects) maxTransferSize() int64   { return maxConfiguredBlobBytes }
func (s *s3RevisionObjects) maxTransferSize() int64    { return maxConfiguredBlobBytes }
func (s *azureRevisionObjects) maxTransferSize() int64 { return maxConfiguredBlobBytes }
func (s driveBlobStore) maxTransferSize() int64        { return maxDriveFileBytes }

func (s driveBlobStore) deleteFinalBlob(ctx context.Context, workspace, hash string) error {
	return s.objects.deleteBody(ctx, blobLogicalKey(workspace, hash), true)
}

func (s driveBlobStore) verifyNativeBlobSHA256(ctx context.Context, workspace, hash string, size int64) (bool, error) {
	return s.objects.verifyNativeBodySHA256(ctx, blobLogicalKey(workspace, hash), true, hash, size)
}

func (s s3BlobStore) verifyNativeSHA256(ctx context.Context, stagedKey, sha256Hex string, size int64) (bool, string, error) {
	return s.s3RevisionObjects.verifyNativeSHA256(ctx, stagedKey, sha256Hex, size)
}

func sha256HexToBase64(sha256Hex string) (string, error) {
	raw, err := hex.DecodeString(sha256Hex)
	if err != nil || len(raw) != 32 {
		return "", errors.New("invalid sha256 hex digest")
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// verifyNativeSHA256 checks whether S3 recorded an authoritative full-object
// SHA-256 checksum matching sha256Hex and size. Composite multipart checksums
// (containing "-", ChecksumMode=="COMPOSITE", or multipart ETag without
// FULL_OBJECT mode) and providers that omit ChecksumSHA256 return
// (false, "", nil) so callers fall back to streaming readback.
func (s *s3RevisionObjects) verifyNativeSHA256(ctx context.Context, stagedKey, sha256Hex string, size int64) (bool, string, error) {
	expectedB64, err := sha256HexToBase64(sha256Hex)
	if err != nil {
		return false, "", err
	}
	name, err := stagedObjectName(s.prefix, stagedKey)
	if err != nil {
		return false, "", err
	}
	info, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{Checksum: true})
	if err != nil {
		if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
			return false, "", errBlobNotFound
		}
		return false, "", err
	}
	if info.Size != size {
		return false, "", errors.New("blob staging size mismatch")
	}
	got := strings.TrimSpace(info.ChecksumSHA256)
	mode := strings.TrimSpace(info.ChecksumMode)
	if got == "" || strings.Contains(got, "-") || (mode != "" && !strings.EqualFold(mode, "FULL_OBJECT")) || (strings.Contains(info.ETag, "-") && !strings.EqualFold(mode, "FULL_OBJECT")) {
		return false, "", nil
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(expectedB64)) != 1 {
		return false, "", errors.New("blob staging native sha256 mismatch")
	}
	return true, info.ETag, nil
}

func (s *gcsRevisionObjects) putStagedObject(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return err
	}
	w := s.client.Bucket(s.bucket).Object(name).NewWriter(ctx)
	w.ChunkSize = revisionStreamBufferSize
	if err := copyRevisionStream(ctx, w, body); err != nil {
		_ = w.CloseWithError(err)
		return err
	}
	return w.Close()
}

func (s *gcsRevisionObjects) putStagedObjectIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	w := s.client.Bucket(s.bucket).Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ChunkSize = revisionStreamBufferSize
	if err := copyRevisionStream(ctx, w, body); err != nil {
		_ = w.CloseWithError(err)
		if gcsPreconditionFailed(err) {
			return false, nil
		}
		return false, err
	}
	if err := w.Close(); err != nil {
		if gcsPreconditionFailed(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *gcsRevisionObjects) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.Bucket(s.bucket).Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, errBlobNotFound
	}
	return r, err
}

func (s *gcsRevisionObjects) deleteStagedObject(ctx context.Context, key string) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	err = s.client.Bucket(s.bucket).Object(name).Delete(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil
	}
	return err
}

func (s *gcsRevisionObjects) listStagedObjects(ctx context.Context, keyPrefix string) ([]string, error) {
	prefix, err := stagedObjectPrefix(s.prefix, keyPrefix)
	if err != nil {
		return nil, err
	}
	it := s.client.Bucket(s.bucket).Objects(ctx, &storage.Query{Prefix: prefix})
	var keys []string
	for {
		obj, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		keys = append(keys, stripStagedPrefix(s.prefix, obj.Name))
	}
	return keys, nil
}

func (s *gcsRevisionObjects) putFinalObject(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	w := s.client.Bucket(s.bucket).Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ChunkSize = revisionStreamBufferSize
	w.ContentType = "application/octet-stream"
	if err := copyRevisionStream(ctx, w, body); err != nil {
		_ = w.CloseWithError(err)
		if gcsPreconditionFailed(err) {
			return false, nil
		}
		return false, err
	}
	if err := w.Close(); err != nil {
		if gcsPreconditionFailed(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *gcsRevisionObjects) publishStagedObject(ctx context.Context, stagingKey, finalKey string, size int64) (bool, error) {
	source, err := stagedObjectName(s.prefix, stagingKey)
	if err != nil {
		return false, err
	}
	destination, err := stagedObjectName(s.prefix, finalKey)
	if err != nil {
		return false, err
	}
	dst := s.client.Bucket(s.bucket).Object(destination).If(storage.Conditions{DoesNotExist: true})
	attrs, err := dst.CopierFrom(s.client.Bucket(s.bucket).Object(source)).Run(ctx)
	if gcsPreconditionFailed(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if attrs == nil {
		return false, errors.New("GCS published object metadata is missing")
	}
	if attrs.Size != size {
		_ = s.deleteStagedObject(ctx, finalKey)
		return false, errors.New("GCS published object size mismatch")
	}
	return true, nil
}

func (s *gcsRevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	size, _, err := s.statBlobVersion(ctx, workspace, hash)
	return size, err
}

func (s *gcsRevisionObjects) statBlobVersion(ctx context.Context, workspace, hash string) (int64, string, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, "", err
	}
	attrs, err := s.client.Bucket(s.bucket).Object(name).Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return 0, "", errBlobNotFound
	}
	if err != nil {
		return 0, "", err
	}
	version := ""
	if attrs.Generation > 0 {
		version = strconv.FormatInt(attrs.Generation, 10)
	}
	return attrs.Size, version, nil
}

func (s *gcsRevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	return s.openBlobRangeVersioned(ctx, workspace, hash, offset, length, "")
}

func (s *gcsRevisionObjects) openBlobRangeVersioned(ctx context.Context, workspace, hash string, offset, length int64, version string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	object := s.client.Bucket(s.bucket).Object(name)
	if version != "" {
		generation, err := strconv.ParseInt(version, 10, 64)
		if err != nil {
			return nil, errors.New("invalid GCS object generation")
		}
		object = object.If(storage.Conditions{GenerationMatch: generation})
	}
	r, err := object.NewRangeReader(ctx, offset, length)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, errBlobNotFound
	}
	return r, err
}

func (s *s3RevisionObjects) putStagedObject(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return err
	}
	_, err = s.client.PutObject(ctx, s.bucket, name, body, size, minio.PutObjectOptions{ContentType: "application/octet-stream", DisableMultipart: true})
	return err
}

func (s *s3RevisionObjects) putStagedObjectIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err = s.client.PutObject(ctx, s.bucket, name, body, size, opts)
	if minio.ToErrorResponse(err).StatusCode == http.StatusPreconditionFailed {
		return false, nil
	}
	return err == nil, err
}

type s3ETagReadCloser struct {
	io.ReadCloser
	etag string
}

func (r *s3ETagReadCloser) ETag() string { return r.etag }

func (s *s3RevisionObjects) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	info, err := r.Stat()
	if err != nil {
		_ = r.Close()
		if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
			return nil, errBlobNotFound
		}
		return nil, err
	}
	return &s3ETagReadCloser{ReadCloser: r, etag: info.ETag}, nil
}

func (s *s3RevisionObjects) deleteStagedObject(ctx context.Context, key string) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	err = s.client.RemoveObject(ctx, s.bucket, name, minio.RemoveObjectOptions{})
	if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
		return nil
	}
	return err
}

func (s *s3RevisionObjects) listStagedObjects(ctx context.Context, keyPrefix string) ([]string, error) {
	prefix, err := stagedObjectPrefix(s.prefix, keyPrefix)
	if err != nil {
		return nil, err
	}
	var keys []string
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		keys = append(keys, stripStagedPrefix(s.prefix, obj.Key))
	}
	return keys, nil
}

func (s *s3RevisionObjects) abortStaleMultipart(ctx context.Context, keyPrefix string, before time.Time) error {
	prefix, err := stagedObjectPrefix(s.prefix, keyPrefix)
	if err != nil {
		return err
	}
	core := minio.Core{Client: s.client}
	keyMarker, uploadIDMarker := "", ""
	for {
		result, err := core.ListMultipartUploads(ctx, s.bucket, prefix, keyMarker, uploadIDMarker, "", 1000)
		if err != nil {
			return err
		}
		for _, upload := range result.Uploads {
			if upload.Initiated.Before(before) {
				_ = core.AbortMultipartUpload(ctx, s.bucket, upload.Key, upload.UploadID)
			}
		}
		if !result.IsTruncated {
			return nil
		}
		if result.NextKeyMarker == keyMarker && result.NextUploadIDMarker == uploadIDMarker {
			return errors.New("S3 multipart listing did not advance")
		}
		keyMarker, uploadIDMarker = result.NextKeyMarker, result.NextUploadIDMarker
	}
}

func (s *s3RevisionObjects) putFinalObject(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	if _, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{}); err == nil {
		return false, nil
	} else if minio.ToErrorResponse(err).StatusCode != http.StatusNotFound {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	partSize := uint64(64 << 20)
	if needed := uint64((size + blobMaxParts - 1) / blobMaxParts); needed > partSize {
		partSize = (needed + (1 << 20) - 1) &^ ((1 << 20) - 1)
	}
	if partSize > uint64(5<<30) {
		return false, errors.New("blob needs parts above the S3 maximum")
	}
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", PartSize: partSize}
	_, err = s.client.PutObject(ctx, s.bucket, name, body, size, opts)
	return err == nil, err
}

func (s *s3RevisionObjects) publishStagedObject(ctx context.Context, stagingKey, finalKey string, size int64) (bool, error) {
	return s.publishStagedObjectIfMatch(ctx, stagingKey, finalKey, size, "")
}

func (s *s3RevisionObjects) publishStagedObjectIfMatch(ctx context.Context, stagingKey, finalKey string, size int64, matchETag string) (bool, error) {
	source, err := stagedObjectName(s.prefix, stagingKey)
	if err != nil {
		return false, err
	}
	destination, err := stagedObjectName(s.prefix, finalKey)
	if err != nil {
		return false, err
	}
	if _, err := s.client.StatObject(ctx, s.bucket, destination, minio.StatObjectOptions{}); err == nil {
		return false, nil
	} else if minio.ToErrorResponse(err).StatusCode != http.StatusNotFound {
		return false, err
	}
	if matchETag == "" {
		info, err := s.client.StatObject(ctx, s.bucket, source, minio.StatObjectOptions{})
		if err != nil {
			return false, err
		}
		if info.Size != size {
			return false, errors.New("blob staging size mismatch")
		}
		matchETag = info.ETag
	}
	if size <= 5_000_000_000 {
		srcOpts := minio.CopySrcOptions{Bucket: s.bucket, Object: source}
		if matchETag != "" {
			srcOpts.MatchETag = matchETag
		}
		_, err = s.client.CopyObject(ctx, minio.CopyDestOptions{Bucket: s.bucket, Object: destination, ContentType: "application/octet-stream"}, srcOpts)
		if err != nil {
			return false, err
		}
		published, err := s.client.StatObject(ctx, s.bucket, destination, minio.StatObjectOptions{})
		if err != nil {
			return false, err
		}
		if published.Size != size {
			_ = s.deleteStagedObject(ctx, destination)
			return false, errors.New("S3 published object size mismatch")
		}
		return true, nil
	}
	core := minio.Core{Client: s.client}
	uploadID, err := core.NewMultipartUpload(ctx, s.bucket, destination, minio.PutObjectOptions{ContentType: "application/octet-stream"})
	if err != nil {
		return false, err
	}
	var copyHeaders map[string]string
	if matchETag != "" {
		copyHeaders = map[string]string{"x-amz-copy-source-if-match": matchETag}
	}
	const copyPartSize int64 = 5_000_000_000
	parts := make([]minio.CompletePart, 0, (size+copyPartSize-1)/copyPartSize)
	for offset, number := int64(0), 1; offset < size; offset, number = offset+copyPartSize, number+1 {
		length := copyPartSize
		if remaining := size - offset; remaining < length {
			length = remaining
		}
		part, err := core.CopyObjectPart(ctx, s.bucket, source, s.bucket, destination, uploadID, number, offset, length, copyHeaders)
		if err != nil {
			_ = core.AbortMultipartUpload(ctx, s.bucket, destination, uploadID)
			return false, err
		}
		part.PartNumber = number
		parts = append(parts, part)
	}
	if _, err := core.CompleteMultipartUpload(ctx, s.bucket, destination, uploadID, parts, minio.PutObjectOptions{}); err != nil {
		_ = core.AbortMultipartUpload(ctx, s.bucket, destination, uploadID)
		return false, err
	}
	published, err := s.client.StatObject(ctx, s.bucket, destination, minio.StatObjectOptions{})
	if err != nil {
		return false, err
	}
	if published.Size != size {
		_ = s.deleteStagedObject(ctx, destination)
		return false, errors.New("S3 published object size mismatch")
	}
	return true, nil
}

func (s *s3RevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	size, _, err := s.statBlobVersion(ctx, workspace, hash)
	return size, err
}

func (s *s3RevisionObjects) statBlobVersion(ctx context.Context, workspace, hash string) (int64, string, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, "", err
	}
	info, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{})
	if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
		return 0, "", errBlobNotFound
	}
	if err != nil {
		return 0, "", err
	}
	return info.Size, strings.Trim(info.ETag, `"`), nil
}

func (s *s3RevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	return s.openBlobRangeVersioned(ctx, workspace, hash, offset, length, "")
}

func (s *s3RevisionObjects) openBlobRangeVersioned(ctx context.Context, workspace, hash string, offset, length int64, version string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	opts := minio.GetObjectOptions{}
	if version != "" {
		if err := opts.SetMatchETag(version); err != nil {
			return nil, err
		}
	}
	if length > 0 {
		if err := opts.SetRange(offset, offset+length-1); err != nil {
			return nil, err
		}
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, opts)
	if err != nil {
		return nil, err
	}
	// Peek 1 byte to trigger the ranged GET synchronously (catching 404/412
	// before HTTP response headers are written) without an extra HeadObject.
	var first [1]byte
	n, readErr := r.Read(first[:])
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		_ = r.Close()
		if minio.ToErrorResponse(readErr).StatusCode == http.StatusNotFound || minio.ToErrorResponse(readErr).Code == "NoSuchKey" {
			return nil, errBlobNotFound
		}
		return nil, readErr
	}
	if n == 0 {
		return &limitedReadCloser{Reader: io.LimitReader(r, length), closer: r}, nil
	}
	return &limitedReadCloser{Reader: io.LimitReader(io.MultiReader(bytes.NewReader(first[:n]), r), length), closer: r}, nil
}

type limitedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (r *limitedReadCloser) Close() error { return r.closer.Close() }

func (s *azureRevisionObjects) putStagedObject(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return err
	}
	blockSize := int64(8 << 20)
	if needed := (size + 49999) / 50000; needed > blockSize {
		blockSize = (needed + (1 << 20) - 1) &^ ((1 << 20) - 1)
	}
	_, err = s.client.UploadStream(ctx, s.bucket, name, body, &azblob.UploadStreamOptions{BlockSize: blockSize, Concurrency: 4})
	return err
}

func (s *azureRevisionObjects) putStagedObjectIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	any := azcore.ETagAny
	_, err = s.client.UploadStream(ctx, s.bucket, name, body, &azblob.UploadStreamOptions{BlockSize: max(size, 1<<20), Concurrency: 1, AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any}}})
	if azurePreconditionFailed(err) {
		return false, nil
	}
	return err == nil, err
}

func (s *azureRevisionObjects) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, key)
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

func (s *azureRevisionObjects) deleteStagedObject(ctx context.Context, key string) error {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return err
	}
	_, err = s.client.DeleteBlob(ctx, s.bucket, name, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return nil
	}
	return err
}

func (s *azureRevisionObjects) listStagedObjects(ctx context.Context, keyPrefix string) ([]string, error) {
	prefix, err := stagedObjectPrefix(s.prefix, keyPrefix)
	if err != nil {
		return nil, err
	}
	pager := s.client.ServiceClient().NewContainerClient(s.bucket).NewListBlobsFlatPager(&azblob.ListBlobsFlatOptions{Prefix: &prefix})
	var keys []string
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Segment.BlobItems {
			if item.Name != nil {
				keys = append(keys, stripStagedPrefix(s.prefix, *item.Name))
			}
		}
	}
	return keys, nil
}

func (s *azureRevisionObjects) putFinalObject(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if _, err := s.statBlob(ctx, blobWorkspaceFromLogicalKey(key), blobHashFromLogicalKey(key)); err == nil {
		return false, nil
	} else if !errors.Is(err, errBlobNotFound) {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return false, err
	}
	blockSize := int64(8 << 20)
	if needed := (size + 49999) / 50000; needed > blockSize {
		blockSize = (needed + (1 << 20) - 1) &^ ((1 << 20) - 1)
	}
	any := azcore.ETagAny
	_, err = s.client.UploadStream(ctx, s.bucket, name, body, &azblob.UploadStreamOptions{BlockSize: blockSize, Concurrency: 4, AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any}}})
	if azurePreconditionFailed(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	publishedSize, _, err := s.statBlobVersion(ctx, blobWorkspaceFromLogicalKey(key), blobHashFromLogicalKey(key))
	if err != nil {
		return false, err
	}
	if publishedSize != size {
		return false, errors.New("Azure published object size mismatch")
	}
	return true, nil
}

func (s *azureRevisionObjects) publishStagedObject(ctx context.Context, stagingKey, finalKey string, size int64) (bool, error) {
	reader := &stagedObjectReader{ctx: ctx, store: azureBlobStore{s}, key: stagingKey, size: size}
	defer reader.Close()
	created, err := s.putFinalObject(ctx, finalKey, reader, size)
	if err != nil {
		if publishedSize, _, statErr := s.statBlobVersion(ctx, blobWorkspaceFromLogicalKey(finalKey), blobHashFromLogicalKey(finalKey)); statErr == nil && publishedSize != size {
			_ = s.deleteStagedObject(ctx, finalKey)
		}
		return false, err
	}
	if !created {
		return false, nil
	}
	if err := verifyBlob(azureBlobStore{s}, ctx, blobWorkspaceFromLogicalKey(finalKey), blobHashFromLogicalKey(finalKey), size); err != nil {
		_ = s.deleteStagedObject(ctx, finalKey)
		return false, err
	}
	return true, nil
}

func (s *azureRevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	size, _, err := s.statBlobVersion(ctx, workspace, hash)
	return size, err
}

func (s *azureRevisionObjects) statBlobVersion(ctx context.Context, workspace, hash string) (int64, string, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, "", err
	}
	props, err := s.client.ServiceClient().NewContainerClient(s.bucket).NewBlobClient(name).GetProperties(ctx, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return 0, "", errBlobNotFound
	}
	if err != nil {
		return 0, "", err
	}
	if props.ContentLength == nil {
		return 0, "", errors.New("blob response has no length")
	}
	version := ""
	if props.ETag != nil {
		version = string(*props.ETag)
	}
	return *props.ContentLength, version, nil
}

func (s *azureRevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	return s.openBlobRangeVersioned(ctx, workspace, hash, offset, length, "")
}

func (s *azureRevisionObjects) openBlobRangeVersioned(ctx context.Context, workspace, hash string, offset, length int64, version string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	options := &azblob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: offset, Count: length}}
	if version != "" {
		etag := azcore.ETag(version)
		options.AccessConditions = &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: &etag}}
	}
	response, err := s.client.DownloadStream(ctx, s.bucket, name, options)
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

func blobWorkspaceFromLogicalKey(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) >= 4 {
		return parts[2]
	}
	return ""
}

func blobHashFromLogicalKey(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) >= 4 {
		return parts[3]
	}
	return ""
}

func (s driveBlobStore) putStagedObject(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	store, ok := s.objects.revisionObjects.(blobStagingStore)
	if !ok {
		return errors.New("Drive staging requires an object store with transfer support")
	}
	return store.putStagedObject(ctx, key, body, size)
}

func (s driveBlobStore) putStagedObjectIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	store, ok := s.objects.revisionObjects.(blobStagingStore)
	if !ok {
		return false, errors.New("Drive staging requires an object store with transfer support")
	}
	return store.putStagedObjectIfAbsent(ctx, key, body, size)
}

func (s driveBlobStore) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	store, ok := s.objects.revisionObjects.(blobStagingStore)
	if !ok {
		return nil, errors.New("Drive staging requires an object store with transfer support")
	}
	return store.openStagedObject(ctx, key)
}

func (s driveBlobStore) deleteStagedObject(ctx context.Context, key string) error {
	store, ok := s.objects.revisionObjects.(blobStagingStore)
	if !ok {
		return errors.New("Drive staging requires an object store with transfer support")
	}
	return store.deleteStagedObject(ctx, key)
}

func (s driveBlobStore) listStagedObjects(ctx context.Context, prefix string) ([]string, error) {
	store, ok := s.objects.revisionObjects.(blobStagingStore)
	if !ok {
		return nil, errors.New("Drive staging requires an object store with transfer support")
	}
	return store.listStagedObjects(ctx, prefix)
}

func (s driveBlobStore) putFinalObject(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if size > maxDriveFileBytes {
		return false, errors.New("Drive blob transfers are limited to 5 TB")
	}
	if _, err := s.statBlob(ctx, blobWorkspaceFromLogicalKey(key), blobHashFromLogicalKey(key)); err == nil {
		return false, nil
	} else if !errors.Is(err, errBlobNotFound) {
		return false, err
	}
	return s.objects.putBodyLimited(ctx, key, true, body, size, maxDriveFileBytes)
}

func (s driveBlobStore) publishStagedObject(context.Context, string, string, int64) (bool, error) {
	return false, errors.New("Drive does not support direct staging")
}

func (s driveBlobStore) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	size, _, err := s.statBlobVersion(ctx, workspace, hash)
	return size, err
}

func (s driveBlobStore) statBlobVersion(ctx context.Context, workspace, hash string) (int64, string, error) {
	size, err := s.objects.statBody(ctx, blobLogicalKey(workspace, hash), true)
	if errors.Is(err, errRevisionObjectNotFound) {
		return 0, "", errBlobNotFound
	}
	if err != nil {
		return 0, "", err
	}
	return size, "", nil
}

func (s driveBlobStore) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	return s.openBlobRangeVersioned(ctx, workspace, hash, offset, length, "")
}

func (s driveBlobStore) openBlobRangeVersioned(ctx context.Context, workspace, hash string, offset, length int64, _ string) (io.ReadCloser, error) {
	r, err := s.objects.openBodyRange(ctx, blobLogicalKey(workspace, hash), true, offset, length)
	if errors.Is(err, errRevisionObjectNotFound) {
		return nil, errBlobNotFound
	}
	if err != nil {
		return nil, err
	}
	return r, nil
}

func newBlobPresigner(store blobStore, cfg blobTransferConfig) (blobPresigner, error) {
	switch s := store.(type) {
	case s3BlobStore:
		return newS3BlobPresigner(s, cfg)
	case *s3BlobStore:
		return newS3BlobPresigner(*s, cfg)
	case gcsBlobStore:
		return &gcsBlobPresigner{store: s}, nil
	case *gcsBlobStore:
		return &gcsBlobPresigner{store: *s}, nil
	case azureBlobStore:
		if s.sasCred == nil {
			return nil, nil
		}
		return &azureBlobPresigner{store: s}, nil
	case *azureBlobStore:
		if s.sasCred == nil {
			return nil, nil
		}
		return &azureBlobPresigner{store: *s}, nil
	default:
		return nil, nil
	}
}

type s3BlobPresigner struct {
	store  s3BlobStore
	signer *minio.Client
}

func newS3BlobPresigner(store s3BlobStore, _ blobTransferConfig) (blobPresigner, error) {
	signer := store.client
	if value := strings.TrimSpace(os.Getenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT")); value != "" {
		endpoint, err := parseBlobPublicEndpoint(value)
		if err != nil {
			return nil, err
		}
		client, err := minio.New(endpoint.URL, &minio.Options{Creds: store.creds, Secure: endpoint.Secure, Region: store.region})
		if err != nil {
			return nil, fmt.Errorf("create S3 public signing client: %w", err)
		}
		signer = client
	}
	return &s3BlobPresigner{store: store, signer: signer}, nil
}

func (p *s3BlobPresigner) directMaxSize() int64 { return maxConfiguredBlobBytes }

func (p *s3BlobPresigner) beginDirect(ctx context.Context, session blobUploadSession, ttl time.Duration) (string, []blobUploadPart, error) {
	name, err := stagedObjectName(p.store.prefix, session.StagingKey)
	if err != nil {
		return "", nil, err
	}
	// Single-part uploads within S3's 5 GB single-PUT ceiling use a presigned
	// PutObject with x-amz-checksum-sha256 so S3 verifies full-object SHA-256
	// server-side without Create/CompleteMultipartUpload or readback GetObject.
	if session.Parts == 1 && session.Size <= blobDirectSingleUploadMax {
		checksumB64, err := sha256HexToBase64(session.SHA256)
		if err != nil {
			return "", nil, err
		}
		signedHeaders := make(http.Header, 2)
		signedHeaders.Set("Content-Type", "application/octet-stream")
		signedHeaders.Set("x-amz-checksum-sha256", checksumB64)
		value, err := p.signer.PresignHeader(ctx, http.MethodPut, p.store.bucket, name, ttl, nil, signedHeaders)
		if err != nil {
			return "", nil, err
		}
		headers := map[string]string{
			"Content-Type":          "application/octet-stream",
			"x-amz-checksum-sha256": checksumB64,
		}
		return "", []blobUploadPart{{Number: 1, URL: value.String(), Headers: headers}}, nil
	}
	core := minio.Core{Client: p.store.client}
	uploadID, err := core.NewMultipartUpload(ctx, p.store.bucket, name, minio.PutObjectOptions{ContentType: "application/octet-stream"})
	if err != nil {
		return "", nil, err
	}
	parts := make([]blobUploadPart, 0, session.Parts)
	for number := 1; number <= session.Parts; number++ {
		value, err := p.presignPart(ctx, name, uploadID, number, ttl)
		if err != nil {
			_ = core.AbortMultipartUpload(ctx, p.store.bucket, name, uploadID)
			return "", nil, err
		}
		parts = append(parts, blobUploadPart{Number: number, URL: value})
	}
	return uploadID, parts, nil
}

func (p *s3BlobPresigner) presignPart(ctx context.Context, name, uploadID string, number int, ttl time.Duration) (string, error) {
	value, err := p.signer.Presign(ctx, http.MethodPut, p.store.bucket, name, ttl, url.Values{"partNumber": {strconv.Itoa(number)}, "uploadId": {uploadID}})
	if err != nil {
		return "", err
	}
	return value.String(), nil
}

func (p *s3BlobPresigner) finishDirect(ctx context.Context, session blobUploadSession, parts []blobCompletedPart) error {
	if session.ProviderUploadID == "" && session.Parts == 1 {
		return nil
	}
	if session.ProviderUploadID == "" {
		return errors.New("blob upload has no provider upload ID")
	}
	if len(parts) != session.Parts {
		return errors.New("blob upload parts are incomplete")
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].Number < parts[j].Number })
	completed := make([]minio.CompletePart, 0, len(parts))
	for i, part := range parts {
		if part.Number != i+1 || strings.TrimSpace(part.ETag) == "" {
			return errors.New("blob upload parts are invalid")
		}
		completed = append(completed, minio.CompletePart{PartNumber: part.Number, ETag: strings.Trim(part.ETag, `"`)})
	}
	name, err := stagedObjectName(p.store.prefix, session.StagingKey)
	if err != nil {
		return err
	}
	_, err = minio.Core{Client: p.store.client}.CompleteMultipartUpload(ctx, p.store.bucket, name, session.ProviderUploadID, completed, minio.PutObjectOptions{})
	return err
}

func (p *s3BlobPresigner) abortDirect(ctx context.Context, session blobUploadSession) error {
	if session.ProviderUploadID == "" {
		return nil
	}
	name, err := stagedObjectName(p.store.prefix, session.StagingKey)
	if err != nil {
		return err
	}
	err = minio.Core{Client: p.store.client}.AbortMultipartUpload(ctx, p.store.bucket, name, session.ProviderUploadID)
	response := minio.ToErrorResponse(err)
	if err != nil && response.Code != "NoSuchUpload" && response.StatusCode != http.StatusNotFound {
		return err
	}
	return nil
}

func (p *s3BlobPresigner) downloadURL(ctx context.Context, workspace, hash string, ttl time.Duration) (string, error) {
	name, err := blobObjectKey(p.store.prefix, workspace, hash)
	if err != nil {
		return "", err
	}
	value, err := p.signer.PresignedGetObject(ctx, p.store.bucket, name, ttl, nil)
	if err != nil {
		return "", err
	}
	return value.String(), nil
}

type gcsBlobPresigner struct{ store gcsBlobStore }

func (p *gcsBlobPresigner) directMaxSize() int64 { return blobDirectSingleUploadMax }

func (p *gcsBlobPresigner) beginDirect(ctx context.Context, session blobUploadSession, ttl time.Duration) (string, []blobUploadPart, error) {
	name, err := stagedObjectName(p.store.prefix, session.StagingKey)
	if err != nil {
		return "", nil, err
	}
	value, err := p.signedURL(name, http.MethodPut, ttl, "application/octet-stream")
	if err != nil {
		return "", nil, err
	}
	return "", []blobUploadPart{{Number: 1, URL: value, Headers: map[string]string{"Content-Type": "application/octet-stream"}}}, nil
}

func (p *gcsBlobPresigner) finishDirect(context.Context, blobUploadSession, []blobCompletedPart) error {
	return nil
}

func (p *gcsBlobPresigner) abortDirect(context.Context, blobUploadSession) error { return nil }

func (p *gcsBlobPresigner) downloadURL(ctx context.Context, workspace, hash string, ttl time.Duration) (string, error) {
	name, err := blobObjectKey(p.store.prefix, workspace, hash)
	if err != nil {
		return "", err
	}
	return p.signedURL(name, http.MethodGet, ttl, "")
}

func (p *gcsBlobPresigner) signedURL(name, method string, ttl time.Duration, contentType string) (string, error) {
	opts := &storage.SignedURLOptions{Method: method, Expires: time.Now().Add(ttl), Scheme: storage.SigningSchemeV4, Insecure: p.store.signingInsecure}
	if contentType != "" {
		opts.ContentType = contentType
	}
	if method == http.MethodPut {
		opts.QueryParameters = url.Values{"ifGenerationMatch": {"0"}}
	}
	if p.store.signingEmail != "" && len(p.store.signingKey) > 0 {
		opts.GoogleAccessID, opts.PrivateKey = p.store.signingEmail, p.store.signingKey
	}
	return p.store.client.Bucket(p.store.bucket).SignedURL(name, opts)
}

type azureBlobPresigner struct{ store azureBlobStore }

func (p *azureBlobPresigner) directMaxSize() int64 { return blobDirectSingleUploadMax }

func (p *azureBlobPresigner) beginDirect(ctx context.Context, session blobUploadSession, ttl time.Duration) (string, []blobUploadPart, error) {
	name, err := stagedObjectName(p.store.prefix, session.StagingKey)
	if err != nil {
		return "", nil, err
	}
	permissions := sas.BlobPermissions{Create: true, Write: true}
	value, err := p.sign(name, permissions.String(), ttl)
	if err != nil {
		return "", nil, err
	}
	return "", []blobUploadPart{{Number: 1, URL: value, Headers: map[string]string{"x-ms-blob-type": "BlockBlob", "x-ms-version": "2021-12-02", "If-None-Match": "*"}}}, nil
}

func (p *azureBlobPresigner) finishDirect(context.Context, blobUploadSession, []blobCompletedPart) error {
	return nil
}

func (p *azureBlobPresigner) abortDirect(context.Context, blobUploadSession) error { return nil }

func (p *azureBlobPresigner) downloadURL(ctx context.Context, workspace, hash string, ttl time.Duration) (string, error) {
	name, err := blobObjectKey(p.store.prefix, workspace, hash)
	if err != nil {
		return "", err
	}
	permissions := sas.BlobPermissions{Read: true}
	return p.sign(name, permissions.String(), ttl)
}

func (p *azureBlobPresigner) sign(name, permissions string, ttl time.Duration) (string, error) {
	if p.store.sasCred == nil {
		return "", errors.New("Azure direct transfer requires an account key")
	}
	base, err := url.Parse(p.store.client.URL())
	if err != nil {
		return "", err
	}
	protocol := sas.ProtocolHTTPS
	if base.Scheme == "http" {
		protocol = sas.ProtocolHTTPSandHTTP
	}
	now := time.Now().UTC()
	params, err := sas.BlobSignatureValues{
		Version:       sas.Version,
		Protocol:      protocol,
		StartTime:     now.Add(-5 * time.Minute),
		ExpiryTime:    now.Add(ttl),
		Permissions:   permissions,
		ContainerName: p.store.bucket,
		BlobName:      name,
	}.SignWithSharedKey(p.store.sasCred)
	if err != nil {
		return "", err
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/" + p.store.bucket + "/" + name
	base.RawQuery = params.Encode()
	return base.String(), nil
}

var _ blobTransferStore = gcsBlobStore{}
var _ blobTransferStore = s3BlobStore{}
var _ blobTransferStore = azureBlobStore{}
var _ blobTransferStore = driveBlobStore{}
