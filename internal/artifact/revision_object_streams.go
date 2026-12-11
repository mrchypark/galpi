package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/googleapi"
)

const (
	revisionStreamBufferSize = 1 << 20
	revisionStreamHardLimit  = maxConfiguredBodyBytes
)

var _ revisionObjectStreams = (*gcsRevisionObjects)(nil)
var _ revisionObjectStreams = (*s3RevisionObjects)(nil)
var _ revisionObjectStreams = (*azureRevisionObjects)(nil)

func rewindRevisionStream(body io.ReadSeeker, size int64) error {
	if body == nil || size < 0 {
		return errors.New("invalid revision object stream")
	}
	end, err := body.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	if end != size {
		return errors.New("revision object stream size mismatch")
	}
	_, err = body.Seek(0, io.SeekStart)
	return err
}

func validateRevisionObjectStream(body io.ReadSeeker, size, limit int64) error {
	if (limit > 0 && size > limit) || (limit == 0 && size > revisionStreamHardLimit) {
		return errors.New("revision object stream exceeds size limit")
	}
	return rewindRevisionStream(body, size)
}

func copyRevisionStream(ctx context.Context, dst io.Writer, src io.Reader) error {
	_, err := io.CopyBuffer(dst, &contextReader{ctx: ctx, r: src}, make([]byte, revisionStreamBufferSize))
	return err
}

func compareRevisionStreams(ctx context.Context, existing, expected io.Reader, size int64) error {
	if size < 0 {
		return errors.New("invalid revision object stream")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	existing = &contextReader{ctx: ctx, r: existing}
	expected = &contextReader{ctx: ctx, r: expected}
	existingBuf := make([]byte, revisionStreamBufferSize)
	expectedBuf := make([]byte, revisionStreamBufferSize)
	for remaining := size; remaining > 0; {
		n := len(existingBuf)
		if remaining < int64(n) {
			n = int(remaining)
		}
		if _, err := io.ReadFull(expected, expectedBuf[:n]); err != nil {
			return err
		}
		read, err := io.ReadFull(existing, existingBuf[:n])
		if read > 0 && !bytes.Equal(existingBuf[:read], expectedBuf[:read]) {
			return errors.New("immutable revision object collision")
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return errors.New("immutable revision object collision")
			}
			return err
		}
		remaining -= int64(n)
	}
	var extra [1]byte
	n, err := existing.Read(extra[:])
	if n > 0 {
		return errors.New("immutable revision object collision")
	}
	if err == nil {
		return io.ErrNoProgress
	}
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func verifyExistingRevisionStream(ctx context.Context, store revisionObjectStreams, key string, body io.ReadSeeker, size int64) (err error) {
	if err := rewindRevisionStream(body, size); err != nil {
		return err
	}
	existing, err := store.OpenReader(ctx, key)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, existing.Close()) }()
	return compareRevisionStreams(ctx, existing, body, size)
}

func gcsPreconditionFailed(err error) bool {
	var apiErr *googleapi.Error
	return errors.As(err, &apiErr) && apiErr.Code == http.StatusPreconditionFailed
}

func azurePreconditionFailed(err error) bool {
	var responseErr *azcore.ResponseError
	return errors.As(err, &responseErr) && (responseErr.StatusCode == http.StatusPreconditionFailed || (responseErr.StatusCode == http.StatusConflict && responseErr.ErrorCode == "BlobAlreadyExists"))
}

func (s *gcsRevisionObjects) PutReaderIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	if err := validateRevisionObjectStream(body, size, s.limit); err != nil {
		return err
	}
	writer := s.client.Bucket(s.bucket).Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	writer.ChunkSize = revisionStreamBufferSize
	err = copyRevisionStream(ctx, writer, body)
	if err != nil {
		_ = writer.CloseWithError(err)
		if gcsPreconditionFailed(err) {
			return verifyExistingRevisionStream(ctx, s, key, body, size)
		}
		return err
	}
	err = writer.Close()
	if gcsPreconditionFailed(err) {
		return verifyExistingRevisionStream(ctx, s, key, body, size)
	}
	return err
}

func (s *gcsRevisionObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.Bucket(s.bucket).Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, errRevisionObjectNotFound
	}
	return r, err
}

func (s *s3RevisionObjects) PutReaderIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	if err := validateRevisionObjectStream(body, size, s.limit); err != nil {
		return err
	}
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream", DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err = s.client.PutObject(ctx, s.bucket, name, body, size, opts)
	if minio.ToErrorResponse(err).StatusCode == http.StatusPreconditionFailed {
		return verifyExistingRevisionStream(ctx, s, key, body, size)
	}
	return err
}

func (s *s3RevisionObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	if _, err := r.Stat(); err != nil {
		_ = r.Close()
		response := minio.ToErrorResponse(err)
		if response.Code == "NoSuchKey" || response.StatusCode == http.StatusNotFound {
			return nil, errRevisionObjectNotFound
		}
		return nil, err
	}
	return r, nil
}

func (s *azureRevisionObjects) PutReaderIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	if err := validateRevisionObjectStream(body, size, s.limit); err != nil {
		return err
	}
	any := azcore.ETagAny
	// The staged file is seekable. A single conditional Put Blob preserves
	// immutability without buffered block uploads (the hard limit is 1 GiB).
	client := s.client.ServiceClient().NewContainerClient(s.bucket).NewBlockBlobClient(name)
	_, err = client.Upload(ctx, streaming.NopCloser(body), &blockblob.UploadOptions{
		AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any}},
	})
	if azurePreconditionFailed(err) {
		return verifyExistingRevisionStream(ctx, s, key, body, size)
	}
	return err
}

func (s *azureRevisionObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return nil, err
	}
	response, err := s.client.DownloadStream(ctx, s.bucket, name, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return nil, errRevisionObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	if response.Body == nil {
		return nil, errors.New("revision object response has no body")
	}
	return response.Body, nil
}
