package artifact

import (
	"context"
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

func (s *gcsRevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, err
	}
	attrs, err := s.client.Bucket(s.bucket).Object(name).Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return 0, errBlobNotFound
	}
	if err != nil {
		return 0, err
	}
	return attrs.Size, nil
}

func (s *gcsRevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	r, err := s.client.Bucket(s.bucket).Object(name).NewRangeReader(ctx, offset, length)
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

func (s *s3RevisionObjects) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	if _, err := r.Stat(); err != nil {
		_ = r.Close()
		if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
			return nil, errBlobNotFound
		}
		return nil, err
	}
	return r, nil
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

func (s *s3RevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, err
	}
	info, err := s.client.StatObject(ctx, s.bucket, name, minio.StatObjectOptions{})
	if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
		return 0, errBlobNotFound
	}
	if err != nil {
		return 0, err
	}
	return info.Size, nil
}

func (s *s3RevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	if _, err := r.Stat(); err != nil {
		_ = r.Close()
		if minio.ToErrorResponse(err).StatusCode == http.StatusNotFound {
			return nil, errBlobNotFound
		}
		return nil, err
	}
	if offset > 0 {
		if _, err := r.Seek(offset, io.SeekStart); err != nil {
			_ = r.Close()
			return nil, err
		}
	}
	return &limitedReadCloser{Reader: io.LimitReader(r, length), closer: r}, nil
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
	_, err = s.client.UploadStream(ctx, s.bucket, name, body, &azblob.UploadStreamOptions{BlockSize: blockSize, Concurrency: 4})
	return err == nil, err
}

func (s *azureRevisionObjects) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return 0, err
	}
	props, err := s.client.ServiceClient().NewContainerClient(s.bucket).NewBlobClient(name).GetProperties(ctx, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return 0, errBlobNotFound
	}
	if err != nil {
		return 0, err
	}
	if props.ContentLength == nil {
		return 0, errors.New("blob response has no length")
	}
	return *props.ContentLength, nil
}

func (s *azureRevisionObjects) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	name, err := stagedObjectName(s.prefix, blobLogicalKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	response, err := s.client.DownloadStream(ctx, s.bucket, name, &azblob.DownloadStreamOptions{Range: blob.HTTPRange{Offset: offset, Count: length}})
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
	store, ok := s.objects.revisionObjects.(blobTransferStore)
	if !ok {
		return errors.New("Drive staging requires an object store with transfer support")
	}
	return store.putStagedObject(ctx, key, body, size)
}

func (s driveBlobStore) openStagedObject(ctx context.Context, key string) (io.ReadCloser, error) {
	store, ok := s.objects.revisionObjects.(blobTransferStore)
	if !ok {
		return nil, errors.New("Drive staging requires an object store with transfer support")
	}
	return store.openStagedObject(ctx, key)
}

func (s driveBlobStore) deleteStagedObject(ctx context.Context, key string) error {
	store, ok := s.objects.revisionObjects.(blobTransferStore)
	if !ok {
		return errors.New("Drive staging requires an object store with transfer support")
	}
	return store.deleteStagedObject(ctx, key)
}

func (s driveBlobStore) putFinalObject(ctx context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	if size > maxConfiguredBodyBytes {
		return false, errors.New("Drive blob transfers are limited to 1 GiB")
	}
	if _, err := s.statBlob(ctx, blobWorkspaceFromLogicalKey(key), blobHashFromLogicalKey(key)); err == nil {
		return false, nil
	} else if !errors.Is(err, errBlobNotFound) {
		return false, err
	}
	return s.objects.putBody(ctx, key, true, body, size)
}

func (s driveBlobStore) statBlob(ctx context.Context, workspace, hash string) (int64, error) {
	m, err := s.objects.loadMapping(ctx, blobLogicalKey(workspace, hash), true)
	if errors.Is(err, errRevisionObjectNotFound) {
		return 0, errBlobNotFound
	}
	if err != nil {
		return 0, err
	}
	return m.Size, nil
}

func (s driveBlobStore) openBlobRange(ctx context.Context, workspace, hash string, offset, length int64) (io.ReadCloser, error) {
	r, err := s.objects.openBody(ctx, blobLogicalKey(workspace, hash), true)
	if errors.Is(err, errRevisionObjectNotFound) {
		return nil, errBlobNotFound
	}
	if err != nil {
		return nil, err
	}
	if offset > 0 {
		if _, err := io.CopyN(io.Discard, r, offset); err != nil {
			_ = r.Close()
			return nil, err
		}
	}
	return &limitedReadCloser{Reader: io.LimitReader(r, length), closer: r}, nil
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
	name, err := blobObjectKey(p.store.prefix, session.Workspace, session.SHA256)
	if err != nil {
		return "", nil, err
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
	name, err := blobObjectKey(p.store.prefix, session.Workspace, session.SHA256)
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
	name, err := blobObjectKey(p.store.prefix, session.Workspace, session.SHA256)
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
	name, err := blobObjectKey(p.store.prefix, session.Workspace, session.SHA256)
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
	if p.store.signingEmail != "" && len(p.store.signingKey) > 0 {
		opts.GoogleAccessID, opts.PrivateKey = p.store.signingEmail, p.store.signingKey
	}
	return p.store.client.Bucket(p.store.bucket).SignedURL(name, opts)
}

type azureBlobPresigner struct{ store azureBlobStore }

func (p *azureBlobPresigner) directMaxSize() int64 { return blobDirectSingleUploadMax }

func (p *azureBlobPresigner) beginDirect(ctx context.Context, session blobUploadSession, ttl time.Duration) (string, []blobUploadPart, error) {
	name, err := blobObjectKey(p.store.prefix, session.Workspace, session.SHA256)
	if err != nil {
		return "", nil, err
	}
	permissions := sas.BlobPermissions{Create: true, Write: true}
	value, err := p.sign(name, permissions.String(), ttl)
	if err != nil {
		return "", nil, err
	}
	return "", []blobUploadPart{{Number: 1, URL: value, Headers: map[string]string{"x-ms-blob-type": "BlockBlob"}}}, nil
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
