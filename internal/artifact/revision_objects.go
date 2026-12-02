package artifact

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
)

const revisionObjectLimit = 3 << 20
const rawObjectLimit = 256 << 20

var errRevisionObjectNotFound = errors.New("revision object not found")

type gcsRevisionObjects struct {
	client *storage.Client
	bucket string
	prefix string
	limit  int64
}
type s3RevisionObjects struct {
	client *minio.Client
	bucket string
	prefix string
	limit  int64
}
type azureRevisionObjects struct {
	client *azblob.Client
	bucket string
	prefix string
	limit  int64
}

func revisionObjectKey(prefix, key string) (string, error) {
	kind := "revisions"
	journal := false
	if name, rest, ok := strings.Cut(key, "/"); ok && validRevisionJournalKind(name) {
		kind, key = name, rest
		journal = true
	}
	if (journal && !validRevisionHash(key)) || (!journal && !validRevisionStoredKey(key)) {
		return "", errors.New("invalid object key")
	}
	if prefix != "" {
		for _, segment := range strings.Split(prefix, "/") {
			if segment == "" || segment == "." || segment == ".." {
				return "", errors.New("invalid object prefix")
			}
		}
		prefix += "/"
	}
	return prefix + kind + "/" + key, nil
}

func validRevisionStoredKey(key string) bool {
	if validRevisionHash(key) {
		return true
	}
	if _, ok := revisionBodyGeneration(key); ok {
		return true
	}
	generation, hash, ok := strings.Cut(strings.TrimPrefix(key, "body/"), "/")
	if !strings.HasPrefix(key, "body/") || !ok || !validRevisionHash(hash) {
		return false
	}
	if validRevisionHash(generation) { // v1 randomly generated keys.
		return true
	}
	if generation == "" || strings.HasPrefix(generation, "0") {
		return false
	}
	value, err := strconv.ParseInt(generation, 10, 64)
	return err == nil && value > 0
}

// revisionBodyGeneration recognizes only the explicit Enroute namespace. It
// never interprets a legacy body/<random>/<hash> key as a generation.
func revisionBodyGeneration(key string) (int64, bool) {
	rest, ok := strings.CutPrefix(key, "enroute/v1/")
	if !ok {
		rest, ok = strings.CutPrefix(key, "enroute/v2/")
	}
	if !ok {
		return 0, false
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 4 || parts[0] == "" || (len(parts[0]) > 1 && strings.HasPrefix(parts[0], "0")) || !validRevisionHash(parts[1]) || !validRevisionHash(parts[2]) || !validRevisionHash(parts[3]) {
		return 0, false
	}
	generation, err := strconv.ParseInt(parts[0], 10, 64)
	return generation, err == nil && generation >= 0
}

func validLegacyRevisionBodyKey(key string) bool {
	middle, hash, ok := strings.Cut(strings.TrimPrefix(key, "body/"), "/")
	return strings.HasPrefix(key, "body/") && ok && validRevisionHash(middle) && validRevisionHash(hash)
}

func validLifecycleRevisionBodyKey(key string) bool {
	return (strings.HasPrefix(key, "body/") || strings.HasPrefix(key, "enroute/v1/") || strings.HasPrefix(key, "enroute/v2/")) && validRevisionStoredKey(key)
}

func validRevisionHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, c := range value {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func validRevisionJournalKind(kind string) bool {
	switch kind {
	case "pending", "resolved", "artifact-release-pending", "artifact-release-resolved":
		return true
	default:
		return false
	}
}

func revisionListPrefix(prefix, kind string) (string, error) {
	if !validRevisionJournalKind(kind) {
		return "", errors.New("invalid revision journal namespace")
	}
	name, err := revisionObjectKey(prefix, kind+"/"+strings.Repeat("0", 64))
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(name, strings.Repeat("0", 64)), nil
}

func revisionListedKey(prefix, name string) (string, error) {
	key, ok := strings.CutPrefix(name, prefix)
	if !ok || !validRevisionHash(key) {
		return "", errors.New("invalid revision journal object")
	}
	return key, nil
}

func revisionStoredKeyHash(key string) string { return key[len(key)-64:] }

func (s *gcsRevisionObjects) List(ctx context.Context, kind string) ([]string, error) {
	prefix, err := revisionListPrefix(s.prefix, kind)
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
		key, err := revisionListedKey(prefix, obj.Name)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, nil
}

func (s *s3RevisionObjects) List(ctx context.Context, kind string) ([]string, error) {
	prefix, err := revisionListPrefix(s.prefix, kind)
	if err != nil {
		return nil, err
	}
	var keys []string
	listCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var listErr error
	for obj := range s.client.ListObjects(listCtx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			if listErr == nil {
				listErr = obj.Err
			}
			cancel()
			continue
		}
		key, err := revisionListedKey(prefix, obj.Key)
		if err != nil {
			if listErr == nil {
				listErr = err
			}
			cancel()
			continue
		}
		keys = append(keys, key)
	}
	if listErr != nil {
		return nil, listErr
	}
	sort.Strings(keys)
	return keys, nil
}

func (s *azureRevisionObjects) List(ctx context.Context, kind string) ([]string, error) {
	prefix, err := revisionListPrefix(s.prefix, kind)
	if err != nil {
		return nil, err
	}
	pager := s.client.NewListBlobsFlatPager(s.bucket, &azblob.ListBlobsFlatOptions{Prefix: &prefix})
	var keys []string
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		if page.Segment == nil {
			return nil, errors.New("invalid Azure list response")
		}
		for _, obj := range page.Segment.BlobItems {
			if obj == nil || obj.Name == nil {
				return nil, errors.New("invalid Azure list item")
			}
			key, err := revisionListedKey(prefix, *obj.Name)
			if err != nil {
				return nil, err
			}
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func readRevisionObject(r io.ReadCloser, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = revisionObjectLimit
	}
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errors.New("revision object exceeds limit")
	}
	return data, nil
}

func verifyExistingRevision(ctx context.Context, store revisionObjects, key string, body []byte) error {
	existing, err := store.Get(ctx, key)
	if err != nil {
		return err
	}
	if !bytes.Equal(existing, body) {
		return errors.New("immutable revision object collision")
	}
	return nil
}

func verifyGCSPreconditionFailed(ctx context.Context, err error, verify func(context.Context) error) (bool, error) {
	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusPreconditionFailed {
		return false, err
	}
	return true, verify(ctx)
}

type gcsConditionalWriter interface {
	io.Writer
	Close() error
	CloseWithError(error) error
}

func writeGCSIfAbsent(ctx context.Context, writer gcsConditionalWriter, body io.Reader, verify func(context.Context) error) (bool, error) {
	_, writeErr := io.Copy(writer, body)
	if writeErr != nil {
		_ = writer.CloseWithError(writeErr)
		if handled, result := verifyGCSPreconditionFailed(ctx, writeErr, verify); handled {
			return false, result
		}
		return false, writeErr
	}
	closeErr := writer.Close()
	if handled, result := verifyGCSPreconditionFailed(ctx, closeErr, verify); handled {
		return false, result
	}
	if closeErr != nil {
		return false, closeErr
	}
	return true, nil
}

func (s *gcsRevisionObjects) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	writer := s.client.Bucket(s.bucket).Object(name).If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	_, err = writeGCSIfAbsent(ctx, writer, bytes.NewReader(body), func(ctx context.Context) error {
		return verifyExistingRevision(ctx, s, key, body)
	})
	return err
}
func (s *gcsRevisionObjects) Get(ctx context.Context, key string) ([]byte, error) {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.Bucket(s.bucket).Object(name).NewReader(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil, errRevisionObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	return readRevisionObject(r, s.limit)
}

func (s *s3RevisionObjects) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream"}
	opts.SetMatchETagExcept("*")
	_, err = s.client.PutObject(ctx, s.bucket, name, bytes.NewReader(body), int64(len(body)), opts)
	if err != nil && minio.ToErrorResponse(err).StatusCode == 412 {
		return verifyExistingRevision(ctx, s, key, body)
	}
	return err
}
func (s *s3RevisionObjects) Get(ctx context.Context, key string) ([]byte, error) {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return nil, err
	}
	r, err := s.client.GetObject(ctx, s.bucket, name, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	data, err := readRevisionObject(r, s.limit)
	if err != nil && minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil, errRevisionObjectNotFound
	}
	return data, err
}

func (s *azureRevisionObjects) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	any := azcore.ETagAny
	_, err = s.client.UploadBuffer(ctx, s.bucket, name, body, &azblob.UploadBufferOptions{AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &any}}})
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && (responseErr.StatusCode == 412 || (responseErr.StatusCode == 409 && responseErr.ErrorCode == "BlobAlreadyExists")) {
		return verifyExistingRevision(ctx, s, key, body)
	}
	return err
}
func (s *azureRevisionObjects) Get(ctx context.Context, key string) ([]byte, error) {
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
		return nil, fmt.Errorf("revision object response has no body")
	}
	return readRevisionObject(response.Body, s.limit)
}

// Delete removes an object. A missing object is already deleted.
func (s *gcsRevisionObjects) Delete(ctx context.Context, key string) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	err = s.client.Bucket(s.bucket).Object(name).Delete(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return nil
	}
	return err
}

func (s *s3RevisionObjects) Delete(ctx context.Context, key string) error {
	name, err := revisionObjectKey(s.prefix, key)
	if err != nil {
		return err
	}
	return s.client.RemoveObject(ctx, s.bucket, name, minio.RemoveObjectOptions{})
}

func (s *azureRevisionObjects) Delete(ctx context.Context, key string) error {
	name, err := revisionObjectKey(s.prefix, key)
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
