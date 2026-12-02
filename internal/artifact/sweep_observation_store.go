package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/googleapi"
)

const sweepObservationLimit = 1 << 20

var (
	errSweepObservationNotFound    = errors.New("sweep observation not found")
	errSweepObservationConflict    = errors.New("sweep observation conflict")
	errSweepObservationUnconfirmed = errors.New("sweep observation write is unconfirmed")
)

// sweepObservation is object-store state with a provider-issued CAS token and
// provider-issued modification timestamp. ModifiedAt is never a local clock.
type sweepObservation struct {
	Body       []byte
	Token      string
	ModifiedAt time.Time
}

// An empty token creates an observation; a returned token conditionally replaces it.
type sweepObservationStore struct{ backend sweepObservationBackend }

type storedSweepObservation struct {
	Nonce   string `json:"nonce"`
	Payload string `json:"payload"`
}

type sweepObservationBackend interface {
	load(context.Context) (sweepObservation, error)
	store(context.Context, string, []byte) (sweepObservation, error)
}

func newGCSSweepObservationStore(client *storage.Client, bucket, name string) (*sweepObservationStore, error) {
	if client == nil || bucket == "" || !validSweepObservationName(name) {
		return nil, errors.New("invalid GCS sweep observation store")
	}
	return &sweepObservationStore{backend: gcsSweepObservationBackend{object: client.Bucket(bucket).Object(name)}}, nil
}

func newS3SweepObservationStore(client *minio.Client, bucket, name string) (*sweepObservationStore, error) {
	if client == nil || bucket == "" || !validSweepObservationName(name) {
		return nil, errors.New("invalid S3 sweep observation store")
	}
	return &sweepObservationStore{backend: s3SweepObservationBackend{client: client, bucket: bucket, name: name}}, nil
}

func newAzureSweepObservationStore(client *azblob.Client, container, name string) (*sweepObservationStore, error) {
	if client == nil || container == "" || !validSweepObservationName(name) {
		return nil, errors.New("invalid Azure sweep observation store")
	}
	return &sweepObservationStore{backend: azureSweepObservationBackend{client: client, container: container, name: name}}, nil
}

func validSweepObservationName(name string) bool {
	return name != "" && !strings.HasPrefix(name, "/") && !strings.Contains(name, "//") && !strings.Contains(name, "..")
}

func (s *sweepObservationStore) Load(ctx context.Context) (sweepObservation, error) {
	if s == nil || s.backend == nil {
		return sweepObservation{}, errors.New("nil sweep observation store")
	}
	stored, err := s.backend.load(ctx)
	if err != nil {
		return sweepObservation{}, err
	}
	body, err := decodeSweepObservation(stored.Body)
	if err != nil {
		return sweepObservation{}, err
	}
	stored.Body = body
	return stored, nil
}

// CompareAndSwap writes only when token is the version returned by Load. It
// never retries an ambiguous write: a lost acknowledgement is an error.
func (s *sweepObservationStore) CompareAndSwap(ctx context.Context, token string, body []byte) (sweepObservation, error) {
	if s == nil || s.backend == nil {
		return sweepObservation{}, errors.New("nil sweep observation store")
	}
	if len(body) > sweepObservationLimit {
		return sweepObservation{}, errors.New("sweep observation exceeds limit")
	}
	current, err := s.backend.load(ctx)
	if token == "" {
		if err == nil {
			return sweepObservation{}, errSweepObservationConflict
		}
		if !errors.Is(err, errSweepObservationNotFound) {
			return sweepObservation{}, err
		}
	} else if err != nil {
		return sweepObservation{}, err
	} else if current.Token != token {
		return sweepObservation{}, errSweepObservationConflict
	}
	encoded, err := encodeSweepObservation(body)
	if err != nil {
		return sweepObservation{}, err
	}
	if len(encoded) > sweepObservationLimit {
		return sweepObservation{}, errors.New("encoded sweep observation exceeds limit")
	}
	stored, err := s.backend.store(ctx, token, encoded)
	if err != nil {
		return sweepObservation{}, err
	}
	if stored.Token == "" || stored.ModifiedAt.IsZero() || !bytes.Equal(stored.Body, encoded) {
		return sweepObservation{}, errSweepObservationUnconfirmed
	}
	stored.Body = bytes.Clone(body)
	return stored, nil
}

func encodeSweepObservation(body []byte) ([]byte, error) {
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return json.Marshal(storedSweepObservation{Nonce: base64.RawURLEncoding.EncodeToString(nonce), Payload: base64.RawURLEncoding.EncodeToString(body)})
}

func decodeSweepObservation(data []byte) ([]byte, error) {
	var stored storedSweepObservation
	if err := json.Unmarshal(data, &stored); err != nil || stored.Nonce == "" {
		return nil, errors.New("invalid sweep observation")
	}
	nonce, err := base64.RawURLEncoding.DecodeString(stored.Nonce)
	if err != nil || len(nonce) != 32 {
		return nil, errors.New("invalid sweep observation nonce")
	}
	body, err := base64.RawURLEncoding.DecodeString(stored.Payload)
	if err != nil {
		return nil, errors.New("invalid sweep observation payload")
	}
	return body, nil
}

type gcsSweepObservationBackend struct{ object *storage.ObjectHandle }

func (b gcsSweepObservationBackend) load(ctx context.Context) (sweepObservation, error) {
	attrs, err := b.object.Attrs(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) {
		return sweepObservation{}, errSweepObservationNotFound
	}
	if err != nil {
		return sweepObservation{}, err
	}
	if attrs.Generation <= 0 || attrs.Updated.IsZero() {
		return sweepObservation{}, errors.New("GCS observation has incomplete version metadata")
	}
	r, err := b.object.If(storage.Conditions{GenerationMatch: attrs.Generation}).NewReader(ctx)
	if err != nil {
		var apiErr *googleapi.Error
		if errors.As(err, &apiErr) && apiErr.Code == 412 {
			return sweepObservation{}, errSweepObservationConflict
		}
		return sweepObservation{}, err
	}
	body, err := readSweepObservation(r)
	if err != nil {
		var apiErr *googleapi.Error
		if errors.As(err, &apiErr) && apiErr.Code == 412 {
			return sweepObservation{}, errSweepObservationConflict
		}
		return sweepObservation{}, err
	}
	return sweepObservation{Body: body, Token: strconv.FormatInt(attrs.Generation, 10), ModifiedAt: attrs.Updated}, nil
}

func (b gcsSweepObservationBackend) store(ctx context.Context, token string, body []byte) (sweepObservation, error) {
	conditions := storage.Conditions{DoesNotExist: token == ""}
	if token != "" {
		generation, err := strconv.ParseInt(token, 10, 64)
		if err != nil || generation <= 0 {
			return sweepObservation{}, errSweepObservationConflict
		}
		conditions.GenerationMatch = generation
	}
	w := b.object.If(conditions).NewWriter(ctx)
	if _, err := w.Write(body); err != nil {
		_ = w.CloseWithError(err)
		return sweepObservation{}, err
	}
	if err := w.Close(); err != nil {
		var apiErr *googleapi.Error
		if errors.As(err, &apiErr) && apiErr.Code == 412 {
			return sweepObservation{}, errSweepObservationConflict
		}
		return sweepObservation{}, err
	}
	if w.Attrs().Generation <= 0 || w.Attrs().Updated.IsZero() {
		return sweepObservation{}, errors.New("GCS observation write has incomplete version metadata")
	}
	return sweepObservation{Body: bytes.Clone(body), Token: strconv.FormatInt(w.Attrs().Generation, 10), ModifiedAt: w.Attrs().Updated}, nil
}

type s3SweepObservationBackend struct {
	client *minio.Client
	bucket string
	name   string
}

func (b s3SweepObservationBackend) load(ctx context.Context) (sweepObservation, error) {
	info, err := b.client.StatObject(ctx, b.bucket, b.name, minio.StatObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return sweepObservation{}, errSweepObservationNotFound
	}
	if err != nil {
		return sweepObservation{}, err
	}
	if info.ETag == "" || info.LastModified.IsZero() {
		return sweepObservation{}, errors.New("S3 observation has incomplete version metadata")
	}
	opts := minio.GetObjectOptions{}
	if err := opts.SetMatchETag(info.ETag); err != nil {
		return sweepObservation{}, err
	}
	r, err := b.client.GetObject(ctx, b.bucket, b.name, opts)
	if err != nil {
		return sweepObservation{}, err
	}
	body, err := readSweepObservation(r)
	if err != nil {
		if isS3ObservationConflict(err) {
			return sweepObservation{}, errSweepObservationConflict
		}
		return sweepObservation{}, err
	}
	return sweepObservation{Body: body, Token: info.ETag, ModifiedAt: info.LastModified}, nil
}

func (b s3SweepObservationBackend) store(ctx context.Context, token string, body []byte) (sweepObservation, error) {
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream"}
	if token == "" {
		opts.SetMatchETagExcept("*")
	} else {
		opts.SetMatchETag(token)
	}
	info, err := b.client.PutObject(ctx, b.bucket, b.name, bytes.NewReader(body), int64(len(body)), opts)
	if isS3ObservationConflict(err) {
		return sweepObservation{}, errSweepObservationConflict
	}
	if err != nil {
		return sweepObservation{}, err
	}
	if info.ETag == "" {
		return sweepObservation{}, errors.New("S3 observation write has no token")
	}
	// S3's PUT response does not include Last-Modified. Stat obtains it from S3.
	confirmed, err := b.client.StatObject(ctx, b.bucket, b.name, minio.StatObjectOptions{})
	if err != nil {
		return sweepObservation{}, err
	}
	if confirmed.ETag != info.ETag || confirmed.LastModified.IsZero() {
		return sweepObservation{}, errors.New("S3 observation write confirmation mismatch")
	}
	return sweepObservation{Body: bytes.Clone(body), Token: confirmed.ETag, ModifiedAt: confirmed.LastModified}, nil
}

func isS3ObservationConflict(err error) bool {
	response := minio.ToErrorResponse(err)
	return response.StatusCode == 412 || (response.StatusCode == 409 && response.Code == "ConditionalRequestConflict")
}

type azureSweepObservationBackend struct {
	client    *azblob.Client
	container string
	name      string
}

func (b azureSweepObservationBackend) load(ctx context.Context) (sweepObservation, error) {
	response, err := b.client.DownloadStream(ctx, b.container, b.name, nil)
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.ErrorCode == "BlobNotFound" {
		return sweepObservation{}, errSweepObservationNotFound
	}
	if err != nil {
		return sweepObservation{}, err
	}
	if response.Body == nil || response.ETag == nil || response.LastModified == nil || string(*response.ETag) == "" || response.LastModified.IsZero() {
		return sweepObservation{}, errors.New("Azure observation has incomplete version metadata")
	}
	body, err := readSweepObservation(response.Body)
	if err != nil {
		return sweepObservation{}, err
	}
	return sweepObservation{Body: body, Token: string(*response.ETag), ModifiedAt: *response.LastModified}, nil
}

func (b azureSweepObservationBackend) store(ctx context.Context, token string, body []byte) (sweepObservation, error) {
	conditions := &blob.ModifiedAccessConditions{}
	if token == "" {
		any := azcore.ETagAny
		conditions.IfNoneMatch = &any
	} else {
		etag := azcore.ETag(token)
		conditions.IfMatch = &etag
	}
	response, err := b.client.UploadBuffer(ctx, b.container, b.name, body, &azblob.UploadBufferOptions{AccessConditions: &blob.AccessConditions{ModifiedAccessConditions: conditions}})
	var responseErr *azcore.ResponseError
	if errors.As(err, &responseErr) && responseErr.StatusCode == 412 {
		return sweepObservation{}, errSweepObservationConflict
	}
	if err != nil {
		return sweepObservation{}, err
	}
	if response.ETag == nil || response.LastModified == nil || string(*response.ETag) == "" || response.LastModified.IsZero() {
		return sweepObservation{}, errors.New("Azure observation write has incomplete version metadata")
	}
	return sweepObservation{Body: bytes.Clone(body), Token: string(*response.ETag), ModifiedAt: *response.LastModified}, nil
}

func readSweepObservation(r io.ReadCloser) ([]byte, error) {
	defer r.Close()
	body, err := io.ReadAll(io.LimitReader(r, sweepObservationLimit+1))
	if err != nil {
		return nil, err
	}
	if len(body) > sweepObservationLimit {
		return nil, fmt.Errorf("sweep observation exceeds limit")
	}
	return body, nil
}
