package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
)

const maxDriveFileBytes int64 = 5_000_000_000_000

// Embedding the control store preserves journals, listing, and arbitration on
// the original provider. Drive holds only immutable binary payloads.
type driveRevisionObjects struct {
	revisionObjects
	generationBodyProtector
	revisionBodyMetadataLister
	service   *drive.Service
	client    *http.Client
	uploadURL string
	prefix    string
	folderID  string
	accountID string
	record    func(string) (*sweepObservationStore, error)
}

var _ revisionObjects = (*driveRevisionObjects)(nil)
var _ generationBodyProtector = (*driveRevisionObjects)(nil)
var _ revisionBodyMetadataLister = (*driveRevisionObjects)(nil)

type driveBodyMapping struct {
	Version int    `json:"version"`
	Key     string `json:"key"`
	ID      string `json:"id"`
	Folder  string `json:"folder_id"`
	Account string `json:"account_id"`
	Hash    string `json:"sha256"`
	Size    int64  `json:"size"`
}

func newDriveRevisionObjects(control revisionObjects, prefix, folder, account string, service *drive.Service, client *http.Client) (*driveRevisionObjects, error) {
	protector, ok := control.(generationBodyProtector)
	if !ok {
		return nil, errors.New("Drive requires durable recovery protection")
	}
	lister, ok := control.(revisionBodyMetadataLister)
	if !ok || service == nil || client == nil || !validDriveID(folder) || folder == "root" || account == "" {
		return nil, errors.New("invalid Drive body store")
	}
	record := func(name string) (*sweepObservationStore, error) { return revisionControlRecord(control, name) }
	if recorder, ok := control.(interface {
		record(string) (*sweepObservationStore, error)
	}); ok {
		record = recorder.record
	}
	return &driveRevisionObjects{
		revisionObjects: control, generationBodyProtector: protector, revisionBodyMetadataLister: lister,
		service: service, client: client, uploadURL: strings.Replace(service.BasePath, "/drive/v3/", "/upload/drive/v3/", 1), prefix: prefix, folderID: folder, accountID: account,
		record: record,
	}, nil
}

func (s *driveRevisionObjects) mappingStore(key string, raw bool) (*sweepObservationStore, error) {
	var name string
	var err error
	if raw {
		name = s.prefix + "/drive-blob-mappings/" + revisionHash([]byte(key))
	} else {
		name, err = revisionObjectKey(s.prefix, key)
	}
	if err != nil {
		return nil, err
	}
	return s.record(name)
}

func (s *driveRevisionObjects) loadMapping(ctx context.Context, key string, raw bool) (driveBodyMapping, error) {
	store, err := s.mappingStore(key, raw)
	if err != nil {
		return driveBodyMapping{}, err
	}
	value, err := store.Load(ctx)
	if errors.Is(err, errSweepObservationNotFound) {
		return driveBodyMapping{}, errRevisionObjectNotFound
	}
	if err != nil {
		return driveBodyMapping{}, err
	}
	var m driveBodyMapping
	d := json.NewDecoder(bytes.NewReader(value.Body))
	d.DisallowUnknownFields()
	limit := maxConfiguredBodyBytes
	if raw {
		limit = maxDriveFileBytes
	}
	if len(value.Body) > 16<<10 || d.Decode(&m) != nil || d.Decode(new(any)) != io.EOF || m.Version != 1 || m.Key != key || !validDriveID(m.ID) || m.Folder != s.folderID || m.Account != s.accountID || m.Size < 0 || m.Size > limit || m.Hash != revisionStoredKeyHash(key) {
		return driveBodyMapping{}, errors.New("invalid or mismatched Drive body mapping")
	}
	return m, nil
}

func (s *driveRevisionObjects) reserveMapping(ctx context.Context, key string, raw bool, size int64) (driveBodyMapping, error) {
	m, err := s.loadMapping(ctx, key, raw)
	if err == nil {
		if m.Size != size {
			return driveBodyMapping{}, errors.New("immutable Drive body size collision")
		}
		return m, nil
	}
	if !errors.Is(err, errRevisionObjectNotFound) {
		return driveBodyMapping{}, err
	}
	ids, err := s.service.Files.GenerateIds().Count(1).Space("drive").Type("files").Context(ctx).Do()
	if err != nil {
		return driveBodyMapping{}, driveStorageError(ctx, "generate ID", err)
	}
	if len(ids.Ids) != 1 || !validDriveID(ids.Ids[0]) {
		return driveBodyMapping{}, errors.New("Drive returned an invalid generated ID")
	}
	m = driveBodyMapping{Version: 1, Key: key, ID: ids.Ids[0], Folder: s.folderID, Account: s.accountID, Hash: revisionStoredKeyHash(key), Size: size}
	data, _ := json.Marshal(m)
	store, err := s.mappingStore(key, raw)
	if err != nil {
		return driveBodyMapping{}, err
	}
	// Never upload until a provider-confirmed mapping exists. An uncertain CAS
	// is retried by the caller; a competing node's immutable ID wins forever.
	if _, err = store.CompareAndSwap(ctx, "", data); err != nil && !errors.Is(err, errSweepObservationConflict) {
		return driveBodyMapping{}, err
	}
	m, err = s.loadMapping(ctx, key, raw)
	if err == nil && m.Size != size {
		err = errors.New("immutable Drive body size collision")
	}
	return m, err
}

func (s *driveRevisionObjects) putBody(ctx context.Context, key string, raw bool, body io.ReadSeeker, size int64) (bool, error) {
	return s.putBodyLimited(ctx, key, raw, body, size, maxConfiguredBodyBytes)
}

func (s *driveRevisionObjects) putBodyLimited(ctx context.Context, key string, raw bool, body io.ReadSeeker, size, limit int64) (bool, error) {
	if err := validateRevisionObjectStream(body, size, limit); err != nil {
		return false, err
	}
	h := sha256.New()
	if err := copyRevisionStream(ctx, h, body); err != nil {
		return false, err
	}
	if hex.EncodeToString(h.Sum(nil)) != revisionStoredKeyHash(key) {
		return false, errors.New("Drive body digest differs from its object key")
	}
	m, err := s.reserveMapping(ctx, key, raw, size)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return false, err
	}
	f := &drive.File{Id: m.ID, Name: revisionHash([]byte(key)), MimeType: "application/octet-stream", Parents: []string{s.folderID}}
	created, err := s.service.Files.Create(f).
		Media(body, googleapi.ContentType("application/octet-stream"), googleapi.ChunkSize(revisionStreamBufferSize)).
		SupportsAllDrives(true).Fields("id").Context(ctx).Do()
	if err == nil {
		if created.Id != m.ID {
			return false, errors.New("Drive returned an unexpected created ID")
		}
		return true, nil
	}
	if driveStatus(err) != http.StatusConflict {
		return false, driveStorageError(ctx, "create", err)
	}
	existing, err := s.openBody(ctx, key, raw)
	if err != nil {
		return false, err
	}
	if err := rewindRevisionStream(body, size); err != nil {
		_ = existing.Close()
		return false, err
	}
	return false, errors.Join(compareRevisionStreams(ctx, existing, body, size), existing.Close())
}

func (s *driveRevisionObjects) openBody(ctx context.Context, key string, raw bool) (io.ReadCloser, error) {
	m, err := s.bodyMetadata(ctx, key, raw)
	if err != nil {
		return nil, err
	}
	resp, err := s.service.Files.Get(m.ID).SupportsAllDrives(true).Context(ctx).Download()
	if err != nil {
		return nil, driveStorageError(ctx, "download", err)
	}
	return resp.Body, nil
}

func (s *driveRevisionObjects) openBodyRange(ctx context.Context, key string, raw bool, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length < 1 || s.client == nil || s.service == nil {
		return nil, errors.New("invalid Drive body range")
	}
	m, err := s.bodyMetadata(ctx, key, raw)
	if err != nil {
		return nil, err
	}
	endpoint := strings.TrimRight(s.service.BasePath, "/") + "/files/" + m.ID + "?alt=media&supportsAllDrives=true"
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+length-1))
	response, err := s.client.Do(request)
	if err != nil {
		return nil, driveStorageError(ctx, "range download", err)
	}
	if response.StatusCode == http.StatusNotFound {
		_ = response.Body.Close()
		return nil, errRevisionObjectNotFound
	}
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusPartialContent {
		_ = response.Body.Close()
		return nil, driveStorageError(ctx, "range download", &googleapi.Error{Code: response.StatusCode})
	}
	if response.StatusCode == http.StatusOK && offset > 0 {
		if _, err := io.CopyN(io.Discard, response.Body, offset); err != nil {
			_ = response.Body.Close()
			return nil, err
		}
	}
	return &limitedReadCloser{Reader: io.LimitReader(response.Body, length), closer: response.Body}, nil
}

func (s *driveRevisionObjects) bodyMetadata(ctx context.Context, key string, raw bool) (driveBodyMapping, error) {
	m, err := s.loadMapping(ctx, key, raw)
	if err != nil {
		return driveBodyMapping{}, err
	}
	meta, err := s.service.Files.Get(m.ID).SupportsAllDrives(true).Fields("id,size,mimeType,parents,trashed").Context(ctx).Do()
	if err != nil {
		return driveBodyMapping{}, driveStorageError(ctx, "metadata", err)
	}
	if meta.Id != m.ID || meta.Trashed || meta.MimeType == "" || strings.HasPrefix(meta.MimeType, "application/vnd.google-apps.") || meta.Size != m.Size || len(meta.Parents) != 1 || meta.Parents[0] != m.Folder {
		return driveBodyMapping{}, errors.New("Drive body metadata differs from its immutable mapping")
	}
	return m, nil
}

func (s *driveRevisionObjects) statBody(ctx context.Context, key string, raw bool) (int64, error) {
	m, err := s.bodyMetadata(ctx, key, raw)
	if err != nil {
		return 0, err
	}
	return m.Size, nil
}

// verifyNativeBodySHA256 checks Google Drive's server-computed sha256Checksum
// metadata so large resumable uploads can verify integrity without downloading
// the entire file back from Drive. Returns (false, nil) when the Drive server
// omits sha256Checksum so callers fall back to streaming verification.
func (s *driveRevisionObjects) verifyNativeBodySHA256(ctx context.Context, key string, raw bool, sha256Hex string, size int64) (bool, error) {
	wantBytes, err := hex.DecodeString(strings.TrimSpace(sha256Hex))
	if err != nil || len(wantBytes) != 32 {
		return false, errors.New("invalid expected sha256 hex digest")
	}
	m, err := s.loadMapping(ctx, key, raw)
	if err != nil {
		return false, err
	}
	meta, err := s.service.Files.Get(m.ID).SupportsAllDrives(true).Fields("id,size,mimeType,parents,trashed,sha256Checksum").Context(ctx).Do()
	if err != nil {
		return false, driveStorageError(ctx, "metadata", err)
	}
	if meta.Id != m.ID || meta.Trashed || meta.MimeType == "" || strings.HasPrefix(meta.MimeType, "application/vnd.google-apps.") || meta.Size != m.Size || meta.Size != size || len(meta.Parents) != 1 || meta.Parents[0] != m.Folder {
		return false, errors.New("Drive body metadata differs from its immutable mapping")
	}
	got := strings.TrimSpace(meta.Sha256Checksum)
	if got == "" {
		return false, nil
	}
	gotBytes, err := hex.DecodeString(got)
	if err != nil || len(gotBytes) != 32 || subtle.ConstantTimeCompare(gotBytes, wantBytes) != 1 {
		return false, errors.New("Drive native sha256 mismatch")
	}
	return true, nil
}

func (s *driveRevisionObjects) PutReaderIfAbsent(ctx context.Context, key string, body io.ReadSeeker, size int64) error {
	if !validRevisionStoredKey(key) {
		return s.revisionObjects.PutReaderIfAbsent(ctx, key, body, size)
	}
	_, err := s.putBody(ctx, key, false, body, size)
	return err
}

func (s *driveRevisionObjects) PutIfAbsent(ctx context.Context, key string, body []byte) error {
	return s.PutReaderIfAbsent(ctx, key, bytes.NewReader(body), int64(len(body)))
}

func (s *driveRevisionObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	if !validRevisionStoredKey(key) {
		return s.revisionObjects.OpenReader(ctx, key)
	}
	return s.openBody(ctx, key, false)
}

func (s *driveRevisionObjects) Get(ctx context.Context, key string) ([]byte, error) {
	r, err := s.OpenReader(ctx, key)
	if err != nil {
		return nil, err
	}
	return readRevisionObject(r, maxConfiguredBodyBytes)
}

func (s *driveRevisionObjects) Delete(ctx context.Context, key string) error {
	if !validRevisionStoredKey(key) {
		return s.revisionObjects.Delete(ctx, key)
	}
	m, err := s.loadMapping(ctx, key, false)
	if errors.Is(err, errRevisionObjectNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	err = s.service.Files.Delete(m.ID).SupportsAllDrives(true).Context(ctx).Do()
	if driveStatus(err) == http.StatusNotFound {
		return nil
	}
	// Keep the mapping even after deletion. A lost ACK or delayed upload must
	// never change the target of this or any future delete for the same key.
	return driveStorageError(ctx, "delete", err)
}

func (s *driveRevisionObjects) deleteBody(ctx context.Context, key string, raw bool) error {
	m, err := s.loadMapping(ctx, key, raw)
	if errors.Is(err, errRevisionObjectNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	err = s.service.Files.Delete(m.ID).SupportsAllDrives(true).Context(ctx).Do()
	if driveStatus(err) == http.StatusNotFound {
		return nil
	}
	return driveStorageError(ctx, "delete", err)
}

func driveStatus(err error) int {
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		return apiErr.Code
	}
	return 0
}

func driveStorageError(ctx context.Context, operation string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if driveStatus(err) == http.StatusNotFound {
		return errRevisionObjectNotFound
	}
	// Provider response bodies and resumable session URLs can contain secrets.
	return fmt.Errorf("Drive %s failed (HTTP %d)", operation, driveStatus(err))
}

type driveBlobStore struct{ objects *driveRevisionObjects }

func (s driveBlobStore) put(ctx context.Context, workspace, hash string, body *os.File, size int64) (bool, error) {
	key, err := blobObjectKey("", workspace, hash)
	if err != nil {
		return false, err
	}
	return s.objects.putBody(ctx, key, true, body, size)
}

func (s driveBlobStore) open(ctx context.Context, workspace, hash string) (io.ReadCloser, error) {
	key, err := blobObjectKey("", workspace, hash)
	if err != nil {
		return nil, err
	}
	r, err := s.objects.openBody(ctx, key, true)
	if errors.Is(err, errRevisionObjectNotFound) {
		err = errBlobNotFound
	}
	return r, err
}
