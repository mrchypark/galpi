package artifact

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	blobUploadVersion       = 1
	blobMaxParts            = 10000
	blobMaxDirectParts      = 1024
	blobMaxDriveParts       = 20000
	blobProxyPartLimit      = 256 << 20
	blobCapabilityPrefix    = "/api/v1/blobs/capabilities/"
	blobCapabilityJSONLimit = 8 << 10
	driveSingleChunkSize    = 32 << 20
	driveMaxChunkSize       = 244 << 20
	driveMaxChunks          = 20000
	blobRequestJSONLimit    = 4 << 10
	blobCompleteJSONLimit   = 2 << 20
	blobSingleRequestLimit  = maxConfiguredBodyBytes

	defaultBlobUploadTTL   = 15 * time.Minute
	defaultBlobDownloadTTL = 5 * time.Minute
	blobUploadReapGrace    = 24 * time.Hour
	minBlobURLTTL          = time.Minute
	maxBlobUploadTTL       = 24 * time.Hour
	maxBlobDownloadTTL     = time.Hour

	defaultBlobPartSize = 8 << 20
	minBlobPartSize     = 1 << 20
	maxBlobPartSize     = 5 << 30
	// GCS and Azure single-request uploads use the conservative 5 GB limit.
	blobDirectSingleUploadMax int64 = 5_000_000_000
)

var (
	errBlobUploadNotFound = errors.New("blob upload not found")
	errBlobUploadExpired  = errors.New("blob upload expired")
	errBlobPartMismatch   = errors.New("blob upload part size or digest mismatch")
	errBlobDigestMismatch = errors.New("uploaded parts do not match the declared sha256")
)

type blobTransferConfig struct {
	UploadTTL     time.Duration
	DownloadTTL   time.Duration
	GCInterval    time.Duration
	CapabilityTTL time.Duration
	PartSize      int64
	MinPartSize   int64
	Direct        bool
}

func blobTransferConfigFromEnv() (blobTransferConfig, error) {
	cfg := blobTransferConfig{UploadTTL: defaultBlobUploadTTL, DownloadTTL: defaultBlobDownloadTTL, GCInterval: time.Hour, CapabilityTTL: time.Hour, Direct: true}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_UPLOAD_TTL"); ok {
		parsed, err := time.ParseDuration(strings.TrimSpace(value))
		if err != nil || parsed < minBlobURLTTL || parsed > maxBlobUploadTTL {
			return blobTransferConfig{}, fmt.Errorf("ARTIFACT_BLOB_UPLOAD_TTL must be a duration from %s to %s", minBlobURLTTL, maxBlobUploadTTL)
		}
		cfg.UploadTTL = parsed
	}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_DOWNLOAD_URL_TTL"); ok {
		parsed, err := time.ParseDuration(strings.TrimSpace(value))
		if err != nil || parsed < minBlobURLTTL || parsed > maxBlobDownloadTTL {
			return blobTransferConfig{}, fmt.Errorf("ARTIFACT_BLOB_DOWNLOAD_URL_TTL must be a duration from %s to %s", minBlobURLTTL, maxBlobDownloadTTL)
		}
		cfg.DownloadTTL = parsed
	}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_PART_SIZE"); ok {
		parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil || parsed < minBlobPartSize || parsed > maxBlobPartSize {
			return blobTransferConfig{}, fmt.Errorf("ARTIFACT_BLOB_PART_SIZE must be an integer from %d to %d bytes", minBlobPartSize, maxBlobPartSize)
		}
		cfg.PartSize = parsed
	}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_DIRECT_TRANSFER"); ok {
		switch strings.TrimSpace(value) {
		case "true", "1":
			cfg.Direct = true
		case "false", "0":
			cfg.Direct = false
		default:
			return blobTransferConfig{}, errors.New("ARTIFACT_BLOB_DIRECT_TRANSFER must be true or false")
		}
	}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_UPLOAD_GC_INTERVAL"); ok {
		parsed, err := time.ParseDuration(strings.TrimSpace(value))
		if err != nil || parsed < time.Minute || parsed > 24*time.Hour {
			return blobTransferConfig{}, errors.New("ARTIFACT_BLOB_UPLOAD_GC_INTERVAL must be a duration from 1m to 24h")
		}
		cfg.GCInterval = parsed
	}
	if value, ok := os.LookupEnv("ARTIFACT_BLOB_CAPABILITY_TTL"); ok {
		parsed, err := time.ParseDuration(strings.TrimSpace(value))
		if err != nil || parsed < time.Minute || parsed > 24*time.Hour {
			return blobTransferConfig{}, errors.New("ARTIFACT_BLOB_CAPABILITY_TTL must be a duration from 1m to 24h")
		}
		cfg.CapabilityTTL = parsed
	}
	if _, err := blobS3PublicEndpoint(); err != nil {
		return blobTransferConfig{}, err
	}
	return cfg, nil
}

func blobS3PublicEndpoint() (string, error) {
	value := strings.TrimSpace(os.Getenv("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT"))
	if value == "" {
		return "", nil
	}
	endpoint, err := parseBlobPublicEndpoint(value)
	if err != nil {
		return "", err
	}
	return endpoint.URL, nil
}

type blobPublicEndpoint struct {
	URL    string
	Secure bool
}

func parseBlobPublicEndpoint(value string) (blobPublicEndpoint, error) {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Path != "" && parsed.Path != "/" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return blobPublicEndpoint{}, errors.New("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT must be an http or https origin")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return blobPublicEndpoint{}, errors.New("ARTIFACT_BLOB_S3_PUBLIC_ENDPOINT must be an http or https origin")
	}
	return blobPublicEndpoint{URL: parsed.Host, Secure: parsed.Scheme == "https"}, nil
}

// blobTransferStore adds the durable staging and direct-read operations that
// large transfers need. Sessions and proxy parts live beside the final blobs so
// every replica can continue a transfer.
type blobTransferStore interface {
	maxTransferSize() int64
	putStagedObject(context.Context, string, io.ReadSeeker, int64) error
	putStagedObjectIfAbsent(context.Context, string, io.ReadSeeker, int64) (bool, error)
	openStagedObject(context.Context, string) (io.ReadCloser, error)
	deleteStagedObject(context.Context, string) error
	listStagedObjects(context.Context, string) ([]string, error)
	publishStagedObject(context.Context, string, string, int64) (bool, error)
	putFinalObject(context.Context, string, io.ReadSeeker, int64) (bool, error)
	statBlob(context.Context, string, string) (int64, error)
	statBlobVersion(context.Context, string, string) (int64, string, error)
	openBlobRange(context.Context, string, string, int64, int64) (io.ReadCloser, error)
	openBlobRangeVersioned(context.Context, string, string, int64, int64, string) (io.ReadCloser, error)
}

type blobMultipartReaper interface {
	abortStaleMultipart(context.Context, string, time.Time) error
}

type blobStagingStore interface {
	putStagedObject(context.Context, string, io.ReadSeeker, int64) error
	putStagedObjectIfAbsent(context.Context, string, io.ReadSeeker, int64) (bool, error)
	openStagedObject(context.Context, string) (io.ReadCloser, error)
	deleteStagedObject(context.Context, string) error
	listStagedObjects(context.Context, string) ([]string, error)
}

type driveResumableStore interface {
	beginDriveResumable(context.Context, string, string, int64, int64) (string, error)
	uploadDriveResumablePart(context.Context, string, int64, int64, int64, io.ReadSeeker) error
	abortDriveResumable(context.Context, string) error
}

type blobFinalDeleter interface {
	deleteFinalBlob(context.Context, string, string) error
}

// nativeSHA256Verifier is optionally implemented by storage providers (e.g. S3)
// that can cryptographically prove full-object SHA-256 server-side without
// downloading staged bytes back into Galpi. Returning (false, "", nil) falls
// back to streaming readback verification. When verified is true, etag is the
// verified object's ETag (if available) for conditional copy pinning.
type nativeSHA256Verifier interface {
	verifyNativeSHA256(ctx context.Context, stagedKey, sha256Hex string, size int64) (verified bool, etag string, err error)
}

// conditionalStagedPublisher is optionally implemented by storage providers
// (e.g. S3) that can atomically pin publish copy to the verified staging ETag
// (x-amz-copy-source-if-match) to prevent verify-to-publish TOCTOU overwrites.
type conditionalStagedPublisher interface {
	publishStagedObjectIfMatch(ctx context.Context, stagingKey, finalKey string, size int64, matchETag string) (bool, error)
}

// stagedObjectETag is optionally implemented by readers returned from
// openStagedObject to expose the ETag of the exact object stream read.
type stagedObjectETag interface {
	ETag() string
}

// nativeBlobSHA256Verifier is optionally implemented by storage providers
// (e.g. Google Drive) that compute full-object SHA-256 on finalized blobs.
type nativeBlobSHA256Verifier interface {
	verifyNativeBlobSHA256(ctx context.Context, workspace, sha256Hex string, size int64) (bool, error)
}

type blobUploadSession struct {
	Version          int       `json:"version"`
	Workspace        string    `json:"workspace"`
	SHA256           string    `json:"sha256"`
	Size             int64     `json:"size"`
	PartSize         int64     `json:"part_size"`
	Parts            int       `json:"parts"`
	Direct           bool      `json:"direct,omitempty"`
	Single           bool      `json:"single,omitempty"`
	ProviderUploadID string    `json:"provider_upload_id,omitempty"`
	StagingKey       string    `json:"staging_key,omitempty"`
	DriveSessionURI  string    `json:"drive_session_uri,omitempty"`
	CapabilityKey    string    `json:"capability_key,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	ExpiresAt        time.Time `json:"expires_at"`
}

type blobUploadCapability struct {
	Version         int       `json:"version"`
	UploadID        string    `json:"upload_id"`
	Workspace       string    `json:"workspace"`
	SHA256          string    `json:"sha256"`
	Size            int64     `json:"size"`
	ChunkSize       int64     `json:"chunk_size"`
	DriveSessionURI string    `json:"drive_session_uri"`
	ExpiresAt       time.Time `json:"expires_at"`
}

type blobUploadPart struct {
	Number  int               `json:"number"`
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers,omitempty"`
}

type blobInitRequest struct {
	SHA256   string `json:"sha256"`
	Size     int64  `json:"size"`
	PartSize int64  `json:"part_size,omitempty"`
	Mode     string `json:"mode,omitempty"`
}

type blobInitResponse struct {
	UploadID  string           `json:"upload_id,omitempty"`
	SHA256    string           `json:"sha256"`
	Size      int64            `json:"size"`
	PartSize  int64            `json:"part_size,omitempty"`
	Parts     []blobUploadPart `json:"parts"`
	Direct    bool             `json:"direct"`
	Existing  bool             `json:"existing,omitempty"`
	Single    bool             `json:"single,omitempty"`
	SingleURL string           `json:"single_url,omitempty"`
	ExpiresAt time.Time        `json:"expires_at,omitempty"`
}

type blobCompletedPart struct {
	Number int    `json:"number"`
	ETag   string `json:"etag,omitempty"`
}

type blobCompleteRequest struct {
	SHA256 string              `json:"sha256,omitempty"`
	Parts  []blobCompletedPart `json:"parts,omitempty"`
}

type blobReceipt struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type blobCommit struct {
	Version       int    `json:"version"`
	SHA256        string `json:"sha256"`
	Size          int64  `json:"size"`
	ObjectVersion string `json:"object_version"`
}

type blobPresigner interface {
	directMaxSize() int64
	beginDirect(context.Context, blobUploadSession, time.Duration) (string, []blobUploadPart, error)
	finishDirect(context.Context, blobUploadSession, []blobCompletedPart) error
	abortDirect(context.Context, blobUploadSession) error
	downloadURL(context.Context, string, string, time.Duration) (string, error)
}

func blobUploadSessionKey(workspace, id string) string {
	return "blobs/uploads/" + workspace + "/" + id + "/session"
}

func blobUploadPartKey(workspace, id string, number int) string {
	return "blobs/uploads/" + workspace + "/" + id + "/parts/" + fmt.Sprintf("%05d", number)
}

func blobUploadStagingKey(workspace, id string) string {
	return "blobs/staging/" + workspace + "/" + id
}

func blobCommitKey(workspace, hash string) string {
	return "blobs/commits/" + workspace + "/" + hash
}

func validBlobUploadID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, c := range value {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func newBlobUploadID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func newBlobUploadToken() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(raw[:]), nil
}

func validBlobUploadToken(value string) bool {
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

func blobCapabilityKey(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "blobs/capabilities/" + hex.EncodeToString(sum[:])
}

func blobCapabilityUsedKey(token string) string {
	return blobCapabilityKey(token) + "/used"
}

func chooseBlobPartSizeForMode(size, requested, maxPart, minPart int64, maxParts int, direct bool) (int64, int, error) {
	if size < 1 {
		return 0, 0, errors.New("blob size must be positive")
	}
	if requested <= 0 {
		switch {
		case direct && size >= 2<<30:
			requested = 256 << 20
		case direct && size >= 512<<20:
			requested = 128 << 20
		case size >= 512<<20:
			requested = 64 << 20
		case size >= 128<<20:
			requested = 32 << 20
		default:
			requested = defaultBlobPartSize
		}
	}
	if requested < minPart {
		requested = minPart
	}
	if requested > maxPart {
		requested = maxPart
	}
	for {
		parts := (size + requested - 1) / requested
		if parts <= int64(maxParts) {
			return requested, int(parts), nil
		}
		if requested >= maxPart {
			return 0, 0, fmt.Errorf("blob needs more than %d parts", maxParts)
		}
		requested *= 2
		if requested > maxPart {
			requested = maxPart
		}
	}
}

func chooseBlobPartSize(size, requested, maxPart, minPart int64, maxParts int) (int64, int, error) {
	return chooseBlobPartSizeForMode(size, requested, maxPart, minPart, maxParts, false)
}

func driveCapabilityChunkSize(size int64) int64 {
	chunk := int64(driveSingleChunkSize)
	for size > 0 && (size+chunk-1)/chunk > driveMaxChunks && chunk < driveMaxChunkSize {
		chunk *= 2
	}
	if chunk > driveMaxChunkSize {
		chunk = driveMaxChunkSize
	}
	return chunk
}

func (h *blobHTTPHandler) serveUpload(w http.ResponseWriter, r *http.Request, workspace string, rest []string) {
	if h.transfer == nil {
		http.Error(w, "blob transfer sessions are unavailable", http.StatusNotImplemented)
		return
	}
	switch {
	case len(rest) == 1 && rest[0] == "init" && r.Method == http.MethodPost:
		h.initUpload(w, r, workspace)
	case len(rest) == 1 && validBlobUploadID(rest[0]) && r.Method == http.MethodGet:
		h.getUpload(w, r, workspace, rest[0])
	case len(rest) == 1 && validBlobUploadID(rest[0]) && r.Method == http.MethodDelete:
		h.abortUpload(w, r, workspace, rest[0])
	case len(rest) == 2 && validBlobUploadID(rest[0]) && rest[1] == "complete" && r.Method == http.MethodPost:
		h.completeUpload(w, r, workspace, rest[0])
	case len(rest) == 3 && validBlobUploadID(rest[0]) && rest[1] == "parts" && r.Method == http.MethodPut:
		h.uploadPart(w, r, workspace, rest[0], rest[2])
	default:
		http.NotFound(w, r)
	}
}

func (h *blobHTTPHandler) initUpload(w http.ResponseWriter, r *http.Request, workspace string) {
	if r.URL.RawQuery != "" {
		http.Error(w, "unexpected query", http.StatusBadRequest)
		return
	}
	var request blobInitRequest
	if err := decodeBlobJSON(w, r, &request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !validRevisionHash(request.SHA256) || request.Size < 1 {
		http.Error(w, "sha256 and a positive size are required", http.StatusBadRequest)
		return
	}
	if request.Mode != "" && request.Mode != "auto" && request.Mode != "direct" && request.Mode != "proxy" && request.Mode != "single" {
		http.Error(w, "mode must be auto, direct, proxy, or single", http.StatusBadRequest)
		return
	}
	if existingSize, version, err := h.transfer.statBlobVersion(r.Context(), workspace, request.SHA256); err == nil {
		if existingSize <= h.readLimit {
			if err := verifyBlob(h.store, r.Context(), workspace, request.SHA256, existingSize); err != nil {
				http.Error(w, "stored blob integrity check failed", http.StatusBadGateway)
				return
			}
		} else if err := h.ensureBlobCommit(r.Context(), workspace, request.SHA256, existingSize, version); err != nil {
			http.Error(w, "stored blob integrity check failed", http.StatusBadGateway)
			return
		}
		blobWriteJSON(w, http.StatusOK, blobInitResponse{SHA256: request.SHA256, Size: existingSize, Parts: []blobUploadPart{}, Existing: true})
		return
	} else if !errors.Is(err, errBlobNotFound) {
		blobStoreError(w, err)
		return
	}
	if request.Size > h.limit {
		http.Error(w, "blob size is outside the configured limit", http.StatusRequestEntityTooLarge)
		return
	}
	if request.Size > h.transfer.maxTransferSize() {
		http.Error(w, "blob size is outside the provider transfer limit", http.StatusRequestEntityTooLarge)
		return
	}
	now := time.Now().UTC()
	drive := isDriveTransfer(h.transfer)
	if request.Mode == "single" && !drive {
		http.Error(w, "single capability upload requires Google Drive", http.StatusConflict)
		return
	}
	direct := request.Mode != "single" && h.presign != nil && request.Mode != "proxy" && request.Size <= h.presign.directMaxSize()
	if request.Mode == "direct" && !direct {
		http.Error(w, "direct transfer is not available for this blob", http.StatusConflict)
		return
	}
	minPart := int64(minBlobPartSize)
	if h.transferConfig.MinPartSize > 0 {
		minPart = h.transferConfig.MinPartSize
	}
	maxPart := int64(blobProxyPartLimit)
	maxParts := blobMaxParts
	if direct {
		maxPart = maxBlobPartSize
		maxParts = blobMaxDirectParts
		if minPart < 5<<20 {
			minPart = 5 << 20
		}
	}
	requestedPartSize := request.PartSize
	if requestedPartSize <= 0 && h.transferConfig.PartSize > 0 {
		requestedPartSize = h.transferConfig.PartSize
	}
	partSize, count, err := chooseBlobPartSizeForMode(request.Size, requestedPartSize, maxPart, minPart, maxParts, direct)
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	id, err := newBlobUploadID()
	if err != nil {
		http.Error(w, "create blob upload", http.StatusInternalServerError)
		return
	}
	session := blobUploadSession{Version: blobUploadVersion, Workspace: workspace, SHA256: request.SHA256, Size: request.Size, PartSize: partSize, Parts: count, Direct: direct, StagingKey: blobUploadStagingKey(workspace, id), CreatedAt: now, ExpiresAt: now.Add(h.transferConfig.UploadTTL)}
	var parts []blobUploadPart
	if direct {
		session.ProviderUploadID, parts, err = h.presign.beginDirect(r.Context(), session, h.transferConfig.UploadTTL)
		if err != nil {
			if request.Mode == "direct" {
				blobTransferError(w, err)
				return
			}
			session.Direct, session.ProviderUploadID, session.StagingKey = false, "", ""
			direct = false
		}
		if direct && len(parts) == 1 {
			session.PartSize, session.Parts = session.Size, 1
		}
	}
	if !direct {
		session.StagingKey = ""
		if request.Mode == "single" {
			resumer, ok := h.transfer.(driveResumableStore)
			if !ok {
				http.Error(w, "Drive resumable upload is unavailable", http.StatusNotImplemented)
				return
			}
			session.Single = true
			session.PartSize, session.Parts = request.Size, 1
			capabilityTTL := h.transferConfig.CapabilityTTL
			if capabilityTTL <= 0 {
				capabilityTTL = time.Hour
			}
			session.ExpiresAt = now.Add(capabilityTTL)
			chunkSize := driveCapabilityChunkSize(request.Size)
			uri, err := resumer.beginDriveResumable(r.Context(), workspace, request.SHA256, request.Size, chunkSize)
			if err != nil {
				blobStoreError(w, err)
				return
			}
			session.DriveSessionURI = uri
			token, err := newBlobUploadToken()
			if err != nil {
				_ = resumer.abortDriveResumable(r.Context(), uri)
				http.Error(w, "create upload capability", http.StatusInternalServerError)
				return
			}
			session.CapabilityKey = blobCapabilityKey(token)
			capability := blobUploadCapability{Version: 1, UploadID: id, Workspace: workspace, SHA256: request.SHA256, Size: request.Size, ChunkSize: chunkSize, DriveSessionURI: uri, ExpiresAt: session.ExpiresAt}
			capRaw, err := json.Marshal(capability)
			if err != nil {
				_ = resumer.abortDriveResumable(r.Context(), uri)
				http.Error(w, "encode upload capability", http.StatusInternalServerError)
				return
			}
			sessionRaw, err := json.Marshal(session)
			if err != nil {
				_ = resumer.abortDriveResumable(r.Context(), uri)
				http.Error(w, "encode blob upload", http.StatusInternalServerError)
				return
			}
			if err := h.transfer.putStagedObject(r.Context(), blobUploadSessionKey(workspace, id), bytes.NewReader(sessionRaw), int64(len(sessionRaw))); err != nil {
				_ = resumer.abortDriveResumable(r.Context(), uri)
				blobStoreError(w, err)
				return
			}
			if err := h.transfer.putStagedObject(r.Context(), blobCapabilityKey(token), bytes.NewReader(capRaw), int64(len(capRaw))); err != nil {
				_ = resumer.abortDriveResumable(r.Context(), uri)
				_ = h.deleteUploadSession(r.Context(), session, id)
				blobStoreError(w, err)
				return
			}
			blobWriteJSON(w, http.StatusCreated, blobInitResponse{UploadID: id, SHA256: session.SHA256, Size: session.Size, Parts: []blobUploadPart{}, Single: true, SingleURL: blobCapabilityPrefix + token, ExpiresAt: session.ExpiresAt})
			return
		}
		maxPart = blobProxyPartLimit
		if drive {
			maxParts = blobMaxDriveParts
		}
		partSize, count, err = chooseBlobPartSize(request.Size, request.PartSize, maxPart, minPart, maxParts)
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		session.PartSize, session.Parts = partSize, count
		parts = make([]blobUploadPart, 0, count)
		for number := 1; number <= count; number++ {
			parts = append(parts, blobUploadPart{Number: number, URL: "..."})
		}
		if drive {
			resumer, ok := h.transfer.(driveResumableStore)
			if !ok {
				http.Error(w, "Drive resumable upload is unavailable", http.StatusNotImplemented)
				return
			}
			uri, err := resumer.beginDriveResumable(r.Context(), workspace, request.SHA256, request.Size, partSize)
			if err != nil {
				blobStoreError(w, err)
				return
			}
			session.DriveSessionURI = uri
		}
	}
	raw, err := json.Marshal(session)
	if err != nil {
		http.Error(w, "encode blob upload", http.StatusInternalServerError)
		return
	}
	if err := h.transfer.putStagedObject(r.Context(), blobUploadSessionKey(workspace, id), bytes.NewReader(raw), int64(len(raw))); err != nil {
		if direct {
			_ = h.presign.abortDirect(r.Context(), session)
		} else if session.DriveSessionURI != "" {
			if resumer, ok := h.transfer.(driveResumableStore); ok {
				_ = resumer.abortDriveResumable(r.Context(), session.DriveSessionURI)
			}
		}
		blobStoreError(w, err)
		return
	}
	if !direct {
		for i := range parts {
			parts[i].URL = h.blobPartURL(workspace, id, parts[i].Number)
		}
	}
	blobWriteJSON(w, http.StatusCreated, blobInitResponse{UploadID: id, SHA256: session.SHA256, Size: session.Size, PartSize: session.PartSize, Parts: parts, Direct: direct, ExpiresAt: session.ExpiresAt})
}

func (h *blobHTTPHandler) blobPartURL(workspace, id string, number int) string {
	return blobHTTPPrefix + url.PathEscape(workspace) + "/uploads/" + id + "/parts/" + strconv.Itoa(number)
}

func (h *blobHTTPHandler) getUpload(w http.ResponseWriter, r *http.Request, workspace, id string) {
	session, err := h.loadUploadSession(r.Context(), workspace, id, false)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	blobWriteJSON(w, http.StatusOK, blobInitResponse{UploadID: id, SHA256: session.SHA256, Size: session.Size, PartSize: session.PartSize, Parts: []blobUploadPart{}, Direct: session.Direct, Single: session.Single, ExpiresAt: session.ExpiresAt})
}

func (h *blobHTTPHandler) abortUpload(w http.ResponseWriter, r *http.Request, workspace, id string) {
	session, err := h.loadUploadSession(r.Context(), workspace, id, true)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	if session.DriveSessionURI != "" {
		resumer, ok := h.transfer.(driveResumableStore)
		if !ok {
			http.Error(w, "Drive resumable upload is unavailable", http.StatusNotImplemented)
			return
		}
		if err := resumer.abortDriveResumable(r.Context(), session.DriveSessionURI); err != nil {
			blobTransferError(w, err)
			return
		}
		if _, err := h.transfer.statBlob(r.Context(), workspace, session.SHA256); err == nil {
			if err := h.deleteFinalBlob(r.Context(), workspace, session.SHA256); err != nil {
				blobTransferError(w, err)
				return
			}
		}
	} else if session.Direct {
		if h.presign == nil {
			http.Error(w, "direct transfer is not configured", http.StatusConflict)
			return
		}
		if err := h.presign.abortDirect(r.Context(), *session); err != nil {
			blobTransferError(w, err)
			return
		}
	}
	if err := h.deleteUploadSession(r.Context(), *session, id); err != nil {
		blobTransferError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *blobHTTPHandler) uploadPart(w http.ResponseWriter, r *http.Request, workspace, id, partText string) {
	number, err := strconv.Atoi(partText)
	if err != nil || number < 1 || partText != strconv.Itoa(number) {
		http.Error(w, "invalid part number", http.StatusBadRequest)
		return
	}
	session, err := h.loadUploadSessionCached(r.Context(), workspace, id)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	if session.Single {
		http.Error(w, "this upload uses a single capability request", http.StatusConflict)
		return
	}
	if session.Direct {
		http.Error(w, "this upload uses direct storage URLs", http.StatusConflict)
		return
	}
	if number > session.Parts {
		http.Error(w, "part number is outside the upload", http.StatusBadRequest)
		return
	}
	expected := session.PartSize
	if number == session.Parts {
		expected = session.Size - int64(session.Parts-1)*session.PartSize
	}
	if r.ContentLength > 0 && r.ContentLength != expected {
		http.Error(w, errBlobPartMismatch.Error(), http.StatusBadRequest)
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
	body := io.LimitReader(&contextReader{ctx: r.Context(), r: r.Body}, expected+1)
	file, err := os.CreateTemp("", "galpi-blob-part-*")
	if err != nil {
		http.Error(w, "stage blob part", http.StatusInternalServerError)
		return
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()
	digest := sha256.New()
	written, err := io.Copy(io.MultiWriter(file, digest), body)
	if err != nil {
		blobUploadError(w, err)
		return
	}
	if written != expected {
		http.Error(w, errBlobPartMismatch.Error(), http.StatusBadRequest)
		return
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		http.Error(w, "stage blob part", http.StatusInternalServerError)
		return
	}
	if session.DriveSessionURI != "" {
		resumer, ok := h.transfer.(driveResumableStore)
		if !ok {
			http.Error(w, "Drive resumable upload is unavailable", http.StatusNotImplemented)
			return
		}
		offset := int64(number-1) * session.PartSize
		if err := resumer.uploadDriveResumablePart(r.Context(), session.DriveSessionURI, offset, written, session.Size, file); err != nil {
			blobTransferError(w, err)
			return
		}
	} else if err := h.transfer.putStagedObject(r.Context(), blobUploadPartKey(workspace, id, number), file, written); err != nil {
		blobStoreError(w, err)
		return
	}
	w.Header().Set("ETag", `"`+hex.EncodeToString(digest.Sum(nil))+`"`)
	w.WriteHeader(http.StatusNoContent)
}

func (h *blobHTTPHandler) completeUpload(w http.ResponseWriter, r *http.Request, workspace, id string) {
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	case <-r.Context().Done():
		return
	}
	session, err := h.loadUploadSession(r.Context(), workspace, id, false)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	var request blobCompleteRequest
	if err := decodeBlobJSONLimit(w, r, &request, blobCompleteJSONLimit); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if request.SHA256 != "" && request.SHA256 != session.SHA256 {
		http.Error(w, "sha256 does not match the upload session", http.StatusBadRequest)
		return
	}
	created, verified := true, false
	if session.DriveSessionURI != "" {
		size, _, err := h.transfer.statBlobVersion(r.Context(), workspace, session.SHA256)
		if err != nil {
			if errors.Is(err, errBlobNotFound) {
				http.Error(w, "blob upload is incomplete", http.StatusConflict)
				return
			}
			blobStoreError(w, err)
			return
		}
		if size != session.Size {
			http.Error(w, "blob upload size does not match", http.StatusConflict)
			return
		}
		nativeVerified := false
		if nv, ok := h.transfer.(nativeBlobSHA256Verifier); ok {
			verifiedByProvider, nvErr := nv.verifyNativeBlobSHA256(r.Context(), workspace, session.SHA256, session.Size)
			if nvErr != nil {
				http.Error(w, "blob integrity check failed", http.StatusBadGateway)
				return
			}
			nativeVerified = verifiedByProvider
		}
		if !nativeVerified {
			if err := verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size); err != nil {
				http.Error(w, "blob integrity check failed", http.StatusBadGateway)
				return
			}
		}
		created, verified = true, true
	} else if session.Direct {
		if h.presign == nil {
			http.Error(w, "direct transfer is not configured", http.StatusConflict)
			return
		}
		stagingVerified := false
		stagingAvailable := true
		var verifiedETag string
		if err := h.presign.finishDirect(r.Context(), *session, request.Parts); err != nil {
			var verifyErr error
			verifiedETag, verifyErr = h.verifyStagedObject(r.Context(), session.StagingKey, session.SHA256, session.Size)
			if verifyErr != nil {
				if size, statErr := h.transfer.statBlob(r.Context(), workspace, session.SHA256); statErr != nil || size != session.Size || verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size) != nil {
					blobTransferError(w, err)
					return
				}
				created, verified, stagingAvailable = false, true, false
			} else {
				stagingVerified = true
			}
		}
		if stagingAvailable {
			if !stagingVerified {
				var verifyErr error
				verifiedETag, verifyErr = h.verifyStagedObject(r.Context(), session.StagingKey, session.SHA256, session.Size)
				if verifyErr != nil {
					if size, statErr := h.transfer.statBlob(r.Context(), workspace, session.SHA256); statErr != nil || size != session.Size || verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size) != nil {
						http.Error(w, "blob integrity check failed", http.StatusBadGateway)
						return
					}
					created, verified, stagingAvailable = false, true, false
				}
			}
			if stagingAvailable {
				if verifiedETag != "" {
					if pub, ok := h.transfer.(conditionalStagedPublisher); ok {
						created, err = pub.publishStagedObjectIfMatch(r.Context(), session.StagingKey, blobLogicalKey(workspace, session.SHA256), session.Size, verifiedETag)
					} else {
						created, err = h.transfer.publishStagedObject(r.Context(), session.StagingKey, blobLogicalKey(workspace, session.SHA256), session.Size)
					}
				} else {
					created, err = h.transfer.publishStagedObject(r.Context(), session.StagingKey, blobLogicalKey(workspace, session.SHA256), session.Size)
				}
				if err != nil {
					blobStoreError(w, err)
					return
				}
				verified = created
			}
		}
	} else {
		var err error
		created, err = h.completeProxyUpload(r.Context(), *session, id)
		if err != nil {
			if size, statErr := h.transfer.statBlob(r.Context(), workspace, session.SHA256); statErr != nil || size != session.Size || verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size) != nil {
				blobTransferError(w, err)
				return
			}
			created, verified = false, true
		} else {
			verified = created
		}
	}
	if !verified {
		if err := verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size); err != nil {
			http.Error(w, "blob integrity check failed", http.StatusBadGateway)
			return
		}
	}
	if session.Size > h.readLimit {
		if err := h.writeBlobCommit(r.Context(), workspace, session.SHA256); err != nil {
			blobStoreError(w, err)
			return
		}
	}
	if err := h.deleteUploadSession(r.Context(), *session, id); err != nil {
		blobStoreError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("ETag", `"`+session.SHA256+`"`)
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	blobWriteJSON(w, status, blobReceipt{SHA256: session.SHA256, Size: session.Size})
}

func (h *blobHTTPHandler) completeProxyUpload(ctx context.Context, session blobUploadSession, id string) (bool, error) {
	// Drive's putBody hashes the full body before its upload. Skip the outer
	// preflight pass there; other stores need it to avoid writing bad bytes.
	if !isDriveTransfer(h.transfer) {
		digest := sha256.New()
		reader := &blobPartSequenceReader{ctx: ctx, store: h.transfer, workspace: session.Workspace, id: id, parts: session.Parts, size: session.Size, partSize: session.PartSize}
		if _, err := io.Copy(digest, reader); err != nil {
			_ = reader.Close()
			return false, err
		}
		_ = reader.Close()
		if hex.EncodeToString(digest.Sum(nil)) != session.SHA256 {
			return false, errBlobDigestMismatch
		}
	}
	reader := &blobPartSequenceReader{ctx: ctx, store: h.transfer, workspace: session.Workspace, id: id, parts: session.Parts, size: session.Size, partSize: session.PartSize}
	digest := sha256.New()
	created, err := h.transfer.putFinalObject(ctx, blobLogicalKey(session.Workspace, session.SHA256), &hashingReadSeeker{rs: reader, hash: digest}, session.Size)
	_ = reader.Close()
	if err != nil {
		return false, err
	}
	if created && hex.EncodeToString(digest.Sum(nil)) != session.SHA256 {
		_ = h.deleteFinalBlob(ctx, session.Workspace, session.SHA256)
		return false, errBlobDigestMismatch
	}
	return created, nil
}

func isDriveTransfer(store blobTransferStore) bool {
	switch store.(type) {
	case driveBlobStore, *driveBlobStore:
		return true
	default:
		return false
	}
}

func (h *blobHTTPHandler) deleteFinalBlob(ctx context.Context, workspace, hash string) error {
	if deleter, ok := h.transfer.(blobFinalDeleter); ok {
		return deleter.deleteFinalBlob(ctx, workspace, hash)
	}
	return h.transfer.deleteStagedObject(ctx, blobLogicalKey(workspace, hash))
}

func (h *blobHTTPHandler) verifyStagedObject(ctx context.Context, key, hash string, size int64) (string, error) {
	if nv, ok := h.transfer.(nativeSHA256Verifier); ok {
		verified, etag, err := nv.verifyNativeSHA256(ctx, key, hash, size)
		if err != nil {
			return "", err
		}
		if verified {
			return etag, nil
		}
	}
	r, err := h.transfer.openStagedObject(ctx, key)
	if err != nil {
		return "", err
	}
	defer r.Close()
	digest := sha256.New()
	n, err := io.Copy(digest, io.LimitReader(&contextReader{ctx: ctx, r: r}, size+1))
	if err != nil {
		return "", err
	}
	if n != size || hex.EncodeToString(digest.Sum(nil)) != hash {
		return "", errors.New("blob staging integrity check failed")
	}
	var etag string
	if tagged, ok := r.(stagedObjectETag); ok {
		etag = tagged.ETag()
	}
	return etag, nil
}

func (h *blobHTTPHandler) writeBlobCommit(ctx context.Context, workspace, hash string) error {
	size, version, err := h.transfer.statBlobVersion(ctx, workspace, hash)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(blobCommit{Version: 1, SHA256: hash, Size: size, ObjectVersion: version})
	if err != nil {
		return err
	}
	if err := h.transfer.putStagedObject(ctx, blobCommitKey(workspace, hash), bytes.NewReader(raw), int64(len(raw))); err != nil {
		return err
	}
	if h.memCache != nil {
		h.memCache.Put("blob-commit:"+workspace+"/"+hash, raw)
		h.memCache.Put("blob-size:"+workspace+"/"+hash, []byte(strconv.FormatInt(size, 10)))
	}
	return nil
}

func (h *blobHTTPHandler) ensureBlobCommit(ctx context.Context, workspace, hash string, size int64, version string) error {
	commit, err := h.loadBlobCommit(ctx, workspace, hash)
	if err == nil && commit.Size == size && (commit.ObjectVersion == "" || version == "" || commit.ObjectVersion == version) {
		return nil
	}
	if err := verifyBlob(h.store, ctx, workspace, hash, size); err != nil {
		return err
	}
	return h.writeBlobCommit(ctx, workspace, hash)
}

func (h *blobHTTPHandler) loadBlobCommit(ctx context.Context, workspace, hash string) (*blobCommit, error) {
	cacheKey := "blob-commit:" + workspace + "/" + hash
	if h.memCache != nil {
		if cached, ok := h.memCache.Get(cacheKey); ok {
			var commit blobCommit
			if json.Unmarshal(cached, &commit) == nil && commit.Version == 1 && commit.SHA256 == hash && commit.Size >= 1 {
				return &commit, nil
			}
		}
	}
	r, err := h.transfer.openStagedObject(ctx, blobCommitKey(workspace, hash))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, 8<<10))
	if err != nil {
		return nil, err
	}
	var commit blobCommit
	if err := json.Unmarshal(raw, &commit); err != nil || commit.Version != 1 || commit.SHA256 != hash || commit.Size < 1 {
		return nil, errors.New("blob commit metadata is invalid")
	}
	if h.memCache != nil {
		h.memCache.Put(cacheKey, raw)
	}
	return &commit, nil
}

type blobPartSequenceReader struct {
	ctx       context.Context
	store     blobTransferStore
	workspace string
	id        string
	parts     int
	size      int64
	partSize  int64
	offset    int64
	current   io.ReadCloser
	currentNo int
}

type stagedObjectReader struct {
	ctx     context.Context
	store   blobTransferStore
	key     string
	size    int64
	offset  int64
	current io.ReadCloser
}

type hashingReadSeeker struct {
	rs   io.ReadSeeker
	hash hash.Hash
}

func (r *hashingReadSeeker) Read(p []byte) (int, error) {
	n, err := r.rs.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
	}
	return n, err
}

func (r *hashingReadSeeker) Seek(offset int64, whence int) (int64, error) {
	position, err := r.rs.Seek(offset, whence)
	if err == nil {
		r.hash.Reset()
	}
	return position, err
}

func (r *stagedObjectReader) Read(p []byte) (int, error) {
	if r.offset >= r.size {
		return 0, io.EOF
	}
	if r.current == nil {
		current, err := r.store.openStagedObject(r.ctx, r.key)
		if err != nil {
			return 0, err
		}
		if r.offset > 0 {
			if _, err := io.CopyN(io.Discard, current, r.offset); err != nil {
				_ = current.Close()
				return 0, err
			}
		}
		r.current = current
	}
	remaining := r.size - r.offset
	if int64(len(p)) > remaining {
		p = p[:remaining]
	}
	n, err := r.current.Read(p)
	r.offset += int64(n)
	if err != nil && errors.Is(err, io.EOF) && r.offset < r.size {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *stagedObjectReader) Seek(offset int64, whence int) (int64, error) {
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = r.offset + offset
	case io.SeekEnd:
		target = r.size + offset
	default:
		return 0, errors.New("invalid staged object seek")
	}
	if target < 0 || target > r.size {
		return 0, errors.New("invalid staged object seek")
	}
	if r.current != nil {
		_ = r.current.Close()
		r.current = nil
	}
	r.offset = target
	return target, nil
}

func (r *stagedObjectReader) Close() error {
	if r.current != nil {
		err := r.current.Close()
		r.current = nil
		return err
	}
	return nil
}

func (r *blobPartSequenceReader) Read(p []byte) (int, error) {
	for {
		if r.offset >= r.size {
			if r.current != nil {
				_ = r.current.Close()
				r.current = nil
			}
			return 0, io.EOF
		}
		number := int(r.offset/r.partSize) + 1
		if number > r.parts {
			return 0, errors.New("blob part sequence is incomplete")
		}
		if r.current == nil || number != r.currentNo {
			if r.current != nil {
				_ = r.current.Close()
			}
			current, err := r.store.openStagedObject(r.ctx, blobUploadPartKey(r.workspace, r.id, number))
			if err != nil {
				return 0, err
			}
			r.current, r.currentNo = current, number
			partOffset := r.offset - int64(number-1)*r.partSize
			if partOffset > 0 {
				if _, err := io.CopyN(io.Discard, current, partOffset); err != nil {
					_ = current.Close()
					r.current = nil
					return 0, err
				}
			}
		}
		partEnd := int64(number) * r.partSize
		if partEnd > r.size {
			partEnd = r.size
		}
		remaining := partEnd - r.offset
		if int64(len(p)) > remaining {
			p = p[:remaining]
		}
		n, err := r.current.Read(p)
		r.offset += int64(n)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return n, err
			}
			if r.offset < partEnd {
				return n, io.ErrUnexpectedEOF
			}
			if r.offset >= r.size {
				return n, io.EOF
			}
			if n > 0 {
				return n, nil
			}
			_ = r.current.Close()
			r.current = nil
			continue
		}
		return n, nil
	}
}

func (r *blobPartSequenceReader) Close() error {
	if r.current != nil {
		err := r.current.Close()
		r.current = nil
		return err
	}
	return nil
}

func (r *blobPartSequenceReader) Seek(offset int64, whence int) (int64, error) {
	var target int64
	switch whence {
	case io.SeekStart:
		target = offset
	case io.SeekCurrent:
		target = r.offset + offset
	case io.SeekEnd:
		target = r.size + offset
	default:
		return 0, errors.New("invalid blob part seek")
	}
	if target < 0 || target > r.size {
		return 0, errors.New("invalid blob part seek")
	}
	if r.current != nil {
		_ = r.current.Close()
		r.current = nil
	}
	r.offset = target
	return target, nil
}

func (h *blobHTTPHandler) loadUploadSessionCached(ctx context.Context, workspace, id string) (*blobUploadSession, error) {
	cacheKey := "upload-session:" + workspace + "/" + id
	if h.memCache != nil {
		if cached, ok := h.memCache.Get(cacheKey); ok {
			var session blobUploadSession
			if json.Unmarshal(cached, &session) == nil && session.Version == blobUploadVersion && session.Workspace == workspace {
				if time.Now().UTC().After(session.ExpiresAt) {
					return nil, errBlobUploadExpired
				}
				return &session, nil
			}
		}
	}
	session, err := h.loadUploadSession(ctx, workspace, id, false)
	if err != nil {
		return nil, err
	}
	if h.memCache != nil {
		if raw, marshalErr := json.Marshal(session); marshalErr == nil {
			h.memCache.Put(cacheKey, raw)
		}
	}
	return session, nil
}

func (h *blobHTTPHandler) loadUploadSession(ctx context.Context, workspace, id string, allowExpired bool) (*blobUploadSession, error) {
	r, err := h.transfer.openStagedObject(ctx, blobUploadSessionKey(workspace, id))
	if err != nil {
		if errors.Is(err, errBlobNotFound) {
			return nil, errBlobUploadNotFound
		}
		return nil, err
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, blobRequestJSONLimit+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > blobRequestJSONLimit {
		return nil, errors.New("blob upload session is too large")
	}
	var session blobUploadSession
	if err := json.Unmarshal(raw, &session); err != nil || session.Version != blobUploadVersion || session.Workspace != workspace || !validRevisionHash(session.SHA256) || session.Size < 1 || session.Parts < 1 || session.Parts > blobMaxDriveParts || session.PartSize < 1 {
		return nil, errors.New("blob upload session is invalid")
	}
	if session.Single {
		if session.Parts != 1 || session.PartSize != session.Size || session.DriveSessionURI == "" {
			return nil, errors.New("blob upload session is invalid")
		}
	} else if session.PartSize > maxBlobPartSize {
		return nil, errors.New("blob upload session is invalid")
	}
	if session.Direct && session.StagingKey != blobUploadStagingKey(workspace, id) {
		return nil, errors.New("blob upload session is invalid")
	}
	if session.Size <= int64(session.Parts-1)*session.PartSize || session.Size > int64(session.Parts)*session.PartSize {
		return nil, errors.New("blob upload session part layout is invalid")
	}
	if !allowExpired && !session.ExpiresAt.After(time.Now()) {
		return nil, errBlobUploadExpired
	}
	return &session, nil
}

func (h *blobHTTPHandler) deleteUploadSession(ctx context.Context, session blobUploadSession, id string) error {
	if session.Direct {
		if session.StagingKey != "" {
			if err := h.transfer.deleteStagedObject(ctx, session.StagingKey); err != nil && !errors.Is(err, errBlobNotFound) {
				return err
			}
		}
	} else if session.DriveSessionURI == "" {
		if err := h.deleteProxyParts(ctx, session, id); err != nil {
			return err
		}
	}
	if err := h.transfer.deleteStagedObject(ctx, blobUploadSessionKey(session.Workspace, id)); err != nil && !errors.Is(err, errBlobNotFound) {
		return err
	}
	if session.CapabilityKey != "" {
		if err := h.deleteBlobCapabilityKey(ctx, session.CapabilityKey); err != nil {
			return err
		}
	}
	return nil
}

func (h *blobHTTPHandler) deleteProxyParts(ctx context.Context, session blobUploadSession, id string) error {
	const workers = 8
	jobs := make(chan int)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for number := range jobs {
				if err := h.transfer.deleteStagedObject(ctx, blobUploadPartKey(session.Workspace, id, number)); err != nil && !errors.Is(err, errBlobNotFound) {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
				}
			}
		}()
	}
	for number := 1; number <= session.Parts; number++ {
		select {
		case jobs <- number:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return ctx.Err()
		}
	}
	close(jobs)
	wg.Wait()
	return firstErr
}

func (h *blobHTTPHandler) reapUploads(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
			h.reapExpiredUploads(tickCtx)
			cancel()
		}
	}
}

func (h *blobHTTPHandler) reapExpiredUploads(ctx context.Context) {
	h.reapExpiredCapabilities(ctx)
	if reaper, ok := h.transfer.(blobMultipartReaper); ok {
		_ = reaper.abortStaleMultipart(ctx, "blobs/staging/", time.Now().Add(-h.transferConfig.UploadTTL-blobUploadReapGrace))
	}
	// List staging objects BEFORE sessions so any upload created concurrently
	// between the two listings cannot appear as an orphan in stagingKeys.
	stagingKeys, stagingErr := h.transfer.listStagedObjects(ctx, "blobs/staging/")
	keys, err := h.transfer.listStagedObjects(ctx, "blobs/uploads/")
	if err != nil {
		return
	}
	sessions := make(map[string]bool)
	for _, key := range keys {
		if strings.HasSuffix(key, "/session") {
			if rest := strings.TrimPrefix(key, "blobs/uploads/"); strings.Count(rest, "/") == 2 {
				sessions[strings.TrimSuffix(rest, "/session")] = true
			}
		}
	}
	now := time.Now()
	for _, key := range keys {
		if !strings.HasSuffix(key, "/session") {
			continue
		}
		rest := strings.TrimPrefix(key, "blobs/uploads/")
		parts := strings.Split(rest, "/")
		if len(parts) != 3 || parts[2] != "session" || !artifactHTTPID(parts[0]) || !validBlobUploadID(parts[1]) {
			continue
		}
		session, err := h.loadUploadSession(ctx, parts[0], parts[1], true)
		if err != nil || session.ExpiresAt.Add(blobUploadReapGrace).After(now) {
			continue
		}
		if session.DriveSessionURI != "" {
			if resumer, ok := h.transfer.(driveResumableStore); ok {
				if err := resumer.abortDriveResumable(ctx, session.DriveSessionURI); err != nil {
					continue
				}
			}
			_ = h.deleteUploadSession(ctx, *session, parts[1])
			continue
		}
		if session.Direct && h.presign != nil {
			if err := h.presign.abortDirect(ctx, *session); err != nil {
				continue
			}
		}
		_ = h.deleteUploadSession(ctx, *session, parts[1])
	}
	for _, key := range keys {
		if strings.HasSuffix(key, "/session") {
			continue
		}
		rest := strings.TrimPrefix(key, "blobs/uploads/")
		if i := strings.Index(rest, "/parts/"); i > 0 && !sessions[rest[:i]] {
			_ = h.transfer.deleteStagedObject(ctx, key)
		}
	}
	if stagingErr == nil {
		for _, key := range stagingKeys {
			rest := strings.TrimPrefix(key, "blobs/staging/")
			parts := strings.Split(rest, "/")
			if len(parts) == 2 && artifactHTTPID(parts[0]) && validBlobUploadID(parts[1]) && !sessions[rest] {
				_ = h.transfer.deleteStagedObject(ctx, key)
			}
		}
	}
}

func (h *blobHTTPHandler) reapExpiredCapabilities(ctx context.Context) {
	keys, err := h.transfer.listStagedObjects(ctx, "blobs/capabilities/")
	if err != nil {
		return
	}
	now := time.Now()
	for _, key := range keys {
		if strings.HasSuffix(key, "/used") {
			base := strings.TrimSuffix(key, "/used")
			if _, err := h.transfer.openStagedObject(ctx, base); errors.Is(err, errBlobNotFound) {
				_ = h.transfer.deleteStagedObject(ctx, key)
			}
			continue
		}
		capability, err := h.loadBlobCapabilityKey(ctx, key)
		if err != nil {
			continue
		}
		if capability.ExpiresAt.Add(blobUploadReapGrace).After(now) {
			continue
		}
		if err := h.transfer.deleteStagedObject(ctx, key); err != nil && !errors.Is(err, errBlobNotFound) {
			continue
		}
		_ = h.transfer.deleteStagedObject(ctx, key+"/used")
	}
}

func (h *blobHTTPHandler) downloadURL(w http.ResponseWriter, r *http.Request, workspace, hash string) {
	if r.URL.RawQuery != "" || r.ContentLength != 0 {
		http.Error(w, "invalid download request", http.StatusBadRequest)
		return
	}
	if h.presign == nil || h.transfer == nil {
		http.Error(w, "direct download is not configured", http.StatusNotImplemented)
		return
	}
	size, err := h.statBlobCached(r.Context(), workspace, hash)
	if err != nil {
		blobStoreError(w, err)
		return
	}
	value, err := h.presign.downloadURL(r.Context(), workspace, hash, h.transferConfig.DownloadTTL)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	blobWriteJSON(w, http.StatusOK, map[string]any{"url": value, "expires_at": time.Now().UTC().Add(h.transferConfig.DownloadTTL), "size": size})
}

func decodeBlobJSON(w http.ResponseWriter, r *http.Request, target any) error {
	return decodeBlobJSONLimit(w, r, target, blobRequestJSONLimit)
}

func decodeBlobJSONLimit(w http.ResponseWriter, r *http.Request, target any, limit int64) error {
	if r.URL.RawQuery != "" {
		return errors.New("unexpected query")
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return errors.New("read request body")
	}
	if int64(len(raw)) > limit {
		return errors.New("request body is too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return errors.New("invalid request body")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return errors.New("invalid request body")
	}
	return nil
}

func blobWriteJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func blobTransferError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBlobUploadNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, errBlobUploadExpired):
		http.Error(w, err.Error(), http.StatusGone)
	case errors.Is(err, errBlobPartMismatch):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, errBlobDigestMismatch):
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
	case errors.Is(err, errBlobNotFound):
		http.Error(w, "blob upload part is missing", http.StatusConflict)
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return
	default:
		http.Error(w, "blob transfer failed", http.StatusBadGateway)
	}
}

func blobLogicalKey(workspace, hash string) string {
	return "blobs/workspaces/" + workspace + "/" + hash
}
