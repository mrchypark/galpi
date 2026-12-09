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
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	blobUploadVersion      = 1
	blobMaxParts           = 10000
	blobProxyPartLimit     = 256 << 20
	blobRequestJSONLimit   = 4 << 10
	blobSingleRequestLimit = maxConfiguredBodyBytes

	defaultBlobUploadTTL   = 15 * time.Minute
	defaultBlobDownloadTTL = 5 * time.Minute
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
	UploadTTL   time.Duration
	DownloadTTL time.Duration
	PartSize    int64
	MinPartSize int64
	Direct      bool
}

func blobTransferConfigFromEnv() (blobTransferConfig, error) {
	cfg := blobTransferConfig{UploadTTL: defaultBlobUploadTTL, DownloadTTL: defaultBlobDownloadTTL, Direct: true}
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
	putStagedObject(context.Context, string, io.ReadSeeker, int64) error
	openStagedObject(context.Context, string) (io.ReadCloser, error)
	deleteStagedObject(context.Context, string) error
	putFinalObject(context.Context, string, io.ReadSeeker, int64) (bool, error)
	statBlob(context.Context, string, string) (int64, error)
	openBlobRange(context.Context, string, string, int64, int64) (io.ReadCloser, error)
}

type blobUploadSession struct {
	Version          int       `json:"version"`
	Workspace        string    `json:"workspace"`
	SHA256           string    `json:"sha256"`
	Size             int64     `json:"size"`
	PartSize         int64     `json:"part_size"`
	Parts            int       `json:"parts"`
	Direct           bool      `json:"direct,omitempty"`
	ProviderUploadID string    `json:"provider_upload_id,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	ExpiresAt        time.Time `json:"expires_at"`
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

func chooseBlobPartSize(size, requested, maxPart, minPart int64) (int64, int, error) {
	if size < 1 {
		return 0, 0, errors.New("blob size must be positive")
	}
	if requested <= 0 {
		requested = defaultBlobPartSize
	}
	if requested < minPart {
		requested = minPart
	}
	if requested > maxPart {
		requested = maxPart
	}
	for {
		parts := (size + requested - 1) / requested
		if parts <= blobMaxParts {
			return requested, int(parts), nil
		}
		if requested >= maxPart {
			return 0, 0, errors.New("blob needs more than 10000 parts")
		}
		requested *= 2
		if requested > maxPart {
			requested = maxPart
		}
	}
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
	if request.Size > h.limit {
		http.Error(w, "blob size is outside the configured limit", http.StatusRequestEntityTooLarge)
		return
	}
	if request.Mode != "" && request.Mode != "auto" && request.Mode != "direct" && request.Mode != "proxy" {
		http.Error(w, "mode must be auto, direct, or proxy", http.StatusBadRequest)
		return
	}
	if existingSize, err := h.transfer.statBlob(r.Context(), workspace, request.SHA256); err == nil {
		blobWriteJSON(w, http.StatusOK, blobInitResponse{SHA256: request.SHA256, Size: existingSize, Parts: []blobUploadPart{}, Existing: true})
		return
	} else if !errors.Is(err, errBlobNotFound) {
		blobStoreError(w, err)
		return
	}

	now := time.Now().UTC()
	direct := h.presign != nil && request.Mode != "proxy" && request.Size <= h.presign.directMaxSize()
	if request.Mode == "direct" && !direct {
		http.Error(w, "direct transfer is not available for this blob", http.StatusConflict)
		return
	}
	minPart := int64(minBlobPartSize)
	if h.transferConfig.MinPartSize > 0 {
		minPart = h.transferConfig.MinPartSize
	}
	maxPart := int64(blobProxyPartLimit)
	if direct {
		maxPart = maxBlobPartSize
		if minPart < 5<<20 {
			minPart = 5 << 20
		}
	}
	partSize, count, err := chooseBlobPartSize(request.Size, request.PartSize, maxPart, minPart)
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	id, err := newBlobUploadID()
	if err != nil {
		http.Error(w, "create blob upload", http.StatusInternalServerError)
		return
	}
	session := blobUploadSession{Version: blobUploadVersion, Workspace: workspace, SHA256: request.SHA256, Size: request.Size, PartSize: partSize, Parts: count, Direct: direct, CreatedAt: now, ExpiresAt: now.Add(h.transferConfig.UploadTTL)}
	var parts []blobUploadPart
	if direct {
		session.ProviderUploadID, parts, err = h.presign.beginDirect(r.Context(), session, h.transferConfig.UploadTTL)
		if err != nil {
			if request.Mode == "direct" {
				blobTransferError(w, err)
				return
			}
			session.Direct, session.ProviderUploadID = false, ""
			direct = false
		}
		if direct && len(parts) == 1 {
			session.PartSize, session.Parts = session.Size, 1
		}
	}
	if !direct {
		maxPart = blobProxyPartLimit
		partSize, count, err = chooseBlobPartSize(request.Size, request.PartSize, maxPart, minPart)
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		session.PartSize, session.Parts = partSize, count
		parts = make([]blobUploadPart, 0, count)
		for number := 1; number <= count; number++ {
			parts = append(parts, blobUploadPart{Number: number, URL: "..."})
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
	blobWriteJSON(w, http.StatusOK, blobInitResponse{UploadID: id, SHA256: session.SHA256, Size: session.Size, PartSize: session.PartSize, Parts: []blobUploadPart{}, Direct: session.Direct, ExpiresAt: session.ExpiresAt})
}

func (h *blobHTTPHandler) abortUpload(w http.ResponseWriter, r *http.Request, workspace, id string) {
	session, err := h.loadUploadSession(r.Context(), workspace, id, true)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	if session.Direct {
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
	session, err := h.loadUploadSession(r.Context(), workspace, id, false)
	if err != nil {
		blobTransferError(w, err)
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
	if err := h.transfer.putStagedObject(r.Context(), blobUploadPartKey(workspace, id, number), file, written); err != nil {
		blobStoreError(w, err)
		return
	}
	w.Header().Set("ETag", `"`+hex.EncodeToString(digest.Sum(nil))+`"`)
	w.WriteHeader(http.StatusNoContent)
}

func (h *blobHTTPHandler) completeUpload(w http.ResponseWriter, r *http.Request, workspace, id string) {
	session, err := h.loadUploadSession(r.Context(), workspace, id, false)
	if err != nil {
		blobTransferError(w, err)
		return
	}
	var request blobCompleteRequest
	if err := decodeBlobJSON(w, r, &request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if request.SHA256 != "" && request.SHA256 != session.SHA256 {
		http.Error(w, "sha256 does not match the upload session", http.StatusBadRequest)
		return
	}
	created, verified := true, false
	if session.Direct {
		if h.presign == nil {
			http.Error(w, "direct transfer is not configured", http.StatusConflict)
			return
		}
		if err := h.presign.finishDirect(r.Context(), *session, request.Parts); err != nil {
			if size, statErr := h.transfer.statBlob(r.Context(), workspace, session.SHA256); statErr != nil || size != session.Size || verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size) != nil {
				blobTransferError(w, err)
				return
			}
			created, verified = false, true
		}
	} else {
		var err error
		created, err = h.completeProxyUpload(r.Context(), *session, id)
		if err != nil {
			blobTransferError(w, err)
			return
		}
		verified = created
	}
	key := blobLogicalKey(workspace, session.SHA256)
	if !verified {
		if err := verifyBlob(h.store, r.Context(), workspace, session.SHA256, session.Size); err != nil {
			_ = h.transfer.deleteStagedObject(r.Context(), key)
			_ = h.deleteUploadSession(r.Context(), *session, id)
			http.Error(w, "blob integrity check failed", http.StatusBadGateway)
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
	digest := sha256.New()
	reader := &blobPartSequenceReader{ctx: ctx, store: h.transfer, workspace: session.Workspace, id: id, parts: session.Parts, size: session.Size, partSize: session.PartSize}
	if _, err := io.Copy(digest, reader); err != nil {
		return false, err
	}
	if hex.EncodeToString(digest.Sum(nil)) != session.SHA256 {
		return false, errBlobDigestMismatch
	}
	reader = &blobPartSequenceReader{ctx: ctx, store: h.transfer, workspace: session.Workspace, id: id, parts: session.Parts, size: session.Size, partSize: session.PartSize}
	return h.transfer.putFinalObject(ctx, blobLogicalKey(session.Workspace, session.SHA256), reader, session.Size)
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
	if err := json.Unmarshal(raw, &session); err != nil || session.Version != blobUploadVersion || session.Workspace != workspace || !validRevisionHash(session.SHA256) || session.Size < 1 || session.Parts < 1 || session.PartSize < 1 {
		return nil, errors.New("blob upload session is invalid")
	}
	if !allowExpired && !session.ExpiresAt.After(time.Now()) {
		return nil, errBlobUploadExpired
	}
	return &session, nil
}

func (h *blobHTTPHandler) deleteUploadSession(ctx context.Context, session blobUploadSession, id string) error {
	for number := 1; number <= session.Parts; number++ {
		if err := h.transfer.deleteStagedObject(ctx, blobUploadPartKey(session.Workspace, id, number)); err != nil && !errors.Is(err, errBlobNotFound) {
			return err
		}
	}
	if err := h.transfer.deleteStagedObject(ctx, blobUploadSessionKey(session.Workspace, id)); err != nil && !errors.Is(err, errBlobNotFound) {
		return err
	}
	return nil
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
	size, err := h.transfer.statBlob(r.Context(), workspace, hash)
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
	if r.URL.RawQuery != "" {
		return errors.New("unexpected query")
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, blobRequestJSONLimit+1))
	if err != nil {
		return errors.New("read request body")
	}
	if len(raw) > blobRequestJSONLimit {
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
