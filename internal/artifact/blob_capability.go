package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

func (h *blobHTTPHandler) serveCapability(w http.ResponseWriter, r *http.Request) {
	if h.transfer == nil {
		http.Error(w, "upload capabilities are unavailable", http.StatusNotImplemented)
		return
	}
	if h.slots != nil {
		select {
		case h.slots <- struct{}{}:
			defer func() { <-h.slots }()
		case <-r.Context().Done():
			return
		}
	}
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", http.MethodPut)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" {
		http.Error(w, "unexpected query", http.StatusBadRequest)
		return
	}
	token := strings.TrimPrefix(r.URL.Path, blobCapabilityPrefix)
	if !validBlobUploadToken(token) || strings.Contains(token, "/") {
		http.NotFound(w, r)
		return
	}
	capability, err := h.loadBlobCapability(r.Context(), token)
	if err != nil {
		if errors.Is(err, errBlobNotFound) {
			http.NotFound(w, r)
			return
		}
		blobStoreError(w, err)
		return
	}
	now := time.Now()
	if !capability.ExpiresAt.After(now) {
		http.Error(w, "upload capability expired", http.StatusGone)
		return
	}
	if r.ContentLength < 0 {
		http.Error(w, "Content-Length is required", http.StatusLengthRequired)
		return
	}
	if r.ContentLength != capability.Size {
		http.Error(w, "request size does not match the upload capability", http.StatusBadRequest)
		return
	}
	created, err := h.transfer.putStagedObjectIfAbsent(r.Context(), blobCapabilityUsedKey(token), bytes.NewReader([]byte{1}), 1)
	if err != nil {
		blobStoreError(w, err)
		return
	}
	if !created {
		http.Error(w, "upload capability was already used", http.StatusConflict)
		return
	}
	session, err := h.loadUploadSession(r.Context(), capability.Workspace, capability.UploadID, false)
	if err != nil {
		_ = h.deleteBlobCapability(r.Context(), token)
		blobTransferError(w, err)
		return
	}
	if !session.Single || session.SHA256 != capability.SHA256 || session.Size != capability.Size || session.DriveSessionURI != capability.DriveSessionURI {
		_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
		http.Error(w, "upload capability does not match its session", http.StatusConflict)
		return
	}
	resumer, ok := h.transfer.(driveResumableStore)
	if !ok {
		_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
		http.Error(w, "Drive resumable upload is unavailable", http.StatusNotImplemented)
		return
	}
	deadline := now.Add(h.transferConfig.CapabilityTTL)
	if h.transferConfig.CapabilityTTL <= 0 {
		deadline = now.Add(time.Hour)
	}
	if err := http.NewResponseController(w).SetReadDeadline(deadline); err != nil && !errors.Is(err, http.ErrNotSupported) {
		_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
		http.Error(w, "set upload deadline", http.StatusInternalServerError)
		return
	}
	chunkSize := capability.ChunkSize
	if chunkSize < 256<<10 || chunkSize > driveMaxChunkSize {
		chunkSize = driveCapabilityChunkSize(capability.Size)
	}
	buffer := make([]byte, int(chunkSize))
	digest := sha256.New()
	for offset := int64(0); offset < capability.Size; {
		want := chunkSize
		if remaining := capability.Size - offset; remaining < want {
			want = remaining
		}
		n, readErr := io.ReadFull(r.Body, buffer[:want])
		if readErr != nil || int64(n) != want {
			_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
			http.Error(w, "read upload body", http.StatusBadRequest)
			return
		}
		_, _ = digest.Write(buffer[:n])
		reader := bytes.NewReader(buffer[:n])
		if err := resumer.uploadDriveResumablePart(r.Context(), capability.DriveSessionURI, offset, int64(n), capability.Size, reader); err != nil {
			_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
			blobTransferError(w, err)
			return
		}
		offset += int64(n)
	}
	if hex.EncodeToString(digest.Sum(nil)) != capability.SHA256 {
		_ = h.deleteFinalBlob(r.Context(), capability.Workspace, capability.SHA256)
		_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
		http.Error(w, "uploaded bytes do not match the declared sha256", http.StatusUnprocessableEntity)
		return
	}
	if size, _, err := h.transfer.statBlobVersion(r.Context(), capability.Workspace, capability.SHA256); err != nil || size != capability.Size {
		_ = h.deleteFinalBlob(r.Context(), capability.Workspace, capability.SHA256)
		_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
		http.Error(w, "uploaded Drive body is incomplete", http.StatusBadGateway)
		return
	}
	if capability.Size > h.readLimit {
		if err := h.writeBlobCommit(r.Context(), capability.Workspace, capability.SHA256); err != nil {
			_ = h.abortCapabilityUpload(r.Context(), session, capability, token)
			blobStoreError(w, err)
			return
		}
	}
	if err := h.deleteUploadSession(r.Context(), *session, capability.UploadID); err != nil {
		blobStoreError(w, err)
		return
	}
	_ = h.deleteBlobCapability(r.Context(), token)
	w.Header().Set("ETag", `"`+capability.SHA256+`"`)
	blobWriteJSON(w, http.StatusCreated, blobReceipt{SHA256: capability.SHA256, Size: capability.Size})
}

func (h *blobHTTPHandler) abortCapabilityUpload(ctx context.Context, session *blobUploadSession, capability *blobUploadCapability, token string) error {
	if resumer, ok := h.transfer.(driveResumableStore); ok && capability.DriveSessionURI != "" {
		_ = resumer.abortDriveResumable(ctx, capability.DriveSessionURI)
	}
	err := h.deleteUploadSession(ctx, *session, capability.UploadID)
	err = errors.Join(err, h.deleteBlobCapability(ctx, token))
	return err
}

func (h *blobHTTPHandler) loadBlobCapability(ctx context.Context, token string) (*blobUploadCapability, error) {
	return h.loadBlobCapabilityKey(ctx, blobCapabilityKey(token))
}

func (h *blobHTTPHandler) loadBlobCapabilityKey(ctx context.Context, key string) (*blobUploadCapability, error) {
	r, err := h.transfer.openStagedObject(ctx, key)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, blobCapabilityJSONLimit+1))
	if err != nil || len(raw) > blobCapabilityJSONLimit {
		return nil, errors.New("upload capability is invalid")
	}
	var capability blobUploadCapability
	if err := json.Unmarshal(raw, &capability); err != nil || capability.Version != 1 || !validBlobUploadID(capability.UploadID) || !artifactHTTPID(capability.Workspace) || !validRevisionHash(capability.SHA256) || capability.Size < 1 || capability.ChunkSize < 1 || capability.DriveSessionURI == "" {
		return nil, errors.New("upload capability is invalid")
	}
	return &capability, nil
}

func (h *blobHTTPHandler) deleteBlobCapability(ctx context.Context, token string) error {
	return h.deleteBlobCapabilityKey(ctx, blobCapabilityKey(token))
}

func (h *blobHTTPHandler) deleteBlobCapabilityKey(ctx context.Context, key string) error {
	if err := h.transfer.deleteStagedObject(ctx, key+"/used"); err != nil && !errors.Is(err, errBlobNotFound) {
		return err
	}
	if err := h.transfer.deleteStagedObject(ctx, key); err != nil && !errors.Is(err, errBlobNotFound) {
		return err
	}
	return nil
}
