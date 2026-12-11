package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func (s driveBlobStore) beginDriveResumable(ctx context.Context, workspace, hash string, size, partSize int64) (string, error) {
	return s.objects.beginDriveResumable(ctx, workspace, hash, size, partSize)
}

func (s driveBlobStore) uploadDriveResumablePart(ctx context.Context, sessionURI string, offset, size, total int64, body io.ReadSeeker) error {
	return s.objects.uploadDriveResumablePart(ctx, sessionURI, offset, size, total, body)
}

func (s driveBlobStore) abortDriveResumable(ctx context.Context, sessionURI string) error {
	return s.objects.abortDriveResumable(ctx, sessionURI)
}

func (s *driveRevisionObjects) beginDriveResumable(ctx context.Context, workspace, hash string, size, partSize int64) (string, error) {
	if size < 1 || size > maxDriveFileBytes || partSize < 1 || partSize > blobProxyPartLimit || s.client == nil || s.uploadURL == "" {
		return "", errors.New("invalid Drive resumable upload")
	}
	key := blobLogicalKey(workspace, hash)
	m, err := s.reserveMapping(ctx, key, true, size)
	if err != nil {
		return "", err
	}
	metadata, err := json.Marshal(map[string]any{
		"id":       m.ID,
		"name":     revisionHash([]byte(key)),
		"mimeType": "application/octet-stream",
		"parents":  []string{s.folderID},
	})
	if err != nil {
		return "", err
	}
	endpoint := strings.TrimRight(s.uploadURL, "/") + "/files?uploadType=resumable&supportsAllDrives=true"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(metadata))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json; charset=UTF-8")
	request.Header.Set("X-Upload-Content-Type", "application/octet-stream")
	request.Header.Set("X-Upload-Content-Length", strconv.FormatInt(size, 10))
	response, err := s.client.Do(request)
	if err != nil {
		return "", driveStorageError(ctx, "resumable init", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("Drive resumable init failed (HTTP %d)", response.StatusCode)
	}
	location := response.Header.Get("Location")
	if !validDriveSessionURL(location) {
		return "", errors.New("Drive returned an invalid resumable session URL")
	}
	return location, nil
}

func (s *driveRevisionObjects) uploadDriveResumablePart(ctx context.Context, sessionURI string, offset, size, total int64, body io.ReadSeeker) error {
	if !validDriveSessionURL(sessionURI) || offset < 0 || size < 1 || total < 1 || offset+size > total {
		return errors.New("invalid Drive resumable part")
	}
	if err := rewindRevisionStream(body, size); err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, sessionURI, body)
	if err != nil {
		return err
	}
	request.ContentLength = size
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", offset, offset+size-1, total))
	response, err := s.client.Do(request)
	if err != nil {
		return driveStorageError(ctx, "resumable part", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	status := response.StatusCode
	if response.Header.Get("X-Http-Status-Code-Override") == "308" {
		status = http.StatusPermanentRedirect
	}
	final := offset+size == total
	if final {
		if status == http.StatusOK || status == http.StatusCreated {
			return nil
		}
		if status == http.StatusPermanentRedirect {
			if value := response.Header.Get("Range"); value != "" {
				committed, ok := driveCommittedRange(value)
				if ok && committed >= total {
					return nil
				}
			}
		}
		return fmt.Errorf("Drive did not finalize the resumable upload (HTTP %d)", status)
	}
	if status == http.StatusPermanentRedirect {
		if value := response.Header.Get("Range"); value != "" {
			committed, ok := driveCommittedRange(value)
			if !ok || committed < offset+size {
				return errors.New("Drive did not commit the resumable part")
			}
		}
		return nil
	}
	return fmt.Errorf("Drive did not accept resumable part (HTTP %d)", status)
}

func driveCommittedRange(value string) (int64, bool) {
	value = strings.TrimPrefix(value, "bytes=0-")
	end, err := strconv.ParseInt(value, 10, 64)
	if err != nil || end < 0 {
		return 0, false
	}
	return end + 1, true
}

func (s *driveRevisionObjects) abortDriveResumable(ctx context.Context, sessionURI string) error {
	if !validDriveSessionURL(sessionURI) {
		return errors.New("invalid Drive resumable session URL")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, sessionURI, nil)
	if err != nil {
		return err
	}
	response, err := s.client.Do(request)
	if err != nil {
		return driveStorageError(ctx, "resumable abort", err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusGone || response.StatusCode == http.StatusMethodNotAllowed {
		return nil
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("Drive resumable abort failed (HTTP %d)", response.StatusCode)
	}
	return nil
}

func validDriveSessionURL(value string) bool {
	parsed, err := url.Parse(value)
	if err != nil || parsed.User != nil || parsed.Fragment != "" {
		return false
	}
	if parsed.Scheme == "https" {
		return parsed.Host == "www.googleapis.com"
	}
	if parsed.Scheme != "http" {
		return false
	}
	ip := net.ParseIP(parsed.Hostname())
	return ip != nil && ip.IsLoopback()
}
