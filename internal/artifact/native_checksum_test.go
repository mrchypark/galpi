package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

func newTestS3RevisionObjects(t *testing.T, handler http.Handler) *s3RevisionObjects {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	endpoint := strings.TrimPrefix(srv.URL, "http://")
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4("testkey", "testsecret", ""),
		Secure: false,
		Region: "us-east-1",
	})
	if err != nil {
		t.Fatalf("minio.New: %v", err)
	}
	return &s3RevisionObjects{
		client: client,
		bucket: "test-bucket",
		prefix: "content",
		limit:  maxConfiguredBodyBytes,
	}
}

func TestS3NativeSHA256Verification(t *testing.T) {
	payload := []byte("native-s3-sha256-verified-payload")
	sum := sha256.Sum256(payload)
	hexHash := hex.EncodeToString(sum[:])
	b64Hash := base64.StdEncoding.EncodeToString(sum[:])
	lastMod := time.Now().UTC().Format(http.TimeFormat)
	stagingKey := blobUploadStagingKey("ws", "upload-1")

	t.Run("matching full-object checksum skips readback and returns etag", func(t *testing.T) {
		var getCalls atomic.Int32
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				if r.Header.Get("x-amz-checksum-mode") != "ENABLED" {
					t.Errorf("expected x-amz-checksum-mode=ENABLED, got %q", r.Header.Get("x-amz-checksum-mode"))
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				w.Header().Set("Last-Modified", lastMod)
				w.Header().Set("ETag", `"etag1"`)
				w.Header().Set("x-amz-checksum-sha256", b64Hash)
				w.Header().Set("x-amz-checksum-type", "FULL_OBJECT")
				w.WriteHeader(http.StatusOK)
				return
			}
			getCalls.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		store := s3BlobStore{objs}
		verified, etag, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err != nil || !verified || etag != "etag1" {
			t.Fatalf("verifyNativeSHA256 = (%v, %q, %v), want (true, \"etag1\", nil)", verified, etag, err)
		}
		if getCalls.Load() != 0 {
			t.Fatalf("expected 0 GET calls, got %d", getCalls.Load())
		}
	})

	t.Run("mismatched checksum fails closed", func(t *testing.T) {
		badSum := sha256.Sum256([]byte("different-bytes"))
		badB64 := base64.StdEncoding.EncodeToString(badSum[:])
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag1"`)
			w.Header().Set("x-amz-checksum-sha256", badB64)
			w.WriteHeader(http.StatusOK)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err == nil || verified {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, error)", verified, err)
		}
	})

	t.Run("size mismatch fails closed", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)+1))
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag1"`)
			w.Header().Set("x-amz-checksum-sha256", b64Hash)
			w.WriteHeader(http.StatusOK)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err == nil || verified {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, error)", verified, err)
		}
	})

	t.Run("404 returns errBlobNotFound", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if verified || !errors.Is(err, errBlobNotFound) {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, errBlobNotFound)", verified, err)
		}
	})

	t.Run("composite multipart checksum without hyphen falls back to streaming", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag1-2"`)
			w.Header().Set("x-amz-checksum-sha256", b64Hash)
			w.Header().Set("x-amz-checksum-type", "COMPOSITE")
			w.WriteHeader(http.StatusOK)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err != nil || verified {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, nil)", verified, err)
		}
	})

	t.Run("multipart ETag without FULL_OBJECT mode falls back to streaming", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag1-2"`)
			w.Header().Set("x-amz-checksum-sha256", b64Hash)
			w.WriteHeader(http.StatusOK)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err != nil || verified {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, nil)", verified, err)
		}
	})

	t.Run("absent checksum falls back to streaming", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.Header().Set("Last-Modified", lastMod)
			w.Header().Set("ETag", `"etag1"`)
			w.WriteHeader(http.StatusOK)
		}))
		store := s3BlobStore{objs}
		verified, _, err := store.verifyNativeSHA256(context.Background(), stagingKey, hexHash, int64(len(payload)))
		if err != nil || verified {
			t.Fatalf("verifyNativeSHA256 = (%v, %v), want (false, nil)", verified, err)
		}
	})
}

func TestS3SinglePartDirectSignsSHA256HeaderInPresignedURL(t *testing.T) {
	payload := []byte("single-part-presigned-put")
	sum := sha256.Sum256(payload)
	hexHash := hex.EncodeToString(sum[:])
	b64Hash := base64.StdEncoding.EncodeToString(sum[:])

	t.Run("single-part within 5GB uses presigned single PUT", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Fatalf("unexpected network call during single-part presign: %s %s", r.Method, r.URL.String())
		}))
		presigner := &s3BlobPresigner{store: s3BlobStore{objs}, signer: objs.client}
		session := blobUploadSession{
			Version:    blobUploadVersion,
			Workspace:  "ws1",
			SHA256:     hexHash,
			Size:       int64(len(payload)),
			PartSize:   int64(len(payload)),
			Parts:      1,
			Direct:     true,
			StagingKey: blobUploadStagingKey("ws1", "upload-1"),
		}

		uploadID, parts, err := presigner.beginDirect(context.Background(), session, 5*time.Minute)
		if err != nil {
			t.Fatalf("beginDirect: %v", err)
		}
		if uploadID != "" || len(parts) != 1 {
			t.Fatalf("uploadID=%q parts=%d, want empty / 1", uploadID, len(parts))
		}
		if got := parts[0].Headers["x-amz-checksum-sha256"]; got != b64Hash {
			t.Fatalf("x-amz-checksum-sha256 = %q, want %q", got, b64Hash)
		}
		parsed, err := url.Parse(parts[0].URL)
		if err != nil {
			t.Fatalf("url.Parse: %v", err)
		}
		signed := parsed.Query().Get("X-Amz-SignedHeaders")
		for _, want := range []string{"content-type", "x-amz-checksum-sha256"} {
			if !strings.Contains(signed, want) {
				t.Fatalf("X-Amz-SignedHeaders = %q, missing %q", signed, want)
			}
		}
		if err := presigner.finishDirect(context.Background(), session, nil); err != nil {
			t.Fatalf("finishDirect single-part: %v", err)
		}
	})

	t.Run("multipart uses CreateMultipartUpload when Parts > 1 or Size > 5GB", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			parts int
			size  int64
		}{
			{"two parts", 2, 10 << 20},
			{"single part over 5GB ceiling", 1, blobDirectSingleUploadMax + 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var initCalls atomic.Int32
				objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
						initCalls.Add(1)
						w.Header().Set("Content-Type", "application/xml")
						_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>test-bucket</Bucket><Key>k</Key><UploadId>mp-upload-1</UploadId></InitiateMultipartUploadResult>`)
						return
					}
					w.WriteHeader(http.StatusNotFound)
				}))
				presigner := &s3BlobPresigner{store: s3BlobStore{objs}, signer: objs.client}
				session := blobUploadSession{
					Version:    blobUploadVersion,
					Workspace:  "ws1",
					SHA256:     hexHash,
					Size:       tc.size,
					PartSize:   tc.size,
					Parts:      tc.parts,
					Direct:     true,
					StagingKey: blobUploadStagingKey("ws1", "upload-mp"),
				}
				uploadID, parts, err := presigner.beginDirect(context.Background(), session, 5*time.Minute)
				if err != nil {
					t.Fatalf("beginDirect: %v", err)
				}
				if uploadID != "mp-upload-1" || len(parts) != tc.parts || initCalls.Load() != 1 {
					t.Fatalf("uploadID=%q parts=%d initCalls=%d", uploadID, len(parts), initCalls.Load())
				}
			})
		}
	})
}

func TestS3PublishStagedObjectIfMatch(t *testing.T) {
	lastMod := time.Now().UTC().Format(http.TimeFormat)
	stagingKey := blobUploadStagingKey("ws1", "upload-etag")
	finalKey := blobLogicalKey("ws1", strings.Repeat("a", 64))

	t.Run("sends x-amz-copy-source-if-match and publishes on match", func(t *testing.T) {
		var gotIfMatch string
		var published atomic.Bool
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				if strings.HasSuffix(r.URL.Path, finalKey) {
					if !published.Load() {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("Content-Length", "12")
					w.Header().Set("Last-Modified", lastMod)
					w.Header().Set("ETag", `"final-etag"`)
					w.WriteHeader(http.StatusOK)
					return
				}
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				gotIfMatch = r.Header.Get("x-amz-copy-source-if-match")
				published.Store(true)
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"final-etag"</ETag><LastModified>`+time.Now().UTC().Format(time.RFC3339)+`</LastModified></CopyObjectResult>`)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		created, err := objs.publishStagedObjectIfMatch(context.Background(), stagingKey, finalKey, 12, "verified-etag")
		if err != nil || !created {
			t.Fatalf("publishStagedObjectIfMatch = (%v, %v), want (true, nil)", created, err)
		}
		if gotIfMatch != "verified-etag" {
			t.Fatalf("x-amz-copy-source-if-match = %q, want %q", gotIfMatch, "verified-etag")
		}
	})

	t.Run("fails closed on 412 Precondition Failed", func(t *testing.T) {
		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PreconditionFailed</Code><Message>ETag mismatch</Message></Error>`)
			}
		}))
		created, err := objs.publishStagedObjectIfMatch(context.Background(), stagingKey, finalKey, 12, "stale-etag")
		if err == nil || created {
			t.Fatalf("publishStagedObjectIfMatch = (%v, %v), want (false, error)", created, err)
		}
	})
}

func TestS3CompleteUploadNativeChecksumFlow(t *testing.T) {
	payload := []byte("end-to-end-s3-native-checksum-blob")
	sum := sha256.Sum256(payload)
	hexHash := hex.EncodeToString(sum[:])
	b64Hash := base64.StdEncoding.EncodeToString(sum[:])
	lastMod := time.Now().UTC().Format(http.TimeFormat)

	runScenario := func(t *testing.T, checksumHeader, checksumType string, wantStatus int, wantStagingGets int32) {
		t.Helper()
		var mu sync.Mutex
		objects := map[string][]byte{}
		etags := map[string]string{}
		var stagingGets atomic.Int32
		var copyIfMatch string

		objs := newTestS3RevisionObjects(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := strings.TrimPrefix(r.URL.Path, "/test-bucket/")
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodPut:
				if src := r.Header.Get("x-amz-copy-source"); src != "" {
					copyIfMatch = r.Header.Get("x-amz-copy-source-if-match")
					if unescaped, err := url.PathUnescape(src); err == nil {
						src = unescaped
					}
					srcKey := strings.TrimPrefix(src, "/test-bucket/")
					srcKey = strings.TrimPrefix(srcKey, "test-bucket/")
					data, ok := objects[srcKey]
					if !ok {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					objects[key] = append([]byte(nil), data...)
					etags[key] = "copied-etag"
					w.Header().Set("Content-Type", "application/xml")
					_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"copied-etag"</ETag><LastModified>`+time.Now().UTC().Format(time.RFC3339)+`</LastModified></CopyObjectResult>`)
					return
				}
				body, _ := io.ReadAll(r.Body)
				if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
					var decoded bytes.Buffer
					for len(body) > 0 {
						idx := bytes.Index(body, []byte("\r\n"))
						if idx < 0 {
							break
						}
						sizeLine := strings.SplitN(string(body[:idx]), ";", 2)[0]
						n, err := strconv.ParseInt(strings.TrimSpace(sizeLine), 16, 64)
						if err != nil || n == 0 {
							break
						}
						body = body[idx+2:]
						if int64(len(body)) < n {
							break
						}
						decoded.Write(body[:n])
						body = body[n:]
						if bytes.HasPrefix(body, []byte("\r\n")) {
							body = body[2:]
						}
					}
					body = decoded.Bytes()
				}
				objects[key] = body
				etags[key] = "put-etag"
				w.Header().Set("ETag", `"put-etag"`)
				w.WriteHeader(http.StatusOK)
			case http.MethodHead:
				data, ok := objects[key]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Header().Set("Last-Modified", lastMod)
				w.Header().Set("ETag", `"`+etags[key]+`"`)
				if strings.Contains(key, "/blobs/staging/") && checksumHeader != "" {
					w.Header().Set("x-amz-checksum-sha256", checksumHeader)
					if checksumType != "" {
						w.Header().Set("x-amz-checksum-type", checksumType)
					}
				}
				w.WriteHeader(http.StatusOK)
			case http.MethodGet:
				if strings.Contains(key, "/blobs/staging/") {
					stagingGets.Add(1)
				}
				data, ok := objects[key]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				w.Header().Set("Last-Modified", lastMod)
				w.Header().Set("ETag", `"`+etags[key]+`"`)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
			case http.MethodDelete:
				delete(objects, key)
				w.WriteHeader(http.StatusNoContent)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))

		t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", "0")
		h, err := newBlobHTTPHandler(objs)
		if err != nil {
			t.Fatalf("newBlobHTTPHandler: %v", err)
		}
		t.Cleanup(func() { _ = h.Close() })

		initBody, _ := json.Marshal(blobInitRequest{SHA256: hexHash, Size: int64(len(payload)), Mode: "direct"})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/ws1/uploads/init", bytes.NewReader(initBody)))
		if w.Code != http.StatusCreated {
			t.Fatalf("init status=%d body=%s", w.Code, w.Body.String())
		}
		var initResp blobInitResponse
		if err := json.Unmarshal(w.Body.Bytes(), &initResp); err != nil {
			t.Fatal(err)
		}
		// Upload directly to the presigned URL.
		putReq, err := http.NewRequest(http.MethodPut, initResp.Parts[0].URL, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range initResp.Parts[0].Headers {
			putReq.Header.Set(k, v)
		}
		putResp, err := http.DefaultClient.Do(putReq)
		if err != nil || putResp.StatusCode != http.StatusOK {
			t.Fatalf("direct PUT err=%v status=%v", err, putResp)
		}
		_ = putResp.Body.Close()

		completeBody, _ := json.Marshal(blobCompleteRequest{})
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/ws1/uploads/"+initResp.UploadID+"/complete", bytes.NewReader(completeBody)))
		if w.Code != wantStatus {
			t.Fatalf("complete status=%d want=%d body=%s", w.Code, wantStatus, w.Body.String())
		}
		if stagingGets.Load() != wantStagingGets {
			t.Fatalf("staging GET calls=%d want=%d", stagingGets.Load(), wantStagingGets)
		}
		if wantStatus == http.StatusCreated && copyIfMatch != "put-etag" {
			t.Fatalf("copy x-amz-copy-source-if-match = %q, want %q", copyIfMatch, "put-etag")
		}
	}

	t.Run("native hit skips staging GET and pins ETag", func(t *testing.T) {
		runScenario(t, b64Hash, "FULL_OBJECT", http.StatusCreated, 0)
	})
	t.Run("native mismatch fails closed with 502 without publishing", func(t *testing.T) {
		bad := sha256.Sum256([]byte("tampered"))
		runScenario(t, base64.StdEncoding.EncodeToString(bad[:]), "FULL_OBJECT", http.StatusBadGateway, 0)
	})
	t.Run("absent checksum falls back to streaming GET and pins ETag", func(t *testing.T) {
		runScenario(t, "", "", http.StatusCreated, 1)
	})
}

func TestReapExpiredUploadsSweepsOrphanStagingKeys(t *testing.T) {
	objects := &blobMemoryStore{objects: map[string][]byte{}}
	h := &blobHTTPHandler{
		store:          objects,
		transfer:       objects,
		transferConfig: blobTransferConfig{UploadTTL: time.Hour, DownloadTTL: time.Minute},
		limit:          64,
		readLimit:      64,
		slots:          make(chan struct{}, 1),
	}

	ctx := context.Background()
	activeID := "11111111111111111111111111111111"
	orphanID := "22222222222222222222222222222222"

	activeSession := blobUploadSession{
		Version:    blobUploadVersion,
		Workspace:  "ws1",
		SHA256:     strings.Repeat("b", 64),
		Size:       10,
		PartSize:   10,
		Parts:      1,
		Direct:     true,
		StagingKey: blobUploadStagingKey("ws1", activeID),
		ExpiresAt:  time.Now().Add(time.Hour),
	}
	raw, _ := json.Marshal(activeSession)
	objects.objects[blobUploadSessionKey("ws1", activeID)] = raw
	objects.objects[blobUploadStagingKey("ws1", activeID)] = []byte("active-obj")
	objects.objects[blobUploadStagingKey("ws1", orphanID)] = []byte("orphan-obj")

	h.reapExpiredUploads(ctx)

	if objects.objects[blobUploadStagingKey("ws1", activeID)] == nil {
		t.Fatal("reaper deleted active staging object")
	}
	if objects.objects[blobUploadStagingKey("ws1", orphanID)] != nil {
		t.Fatal("reaper left orphan staging object behind")
	}
}

func TestDriveNativeBodySHA256Verification(t *testing.T) {
	payload := []byte("drive-native-sha256-payload")
	sum := sha256.Sum256(payload)
	hexHash := hex.EncodeToString(sum[:])
	logicalKey := blobLogicalKey("ws1", hexHash)

	makeDriveObjects := func(t *testing.T, meta drive.File) *driveRevisionObjects {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(meta)
		}))
		t.Cleanup(srv.Close)
		svc, err := drive.NewService(context.Background(), option.WithEndpoint(srv.URL), option.WithoutAuthentication())
		if err != nil {
			t.Fatalf("drive.NewService: %v", err)
		}
		control := newDriveTestControl()
		objs, err := newDriveRevisionObjects(control, "test", "folder-1", "account-1", svc, srv.Client())
		if err != nil {
			t.Fatalf("newDriveRevisionObjects: %v", err)
		}
		mapping := driveBodyMapping{
			Version: 1,
			Key:     logicalKey,
			ID:      "file-123",
			Folder:  "folder-1",
			Account: "account-1",
			Hash:    revisionStoredKeyHash(logicalKey),
			Size:    int64(len(payload)),
		}
		raw, _ := json.Marshal(mapping)
		store, err := objs.mappingStore(logicalKey, true)
		if err != nil {
			t.Fatalf("mappingStore: %v", err)
		}
		if _, err := store.CompareAndSwap(context.Background(), "", raw); err != nil {
			t.Fatalf("CompareAndSwap mapping: %v", err)
		}
		return objs
	}

	t.Run("matching sha256Checksum succeeds without download", func(t *testing.T) {
		objs := makeDriveObjects(t, drive.File{
			Id:             "file-123",
			Size:           int64(len(payload)),
			MimeType:       "application/octet-stream",
			Parents:        []string{"folder-1"},
			Sha256Checksum: hexHash,
		})
		verified, err := objs.verifyNativeBodySHA256(context.Background(), logicalKey, true, hexHash, int64(len(payload)))
		if err != nil || !verified {
			t.Fatalf("verifyNativeBodySHA256 = (%v, %v), want (true, nil)", verified, err)
		}
	})

	t.Run("mismatched sha256Checksum fails closed", func(t *testing.T) {
		bad := sha256.Sum256([]byte("corrupted"))
		objs := makeDriveObjects(t, drive.File{
			Id:             "file-123",
			Size:           int64(len(payload)),
			MimeType:       "application/octet-stream",
			Parents:        []string{"folder-1"},
			Sha256Checksum: hex.EncodeToString(bad[:]),
		})
		verified, err := objs.verifyNativeBodySHA256(context.Background(), logicalKey, true, hexHash, int64(len(payload)))
		if err == nil || verified {
			t.Fatalf("verifyNativeBodySHA256 = (%v, %v), want (false, error)", verified, err)
		}
	})

	t.Run("missing sha256Checksum falls back to streaming", func(t *testing.T) {
		objs := makeDriveObjects(t, drive.File{
			Id:       "file-123",
			Size:     int64(len(payload)),
			MimeType: "application/octet-stream",
			Parents:  []string{"folder-1"},
		})
		verified, err := objs.verifyNativeBodySHA256(context.Background(), logicalKey, true, hexHash, int64(len(payload)))
		if err != nil || verified {
			t.Fatalf("verifyNativeBodySHA256 = (%v, %v), want (false, nil)", verified, err)
		}
	})

	t.Run("trashed file fails closed", func(t *testing.T) {
		objs := makeDriveObjects(t, drive.File{
			Id:             "file-123",
			Size:           int64(len(payload)),
			MimeType:       "application/octet-stream",
			Parents:        []string{"folder-1"},
			Trashed:        true,
			Sha256Checksum: hexHash,
		})
		verified, err := objs.verifyNativeBodySHA256(context.Background(), logicalKey, true, hexHash, int64(len(payload)))
		if err == nil || verified {
			t.Fatalf("verifyNativeBodySHA256 = (%v, %v), want (false, error)", verified, err)
		}
	})
}
