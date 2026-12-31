package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func driveBodyKey(body []byte) string {
	sum := sha256.Sum256(body)
	return "body/1/" + hex.EncodeToString(sum[:])
}

func TestDriveBodiesPutRetryAndChunkedUpload(t *testing.T) {
	objects, server, _ := newDriveTestObjects(t)
	body := bytes.Repeat([]byte("drive-body-"), (1<<20)/11+100) // Forces the SDK resumable upload path.
	key := driveBodyKey(body)
	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		server.mu.Lock()
		requests := append([]string(nil), server.requests...)
		server.mu.Unlock()
		t.Fatalf("put: %v requests=%v", err, requests)
	}
	got, err := objects.Get(context.Background(), key)
	if err != nil || !bytes.Equal(got, body) {
		t.Fatalf("body=%d want=%d err=%v", len(got), len(body), err)
	}
	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	creates, files := server.createCalls, len(server.files)
	sessions := len(server.sessions)
	server.mu.Unlock()
	if creates != 2 || files != 1 || sessions == 0 {
		t.Fatalf("create calls=%d files=%d sessions=%d, want chunked conflict verification against one immutable file", creates, files, sessions)
	}
}

func TestDriveBodiesConcurrentMappingWinnerAndLostCreateACK(t *testing.T) {
	objects, server, control := newDriveTestObjects(t)
	body := []byte("same immutable body")
	key := driveBodyKey(body)
	const nodes = 6
	var wg sync.WaitGroup
	errs := make(chan error, nodes)
	for range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			node := *objects
			node.record = control.record
			errs <- node.PutIfAbsent(context.Background(), key, body)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	m, err := objects.loadMapping(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	_, exists := server.files[m.ID]
	server.mu.Unlock()
	if !exists {
		t.Fatalf("winner mapping %q has no Drive body", m.ID)
	}

	lostKey := driveBodyKey([]byte("lost acknowledgement"))
	lostBody := []byte("lost acknowledgement")
	server.mu.Lock()
	server.loseCreateACK = true
	server.mu.Unlock()
	if err := objects.PutIfAbsent(context.Background(), lostKey, lostBody); err == nil {
		t.Fatal("accepted lost create acknowledgement")
	}
	before, err := objects.loadMapping(context.Background(), lostKey, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.PutIfAbsent(context.Background(), lostKey, lostBody); err != nil {
		t.Fatalf("retry must verify stored ID: %v", err)
	}
	after, err := objects.loadMapping(context.Background(), lostKey, false)
	if err != nil || before.ID != after.ID {
		t.Fatalf("mapping changed on retry: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestDriveBodiesFailClosedAndVerifyImmutableBytes(t *testing.T) {
	objects, server, control := newDriveTestObjects(t)
	body, key := []byte("mapping arbitration"), driveBodyKey([]byte("mapping arbitration"))
	store, err := objects.mappingStore(key, false)
	if err != nil {
		t.Fatal(err)
	}
	backend := store.backend.(*driveMemorySweepBackend)
	backend.commitThenErr = true
	if err := objects.PutIfAbsent(context.Background(), key, body); err == nil {
		t.Fatal("uploaded after ambiguous mapping CAS")
	}
	server.mu.Lock()
	creates := server.createCalls
	server.mu.Unlock()
	if creates != 0 {
		t.Fatalf("uploaded %d bodies without a confirmed mapping", creates)
	}
	reserved, err := objects.loadMapping(context.Background(), key, false)
	if err != nil {
		t.Fatalf("lost acknowledgement did not retain mapping: %v", err)
	}
	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		t.Fatalf("retry did not use committed mapping: %v", err)
	}
	confirmed, err := objects.loadMapping(context.Background(), key, false)
	if err != nil || confirmed.ID != reserved.ID {
		t.Fatalf("retry changed uncertain mapping: before=%+v after=%+v err=%v", reserved, confirmed, err)
	}

	badKey := driveBodyKey([]byte("bad mapping"))
	bad, _ := objects.mappingStore(badKey, false)
	if _, err := bad.CompareAndSwap(context.Background(), "", []byte(`{"version":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Get(context.Background(), badKey); err == nil || !strings.Contains(err.Error(), "invalid or mismatched") {
		t.Fatalf("malformed mapping error=%v", err)
	}

	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		t.Fatal(err)
	}
	m, err := objects.loadMapping(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	f := server.files[m.ID]
	f.body = []byte("mapping arbitrated")
	server.files[m.ID] = f
	server.mu.Unlock()
	if err := objects.PutIfAbsent(context.Background(), key, body); err == nil {
		t.Fatal("accepted Drive conflict with different bytes")
	}
	server.mu.Lock()
	f = server.files[m.ID]
	f.body = body
	server.files[m.ID] = f
	server.metadata = func(f driveTestFile) driveTestFile { f.mime = "application/vnd.google-apps.document"; return f }
	server.mu.Unlock()
	if _, err := objects.Get(context.Background(), key); err == nil || !strings.Contains(err.Error(), "metadata differs") {
		t.Fatalf("google-apps mime mismatch error=%v", err)
	}
	server.mu.Lock()
	server.metadata = func(f driveTestFile) driveTestFile { f.mime = "audio/x-wav"; return f }
	server.mu.Unlock()
	if got, err := objects.Get(context.Background(), key); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("sniffed binary mime failed: got=%q err=%v", got, err)
	}
	server.mu.Lock()
	server.metadata = func(f driveTestFile) driveTestFile { f.parents = []string{"other-folder"}; return f }
	server.mu.Unlock()
	if _, err := objects.Get(context.Background(), key); err == nil || !strings.Contains(err.Error(), "metadata differs") {
		t.Fatalf("parent mismatch error=%v", err)
	}
	_ = control
}

func TestDriveBodiesSanitizeCancellationDeleteAndControlForwarding(t *testing.T) {
	objects, server, control := newDriveTestObjects(t)
	body, key := []byte("delete mapping"), driveBodyKey([]byte("delete mapping"))
	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		t.Fatal(err)
	}
	m, err := objects.loadMapping(context.Background(), key, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
		server.mu.Lock()
		server.metadataStatus = status
		server.mu.Unlock()
		_, err := objects.Get(context.Background(), key)
		if err == nil || strings.Contains(err.Error(), "provider detail") || !strings.Contains(err.Error(), "HTTP ") {
			t.Fatalf("status %d error=%v", status, err)
		}
	}
	server.mu.Lock()
	server.metadataStatus = 0
	delete(server.files, m.ID)
	server.mu.Unlock()
	if _, err := objects.Get(context.Background(), key); !errors.Is(err, errRevisionObjectNotFound) {
		t.Fatalf("missing error=%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := objects.PutIfAbsent(ctx, driveBodyKey([]byte("cancelled")), []byte("cancelled")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error=%v", err)
	}

	// The provider deletes the file, then loses its acknowledgement. A delayed
	// upload must use the original ID and later deletes must not target another body.
	server.mu.Lock()
	server.files[m.ID] = driveTestFile{id: m.ID, mime: "application/octet-stream", parents: []string{"folder-1"}, body: body}
	server.loseDeleteACK = true
	server.mu.Unlock()
	if err := objects.Delete(context.Background(), key); err == nil {
		t.Fatal("accepted failed delete")
	}
	again, err := objects.loadMapping(context.Background(), key, false)
	if err != nil || again.ID != m.ID {
		t.Fatalf("delete changed mapping: %+v err=%v", again, err)
	}
	if err := objects.PutIfAbsent(context.Background(), key, body); err != nil {
		t.Fatalf("delayed upload did not retain original ID: %v", err)
	}
	otherBody, otherKey := []byte("other immutable body"), driveBodyKey([]byte("other immutable body"))
	if err := objects.PutIfAbsent(context.Background(), otherKey, otherBody); err != nil {
		t.Fatal(err)
	}
	if err := objects.Delete(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.loadMapping(context.Background(), key, false); err != nil {
		t.Fatalf("successful delete removed mapping: %v", err)
	}
	server.mu.Lock()
	deleted := append([]string(nil), server.deletedIDs...)
	server.mu.Unlock()
	if len(deleted) < 2 || deleted[len(deleted)-1] != m.ID {
		t.Fatalf("delete targets=%v want final=%q", deleted, m.ID)
	}

	journal := strings.Repeat("a", 64)
	if err := objects.PutIfAbsent(context.Background(), "pending/"+journal, []byte("journal")); err != nil {
		t.Fatal(err)
	}
	if listed, err := objects.List(context.Background(), "pending"); err != nil || len(listed) != 1 || listed[0] != journal {
		t.Fatalf("journal list=%v err=%v", listed, err)
	}
	if err := objects.ProtectGenerationBody(context.Background(), "enroute/v2/0/"+journal+"/"+journal+"/"+journal); err != nil {
		t.Fatal(err)
	}
	if _, _, err := objects.ListBodyMetadata(context.Background(), "", 1); err != nil {
		t.Fatal(err)
	}
	control.mu.Lock()
	protect, metadata := control.calls["protect"], control.calls["list metadata"]
	control.mu.Unlock()
	if protect != 1 || metadata != 1 {
		t.Fatalf("control forwarding protect=%d metadata=%d", protect, metadata)
	}
}

func TestDriveBodiesBlobHTTP(t *testing.T) {
	objects, _, _ := newDriveTestObjects(t)
	t.Setenv("ARTIFACT_BLOB_MAX_BYTES", "32")
	t.Setenv("ARTIFACT_BLOB_CACHE_BYTES", "0")
	h, err := newBlobHTTPHandler(objects)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	body := []byte("blob through Drive")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(body)))
	if w.Code != http.StatusCreated {
		t.Fatalf("upload status=%d body=%s", w.Code, w.Body.String())
	}
	sum := sha256.Sum256(body)
	hash := hex.EncodeToString(sum[:])
	w = httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/blobs/workspaces/alpha/"+hash, nil)
	request.Header.Set("Range", "bytes=2-6")
	h.ServeHTTP(w, request)
	if w.Code != http.StatusPartialContent || !bytes.Equal(w.Body.Bytes(), body[2:7]) {
		t.Fatalf("range status=%d body=%q", w.Code, w.Body.Bytes())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/blobs/workspaces/alpha", bytes.NewReader(bytes.Repeat([]byte("x"), 33))))
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("limit status=%d", w.Code)
	}
}
