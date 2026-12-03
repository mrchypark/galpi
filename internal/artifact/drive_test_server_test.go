package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

// driveTestServer is deliberately a narrow Drive HTTP boundary. It supports
// only the protocol operations used by driveRevisionObjects.
type driveTestServer struct {
	mu                                                         sync.Mutex
	next                                                       int
	files                                                      map[string]driveTestFile
	sessions                                                   map[string]*driveTestSession
	createCalls, deleteCalls                                   int
	loseCreateACK, loseDeleteACK                               bool
	deletedIDs                                                 []string
	requests                                                   []string
	createStatus, metadataStatus, downloadStatus, deleteStatus int
	metadata                                                   func(driveTestFile) driveTestFile
	server                                                     *httptest.Server
}

type driveTestFile struct {
	id, mime string
	parents  []string
	body     []byte
	trashed  bool
}
type driveTestSession struct {
	id    string
	file  driveTestFile
	body  []byte
	total int64
}

func newDriveTestServer(t interface {
	Helper()
	Cleanup(func())
}) *driveTestServer {
	t.Helper()
	s := &driveTestServer{files: map[string]driveTestFile{}, sessions: map[string]*driveTestSession{}}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *driveTestServer) service(t interface {
	Helper()
	Fatal(...any)
}) *drive.Service {
	t.Helper()
	service, err := drive.NewService(context.Background(), option.WithHTTPClient(s.server.Client()), option.WithEndpoint(s.server.URL+"/drive/v3/"))
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func (s *driveTestServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests = append(s.requests, r.Method+" "+r.URL.RequestURI()+" range="+r.Header.Get("Content-Range"))
	s.mu.Unlock()
	if r.URL.Path == "/drive/v3/files/generateIds" {
		s.mu.Lock()
		s.next++
		id := fmt.Sprintf("drive-id-%d", s.next)
		s.mu.Unlock()
		writeDriveJSON(w, http.StatusOK, map[string]any{"ids": []string{id}})
		return
	}
	if r.URL.Path == "/upload/drive/v3/files" && r.Method == http.MethodPost {
		s.create(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/upload-session/") && (r.Method == http.MethodPost || r.Method == http.MethodPut) {
		s.upload(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/drive/v3/files/") {
		id := strings.TrimPrefix(r.URL.Path, "/drive/v3/files/")
		switch r.Method {
		case http.MethodGet:
			s.get(w, r, id)
		case http.MethodDelete:
			s.delete(w, id)
		default:
			http.NotFound(w, r)
		}
		return
	}
	http.NotFound(w, r)
}

func (s *driveTestServer) create(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.createCalls++
	status := s.createStatus
	s.createStatus = 0
	s.mu.Unlock()
	if status != 0 {
		http.Error(w, "create failure", status)
		return
	}
	file, body, err := driveUploadParts(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if r.URL.Query().Get("uploadType") == "resumable" {
		s.mu.Lock()
		s.next++
		token := strconv.Itoa(s.next)
		s.sessions[token] = &driveTestSession{id: file.id, file: file}
		s.mu.Unlock()
		w.Header().Set("Location", s.server.URL+"/upload-session/"+token)
		w.WriteHeader(http.StatusOK)
		return
	}
	s.finishCreate(w, file, body)
}

func driveUploadParts(r *http.Request) (driveTestFile, []byte, error) {
	var file driveTestFile
	decode := func(reader io.Reader) error {
		var meta struct {
			ID      string   `json:"id"`
			Mime    string   `json:"mimeType"`
			Parents []string `json:"parents"`
		}
		if err := json.NewDecoder(reader).Decode(&meta); err != nil {
			return err
		}
		file = driveTestFile{id: meta.ID, mime: meta.Mime, parents: meta.Parents}
		return nil
	}
	if r.URL.Query().Get("uploadType") == "resumable" {
		if err := decode(r.Body); err != nil {
			return file, nil, err
		}
		return file, nil, nil
	}
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(media, "multipart/") {
		return file, nil, errors.New("expected multipart upload")
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	p1, err := mr.NextPart()
	if err != nil {
		return file, nil, err
	}
	if err = decode(p1); err != nil {
		return file, nil, err
	}
	p2, err := mr.NextPart()
	if err != nil {
		return file, nil, err
	}
	body, err := io.ReadAll(p2)
	return file, body, err
}

func (s *driveTestServer) upload(w http.ResponseWriter, r *http.Request) {
	token := strings.TrimPrefix(r.URL.Path, "/upload-session/")
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	cr := r.Header.Get("Content-Range")
	start, end, total, final, ok := driveUploadRange(cr)
	if !ok || int64(len(body)) != end-start+1 {
		http.Error(w, fmt.Sprintf("bad content range %q", cr), 400)
		return
	}
	s.mu.Lock()
	session := s.sessions[token]
	if session != nil {
		session.body = append(session.body, body...)
		session.total = total
	}
	s.mu.Unlock()
	if session == nil {
		http.NotFound(w, r)
		return
	}
	if !final {
		w.Header().Set("Range", fmt.Sprintf("bytes=0-%d", end))
		w.Header().Set("X-Http-Status-Code-Override", "308")
		w.WriteHeader(http.StatusOK)
		return
	}
	s.finishCreate(w, session.file, session.body)
}

func driveUploadRange(value string) (start, end, total int64, final, ok bool) {
	parts := strings.Split(strings.TrimPrefix(value, "bytes "), "/")
	if len(parts) != 2 || !strings.Contains(parts[0], "-") {
		return 0, 0, 0, false, false
	}
	rangeParts := strings.Split(parts[0], "-")
	if len(rangeParts) != 2 {
		return 0, 0, 0, false, false
	}
	var err error
	if start, err = strconv.ParseInt(rangeParts[0], 10, 64); err != nil {
		return 0, 0, 0, false, false
	}
	if end, err = strconv.ParseInt(rangeParts[1], 10, 64); err != nil {
		return 0, 0, 0, false, false
	}
	if parts[1] == "*" {
		return start, end, 0, false, start >= 0 && end >= start
	}
	if total, err = strconv.ParseInt(parts[1], 10, 64); err != nil || total != end+1 {
		return 0, 0, 0, false, false
	}
	return start, end, total, true, true
}

func (s *driveTestServer) finishCreate(w http.ResponseWriter, file driveTestFile, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.files[file.id]; ok {
		http.Error(w, "already exists", http.StatusConflict)
		return
	}
	file.body = bytes.Clone(body)
	s.files[file.id] = file
	if s.loseCreateACK {
		s.loseCreateACK = false
		http.Error(w, "lost acknowledgement", http.StatusInternalServerError)
		return
	}
	writeDriveJSON(w, http.StatusOK, map[string]any{"id": file.id})
}

func (s *driveTestServer) get(w http.ResponseWriter, r *http.Request, id string) {
	s.mu.Lock()
	file, ok := s.files[id]
	status := s.metadataStatus
	if r.URL.Query().Get("alt") == "media" {
		status = s.downloadStatus
	}
	mutate := s.metadata
	s.mu.Unlock()
	if status != 0 {
		http.Error(w, "provider detail must not escape", status)
		return
	}
	if !ok {
		http.Error(w, "missing", http.StatusNotFound)
		return
	}
	if r.URL.Query().Get("alt") == "media" {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(file.body)
		return
	}
	if mutate != nil {
		file = mutate(file)
	}
	writeDriveJSON(w, http.StatusOK, map[string]any{"id": file.id, "size": strconv.FormatInt(int64(len(file.body)), 10), "mimeType": file.mime, "parents": file.parents, "trashed": file.trashed})
}

func (s *driveTestServer) delete(w http.ResponseWriter, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleteCalls++
	if s.deleteStatus != 0 {
		status := s.deleteStatus
		s.deleteStatus = 0
		http.Error(w, "delete failure", status)
		return
	}
	if _, ok := s.files[id]; !ok {
		http.Error(w, "missing", http.StatusNotFound)
		return
	}
	delete(s.files, id)
	s.deletedIDs = append(s.deletedIDs, id)
	if s.loseDeleteACK {
		s.loseDeleteACK = false
		http.Error(w, "lost acknowledgement", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeDriveJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type driveMemorySweepBackend struct {
	mu            sync.Mutex
	value         sweepObservation
	present       bool
	nextStoreErr  error
	commitThenErr bool
}

func (b *driveMemorySweepBackend) load(ctx context.Context) (sweepObservation, error) {
	if err := ctx.Err(); err != nil {
		return sweepObservation{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.present {
		return sweepObservation{}, errSweepObservationNotFound
	}
	v := b.value
	v.Body = bytes.Clone(v.Body)
	return v, nil
}
func (b *driveMemorySweepBackend) store(ctx context.Context, _ string, body []byte) (sweepObservation, error) {
	if err := ctx.Err(); err != nil {
		return sweepObservation{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.nextStoreErr != nil {
		err := b.nextStoreErr
		b.nextStoreErr = nil
		return sweepObservation{}, err
	}
	b.present = true
	b.value = sweepObservation{Body: bytes.Clone(body), Token: fmt.Sprintf("%d", time.Now().UnixNano()), ModifiedAt: time.Now()}
	if b.commitThenErr {
		b.commitThenErr = false
		return sweepObservation{}, errors.New("lost control acknowledgement")
	}
	return b.value, nil
}

type driveTestControl struct {
	*revisionTestObjects
	records map[string]*driveMemorySweepBackend
	mu      sync.Mutex
	calls   map[string]int
}

func newDriveTestControl() *driveTestControl {
	return &driveTestControl{revisionTestObjects: &revisionTestObjects{objects: map[string][]byte{}}, records: map[string]*driveMemorySweepBackend{}, calls: map[string]int{}}
}
func (c *driveTestControl) record(name string) (*sweepObservationStore, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.records[name] == nil {
		c.records[name] = &driveMemorySweepBackend{}
	}
	return &sweepObservationStore{backend: c.records[name]}, nil
}
func (c *driveTestControl) call(name string) { c.mu.Lock(); c.calls[name]++; c.mu.Unlock() }
func (c *driveTestControl) ProtectGenerationBody(context.Context, string) error {
	c.call("protect")
	return nil
}
func (c *driveTestControl) RetireUnreferencedBody(context.Context, string) error {
	c.call("retire")
	return nil
}
func (c *driveTestControl) GenerationBodyProtected(context.Context, string) (bool, error) {
	c.call("protected")
	return true, nil
}
func (c *driveTestControl) GenerationBodyCollected(context.Context, string) (bool, error) {
	c.call("collected")
	return false, nil
}
func (c *driveTestControl) ClaimGenerationBody(context.Context, string) (bool, error) {
	c.call("claim")
	return false, nil
}
func (c *driveTestControl) GenerationObservation(name string) (*sweepObservationStore, error) {
	c.call("observation")
	return c.record("observation/" + name)
}
func (c *driveTestControl) GenerationAdvanceObservation(name string) (*sweepObservationStore, error) {
	c.call("advance")
	return c.record("advance/" + name)
}
func (c *driveTestControl) ListBodyMetadata(context.Context, string, int) ([]revisionBodyMetadata, string, error) {
	c.call("list metadata")
	return nil, "", nil
}

func newDriveTestObjects(t interface {
	Helper()
	Fatal(...any)
	Cleanup(func())
}) (*driveRevisionObjects, *driveTestServer, *driveTestControl) {
	t.Helper()
	server := newDriveTestServer(t)
	control := newDriveTestControl()
	return &driveRevisionObjects{revisionObjects: control, generationBodyProtector: control, revisionBodyMetadataLister: control, service: server.service(t), prefix: "test", folderID: "folder-1", accountID: "account-1", record: control.record}, server, control
}
