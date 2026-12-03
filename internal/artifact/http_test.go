package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"strings"
	"testing"
	"time"

	revisioncontract "github.com/mrchypark/galpi/internal/revision"
)

func TestArtifactHTTPAllowsUnauthenticatedRemoteRequest(t *testing.T) {
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		ListArtifacts: func(_ context.Context, workspace, collection, cursor string, limit int) (ArtifactListPage, error) {
			if workspace != "alpha" || collection != "docs" || cursor != "" || limit != 2 {
				t.Fatalf("list arguments = %q, %q, %q, %d", workspace, collection, cursor, limit)
			}
			return ArtifactListPage{Artifacts: []string{"home"}}, nil
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts?limit=2", nil)
	r.RemoteAddr = "192.0.2.1:9000"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if got := w.Body.String(); got != `{"artifacts":["home"]}` {
		t.Fatalf("body=%s", got)
	}
}

func TestArtifactHTTPRejectsInvalidRevisionRead(t *testing.T) {
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		ReadArtifact: func(context.Context, string, string, string, string) (ArtifactBody, error) {
			called = true
			return ArtifactBody{}, nil
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home/revisions/invalid", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPRejectsOversizedWrite(t *testing.T) {
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
			called = true
			return "", nil
		},
	})
	r := newRevisionMultipartRequest(t, http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", []revisionTestPart{{"metadata", "application/json", []byte(`{"operation":"event-1"}`)}, {"body", "application/octet-stream", bytes.Repeat([]byte("a"), int(artifactHTTPMaxBody+1))}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge || called {
		t.Fatalf("status=%d called=%v", w.Code, called)
	}
}

func TestArtifactHTTPAcceptsBinaryWrite(t *testing.T) {
	body := []byte{0, 1, 2, 0xff}
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		WriteArtifact: func(_ context.Context, _, _, _ string, in ArtifactWrite, reader io.Reader) (string, error) {
			called = true
			got, err := io.ReadAll(reader)
			if err != nil || in.Operation != "event-1:committed" || in.Action != "knowledge:write" || in.Actor != "operable.user+1" || !bytes.Equal(got, body) {
				t.Fatalf("write=%+v", in)
			}
			return strings.Repeat("a", 64), nil
		},
	})
	r := newSmallRevisionRequest(t, http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", ArtifactWrite{Operation: "event-1:committed", Action: "knowledge:write", Actor: "operable.user+1"}, body)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPUsesConfiguredBodyLimit(t *testing.T) {
	body := []byte("four")
	called := false
	h := newArtifactHTTPHandlerWithLimit(ArtifactHTTPCallbacks{
		WriteArtifact: func(_ context.Context, _, _, _ string, in ArtifactWrite, reader io.Reader) (string, error) {
			called = true
			got, err := io.ReadAll(reader)
			if err != nil || in.Actor != "anonymous" || in.Action != "artifact.write" || !bytes.Equal(got, body) {
				t.Fatalf("write=%+v", in)
			}
			return strings.Repeat("a", 64), nil
		},
	}, int64(len(body)))
	r := newSmallRevisionRequest(t, http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", ArtifactWrite{Operation: "event-1:committed"}, body)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPRejectsMalformedMultipartBeforeCallback(t *testing.T) {
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
			called = true
			return "", nil
		},
	})
	r := newRevisionMultipartRequest(t, http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", []revisionTestPart{{"body", "application/octet-stream", []byte("body")}, {"metadata", "application/json", []byte(`{"operation":"event-1"}`)}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPKeepsMetadataResponsesBoundedWhenBodyLimitIsSmall(t *testing.T) {
	ids := make([]string, artifactHTTPMaxPage)
	for i := range ids {
		ids[i] = strings.Repeat("a", 64)
	}
	h := newArtifactHTTPHandlerWithLimit(ArtifactHTTPCallbacks{
		ListArtifacts: func(context.Context, string, string, string, int) (ArtifactListPage, error) {
			return ArtifactListPage{Artifacts: ids}, nil
		},
	}, 1)
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts?limit=100", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || w.Body.Len() <= 4096 {
		t.Fatalf("status=%d bytes=%d body=%s", w.Code, w.Body.Len(), w.Body.String())
	}
}

func TestArtifactHTTPBoundsReleaseResponsesIndependently(t *testing.T) {
	h := artifactHTTPHandler{bodyLimit: artifactHTTPMaxConfiguredBody}
	w := httptest.NewRecorder()
	h.releaseJSON(w, strings.Repeat("a", artifactHTTPMaxReleaseResponse+1))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestArtifactHTTPReadsThreeMiBAndRecord(t *testing.T) {
	id := strings.Repeat("a", 64)
	body := bytes.Repeat([]byte("a"), int(artifactHTTPMaxBody))
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		ReadArtifact: func(context.Context, string, string, string, string) (ArtifactBody, error) {
			return revisionBodyForHTTP(id, "alpha", "docs", "home", "event-1:committed", body), nil
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home/revisions/"+id, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	out := readRevisionMultipart(t, w.Header().Get("Content-Type"), w.Body)
	if out.Revision != id || !bytes.Equal(out.Body, body) {
		t.Fatalf("response=%+v", out)
	}
}

func TestArtifactHTTPOperationLookupUsesQuery(t *testing.T) {
	id := strings.Repeat("a", 64)
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		OperationArtifact: func(_ context.Context, _, _, _ string, operation string) (ArtifactBody, error) {
			called = true
			if operation != "event-1:committed" {
				t.Fatalf("operation=%q", operation)
			}
			return revisionBodyForHTTP(id, "alpha", "docs", "home", operation, []byte("body")), nil
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home?operation=event-1%3Acommitted", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPKeepsReleaseRequestLimit(t *testing.T) {
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		CreateRelease: func(context.Context, string, string, ArtifactReleaseView) (ArtifactReleaseView, error) {
			called = true
			return ArtifactReleaseView{}, nil
		},
	})
	r := httptest.NewRequest(http.MethodPost, "/api/v1/artifact/workspaces/alpha/collections/docs/releases", strings.NewReader(strings.Repeat(" ", artifactHTTPMaxReleaseRequest+1)))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge || called {
		t.Fatalf("status=%d called=%v", w.Code, called)
	}
}

func revisionRecordForHTTP(workspace, collection, document, operation string) revisioncontract.RevisionRecord {
	return revisioncontract.RevisionRecord{Workspace: workspace, Product: artifactProduct(collection), Document: document, Operation: operation, Action: "knowledge:write", Actor: "operable.user+1"}
}

type revisionTestPart struct {
	name        string
	contentType string
	body        []byte
}

func newRevisionMultipartRequest(t *testing.T, method, target string, parts []revisionTestPart) *http.Request {
	t.Helper()
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	for _, item := range parts {
		part, err := writer.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="` + item.name + `"`}, "Content-Type": {item.contentType}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write(item.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(method, target, bytes.NewReader(buffer.Bytes()))
	r.Header.Set("Content-Type", writer.FormDataContentType())
	return r
}

func revisionBodyForHTTP(id, workspace, collection, document, operation string, raw []byte) ArtifactBody {
	record := revisionRecordForHTTP(workspace, collection, document, operation)
	record.BodyHash = revisionHash(raw)
	return ArtifactBody{Revision: id, Record: record, Body: io.NopCloser(bytes.NewReader(raw)), Size: int64(len(raw))}
}

func TestArtifactHTTPRejectsUnknownDuplicateAndTruncatedParts(t *testing.T) {
	path := "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home"
	for _, test := range []struct {
		name  string
		parts []revisionTestPart
	}{
		{"unknown", []revisionTestPart{{"metadata", "application/json", []byte(`{"operation":"event-1"}`)}, {"other", "application/octet-stream", []byte("body")}}},
		{"duplicate", []revisionTestPart{{"metadata", "application/json", []byte(`{"operation":"event-1"}`)}, {"body", "application/octet-stream", []byte("body")}, {"body", "application/octet-stream", []byte("again")}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			called := false
			h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
				called = true
				return "", nil
			}})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, newRevisionMultipartRequest(t, http.MethodPut, path, test.parts))
			if w.Code != http.StatusBadRequest || called {
				t.Fatalf("status=%d called=%v", w.Code, called)
			}
		})
	}
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
		called = true
		return "", nil
	}})
	r := httptest.NewRequest(http.MethodPut, path, strings.NewReader("--x\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{\"operation\":\"event-1\"}\r\n--x\r\nContent-Disposition: form-data; name=\"body\"\r\nContent-Type: application/octet-stream\r\n\r\nbody"))
	r.Header.Set("Content-Type", "multipart/form-data; boundary=x")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || called {
		t.Fatalf("truncated status=%d called=%v", w.Code, called)
	}
}

func TestArtifactHTTPRejectsWrongPartTypeAndCleansStagedUpload(t *testing.T) {
	path := "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home"
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
		t.Fatal("callback called")
		return "", nil
	}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, newRevisionMultipartRequest(t, http.MethodPut, path, []revisionTestPart{{"metadata", "text/plain", []byte(`{"operation":"event-1"}`)}, {"body", "application/octet-stream", []byte("body")}}))
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("type status=%d", w.Code)
	}
	var stagedName string
	h = NewArtifactHTTPHandler(ArtifactHTTPCallbacks{WriteArtifact: func(_ context.Context, _, _, _ string, _ ArtifactWrite, body io.Reader) (string, error) {
		stagedName = body.(*stagedRevisionBody).file.Name()
		return strings.Repeat("a", 64), nil
	}})
	w = httptest.NewRecorder()
	h.ServeHTTP(w, newSmallRevisionRequest(t, http.MethodPut, path, ArtifactWrite{Operation: "event-1"}, []byte("body")))
	if w.Code != http.StatusOK || stagedName == "" {
		t.Fatalf("status=%d staged=%q", w.Code, stagedName)
	}
	if _, err := os.Stat(stagedName); !os.IsNotExist(err) {
		t.Fatalf("staged file remains: %v", err)
	}
}

func TestArtifactHTTPUploadTimeoutCleansStageAndReleasesSlot(t *testing.T) {
	path := "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home"
	var stagedName string
	calls := 0
	h := newArtifactHTTPHandlerWithRuntimeLimits(ArtifactHTTPCallbacks{WriteArtifact: func(ctx context.Context, _ string, _ string, _ string, _ ArtifactWrite, body io.Reader) (string, error) {
		calls++
		if calls == 1 {
			stagedName = body.(*stagedRevisionBody).file.Name()
			<-ctx.Done()
			if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
				t.Fatalf("callback context error=%v", ctx.Err())
			}
			return "", ctx.Err()
		}
		return strings.Repeat("a", 64), nil
	}}, artifactHTTPMaxBody, revisionUploadRuntimeLimits{Timeout: time.Second, Concurrency: 1})
	first := httptest.NewRecorder()
	h.ServeHTTP(first, newSmallRevisionRequest(t, http.MethodPut, path, ArtifactWrite{Operation: "timeout"}, []byte("body")))
	if first.Code != http.StatusBadGateway || stagedName == "" {
		t.Fatalf("first status=%d staged=%q", first.Code, stagedName)
	}
	if _, err := os.Stat(stagedName); !os.IsNotExist(err) {
		t.Fatalf("staged file remains: %v", err)
	}
	second := httptest.NewRecorder()
	h.ServeHTTP(second, newSmallRevisionRequest(t, http.MethodPut, path, ArtifactWrite{Operation: "retry"}, []byte("body")))
	if second.Code != http.StatusOK || calls != 2 {
		t.Fatalf("second status=%d calls=%d", second.Code, calls)
	}
}

func TestArtifactHTTPRejectsInvalidMetadataBeforeStagingBody(t *testing.T) {
	path := "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home"
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{WriteArtifact: func(context.Context, string, string, string, ArtifactWrite, io.Reader) (string, error) {
		called = true
		return "", nil
	}})
	r := newRevisionMultipartRequest(t, http.MethodPut, path, []revisionTestPart{{"metadata", "application/json", []byte(`{"operation":"invalid operation"}`)}, {"body", "application/octet-stream", bytes.Repeat([]byte("x"), 16<<10)}})
	reader := &artifactHTTPLimitedReader{Reader: r.Body, limit: 8 << 10}
	r.Body = reader
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || called || reader.exceeded {
		t.Fatalf("status=%d called=%v exceeded=%v", w.Code, called, reader.exceeded)
	}
}

type artifactHTTPLimitedReader struct {
	io.Reader
	limit    int
	read     int
	exceeded bool
}

func (r *artifactHTTPLimitedReader) Read(p []byte) (int, error) {
	if r.read >= r.limit {
		r.exceeded = true
		return 0, io.ErrUnexpectedEOF
	}
	if len(p) > r.limit-r.read {
		p = p[:r.limit-r.read]
	}
	n, err := r.Reader.Read(p)
	r.read += n
	return n, err
}

func (r *artifactHTTPLimitedReader) Close() error { return nil }

type artifactHTTPClosingReader struct {
	io.Reader
	closed bool
}

func (r *artifactHTTPClosingReader) Close() error {
	r.closed = true
	return nil
}

func TestArtifactHTTPClosesInvalidResponseBodyBeforeWriting(t *testing.T) {
	id := strings.Repeat("a", 64)
	reader := &artifactHTTPClosingReader{Reader: bytes.NewReader([]byte("body"))}
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{ReadArtifact: func(context.Context, string, string, string, string) (ArtifactBody, error) {
		out := revisionBodyForHTTP(id, "alpha", "docs", "home", "event-1", []byte("body"))
		out.Record.BodyHash = strings.Repeat("b", 64)
		out.Body = reader
		return out, nil
	}})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home/revisions/"+id, nil))
	if w.Code != http.StatusBadGateway || !reader.closed || w.Body.String() == "" {
		t.Fatalf("status=%d closed=%v body=%q", w.Code, reader.closed, w.Body.String())
	}
}

func TestArtifactHTTPClosesCallbackErrorAndMismatchedRevisionBodies(t *testing.T) {
	path := "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home/revisions/"
	id := strings.Repeat("a", 64)
	t.Run("callback error", func(t *testing.T) {
		reader := &artifactHTTPClosingReader{Reader: bytes.NewReader([]byte("body"))}
		h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{ReadArtifact: func(context.Context, string, string, string, string) (ArtifactBody, error) {
			return ArtifactBody{Body: reader}, errors.New("backend failed")
		}})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path+id, nil))
		if w.Code != http.StatusBadGateway || !reader.closed {
			t.Fatalf("status=%d closed=%v", w.Code, reader.closed)
		}
	})
	t.Run("revision mismatch", func(t *testing.T) {
		body, err := stageRevisionBody(context.Background(), bytes.NewReader([]byte("body")), artifactHTTPMaxBody)
		if err != nil {
			t.Fatal(err)
		}
		name := body.file.Name()
		out := revisionBodyForHTTP(strings.Repeat("b", 64), "alpha", "docs", "home", "event-1", []byte("body"))
		out.Body, out.Size = body, body.size
		h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{ReadArtifact: func(context.Context, string, string, string, string) (ArtifactBody, error) { return out, nil }})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path+id, nil))
		if w.Code != http.StatusBadGateway {
			t.Fatalf("status=%d", w.Code)
		}
		if _, err := os.Stat(name); !os.IsNotExist(err) {
			t.Fatalf("staged file remains: %v", err)
		}
	})
}

func TestArtifactHTTPRejectsInvalidReleaseReferences(t *testing.T) {
	revision := strings.Repeat("a", 64)
	for _, test := range []struct {
		name string
		body string
	}{
		{"duplicate artifact", `{"id":"r1","references":[{"name":"home","revision":"` + revision + `"},{"name":"home","revision":"` + revision + `"}]}`},
		{"invalid revision", `{"id":"r1","references":[{"name":"home","revision":"bad"}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			called := false
			h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
				CreateRelease: func(context.Context, string, string, ArtifactReleaseView) (ArtifactReleaseView, error) {
					called = true
					return ArtifactReleaseView{}, nil
				},
			})
			r := httptest.NewRequest(http.MethodPost, "/api/v1/artifact/workspaces/alpha/collections/docs/releases", strings.NewReader(test.body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != http.StatusBadRequest || called {
				t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
			}
		})
	}
}

func TestArtifactHTTPRejectsInvalidBackendResponses(t *testing.T) {
	revision := strings.Repeat("a", 64)
	for _, test := range []struct {
		name      string
		path      string
		callbacks ArtifactHTTPCallbacks
	}{
		{
			name: "invalid artifact identifier",
			path: "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts",
			callbacks: ArtifactHTTPCallbacks{ListArtifacts: func(context.Context, string, string, string, int) (ArtifactListPage, error) {
				return ArtifactListPage{Artifacts: []string{"invalid/id"}}, nil
			}},
		},
		{
			name: "duplicate release references",
			path: "/api/v1/artifact/workspaces/alpha/collections/docs/releases/r1",
			callbacks: ArtifactHTTPCallbacks{ReadRelease: func(context.Context, string, string, string) (ArtifactReleaseView, error) {
				return ArtifactReleaseView{ID: "r1", References: []ArtifactReleaseReference{{Name: "home", Revision: revision}, {Name: "home", Revision: revision}}}, nil
			}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, test.path, nil)
			w := httptest.NewRecorder()
			NewArtifactHTTPHandler(test.callbacks).ServeHTTP(w, r)
			if w.Code != http.StatusBadGateway {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
		})
	}
}
