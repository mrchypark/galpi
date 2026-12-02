package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
		WriteArtifact: func(context.Context, string, string, string, ArtifactWrite) (string, error) {
			called = true
			return "", nil
		},
	})
	r := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", strings.NewReader(strings.Repeat("a", int(artifactHTTPArtifactRequestLimit(artifactHTTPMaxBody)+1))))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge || called {
		t.Fatalf("status=%d called=%v", w.Code, called)
	}
}

func TestArtifactHTTPAcceptsThreeMiBMetadataWrite(t *testing.T) {
	body := bytes.Repeat([]byte("a"), int(artifactHTTPMaxBody))
	raw, err := json.Marshal(ArtifactWrite{Operation: "event-1:committed", Action: "knowledge:write", Actor: "operable.user+1", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		WriteArtifact: func(_ context.Context, _, _, _ string, in ArtifactWrite) (string, error) {
			called = true
			if in.Operation != "event-1:committed" || in.Action != "knowledge:write" || in.Actor != "operable.user+1" || !bytes.Equal(in.Body, body) {
				t.Fatalf("write=%+v", in)
			}
			return strings.Repeat("a", 64), nil
		},
	})
	r := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPUsesConfiguredBodyLimit(t *testing.T) {
	body := []byte("four")
	raw, err := json.Marshal(ArtifactWrite{Operation: "event-1:committed", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	h := newArtifactHTTPHandlerWithLimit(ArtifactHTTPCallbacks{
		WriteArtifact: func(_ context.Context, _, _, _ string, in ArtifactWrite) (string, error) {
			called = true
			if in.Actor != "anonymous" || in.Action != "artifact.write" || !bytes.Equal(in.Body, body) {
				t.Fatalf("write=%+v", in)
			}
			return strings.Repeat("a", 64), nil
		},
	}, int64(len(body)))
	r := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status=%d called=%v body=%s", w.Code, called, w.Body.String())
	}
}

func TestArtifactHTTPRejectsDecodedBodyAboveConfiguredLimit(t *testing.T) {
	body := bytes.Repeat([]byte("a"), int(artifactHTTPMaxBody+1))
	raw, err := json.Marshal(ArtifactWrite{Operation: "event-1:committed", Body: body})
	if err != nil {
		t.Fatal(err)
	}
	called := false
	h := NewArtifactHTTPHandler(ArtifactHTTPCallbacks{
		WriteArtifact: func(context.Context, string, string, string, ArtifactWrite) (string, error) {
			called = true
			return "", nil
		},
	})
	r := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", bytes.NewReader(raw))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge || called {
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
			return ArtifactBody{Revision: id, Record: revisionRecordForHTTP("alpha", "docs", "home", "event-1:committed"), Body: body}, nil
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home/revisions/"+id, nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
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
			return ArtifactBody{Revision: id, Record: revisionRecordForHTTP("alpha", "docs", "home", operation), Body: []byte("body")}, nil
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
