package artifact

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
	r := httptest.NewRequest(http.MethodPut, "/api/v1/artifact/workspaces/alpha/collections/docs/artifacts/home", strings.NewReader(strings.Repeat("a", artifactHTTPMaxBody+1)))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge || called {
		t.Fatalf("status=%d called=%v", w.Code, called)
	}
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
