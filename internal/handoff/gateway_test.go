package handoff

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const endpoint = "/api/v1/artifact/workspaces/test?operation=write"

func TestDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGateway()
		release := make(chan struct{})
		g.transport = roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "blue" {
				<-release
			}
			if r.URL.RequestURI() != endpoint || r.Host != "example.com" {
				t.Error("request changed")
			}
			body := ""
			if r.Body != nil {
				data, _ := io.ReadAll(r.Body)
				body = string(data)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(r.URL.Host + body))}, nil
		})
		g.update("blue", []string{"blue"})
		send := func(method, body string) *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			go g.ServeHTTP(w, httptest.NewRequest(method, endpoint, strings.NewReader(body)))
			return w
		}
		blue := send("PUT", "first")
		synctest.Wait()
		if g.update("draining", nil) {
			t.Fatal("ack with active request")
		}
		read, write := send("GET", ""), send("PUT", "second")
		synctest.Wait()
		if g.status.Pending != 2 || g.status.Forwarded != 1 {
			t.Fatal(g.status)
		}
		close(release)
		synctest.Wait()
		if !g.update("drained", nil) || blue.Body.String() != "bluefirst" {
			t.Fatal(g.status)
		}
		g.update("green", []string{"green"})
		synctest.Wait()
		if read.Body.String() != "green" || write.Body.String() != "greensecond" || g.status.Forwarded != 3 || g.status.Pending != 0 {
			t.Fatal(g.status, read.Body, write.Body)
		}
	})
}

func TestUncertainWriteBlocksDrain(t *testing.T) {
	g := newGateway()
	g.update("blue", []string{"blue"})
	calls := 0
	g.transport = roundTrip(func(r *http.Request) (*http.Response, error) { calls++; return nil, errors.New("lost response") })
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest("PUT", endpoint, nil))
	if calls != 1 || w.Code != 502 || g.update("draining", nil) {
		t.Fatal(g.status)
	}
}

func TestCanceledAdmission(t *testing.T) {
	g := newGateway()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if g.admit(ctx) != "" || g.status.Pending != 0 || g.status.InFlight != 0 {
		t.Fatal(g.status)
	}
	for _, p := range []string{"/recovery/probe", "/api/v1/maintenance/peers/", "/api/v1/blobs/../../../admin"} {
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		if w.Code != 404 {
			t.Fatal(p, w.Code)
		}
	}
}

func TestBoundedQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newGateway()
		g.update("drained", nil)
		for range 128 {
			go func() {
				if g.admit(context.Background()) != "" {
					t.Error("forwarded during drain")
				}
			}()
		}
		synctest.Wait()
		if g.status.Pending != 128 {
			t.Fatal(g.status)
		}
		w := httptest.NewRecorder()
		g.ServeHTTP(w, httptest.NewRequest("GET", endpoint, nil))
		if w.Code != 503 || g.status.Queued != 128 {
			t.Fatal(w.Code, g.status)
		}
		time.Sleep(181 * time.Second)
		synctest.Wait()
		if g.status.Pending != 0 || g.status.Forwarded != 0 {
			t.Fatal(g.status)
		}
	})
}
