package peercache

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHashRingDeterministicAndMembershipUpdates(t *testing.T) {
	ring := NewHashRing(32)
	if _, ok := ring.GetPeer("k1"); ok {
		t.Fatal("empty ring should not return a peer")
	}

	ring.SetNodes([]string{"http://10.0.0.1:8081/", "10.0.0.2:8081", "http://10.0.0.3:8081"})
	nodes := ring.Nodes()
	if len(nodes) != 3 {
		t.Fatalf("nodes = %v, want 3", nodes)
	}

	first, ok := ring.GetPeer("blob:ws/abc")
	if !ok || first == "" {
		t.Fatalf("GetPeer failed: %q %v", first, ok)
	}
	second, _ := ring.GetPeer("blob:ws/abc")
	if first != second {
		t.Fatalf("non-deterministic GetPeer: %q vs %q", first, second)
	}

	ring.RemoveNodes(first)
	after, ok := ring.GetPeer("blob:ws/abc")
	if !ok || after == first {
		t.Fatalf("after removal got %q (ok=%v), should move off %q", after, ok, first)
	}
}

func TestRelayForwardsToOwnerAndPreservesRange(t *testing.T) {
	payload := "0123456789abcdef"
	var ownerHits atomic.Int32
	var localHits atomic.Int32

	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get(DefaultHopHeader) != "1" {
			t.Errorf("expected %s=1, got %q", DefaultHopHeader, r.Header.Get(DefaultHopHeader))
		}
		ownerHits.Add(1)
		w.Header().Set("ETag", `"etag-1"`)
		http.ServeContent(w, r, "blob", time.Time{}, strings.NewReader(payload))
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr: "http://127.0.0.1:19999",
		Ring:     ring,
		KeyFunc: func(r *http.Request) (string, bool) {
			if r.Method != http.MethodGet {
				return "", false
			}
			return r.URL.Path, true
		},
	})

	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		_, _ = io.WriteString(w, "local-body")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	req.Header.Set("Range", "bytes=4-9")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", rec.Code)
	}
	if rec.Body.String() != "456789" {
		t.Fatalf("body = %q, want 456789", rec.Body.String())
	}
	if rec.Header().Get("ETag") != `"etag-1"` {
		t.Fatalf("etag = %q, want \"etag-1\"", rec.Header().Get("ETag"))
	}
	if ownerHits.Load() != 1 || localHits.Load() != 0 {
		t.Fatalf("ownerHits=%d localHits=%d, want 1/0", ownerHits.Load(), localHits.Load())
	}
	if st := relay.Stats(); st.Relayed != 1 || st.Fallbacks != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRelayPreventsForwardingLoopWithHopHeader(t *testing.T) {
	var ownerHits atomic.Int32
	var localHits atomic.Int32

	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ownerHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr: "http://127.0.0.1:19999",
		Ring:     ring,
		KeyFunc:  func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localHits.Add(1)
		_, _ = io.WriteString(w, "handled-locally")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	req.Header.Set(DefaultHopHeader, "1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "handled-locally" {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if ownerHits.Load() != 0 || localHits.Load() != 1 {
		t.Fatalf("ownerHits=%d localHits=%d, want 0/1", ownerHits.Load(), localHits.Load())
	}
	if st := relay.Stats(); st.LoopSkipped != 1 {
		t.Fatalf("LoopSkipped = %d, want 1", st.LoopSkipped)
	}
}

func TestRelayFallsBackLocallyWhenOwnerFailsBeforeHeaders(t *testing.T) {
	// Start an owner that passes /healthz but immediately hijacks/closes on data request.
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})

	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 10 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "fallback-ok")
	}))

	req := httptest.NewRequest(http.MethodGet, "/blobs/ws/hash1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK || rec.Body.String() != "fallback-ok" {
		t.Fatalf("status=%d body=%q, want 200 fallback-ok", rec.Code, rec.Body.String())
	}
	if st := relay.Stats(); st.Fallbacks != 1 || st.Relayed != 0 {
		t.Fatalf("stats = %+v, want Fallbacks=1 Relayed=0", st)
	}
}

func TestStartUpdaterPopulatesRingFromStaticProvider(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ring := NewHashRing(16)
	StartUpdater(ctx, ring, "http://10.0.0.1:8081", []Provider{
		&StaticProvider{Addrs: []string{"http://10.0.0.2:8081", "http://10.0.0.3:8081"}},
	}, 50*time.Millisecond, nil)

	nodes := ring.Nodes()
	if len(nodes) != 3 {
		t.Fatalf("nodes = %v, want 3", nodes)
	}
}

func TestRelayClientCancelDoesNotMarkHealthyPeerDown(t *testing.T) {
	started := make(chan struct{})
	ownerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/slow" {
			close(started)
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "owner-ok")
	}))
	defer ownerSrv.Close()

	ring := NewHashRing(32)
	ring.SetNodes([]string{ownerSrv.URL})
	relay := NewRelay(RelayConfig{
		SelfAddr:  "http://127.0.0.1:19999",
		Ring:      ring,
		HealthTTL: 10 * time.Second,
		KeyFunc:   func(r *http.Request) (string, bool) { return r.URL.Path, true },
	})
	handler := relay.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "local-fallback")
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/slow", nil).WithContext(ctx)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-started
	cancel()
	<-done

	// Subsequent request should still relay to ownerSrv (not fall back locally).
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/fast", nil))
	if rec.Body.String() != "owner-ok" {
		t.Fatalf("after client cancel got %q, want owner-ok (peer was wrongly marked down)", rec.Body.String())
	}
	if st := relay.Stats(); st.Relayed != 1 || st.Fallbacks != 0 {
		t.Fatalf("stats = %+v, want Relayed=1 Fallbacks=0", st)
	}
}
