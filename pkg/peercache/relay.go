package peercache

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultHopHeader prevents forwarding loops across peers. Any request
	// carrying this header is handled locally without another relay hop.
	DefaultHopHeader     = "X-PeerCache-Hop"
	defaultHealthPath    = "/healthz"
	defaultHealthTTL     = 5 * time.Second
	defaultHealthTimeout = 2 * time.Second
)

// KeyFunc extracts the consistent-hash routing key for an HTTP request.
// Return ok=false for requests that should always be handled locally (such as
// writes, health probes, or mutable metadata queries).
type KeyFunc func(r *http.Request) (key string, ok bool)

// RelayConfig configures a self-relaying peer cache HTTP middleware.
type RelayConfig struct {
	SelfAddr      string
	Ring          *HashRing
	KeyFunc       KeyFunc
	HopHeader     string
	HealthPath    string
	HealthTTL     time.Duration
	HealthTimeout time.Duration
	Transport     *http.Transport
}

// RelayStats reports cumulative routing counters for observability.
type RelayStats struct {
	Relayed     uint64
	Local       uint64
	Fallbacks   uint64
	LoopSkipped uint64
}

type peerHealthState struct {
	alive     bool
	checkedAt time.Time
}

type healthFlight struct {
	done  chan struct{}
	alive bool
}

// Relay implements self-relaying consistent-hash HTTP middleware with 1-hop
// loop prevention, cached peer liveness probes, and transparent local fallback
// when an owning peer fails before writing response headers.
type Relay struct {
	selfAddr      string
	ring          *HashRing
	keyFunc       KeyFunc
	hopHeader     string
	healthPath    string
	healthTTL     time.Duration
	healthTimeout time.Duration
	transport     *http.Transport
	healthClient  *http.Client

	healthMu     sync.Mutex
	peerHealth   map[string]peerHealthState
	healthFlight map[string]*healthFlight

	relayed     atomic.Uint64
	local       atomic.Uint64
	fallbacks   atomic.Uint64
	loopSkipped atomic.Uint64
}

// NewRelay constructs a Relay from cfg.
func NewRelay(cfg RelayConfig) *Relay {
	hopHeader := strings.TrimSpace(cfg.HopHeader)
	if hopHeader == "" {
		hopHeader = DefaultHopHeader
	}
	healthPath := strings.TrimSpace(cfg.HealthPath)
	if healthPath == "" {
		healthPath = defaultHealthPath
	} else if !strings.HasPrefix(healthPath, "/") {
		healthPath = "/" + healthPath
	}
	healthTTL := cfg.HealthTTL
	if healthTTL == 0 {
		healthTTL = defaultHealthTTL
	}
	healthTimeout := cfg.HealthTimeout
	if healthTimeout <= 0 {
		healthTimeout = defaultHealthTimeout
	}
	transport := cfg.Transport
	if transport == nil {
		transport = defaultRelayTransport()
	}
	return &Relay{
		selfAddr:      normalizePeerAddr(cfg.SelfAddr),
		ring:          cfg.Ring,
		keyFunc:       cfg.KeyFunc,
		hopHeader:     hopHeader,
		healthPath:    healthPath,
		healthTTL:     healthTTL,
		healthTimeout: healthTimeout,
		transport:     transport,
		healthClient: &http.Client{
			Transport: transport,
			Timeout:   healthTimeout,
		},
		peerHealth:   make(map[string]peerHealthState),
		healthFlight: make(map[string]*healthFlight),
	}
}

func defaultRelayTransport() *http.Transport {
	return &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
}

// Stats returns a snapshot of routing counters.
func (rl *Relay) Stats() RelayStats {
	return RelayStats{
		Relayed:     rl.relayed.Load(),
		Local:       rl.local.Load(),
		Fallbacks:   rl.fallbacks.Load(),
		LoopSkipped: rl.loopSkipped.Load(),
	}
}

// Wrap returns an http.Handler that relays matching requests to their owning
// peer and handles all other requests locally via next.
func (rl *Relay) Wrap(next http.Handler) http.Handler {
	if rl == nil || rl.ring == nil || rl.keyFunc == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(rl.hopHeader) != "" {
			rl.loopSkipped.Add(1)
			rl.local.Add(1)
			next.ServeHTTP(w, r)
			return
		}
		key, ok := rl.keyFunc(r)
		if !ok || key == "" {
			rl.local.Add(1)
			next.ServeHTTP(w, r)
			return
		}
		peer, ok := rl.ring.GetPeer(key)
		if !ok || peer == "" || peer == rl.selfAddr {
			rl.local.Add(1)
			next.ServeHTTP(w, r)
			return
		}
		if !rl.isPeerAlive(r.Context(), peer) {
			if r.Context().Err() != nil {
				return
			}
			rl.fallbacks.Add(1)
			rl.local.Add(1)
			next.ServeHTTP(w, r)
			return
		}
		rl.forward(w, r, peer, next)
	})
}

type headerTrackingWriter struct {
	http.ResponseWriter
	wroteHeader bool
}

func (w *headerTrackingWriter) WriteHeader(code int) {
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *headerTrackingWriter) Write(p []byte) (int, error) {
	w.wroteHeader = true
	return w.ResponseWriter.Write(p)
}

func (w *headerTrackingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (rl *Relay) forward(w http.ResponseWriter, r *http.Request, targetPeer string, fallback http.Handler) {
	targetURL, err := url.Parse(targetPeer)
	if err != nil {
		rl.fallbacks.Add(1)
		rl.local.Add(1)
		fallback.ServeHTTP(w, r)
		return
	}

	tw := &headerTrackingWriter{ResponseWriter: w}
	fellBack := false
	errored := false
	proxy := &httputil.ReverseProxy{
		Transport: rl.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(targetURL)
			pr.Out.Host = pr.In.Host
			pr.Out.Header.Set(rl.hopHeader, "1")
		},
		ErrorHandler: func(rw http.ResponseWriter, _ *http.Request, _ error) {
			errored = true
			if r.Context().Err() != nil {
				// Client canceled/disconnected; do not mark a healthy peer down.
				return
			}
			rl.markPeerDown(targetPeer)
			if !tw.wroteHeader {
				fellBack = true
				rl.fallbacks.Add(1)
				rl.local.Add(1)
				fallback.ServeHTTP(w, r)
				return
			}
		},
	}

	proxy.ServeHTTP(tw, r)
	if !fellBack && !errored {
		rl.relayed.Add(1)
	}
}

func (rl *Relay) isPeerAlive(ctx context.Context, peer string) bool {
	if rl.healthTTL > 0 {
		rl.healthMu.Lock()
		if st, ok := rl.peerHealth[peer]; ok && time.Since(st.checkedAt) < rl.healthTTL {
			rl.healthMu.Unlock()
			return st.alive
		}
		if fl, ok := rl.healthFlight[peer]; ok {
			rl.healthMu.Unlock()
			select {
			case <-fl.done:
				return fl.alive
			case <-ctx.Done():
				return false
			}
		}
		fl := &healthFlight{done: make(chan struct{})}
		rl.healthFlight[peer] = fl
		rl.healthMu.Unlock()

		// Probe with a detached bounded context so a single canceled client
		// cannot mark a healthy peer down for coalesced waiters.
		probeStart := time.Now()
		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rl.healthTimeout)
		go func() {
			defer cancel()
			alive := rl.probePeer(probeCtx, peer)
			rl.healthMu.Lock()
			rl.prunePeerHealthLocked(time.Now())
			if existing, ok := rl.peerHealth[peer]; !ok || !existing.checkedAt.After(probeStart) {
				rl.peerHealth[peer] = peerHealthState{alive: alive, checkedAt: time.Now()}
			}
			delete(rl.healthFlight, peer)
			fl.alive = alive
			close(fl.done)
			rl.healthMu.Unlock()
		}()

		select {
		case <-fl.done:
			return fl.alive
		case <-ctx.Done():
			return false
		}
	}

	probeCtx, cancel := context.WithTimeout(ctx, rl.healthTimeout)
	defer cancel()
	return rl.probePeer(probeCtx, peer)
}

func (rl *Relay) markPeerDown(peer string) {
	if rl.healthTTL <= 0 {
		return
	}
	now := time.Now()
	rl.healthMu.Lock()
	rl.prunePeerHealthLocked(now)
	rl.peerHealth[peer] = peerHealthState{alive: false, checkedAt: now}
	rl.healthMu.Unlock()
}

func (rl *Relay) prunePeerHealthLocked(now time.Time) {
	if len(rl.peerHealth) <= 64 {
		return
	}
	cutoff := 2 * rl.healthTTL
	for addr, st := range rl.peerHealth {
		if now.Sub(st.checkedAt) >= cutoff {
			delete(rl.peerHealth, addr)
		}
	}
}

func (rl *Relay) probePeer(ctx context.Context, peer string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, peer+rl.healthPath, nil)
	if err != nil {
		return false
	}
	resp, err := rl.healthClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
