// Package handoff gates Galpi requests during one Rhiza LiveBlueGreen upgrade.
package handoff

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"net/http/httputil"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza/pkg/operator"
)

type gatewayStatus struct {
	Phase             string
	Pending, InFlight int
	Queued, Forwarded uint64
	Uncertain         bool
}

type handoffGateway struct {
	mu        sync.Mutex
	status    gatewayStatus
	hosts     []string
	open      chan struct{}
	transport http.RoundTripper
}

func newGateway() *handoffGateway {
	// Avoid implicit retries of idempotent requests on stale connections.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil
	tr.DisableKeepAlives = true
	return &handoffGateway{open: make(chan struct{}), transport: tr}
}

// Closing admission and observing the last active request must be atomic.
func (g *handoffGateway) update(phase string, hosts []string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(hosts) == 0 && len(g.hosts) > 0 {
		g.open = make(chan struct{})
	}
	if len(hosts) > 0 && len(g.hosts) == 0 {
		close(g.open)
	}
	g.hosts = hosts
	g.status.Phase = phase
	return g.status.InFlight == 0 && !g.status.Uncertain
}

func (g *handoffGateway) admit(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, 180*time.Second)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.hosts) == 0 {
		if g.status.Pending >= 128 {
			return ""
		}
		g.status.Pending++
		g.status.Queued++
		defer func() { g.status.Pending-- }()
		for len(g.hosts) == 0 && ctx.Err() == nil {
			open := g.open
			g.mu.Unlock()
			select {
			case <-open:
			case <-ctx.Done():
			}
			g.mu.Lock()
		}
	}
	if ctx.Err() != nil {
		return ""
	}
	host := g.hosts[g.status.Forwarded%uint64(len(g.hosts))]
	g.status.InFlight++
	g.status.Forwarded++
	return host
}

func (g *handoffGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" && (r.URL.Path == "/readyz" || r.URL.Path == "/handoff/status") {
		g.mu.Lock()
		s := g.status
		g.mu.Unlock()
		if r.URL.Path == "/readyz" && (s.Phase == "" || s.Phase == "blocked") {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		json.NewEncoder(w).Encode(s)
		return
	}
	if path.Clean(r.URL.Path) != strings.TrimSuffix(r.URL.Path, "/") || (!strings.HasPrefix(r.URL.Path, "/api/v1/artifact/") && !strings.HasPrefix(r.URL.Path, "/api/v1/blobs/")) {
		http.NotFound(w, r)
		return
	}
	host := g.admit(r.Context())
	if host == "" {
		http.Error(w, "not forwarded", http.StatusServiceUnavailable)
		return
	}
	// Never replay an admitted mutation. An ambiguous outcome blocks the ACK.
	uncertain := r.Method != "GET" && r.Method != "HEAD" && r.Method != "OPTIONS"
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.status.InFlight--
		if uncertain && g.status.Phase != "green" {
			g.status.Uncertain = true
		}
	}()
	proxy := httputil.ReverseProxy{
		Transport: g.transport,
		Rewrite: func(p *httputil.ProxyRequest) {
			p.Out.URL.Scheme = "http"
			p.Out.URL.Host = host
			p.Out.Host = p.In.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.StatusCode < 500 {
				uncertain = false
			}
			return nil
		},
	}
	proxy.ServeHTTP(w, r)
}

func Run(ctx context.Context) error {
	ns := os.Getenv("POD_NAMESPACE")
	api, err := operator.NewInCluster(ns)
	if err != nil {
		return err
	}
	g := newGateway()
	c := handoffController{api: api, gateway: g, ns: ns, service: "galpi-sql", serviceUID: os.Getenv("SERVICE_UID"), source: os.Getenv("SOURCE_UID")}
	if !validHandoffName(ns) || !validHandoffName(c.source) || !validHandoffName(c.serviceUID) {
		return errors.New("invalid handoff identity")
	}
	if err := c.sync(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := c.sync(ctx); err != nil {
					log.Printf("handoff waiting: %v", err)
				}
			}
		}
	}()
	srv := &http.Server{Addr: ":8080", Handler: g, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 90 * time.Second}
	go func() { <-ctx.Done(); srv.Close() }()
	return srv.ListenAndServe()
}
