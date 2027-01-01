package artifact

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/galpi/pkg/peercache"
)

const (
	peerCacheServiceEnv = "ARTIFACT_PEER_CACHE_SERVICE"
	peerCacheSelfEnv    = "ARTIFACT_PEER_CACHE_SELF"
	peerCachePeersEnv   = "ARTIFACT_PEER_CACHE_PEERS"
	peerCacheRefreshEnv = "ARTIFACT_PEER_CACHE_REFRESH"
)

// galpiCacheRelayKey returns the consistent-hash routing key for immutable
// read endpoints that benefit from peer-local memory and disk caching.
// Writes, health/readiness probes, metrics, and mutable metadata endpoints
// return ok=false and are always handled locally.
func galpiCacheRelayKey(r *http.Request) (string, bool) {
	if r.Method != http.MethodGet {
		return "", false
	}
	if r.URL.RawPath != "" || r.URL.EscapedPath() != r.URL.Path || r.URL.ForceQuery || r.URL.RawQuery != "" {
		return "", false
	}
	path := r.URL.Path

	// 1. Workspace blob download: /api/v1/blobs/workspaces/{ws}/{sha256}
	if tail, ok := strings.CutPrefix(path, blobHTTPPrefix); ok {
		parts := strings.Split(tail, "/")
		if len(parts) == 2 && artifactHTTPID(parts[0]) && validRevisionHash(parts[1]) {
			return "blob:" + parts[0] + "/" + parts[1], true
		}
		return "", false
	}

	// 2. Artifact / collection-scoped immutable reads:
	//    /api/v1/artifact/workspaces/{ws}/collections/{col}/blobs/{sha256}
	//    /api/v1/artifact/workspaces/{ws}/collections/{col}/artifacts/{name}/revisions/{rev}
	const prefix = "/api/v1/artifact/workspaces/"
	tail, ok := strings.CutPrefix(path, prefix)
	if !ok {
		return "", false
	}
	parts := strings.Split(tail, "/")
	if len(parts) == 5 && parts[1] == "collections" && parts[3] == "blobs" &&
		artifactHTTPID(parts[0]) && artifactHTTPID(parts[2]) && validRevisionHash(parts[4]) {
		// Use the same routing key as workspace blobs so both routes land on the same owner Pod.
		return "blob:" + parts[0] + "/" + parts[4], true
	}
	if len(parts) == 7 && parts[1] == "collections" && parts[3] == "artifacts" && parts[5] == "revisions" &&
		artifactHTTPID(parts[0]) && artifactHTTPID(parts[2]) && artifactHTTPID(parts[4]) && validRevisionHash(parts[6]) {
		return "rev:" + parts[0] + "/" + parts[2] + "/" + parts[4] + "/" + parts[6], true
	}
	return "", false
}

type peerCacheRuntimeConfig struct {
	enabled     bool
	serviceHost string
	staticAddrs []string
	selfAddr    string
	port        int
	refresh     time.Duration
}

func peerCacheConfigFromEnv(listenAddr string) (peerCacheRuntimeConfig, error) {
	serviceHost := strings.TrimSpace(os.Getenv(peerCacheServiceEnv))
	staticRaw := strings.TrimSpace(os.Getenv(peerCachePeersEnv))
	var staticAddrs []string
	if staticRaw != "" {
		for _, part := range strings.Split(staticRaw, ",") {
			if a := strings.TrimSpace(part); a != "" {
				staticAddrs = append(staticAddrs, a)
			}
		}
	}
	if serviceHost == "" && len(staticAddrs) == 0 {
		return peerCacheRuntimeConfig{}, nil
	}

	port, err := parseListenPort(listenAddr)
	if err != nil {
		return peerCacheRuntimeConfig{}, fmt.Errorf("peer cache requires numeric listen port in %q: %w", listenAddr, err)
	}

	selfAddr := strings.TrimSpace(os.Getenv(peerCacheSelfEnv))
	if selfAddr == "" {
		if podIP := strings.TrimSpace(os.Getenv("POD_IP")); podIP != "" {
			selfAddr = "http://" + net.JoinHostPort(podIP, strconv.Itoa(port))
		}
	}
	if selfAddr == "" {
		return peerCacheRuntimeConfig{}, fmt.Errorf("peer cache requires %s or POD_IP to identify this peer", peerCacheSelfEnv)
	}
	if err := validatePeerBaseURL(selfAddr); err != nil {
		return peerCacheRuntimeConfig{}, fmt.Errorf("invalid %s: %w", peerCacheSelfEnv, err)
	}
	for _, addr := range staticAddrs {
		if err := validatePeerBaseURL(addr); err != nil {
			return peerCacheRuntimeConfig{}, fmt.Errorf("invalid %s entry %q: %w", peerCachePeersEnv, addr, err)
		}
	}

	refresh := 5 * time.Second
	if raw := strings.TrimSpace(os.Getenv(peerCacheRefreshEnv)); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < time.Second || d > 5*time.Minute {
			return peerCacheRuntimeConfig{}, fmt.Errorf("%s must be a duration from 1s to 5m", peerCacheRefreshEnv)
		}
		refresh = d
	}

	return peerCacheRuntimeConfig{
		enabled:     true,
		serviceHost: serviceHost,
		staticAddrs: staticAddrs,
		selfAddr:    selfAddr,
		port:        port,
		refresh:     refresh,
	}, nil
}

func validatePeerBaseURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("empty peer URL")
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "http://" + trimmed
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return err
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.Hostname() == "" || u.User != nil {
		return fmt.Errorf("host is required without userinfo")
	}
	if u.Path != "" && u.Path != "/" {
		return fmt.Errorf("peer URL must not include a path")
	}
	if u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("peer URL must not include query or fragment")
	}
	if _, portStr, err := net.SplitHostPort(u.Host); err == nil {
		p, pErr := strconv.Atoi(portStr)
		if pErr != nil || p < 1 || p > 65535 {
			return fmt.Errorf("invalid port %q", portStr)
		}
	}
	return nil
}

func validatePeerCacheConfig(listenAddr string) error {
	_, err := peerCacheConfigFromEnv(listenAddr)
	return err
}

// wrapWithPeerCache wraps next with self-relaying consistent-hash middleware
// when ARTIFACT_PEER_CACHE_SERVICE or ARTIFACT_PEER_CACHE_PEERS is configured.
// When unconfigured, it returns next unchanged.
func wrapWithPeerCache(ctx context.Context, listenAddr string, next http.Handler) (http.Handler, error) {
	cfg, err := peerCacheConfigFromEnv(listenAddr)
	if err != nil || !cfg.enabled {
		return next, err
	}

	var providers []peercache.Provider
	if cfg.serviceHost != "" {
		providers = append(providers, &peercache.DNSProvider{
			Host: cfg.serviceHost,
			Port: cfg.port,
		})
	}
	if len(cfg.staticAddrs) > 0 {
		providers = append(providers, &peercache.StaticProvider{Addrs: cfg.staticAddrs})
	}

	ring := peercache.NewHashRing(64)
	peercache.StartUpdater(ctx, ring, cfg.selfAddr, providers, cfg.refresh, func(err error) {
		log.Printf("peer cache discovery: %v", err)
	})

	relay := peercache.NewRelay(peercache.RelayConfig{
		SelfAddr:   cfg.selfAddr,
		Ring:       ring,
		KeyFunc:    galpiCacheRelayKey,
		HealthPath: "/healthz",
		HealthTTL:  5 * time.Second,
	})
	return relay.Wrap(next), nil
}

func parseListenPort(addr string) (int, error) {
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return 0, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("invalid port %q", portStr)
	}
	return port, nil
}
