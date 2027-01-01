package peercache

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"
)

const defaultDiscoveryInterval = 5 * time.Second

// Provider discovers peer HTTP base URLs (e.g. "http://10.42.0.5:8081").
type Provider interface {
	Peers(ctx context.Context) ([]string, error)
}

// StaticProvider returns a fixed list of peer URLs.
type StaticProvider struct {
	Addrs []string
}

// Peers returns a copy of the configured static addresses.
func (p *StaticProvider) Peers(_ context.Context) ([]string, error) {
	out := make([]string, 0, len(p.Addrs))
	for _, a := range p.Addrs {
		if norm := normalizePeerAddr(a); norm != "" {
			out = append(out, norm)
		}
	}
	return out, nil
}

// DNSProvider resolves a Kubernetes Headless Service (or any multi-A/AAAA DNS
// name) into peer HTTP URLs using the configured scheme and port.
type DNSProvider struct {
	Host     string
	Port     int
	Scheme   string
	Resolver *net.Resolver
}

// Peers resolves Host and formats each IP as "<scheme>://<ip>:<port>".
func (p *DNSProvider) Peers(ctx context.Context) ([]string, error) {
	host := strings.TrimSpace(p.Host)
	if host == "" {
		return nil, nil
	}
	if p.Port < 1 || p.Port > 65535 {
		return nil, fmt.Errorf("peercache DNSProvider port %d out of range [1, 65535]", p.Port)
	}
	resolver := p.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	ips, err := resolver.LookupHost(lookupCtx, host)
	if err != nil {
		return nil, err
	}
	scheme := strings.TrimSpace(p.Scheme)
	if scheme == "" {
		scheme = "http"
	}
	portStr := strconv.Itoa(p.Port)
	out := make([]string, 0, len(ips))
	for _, ip := range ips {
		ip = strings.TrimSpace(ip)
		if ip == "" {
			continue
		}
		out = append(out, scheme+"://"+net.JoinHostPort(ip, portStr))
	}
	return out, nil
}

// UpdaterConfig configures periodic peer discovery for a HashRing.
type UpdaterConfig struct {
	Ring      *HashRing
	SelfAddr  string
	Providers []Provider
	Interval  time.Duration
	OnError   func(error)
	// OnChange is optionally invoked whenever ring membership changes after a
	// discovery pass, with sorted added and removed peer URLs. SelfAddr is
	// pre-seeded before discovery starts, so OnChange reports remote peer
	// changes. Note: the initial discovery pass runs synchronously before
	// StartUpdaterWithConfig returns; subsequent passes run on a background
	// goroutine.
	OnChange func(added, removed []string)
}

// StartUpdater seeds ring with selfAddr (if non-empty), performs an immediate
// discovery pass, and then refreshes the ring periodically until ctx is
// canceled. Optional onError is invoked when a provider returns an error.
func StartUpdater(ctx context.Context, ring *HashRing, selfAddr string, providers []Provider, interval time.Duration, onError func(error)) {
	StartUpdaterWithConfig(ctx, UpdaterConfig{
		Ring:      ring,
		SelfAddr:  selfAddr,
		Providers: providers,
		Interval:  interval,
		OnError:   onError,
	})
}

// StartUpdaterWithConfig seeds cfg.Ring with cfg.SelfAddr (if non-empty),
// performs an immediate discovery pass, and then refreshes the ring
// periodically until ctx is canceled.
func StartUpdaterWithConfig(ctx context.Context, cfg UpdaterConfig) {
	if cfg.Ring == nil {
		return
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = defaultDiscoveryInterval
	}
	self := normalizePeerAddr(cfg.SelfAddr)
	providers := slices.Clone(cfg.Providers)
	perProvider := make([][]string, len(providers))
	refresh := func() {
		anySuccess := false
		for i, provider := range providers {
			if provider == nil {
				continue
			}
			peers, err := provider.Peers(ctx)
			if err != nil {
				if cfg.OnError != nil {
					cfg.OnError(err)
				}
				continue
			}
			anySuccess = true
			perProvider[i] = peers
		}
		if anySuccess || len(providers) == 0 {
			addrs := make([]string, 0, 8)
			if self != "" {
				addrs = append(addrs, self)
			}
			for _, list := range perProvider {
				addrs = append(addrs, list...)
			}
			added, removed := cfg.Ring.SetNodes(addrs)
			if cfg.OnChange != nil && (len(added) > 0 || len(removed) > 0) {
				cfg.OnChange(added, removed)
			}
		}
	}

	if self != "" {
		cfg.Ring.AddNodes(self)
	}
	refresh()

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refresh()
			}
		}
	}()
}
