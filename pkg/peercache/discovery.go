package peercache

import (
	"context"
	"fmt"
	"net"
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

// StartUpdater seeds ring with selfAddr (if non-empty), performs an immediate
// discovery pass, and then refreshes the ring periodically until ctx is
// canceled. Optional onError is invoked when a provider returns an error.
func StartUpdater(ctx context.Context, ring *HashRing, selfAddr string, providers []Provider, interval time.Duration, onError func(error)) {
	if ring == nil {
		return
	}
	if interval <= 0 {
		interval = defaultDiscoveryInterval
	}
	self := normalizePeerAddr(selfAddr)
	perProvider := make([][]string, len(providers))
	refresh := func() {
		anySuccess := false
		for i, provider := range providers {
			if provider == nil {
				continue
			}
			peers, err := provider.Peers(ctx)
			if err != nil {
				if onError != nil {
					onError(err)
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
			ring.SetNodes(addrs)
		}
	}

	if self != "" {
		ring.AddNodes(self)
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
