package peercache

import (
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const defaultVirtualNodes = 64

// HashRing maps arbitrary string keys to peer addresses using 64-bit FNV-1a
// consistent hashing with virtual nodes. It is safe for concurrent use.
type HashRing struct {
	mu           sync.RWMutex
	virtualNodes int
	nodes        map[string]struct{}
	ring         map[uint64]string
	sorted       []uint64
}

// NewHashRing creates an empty consistent hash ring. If virtualNodes <= 0,
// defaultVirtualNodes (64) is used.
func NewHashRing(virtualNodes int) *HashRing {
	if virtualNodes <= 0 {
		virtualNodes = defaultVirtualNodes
	}
	return &HashRing{
		virtualNodes: virtualNodes,
		nodes:        make(map[string]struct{}),
		ring:         make(map[uint64]string),
	}
}

// SetNodes atomically replaces the ring's membership with the normalized set
// of non-empty peer addresses, returning the sorted slices of added and
// removed peer addresses (both nil if membership did not change).
func (h *HashRing) SetNodes(addrs []string) (added, removed []string) {
	normalized := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		addr = normalizePeerAddr(addr)
		if addr != "" {
			normalized[addr] = struct{}{}
		}
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if equalStringSets(h.nodes, normalized) {
		return nil, nil
	}
	for n := range normalized {
		if _, existed := h.nodes[n]; !existed {
			added = append(added, n)
		}
	}
	for n := range h.nodes {
		if _, stillPresent := normalized[n]; !stillPresent {
			removed = append(removed, n)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	h.rebuildLocked(normalized)
	return added, removed
}

// AddNodes adds one or more peer addresses to the ring.
func (h *HashRing) AddNodes(addrs ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	changed := false
	next := make(map[string]struct{}, len(h.nodes)+len(addrs))
	for n := range h.nodes {
		next[n] = struct{}{}
	}
	for _, addr := range addrs {
		addr = normalizePeerAddr(addr)
		if addr == "" {
			continue
		}
		if _, exists := next[addr]; !exists {
			next[addr] = struct{}{}
			changed = true
		}
	}
	if changed {
		h.rebuildLocked(next)
	}
}

// RemoveNodes removes one or more peer addresses from the ring.
func (h *HashRing) RemoveNodes(addrs ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	changed := false
	next := make(map[string]struct{}, len(h.nodes))
	for n := range h.nodes {
		next[n] = struct{}{}
	}
	for _, addr := range addrs {
		addr = normalizePeerAddr(addr)
		if _, exists := next[addr]; exists {
			delete(next, addr)
			changed = true
		}
	}
	if changed {
		h.rebuildLocked(next)
	}
}

// Nodes returns the sorted list of peer addresses currently in the ring.
func (h *HashRing) Nodes() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]string, 0, len(h.nodes))
	for n := range h.nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// GetPeer returns the owning peer address for key, or ("", false) if the ring
// is empty.
func (h *HashRing) GetPeer(key string) (string, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.sorted) == 0 {
		return "", false
	}
	sum := hashKey64(key)
	idx := sort.Search(len(h.sorted), func(i int) bool { return h.sorted[i] >= sum })
	if idx == len(h.sorted) {
		idx = 0
	}
	peer, ok := h.ring[h.sorted[idx]]
	return peer, ok
}

func (h *HashRing) rebuildLocked(next map[string]struct{}) {
	orderedNodes := make([]string, 0, len(next))
	for n := range next {
		orderedNodes = append(orderedNodes, n)
	}
	sort.Strings(orderedNodes)

	ring := make(map[uint64]string, len(orderedNodes)*h.virtualNodes)
	sorted := make([]uint64, 0, len(orderedNodes)*h.virtualNodes)
	for _, addr := range orderedNodes {
		for i := 0; i < h.virtualNodes; i++ {
			vhash := hashKey64(addr + "#" + strconv.Itoa(i))
			if _, dup := ring[vhash]; dup {
				continue
			}
			ring[vhash] = addr
			sorted = append(sorted, vhash)
		}
	}
	slices.Sort(sorted)
	h.nodes = next
	h.ring = ring
	h.sorted = sorted
}

func hashKey64(s string) uint64 {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(s))
	return hasher.Sum64()
}

func normalizePeerAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	addr = strings.TrimRight(addr, "/")
	if addr == "" {
		return ""
	}
	lower := strings.ToLower(addr)
	if strings.HasPrefix(lower, "http://") {
		return "http://" + addr[len("http://"):]
	}
	if strings.HasPrefix(lower, "https://") {
		return "https://" + addr[len("https://"):]
	}
	return "http://" + addr
}

func equalStringSets(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}
