// Package router maps series ids to engine nodes using consistent hashing
// with virtual nodes, and selects the replica set for a write/read. This is
// the sharding/replication brain of the control plane. In this single-node
// build the ring has one node, but the placement logic is exercised by tests
// with many nodes so the multi-node path is correct by construction.
package router

import (
	"hash/fnv"
	"sort"
	"strconv"
	"sync"
)

const defaultVNodes = 256

type vnode struct {
	hash uint64
	node string
}

// Ring is a thread-safe consistent-hash ring.
type Ring struct {
	mu      sync.RWMutex
	vnodes  []vnode  // sorted by hash
	nodes   []string // distinct physical nodes, insertion order
	replica int      // replication factor R
	vn      int      // virtual nodes per physical node
}

// New builds a ring with replication factor `replica`.
func New(replica int, nodes ...string) *Ring {
	if replica < 1 {
		replica = 1
	}
	r := &Ring{replica: replica, vn: defaultVNodes}
	for _, n := range nodes {
		r.Add(n)
	}
	return r
}

// hashKey hashes a vnode key to a ring position. FNV-1a alone has weak
// avalanche on near-identical short keys ("n0#0" vs "n1#0"), which clusters
// vnodes and unbalances the ring; a splitmix64 finalizer mixes the bits so
// positions spread uniformly across the 64-bit space.
func hashKey(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	z := h.Sum64()
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// Add inserts a physical node (idempotent).
func (r *Ring) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.nodes {
		if n == node {
			return
		}
	}
	r.nodes = append(r.nodes, node)
	for i := 0; i < r.vn; i++ {
		r.vnodes = append(r.vnodes, vnode{hash: hashKey(node + "#" + strconv.Itoa(i)), node: node})
	}
	sort.Slice(r.vnodes, func(i, j int) bool { return r.vnodes[i].hash < r.vnodes[j].hash })
}

// Remove deletes a physical node and its vnodes.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.vnodes[:0]
	for _, v := range r.vnodes {
		if v.node != node {
			kept = append(kept, v)
		}
	}
	r.vnodes = kept
	ns := r.nodes[:0]
	for _, n := range r.nodes {
		if n != node {
			ns = append(ns, n)
		}
	}
	r.nodes = ns
}

// Replicas returns up to R distinct nodes responsible for `seriesID`, walking
// the ring clockwise from the series' hash position. The first entry is the
// primary; the rest are replicas.
func (r *Ring) Replicas(seriesID uint64) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.vnodes) == 0 {
		return nil
	}
	want := r.replica
	if want > len(r.nodes) {
		want = len(r.nodes)
	}
	// Binary search for the first vnode with hash >= seriesID.
	i := sort.Search(len(r.vnodes), func(i int) bool { return r.vnodes[i].hash >= seriesID })
	out := make([]string, 0, want)
	seen := make(map[string]struct{}, want)
	for count := 0; count < len(r.vnodes) && len(out) < want; count++ {
		v := r.vnodes[(i+count)%len(r.vnodes)]
		if _, ok := seen[v.node]; ok {
			continue
		}
		seen[v.node] = struct{}{}
		out = append(out, v.node)
	}
	return out
}

// Nodes returns the current physical node set.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.nodes...)
}
