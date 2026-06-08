package router

import (
	"fmt"
	"math/rand"
	"testing"
)

func TestReplicasReturnsRDistinctNodes(t *testing.T) {
	r := New(3, "a", "b", "c", "d", "e")
	for i := 0; i < 1000; i++ {
		reps := r.Replicas(uint64(i) * 2654435761)
		if len(reps) != 3 {
			t.Fatalf("want 3 replicas, got %d", len(reps))
		}
		seen := map[string]bool{}
		for _, n := range reps {
			if seen[n] {
				t.Fatalf("duplicate node in replica set: %v", reps)
			}
			seen[n] = true
		}
	}
}

func TestReplicaFactorCappedByNodeCount(t *testing.T) {
	r := New(5, "a", "b")
	reps := r.Replicas(12345)
	if len(reps) != 2 {
		t.Fatalf("want 2 (capped), got %d", len(reps))
	}
}

func TestDistributionIsRoughlyBalanced(t *testing.T) {
	nodes := []string{"n0", "n1", "n2", "n3"}
	r := New(1, nodes...)
	counts := map[string]int{}
	const N = 200000
	rng := rand.New(rand.NewSource(1))
	// Random probes are an unbiased Monte Carlo estimate of each node's arc
	// share (a fixed-stride sequence would alias against vnode boundaries).
	for i := 0; i < N; i++ {
		reps := r.Replicas(rng.Uint64())
		counts[reps[0]]++
	}
	expected := N / len(nodes)
	for _, n := range nodes {
		dev := float64(counts[n]-expected) / float64(expected)
		if dev < -0.20 || dev > 0.20 {
			t.Fatalf("node %s deviation %.2f too high (count=%d)", n, dev, counts[n])
		}
	}
}

// spread maps a sequential index to a well-distributed 64-bit position the
// way a real series id (FNV-64a of metric+labels) would be. Multiplying by an
// odd constant (the 64-bit golden ratio) is a bijection over uint64, so keys
// scatter across the whole ring instead of clustering in one arc.
func spread(i int) uint64 { return uint64(i) * 0x9E3779B97F4A7C15 }

func TestConsistencyOnNodeRemoval(t *testing.T) {
	// Most keys should keep their primary when one node leaves (the point of
	// consistent hashing vs naive modulo).
	r := New(1, "a", "b", "c", "d")
	const N = 20000
	before := make([]string, N)
	for i := 0; i < N; i++ {
		before[i] = r.Replicas(spread(i))[0]
	}
	r.Remove("c")
	moved := 0
	for i := 0; i < N; i++ {
		after := r.Replicas(spread(i))[0]
		if after != before[i] {
			moved++
		}
	}
	// With 4 nodes, removing one should move roughly 1/4 of keys, well under half.
	frac := float64(moved) / N
	if frac > 0.45 {
		t.Fatalf("too many keys moved on node removal: %.2f", frac)
	}
}

func TestEmptyRing(t *testing.T) {
	r := New(3)
	if reps := r.Replicas(1); reps != nil {
		t.Fatalf("empty ring should return nil, got %v", reps)
	}
}

func TestAddIsIdempotent(t *testing.T) {
	r := New(2, "a")
	r.Add("a")
	if got := len(r.Nodes()); got != 1 {
		t.Fatalf("want 1 node, got %d", got)
	}
	_ = fmt.Sprint(r.Nodes())
}
