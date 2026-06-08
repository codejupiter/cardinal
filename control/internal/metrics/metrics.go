// Package metrics provides a tiny, dependency-free Prometheus text-format
// exposition layer: monotonic counters and fixed-bucket latency histograms.
// Cardinal scrapes its own /metrics endpoint (dogfooding the database).
package metrics

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Counter is a monotonic counter.
type Counter struct{ v uint64 }

func (c *Counter) Inc()          { atomic.AddUint64(&c.v, 1) }
func (c *Counter) Add(n uint64)  { atomic.AddUint64(&c.v, n) }
func (c *Counter) Value() uint64 { return atomic.LoadUint64(&c.v) }

// Histogram is a cumulative latency histogram with fixed second-buckets.
type Histogram struct {
	mu      sync.Mutex
	buckets []float64 // upper bounds, ascending
	counts  []uint64
	sum     float64
	total   uint64
}

func NewHistogram(bounds ...float64) *Histogram {
	if len(bounds) == 0 {
		bounds = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}
	}
	return &Histogram{buckets: bounds, counts: make([]uint64, len(bounds))}
}

func (h *Histogram) Observe(seconds float64) {
	h.mu.Lock()
	for i, b := range h.buckets {
		if seconds <= b {
			h.counts[i]++
		}
	}
	h.sum += seconds
	h.total++
	h.mu.Unlock()
}

// Registry holds named metrics and renders them in Prometheus text format.
type Registry struct {
	mu         sync.Mutex
	counters   map[string]*Counter
	histograms map[string]*Histogram
	gauges     map[string]func() float64
}

func NewRegistry() *Registry {
	return &Registry{
		counters:   map[string]*Counter{},
		histograms: map[string]*Histogram{},
		gauges:     map[string]func() float64{},
	}
}

func (r *Registry) Counter(name string) *Counter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.counters[name]; ok {
		return c
	}
	c := &Counter{}
	r.counters[name] = c
	return c
}

func (r *Registry) Histogram(name string, bounds ...float64) *Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok := r.histograms[name]; ok {
		return h
	}
	h := NewHistogram(bounds...)
	r.histograms[name] = h
	return h
}

// Gauge registers a callback sampled at scrape time (for live engine stats).
func (r *Registry) Gauge(name string, fn func() float64) {
	r.mu.Lock()
	r.gauges[name] = fn
	r.mu.Unlock()
}

// Render produces the Prometheus exposition text.
func (r *Registry) Render() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	names := make([]string, 0, len(r.counters))
	for n := range r.counters {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(&b, "# TYPE %s counter\n%s %d\n", n, n, r.counters[n].Value())
	}

	gn := make([]string, 0, len(r.gauges))
	for n := range r.gauges {
		gn = append(gn, n)
	}
	sort.Strings(gn)
	for _, n := range gn {
		fmt.Fprintf(&b, "# TYPE %s gauge\n%s %g\n", n, n, r.gauges[n]())
	}

	hn := make([]string, 0, len(r.histograms))
	for n := range r.histograms {
		hn = append(hn, n)
	}
	sort.Strings(hn)
	for _, n := range hn {
		h := r.histograms[n]
		h.mu.Lock()
		fmt.Fprintf(&b, "# TYPE %s histogram\n", n)
		for i, ub := range h.buckets {
			fmt.Fprintf(&b, "%s_bucket{le=\"%g\"} %d\n", n, ub, h.counts[i])
		}
		fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n", n, h.total)
		fmt.Fprintf(&b, "%s_sum %g\n%s_count %d\n", n, h.sum, n, h.total)
		h.mu.Unlock()
	}
	return b.String()
}
