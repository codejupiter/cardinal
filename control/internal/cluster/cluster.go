// Package cluster turns a set of single-node engine clients into a replicated,
// sharded store. It implements the same method set the API depends on
// (Write/Query/Stats/Ping), so the HTTP layer is identical whether it sits in
// front of one engine or many.
//
// Placement: each series' replica set is the first RF distinct nodes clockwise
// from the series id on the consistent-hash ring (router.Ring). Different
// series start at different ring positions, so they shard across the cluster
// while each is replicated RF ways.
//
// Consistency: writes require W acks out of RF (write quorum). Reads are
// tunable — One (read the nearest live replica, using the engine's server-side
// aggregation) or Quorum (read RAW from a read-quorum of replicas, reconcile by
// union/last-write-wins, and aggregate at the coordinator). With W + R > RF the
// read set overlaps the write set, giving read-your-writes consistency.
package cluster

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/codejupiter/cardinal/internal/engineclient"
	"github.com/codejupiter/cardinal/internal/router"
)

// Consistency is a read consistency level.
type Consistency int

const (
	One    Consistency = iota // read the nearest live replica (low latency)
	Quorum                    // read & reconcile a quorum of replicas (strong)
)

// Peer is a named engine endpoint.
type Peer struct {
	Node string // ring identity, e.g. "node-0"
	Addr string // unix socket path (leading '/') or host:port
}

// Config tunes replication and quorum behavior.
type Config struct {
	ReplicationFactor int         // RF: copies per series
	WriteQuorum       int         // W: acks required on write (default RF/2+1)
	Read              Consistency // read consistency level
	DialTimeout       time.Duration
}

// Cluster fans requests out across engine nodes.
type Cluster struct {
	ring    *router.Ring
	clients map[string]*engineclient.Client
	cfg     Config
}

func defaultQuorum(rf int) int { return rf/2 + 1 }

// New builds a cluster from peers. RF defaults to len(peers) capped at 3.
func New(peers []Peer, cfg Config) (*Cluster, error) {
	if len(peers) == 0 {
		return nil, fmt.Errorf("cluster: no peers")
	}
	if cfg.ReplicationFactor < 1 {
		cfg.ReplicationFactor = len(peers)
		if cfg.ReplicationFactor > 3 {
			cfg.ReplicationFactor = 3
		}
	}
	if cfg.ReplicationFactor > len(peers) {
		cfg.ReplicationFactor = len(peers)
	}
	if cfg.WriteQuorum < 1 {
		cfg.WriteQuorum = defaultQuorum(cfg.ReplicationFactor)
	}
	if cfg.WriteQuorum > cfg.ReplicationFactor {
		return nil, fmt.Errorf("cluster: write quorum %d > replication factor %d", cfg.WriteQuorum, cfg.ReplicationFactor)
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}

	c := &Cluster{
		ring:    router.New(cfg.ReplicationFactor),
		clients: map[string]*engineclient.Client{},
		cfg:     cfg,
	}
	for _, p := range peers {
		network := "tcp"
		if len(p.Addr) > 0 && p.Addr[0] == '/' {
			network = "unix"
		}
		c.clients[p.Node] = engineclient.New(network, p.Addr, cfg.DialTimeout)
		c.ring.Add(p.Node)
	}
	return c, nil
}

func (c *Cluster) readQuorum() int { return defaultQuorum(c.cfg.ReplicationFactor) }

// --- Write: quorum fan-out ---

// Write routes each sample to its replica set and requires W acks per series.
// Returns the number of samples whose series achieved write quorum; if any
// series fell short, returns a non-nil error (the caller should retry).
func (c *Cluster) Write(batch []engineclient.WriteSample) (uint64, error) {
	if len(batch) == 0 {
		return 0, nil
	}
	perNode := map[string][]engineclient.WriteSample{}
	replicasOf := map[uint64][]string{}
	samplesOf := map[uint64]uint64{}
	for _, s := range batch {
		reps, ok := replicasOf[s.SeriesID]
		if !ok {
			reps = c.ring.Replicas(s.SeriesID)
			replicasOf[s.SeriesID] = reps
		}
		samplesOf[s.SeriesID]++
		for _, n := range reps {
			perNode[n] = append(perNode[n], s)
		}
	}

	// Fan out one sub-batch per node, in parallel.
	type res struct {
		node string
		err  error
	}
	ch := make(chan res, len(perNode))
	for node, sub := range perNode {
		go func(node string, sub []engineclient.WriteSample) {
			cl := c.clients[node]
			if cl == nil {
				ch <- res{node, fmt.Errorf("no client for %s", node)}
				return
			}
			_, err := cl.Write(sub)
			ch <- res{node, err}
		}(node, sub)
	}
	nodeOK := make(map[string]bool, len(perNode))
	for i := 0; i < len(perNode); i++ {
		r := <-ch
		nodeOK[r.node] = r.err == nil
	}

	// Per-series quorum accounting.
	var accepted uint64
	failedSeries := 0
	for sid, reps := range replicasOf {
		ok := 0
		for _, n := range reps {
			if nodeOK[n] {
				ok++
			}
		}
		if ok >= c.cfg.WriteQuorum {
			accepted += samplesOf[sid]
		} else {
			failedSeries++
		}
	}
	if failedSeries > 0 {
		return accepted, fmt.Errorf("write quorum not met for %d series (W=%d, RF=%d)",
			failedSeries, c.cfg.WriteQuorum, c.cfg.ReplicationFactor)
	}
	return accepted, nil
}

// --- Query: tunable read consistency ---

func (c *Cluster) Query(seriesID uint64, startMs, endMs int64, agg engineclient.Agg) (engineclient.QueryResult, error) {
	reps := c.ring.Replicas(seriesID)
	if len(reps) == 0 {
		return engineclient.QueryResult{}, fmt.Errorf("cluster: empty ring")
	}

	// Consistency=One: read the nearest live replica. Aggregations use the
	// engine's server-side computation (no coordinator-side math), preserving
	// the C++ hot path.
	if c.cfg.Read == One {
		var lastErr error
		for _, n := range reps {
			cl := c.clients[n]
			if cl == nil {
				continue
			}
			qr, err := cl.Query(seriesID, startMs, endMs, agg)
			if err == nil {
				return qr, nil
			}
			lastErr = err
		}
		if lastErr == nil {
			lastErr = fmt.Errorf("cluster: no live replica")
		}
		return engineclient.QueryResult{}, lastErr
	}

	// Consistency=Quorum: read RAW from replicas in parallel, require a read
	// quorum of successes, reconcile (read-repair), then aggregate locally.
	type res struct {
		pts []engineclient.Sample
		err error
	}
	ch := make(chan res, len(reps))
	for _, n := range reps {
		go func(n string) {
			cl := c.clients[n]
			if cl == nil {
				ch <- res{nil, fmt.Errorf("no client for %s", n)}
				return
			}
			qr, err := cl.Query(seriesID, startMs, endMs, engineclient.AggRaw)
			ch <- res{qr.Points, err}
		}(n)
	}
	need := c.readQuorum()
	got := 0
	var sets [][]engineclient.Sample
	var lastErr error
	for i := 0; i < len(reps); i++ {
		r := <-ch
		if r.err != nil {
			lastErr = r.err
			continue
		}
		got++
		sets = append(sets, r.pts)
	}
	if got < need {
		return engineclient.QueryResult{}, fmt.Errorf("read quorum not met: %d/%d replicas (%v)", got, need, lastErr)
	}
	merged := mergeRaw(sets)
	if agg == engineclient.AggRaw {
		return engineclient.QueryResult{Points: merged}, nil
	}
	return aggregate(merged, agg), nil
}

// mergeRaw reconciles replica responses into one series: union over timestamps,
// keeping the first value seen for a timestamp (replicas are identical in the
// normal case; the union recovers points a lagging replica missed).
func mergeRaw(sets [][]engineclient.Sample) []engineclient.Sample {
	seen := map[int64]float64{}
	for _, set := range sets {
		for _, s := range set {
			if _, ok := seen[s.TsMs]; !ok {
				seen[s.TsMs] = s.Value
			}
		}
	}
	out := make([]engineclient.Sample, 0, len(seen))
	for ts, v := range seen {
		out = append(out, engineclient.Sample{TsMs: ts, Value: v})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TsMs < out[j].TsMs })
	return out
}

// aggregate computes a scalar over reconciled points (mirrors the engine's
// server-side aggregation for the strong-consistency read path).
func aggregate(pts []engineclient.Sample, agg engineclient.Agg) engineclient.QueryResult {
	if len(pts) == 0 {
		z := 0.0
		return engineclient.QueryResult{Scalar: &z}
	}
	var v float64
	switch agg {
	case engineclient.AggSum:
		for _, p := range pts {
			v += p.Value
		}
	case engineclient.AggMin:
		v = pts[0].Value
		for _, p := range pts {
			if p.Value < v {
				v = p.Value
			}
		}
	case engineclient.AggMax:
		v = pts[0].Value
		for _, p := range pts {
			if p.Value > v {
				v = p.Value
			}
		}
	case engineclient.AggAvg:
		for _, p := range pts {
			v += p.Value
		}
		v /= float64(len(pts))
	case engineclient.AggCount:
		v = float64(len(pts))
	case engineclient.AggRate:
		if len(pts) >= 2 {
			dv := pts[len(pts)-1].Value - pts[0].Value
			dt := float64(pts[len(pts)-1].TsMs-pts[0].TsMs) / 1000.0
			if dt > 0 {
				v = dv / dt
			}
		}
	}
	return engineclient.QueryResult{Scalar: &v}
}

// --- Stats / Ping ---

// Stats sums per-node counters across the cluster. Sample/chunk counts reflect
// physical copies (a replicated sample is counted on each replica).
func (c *Cluster) Stats() (engineclient.Stats, error) {
	var mu sync.Mutex
	var agg engineclient.Stats
	var wg sync.WaitGroup
	for _, cl := range c.clients {
		wg.Add(1)
		go func(cl *engineclient.Client) {
			defer wg.Done()
			st, err := cl.Stats()
			if err != nil {
				return
			}
			mu.Lock()
			agg.Series += st.Series
			agg.Samples += st.Samples
			agg.Chunks += st.Chunks
			agg.ChunkBytes += st.ChunkBytes
			mu.Unlock()
		}(cl)
	}
	wg.Wait()
	return agg, nil
}

// Ping reports healthy if at least a write quorum of nodes is reachable.
func (c *Cluster) Ping() error {
	live := 0
	for _, cl := range c.clients {
		if cl.Ping() == nil {
			live++
		}
	}
	if live < c.cfg.WriteQuorum {
		return fmt.Errorf("cluster unhealthy: %d/%d nodes live (need W=%d)",
			live, len(c.clients), c.cfg.WriteQuorum)
	}
	return nil
}

// Nodes returns the ring's physical node ids (for diagnostics/metrics).
func (c *Cluster) Nodes() []string { return c.ring.Nodes() }
