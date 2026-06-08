package cluster

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/codejupiter/cardinal/internal/engineclient"
)

// fakeEngine is a real (in-memory) engine speaking the wire protocol over a
// unix socket, so cluster tests exercise the genuine client/transport path.
type fakeEngine struct {
	mu     sync.Mutex
	data   map[uint64][]engineclient.Sample
	ln     net.Listener
	closed bool
}

func startFakeEngine(t *testing.T, path string) *fakeEngine {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeEngine{data: map[uint64][]engineclient.Sample{}, ln: ln}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

func (f *fakeEngine) stop() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.ln.Close()
}

// injectRaw writes directly to one replica's store, bypassing the cluster, to
// simulate replica divergence (a write a lagging replica missed).
func (f *fakeEngine) injectRaw(sid uint64, s engineclient.Sample) {
	f.mu.Lock()
	f.data[sid] = append(f.data[sid], s)
	f.mu.Unlock()
}

func (f *fakeEngine) count(sid uint64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.data[sid])
}

func (f *fakeEngine) serve(conn net.Conn) {
	defer conn.Close()
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		req := make([]byte, binary.LittleEndian.Uint32(hdr[:]))
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		var resp []byte
		switch req[0] {
		case 0: // ping
			resp = []byte{0}
		case 1: // write
			count := binary.LittleEndian.Uint32(req[1:5])
			p := req[5:]
			f.mu.Lock()
			for i := uint32(0); i < count; i++ {
				sid := binary.LittleEndian.Uint64(p)
				ts := int64(binary.LittleEndian.Uint64(p[8:]))
				val := math.Float64frombits(binary.LittleEndian.Uint64(p[16:]))
				f.data[sid] = append(f.data[sid], engineclient.Sample{TsMs: ts, Value: val})
				p = p[24:]
			}
			f.mu.Unlock()
			resp = make([]byte, 9)
			binary.LittleEndian.PutUint64(resp[1:], uint64(count))
		case 2: // query (raw only needed for these tests)
			sid := binary.LittleEndian.Uint64(req[1:])
			start := int64(binary.LittleEndian.Uint64(req[9:]))
			end := int64(binary.LittleEndian.Uint64(req[17:]))
			f.mu.Lock()
			var pts []engineclient.Sample
			for _, s := range f.data[sid] {
				if s.TsMs >= start && s.TsMs <= end {
					pts = append(pts, s)
				}
			}
			f.mu.Unlock()
			resp = make([]byte, 5)
			binary.LittleEndian.PutUint32(resp[1:], uint32(len(pts)))
			for _, s := range pts {
				var b [16]byte
				binary.LittleEndian.PutUint64(b[0:], uint64(s.TsMs))
				binary.LittleEndian.PutUint64(b[8:], math.Float64bits(s.Value))
				resp = append(resp, b[:]...)
			}
		case 3: // stats
			f.mu.Lock()
			var samples uint64
			for _, v := range f.data {
				samples += uint64(len(v))
			}
			series := uint64(len(f.data))
			f.mu.Unlock()
			resp = make([]byte, 33)
			binary.LittleEndian.PutUint64(resp[1:], series)
			binary.LittleEndian.PutUint64(resp[9:], samples)
		default:
			resp = []byte{1}
		}
		var lh [4]byte
		binary.LittleEndian.PutUint32(lh[:], uint32(len(resp)))
		conn.Write(lh[:])
		conn.Write(resp)
	}
}

func newCluster(t *testing.T, n int, cfg Config) (*Cluster, []*fakeEngine) {
	t.Helper()
	dir := t.TempDir()
	var peers []Peer
	var engines []*fakeEngine
	for i := 0; i < n; i++ {
		path := dir + "/n" + string(rune('0'+i)) + ".sock"
		engines = append(engines, startFakeEngine(t, path))
		peers = append(peers, Peer{Node: "node-" + string(rune('0'+i)), Addr: path})
	}
	c, err := New(peers, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c, engines
}

// engineFor returns the fake engine backing a node id ("node-<i>").
func (c *Cluster) engineFor(node string, engines []*fakeEngine) *fakeEngine {
	idx := int(node[len(node)-1] - '0')
	return engines[idx]
}

func TestWriteReplicatesToReplicaSet(t *testing.T) {
	c, engines := newCluster(t, 3, Config{ReplicationFactor: 2, WriteQuorum: 2})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()

	sid := engineclient.SeriesID("cpu", map[string]string{"host": "a"})
	reps := c.ring.Replicas(sid)
	if len(reps) != 2 {
		t.Fatalf("want 2 replicas, got %d", len(reps))
	}

	acc, err := c.Write([]engineclient.WriteSample{{SeriesID: sid, TsMs: 1000, Value: 5}})
	if err != nil || acc != 1 {
		t.Fatalf("write: acc=%d err=%v", acc, err)
	}

	// Exactly the 2 replica nodes should hold the sample; the third must not.
	holding := 0
	for _, e := range engines {
		if e.count(sid) > 0 {
			holding++
		}
	}
	if holding != 2 {
		t.Fatalf("sample should live on exactly 2 nodes, found %d", holding)
	}
	for _, n := range reps {
		if c.engineFor(n, engines).count(sid) != 1 {
			t.Fatalf("replica %s missing the sample", n)
		}
	}
}

func TestDifferentSeriesShardAcrossNodes(t *testing.T) {
	c, engines := newCluster(t, 4, Config{ReplicationFactor: 1, WriteQuorum: 1})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()
	// Write many distinct series; with RF=1 each lands on exactly one node.
	// All four nodes should receive some series (sharding actually happens).
	for i := 0; i < 2000; i++ {
		sid := engineclient.SeriesID("m", map[string]string{"i": string(rune(i))})
		if _, err := c.Write([]engineclient.WriteSample{{SeriesID: sid, TsMs: 1, Value: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	for i, e := range engines {
		e.mu.Lock()
		got := len(e.data)
		e.mu.Unlock()
		if got == 0 {
			t.Fatalf("node %d received no series — sharding not happening", i)
		}
	}
}

func TestWriteQuorumFailsWhenReplicaDown(t *testing.T) {
	c, engines := newCluster(t, 3, Config{ReplicationFactor: 2, WriteQuorum: 2})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()
	sid := engineclient.SeriesID("cpu", map[string]string{"host": "a"})
	reps := c.ring.Replicas(sid)

	// Kill one replica of this series.
	c.engineFor(reps[0], engines).stop()
	time.Sleep(50 * time.Millisecond)

	// W=2 can no longer be met (only 1 replica live) -> error.
	_, err := c.Write([]engineclient.WriteSample{{SeriesID: sid, TsMs: 1000, Value: 5}})
	if err == nil {
		t.Fatalf("expected write-quorum failure with a replica down")
	}
}

func TestWriteQuorumOneSurvivesReplicaDown(t *testing.T) {
	c, engines := newCluster(t, 3, Config{ReplicationFactor: 2, WriteQuorum: 1})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()
	sid := engineclient.SeriesID("cpu", map[string]string{"host": "a"})
	reps := c.ring.Replicas(sid)
	c.engineFor(reps[0], engines).stop()
	time.Sleep(50 * time.Millisecond)

	// W=1 still satisfiable by the surviving replica.
	acc, err := c.Write([]engineclient.WriteSample{{SeriesID: sid, TsMs: 1000, Value: 5}})
	if err != nil || acc != 1 {
		t.Fatalf("W=1 write should survive one replica down: acc=%d err=%v", acc, err)
	}
}

func TestQuorumReadRepairsDivergentReplicas(t *testing.T) {
	c, engines := newCluster(t, 3, Config{ReplicationFactor: 2, WriteQuorum: 2, Read: Quorum})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()
	sid := engineclient.SeriesID("cpu", map[string]string{"host": "a"})
	reps := c.ring.Replicas(sid)

	// Replica A has points {1,2}; replica B has {2,3} (each missed one).
	c.engineFor(reps[0], engines).injectRaw(sid, engineclient.Sample{TsMs: 1000, Value: 1})
	c.engineFor(reps[0], engines).injectRaw(sid, engineclient.Sample{TsMs: 2000, Value: 2})
	c.engineFor(reps[1], engines).injectRaw(sid, engineclient.Sample{TsMs: 2000, Value: 2})
	c.engineFor(reps[1], engines).injectRaw(sid, engineclient.Sample{TsMs: 3000, Value: 3})

	// Quorum read should union to {1,2,3}.
	res, err := c.Query(sid, 0, 9999, engineclient.AggRaw)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Points) != 3 {
		t.Fatalf("read-repair union should yield 3 points, got %d: %+v", len(res.Points), res.Points)
	}
	// And a quorum aggregation is computed over the reconciled set.
	sum, err := c.Query(sid, 0, 9999, engineclient.AggSum)
	if err != nil || sum.Scalar == nil || *sum.Scalar != 6 {
		t.Fatalf("reconciled sum want 6, got %+v err=%v", sum.Scalar, err)
	}
}

func TestStatsAggregateAcrossNodes(t *testing.T) {
	c, engines := newCluster(t, 3, Config{ReplicationFactor: 2, WriteQuorum: 2})
	defer func() {
		for _, e := range engines {
			e.stop()
		}
	}()
	for i := 0; i < 10; i++ {
		sid := engineclient.SeriesID("m", map[string]string{"i": string(rune('a' + i))})
		if _, err := c.Write([]engineclient.WriteSample{{SeriesID: sid, TsMs: int64(i), Value: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	st, err := c.Stats()
	if err != nil {
		t.Fatal(err)
	}
	// RF=2 => each of 10 samples stored twice across the cluster.
	if st.Samples != 20 {
		t.Fatalf("want 20 physical samples (10 x RF2), got %d", st.Samples)
	}
}

func TestNewRejectsBadQuorum(t *testing.T) {
	_, err := New([]Peer{{Node: "n0", Addr: "/tmp/x"}}, Config{ReplicationFactor: 2, WriteQuorum: 3})
	if err == nil {
		t.Fatalf("expected error when W > RF")
	}
}
