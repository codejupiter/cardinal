// Package engineclient speaks the framed binary protocol (see
// engine/include/carde/protocol.h) to the C++ storage daemon over a Unix
// domain socket. It is the only component in the control plane that knows the
// wire format; everything above it works with typed Go values.
package engineclient

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"sort"
	"sync"
	"time"
)

// Op / status codes mirror protocol.h.
const (
	opPing  = 0
	opWrite = 1
	opQuery = 2
	opStats = 3

	statusOK = 0
)

// Agg mirrors carde::Agg.
type Agg uint8

const (
	AggRaw   Agg = 0
	AggSum   Agg = 1
	AggMin   Agg = 2
	AggMax   Agg = 3
	AggAvg   Agg = 4
	AggCount Agg = 5
	AggRate  Agg = 6
)

// AggFromString maps a query string to an Agg (AggRaw default).
func AggFromString(s string) (Agg, bool) {
	switch s {
	case "", "raw":
		return AggRaw, true
	case "sum":
		return AggSum, true
	case "min":
		return AggMin, true
	case "max":
		return AggMax, true
	case "avg":
		return AggAvg, true
	case "count":
		return AggCount, true
	case "rate":
		return AggRate, true
	}
	return AggRaw, false
}

// Sample is a single (timestamp, value) point.
type Sample struct {
	TsMs  int64   `json:"ts"`
	Value float64 `json:"value"`
}

// SeriesID deterministically maps a metric name + label set to a 64-bit id.
// Labels are sorted so id is independent of map iteration order — the same
// rule must be used on every node for sharding to be consistent.
func SeriesID(metric string, labels map[string]string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(metric))
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		h.Write([]byte{0})
		h.Write([]byte(k))
		h.Write([]byte{'='})
		h.Write([]byte(labels[k]))
	}
	return h.Sum64()
}

// Client is a connection-pooled client to one carded daemon.
type Client struct {
	network string
	addr    string
	timeout time.Duration

	mu   sync.Mutex
	pool []net.Conn
}

// New creates a client. addr is a unix socket path (network "unix") or host:port.
func New(network, addr string, timeout time.Duration) *Client {
	return &Client{network: network, addr: addr, timeout: timeout}
}

func (c *Client) get() (net.Conn, error) {
	c.mu.Lock()
	if n := len(c.pool); n > 0 {
		conn := c.pool[n-1]
		c.pool = c.pool[:n-1]
		c.mu.Unlock()
		return conn, nil
	}
	c.mu.Unlock()
	return net.DialTimeout(c.network, c.addr, c.timeout)
}

func (c *Client) put(conn net.Conn) {
	c.mu.Lock()
	if len(c.pool) < 16 {
		c.pool = append(c.pool, conn)
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	conn.Close()
}

// roundtrip sends one request frame and reads one response frame.
func (c *Client) roundtrip(payload []byte) ([]byte, error) {
	conn, err := c.get()
	if err != nil {
		return nil, err
	}
	if c.timeout > 0 {
		conn.SetDeadline(time.Now().Add(c.timeout))
	}
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := conn.Write(hdr[:]); err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := conn.Write(payload); err != nil {
		conn.Close()
		return nil, err
	}
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		conn.Close()
		return nil, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	resp := make([]byte, n)
	if _, err := io.ReadFull(conn, resp); err != nil {
		conn.Close()
		return nil, err
	}
	c.put(conn)
	return resp, nil
}

// Ping checks liveness.
func (c *Client) Ping() error {
	resp, err := c.roundtrip([]byte{opPing})
	if err != nil {
		return err
	}
	if len(resp) < 1 || resp[0] != statusOK {
		return fmt.Errorf("engine: ping bad status")
	}
	return nil
}

// WriteSample is one durable sample addressed by series id.
type WriteSample struct {
	SeriesID uint64
	TsMs     int64
	Value    float64
}

// Write appends a batch of samples; returns the count accepted by the engine.
func (c *Client) Write(batch []WriteSample) (uint64, error) {
	buf := make([]byte, 0, 1+4+len(batch)*24)
	buf = append(buf, opWrite)
	buf = le32(buf, uint32(len(batch)))
	for _, s := range batch {
		buf = le64(buf, s.SeriesID)
		buf = le64(buf, uint64(s.TsMs))
		buf = le64(buf, fbits(s.Value))
	}
	resp, err := c.roundtrip(buf)
	if err != nil {
		return 0, err
	}
	if len(resp) < 1+8 || resp[0] != statusOK {
		return 0, fmt.Errorf("engine: write bad response")
	}
	return binary.LittleEndian.Uint64(resp[1:9]), nil
}

// QueryResult holds either raw points or a scalar aggregate.
type QueryResult struct {
	Points []Sample
	Scalar *float64
}

// Query reads a series over [startMs,endMs] with an aggregation.
func (c *Client) Query(seriesID uint64, startMs, endMs int64, agg Agg) (QueryResult, error) {
	buf := make([]byte, 0, 1+8+8+8+1)
	buf = append(buf, opQuery)
	buf = le64(buf, seriesID)
	buf = le64(buf, uint64(startMs))
	buf = le64(buf, uint64(endMs))
	buf = append(buf, byte(agg))
	resp, err := c.roundtrip(buf)
	if err != nil {
		return QueryResult{}, err
	}
	if len(resp) < 1 || resp[0] != statusOK {
		return QueryResult{}, fmt.Errorf("engine: query bad status")
	}
	p := resp[1:]
	if agg == AggRaw {
		if len(p) < 4 {
			return QueryResult{}, fmt.Errorf("engine: short raw response")
		}
		count := binary.LittleEndian.Uint32(p)
		p = p[4:]
		pts := make([]Sample, 0, count)
		for i := uint32(0); i < count; i++ {
			if len(p) < 16 {
				return QueryResult{}, fmt.Errorf("engine: truncated points")
			}
			ts := int64(binary.LittleEndian.Uint64(p))
			val := dbits(binary.LittleEndian.Uint64(p[8:]))
			pts = append(pts, Sample{TsMs: ts, Value: val})
			p = p[16:]
		}
		return QueryResult{Points: pts}, nil
	}
	if len(p) < 9 {
		return QueryResult{}, fmt.Errorf("engine: short scalar response")
	}
	if p[0] == 0 {
		return QueryResult{}, nil
	}
	v := dbits(binary.LittleEndian.Uint64(p[1:9]))
	return QueryResult{Scalar: &v}, nil
}

// Stats holds engine counters.
type Stats struct {
	Series, Samples, Chunks, ChunkBytes uint64
}

// Stats fetches engine-internal counters.
func (c *Client) Stats() (Stats, error) {
	resp, err := c.roundtrip([]byte{opStats})
	if err != nil {
		return Stats{}, err
	}
	if len(resp) < 1+32 || resp[0] != statusOK {
		return Stats{}, fmt.Errorf("engine: stats bad response")
	}
	p := resp[1:]
	return Stats{
		Series:     binary.LittleEndian.Uint64(p[0:8]),
		Samples:    binary.LittleEndian.Uint64(p[8:16]),
		Chunks:     binary.LittleEndian.Uint64(p[16:24]),
		ChunkBytes: binary.LittleEndian.Uint64(p[24:32]),
	}, nil
}
