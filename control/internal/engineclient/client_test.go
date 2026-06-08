package engineclient

import (
	"encoding/binary"
	"io"
	"math"
	"net"
	"testing"
	"time"
)

func TestSeriesIDIsLabelOrderIndependent(t *testing.T) {
	a := SeriesID("http_requests", map[string]string{"method": "GET", "code": "200"})
	b := SeriesID("http_requests", map[string]string{"code": "200", "method": "GET"})
	if a != b {
		t.Fatalf("series id depends on label order: %d != %d", a, b)
	}
	c := SeriesID("http_requests", map[string]string{"method": "POST", "code": "200"})
	if a == c {
		t.Fatalf("different labels collided")
	}
}

// fakeEngine is a minimal in-process server that speaks the wire protocol,
// so the client can be tested without the C++ daemon.
func fakeEngine(t *testing.T) (string, func()) {
	t.Helper()
	dir := t.TempDir()
	sock := dir + "/fake.sock"
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFake(conn)
		}
	}()
	return sock, func() { ln.Close() }
}

func serveFake(conn net.Conn) {
	defer conn.Close()
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		n := binary.LittleEndian.Uint32(hdr[:])
		req := make([]byte, n)
		if _, err := io.ReadFull(conn, req); err != nil {
			return
		}
		var resp []byte
		switch req[0] {
		case opPing:
			resp = []byte{statusOK}
		case opWrite:
			count := binary.LittleEndian.Uint32(req[1:5])
			resp = make([]byte, 9)
			resp[0] = statusOK
			binary.LittleEndian.PutUint64(resp[1:], uint64(count))
		case opQuery:
			agg := req[len(req)-1]
			if agg == byte(AggRaw) {
				// return two fixed points
				resp = make([]byte, 1+4+32)
				resp[0] = statusOK
				binary.LittleEndian.PutUint32(resp[1:], 2)
				binary.LittleEndian.PutUint64(resp[5:], 1000)
				binary.LittleEndian.PutUint64(resp[13:], math.Float64bits(1.5))
				binary.LittleEndian.PutUint64(resp[21:], 2000)
				binary.LittleEndian.PutUint64(resp[29:], math.Float64bits(2.5))
			} else {
				resp = make([]byte, 1+1+8)
				resp[0] = statusOK
				resp[1] = 1
				binary.LittleEndian.PutUint64(resp[2:], math.Float64bits(42.0))
			}
		case opStats:
			resp = make([]byte, 1+32)
			resp[0] = statusOK
			binary.LittleEndian.PutUint64(resp[1:], 3)
		}
		var lh [4]byte
		binary.LittleEndian.PutUint32(lh[:], uint32(len(resp)))
		conn.Write(lh[:])
		conn.Write(resp)
	}
}

func TestClientRoundTrips(t *testing.T) {
	sock, stop := fakeEngine(t)
	defer stop()
	c := New("unix", sock, 2*time.Second)

	if err := c.Ping(); err != nil {
		t.Fatalf("ping: %v", err)
	}

	acc, err := c.Write([]WriteSample{{1, 1000, 1.5}, {1, 2000, 2.5}, {2, 3000, 9.0}})
	if err != nil || acc != 3 {
		t.Fatalf("write: acc=%d err=%v", acc, err)
	}

	raw, err := c.Query(1, 0, 9999, AggRaw)
	if err != nil || len(raw.Points) != 2 {
		t.Fatalf("raw query: %+v err=%v", raw, err)
	}
	if raw.Points[1].Value != 2.5 {
		t.Fatalf("decoded wrong value: %v", raw.Points[1].Value)
	}

	agg, err := c.Query(1, 0, 9999, AggSum)
	if err != nil || agg.Scalar == nil || *agg.Scalar != 42.0 {
		t.Fatalf("agg query: %+v err=%v", agg, err)
	}

	st, err := c.Stats()
	if err != nil || st.Series != 3 {
		t.Fatalf("stats: %+v err=%v", st, err)
	}
}
