// Command shmbench measures ingest throughput two ways against a running
// carded: (1) the framed binary protocol over the Unix socket, and (2) the
// shared-memory SPSC ring. Both end-to-end (samples confirmed applied by the
// engine via Stats), so the comparison is apples-to-apples. Run carded with
// --no-wal to isolate transport cost from fsync cost.
package main

import (
	"flag"
	"fmt"
	"time"

	"github.com/codejupiter/cardinal/internal/engineclient"
	"github.com/codejupiter/cardinal/internal/shmring"
)

func main() {
	var (
		sock = flag.String("socket", "/tmp/bench.sock", "carded socket")
		shm  = flag.String("shm", "/dev/shm/carde.ring", "shared-memory ring path")
		n    = flag.Int("n", 1_000_000, "samples per run")
	)
	flag.Parse()

	cli := engineclient.New("unix", *sock, 10*time.Second)
	if err := cli.Ping(); err != nil {
		fmt.Println("cannot reach engine:", err)
		return
	}

	fmt.Printf("ingest benchmark — %d samples/run, end-to-end (confirmed via engine Stats)\n\n", *n)
	fmt.Printf("%-28s %14s %12s\n", "path", "samples/sec", "elapsed")
	fmt.Printf("%-28s %14s %12s\n", "----", "-----------", "-------")

	for _, batch := range []int{1, 10, 100, 1000} {
		rate, dur := benchSocket(cli, *n, batch)
		fmt.Printf("%-28s %14.0f %12s\n", fmt.Sprintf("socket (batch=%d)", batch), rate, round(dur))
	}

	rate, dur, dropped, err := benchShm(cli, *shm, *n)
	if err != nil {
		fmt.Println("shm bench skipped:", err)
		return
	}
	fmt.Printf("%-28s %14.0f %12s   (dropped=%d)\n", "shared-memory ring", rate, round(dur), dropped)
}

// waitApplied polls Stats until at least `target` total samples are visible.
func waitApplied(cli *engineclient.Client, target uint64) {
	for {
		st, err := cli.Stats()
		if err == nil && st.Samples >= target {
			return
		}
		time.Sleep(200 * time.Microsecond)
	}
}

func benchSocket(cli *engineclient.Client, n, batch int) (float64, time.Duration) {
	st0, _ := cli.Stats()
	target := st0.Samples + uint64(n)

	buf := make([]engineclient.WriteSample, 0, batch)
	ts := time.Now().UnixMilli()
	start := time.Now()
	sent := 0
	for sent < n {
		buf = buf[:0]
		for i := 0; i < batch && sent < n; i++ {
			buf = append(buf, engineclient.WriteSample{SeriesID: 1, TsMs: ts, Value: float64(sent)})
			ts++
			sent++
		}
		if _, err := cli.Write(buf); err != nil {
			fmt.Println("socket write error:", err)
			break
		}
	}
	waitApplied(cli, target) // acks already confirm, but keep parity with shm
	elapsed := time.Since(start)
	return float64(n) / elapsed.Seconds(), elapsed
}

func benchShm(cli *engineclient.Client, path string, n int) (float64, time.Duration, uint64, error) {
	ring, err := shmring.Open(path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer ring.Close()

	st0, _ := cli.Stats()
	target := st0.Samples + uint64(n)
	drop0 := ring.Dropped()

	// Produce in modest chunks; on a full ring, retry (backpressure) so we
	// measure end-to-end applied throughput, not lossy fire-and-forget.
	const chunk = 256
	recs := make([]shmring.Record, chunk)
	ts := time.Now().UnixMilli()

	start := time.Now()
	produced := 0
	for produced < n {
		m := chunk
		if n-produced < m {
			m = n - produced
		}
		for i := 0; i < m; i++ {
			recs[i] = shmring.Record{SeriesID: 1, TsMs: ts, Value: float64(produced + i)}
			ts++
		}
		off := 0
		for off < m {
			off += ring.PushBatch(recs[off:m]) // retries remaining on full
		}
		produced += m
	}
	waitApplied(cli, target)
	elapsed := time.Since(start)
	return float64(n) / elapsed.Seconds(), elapsed, ring.Dropped() - drop0, nil
}

func round(d time.Duration) time.Duration { return d.Round(time.Millisecond) }
