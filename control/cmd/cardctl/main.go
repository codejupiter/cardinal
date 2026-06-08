// Command cardctl is the admin/query CLI. It talks to a cardinal server over
// HTTP. Subcommands: write, query, status, bench.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "write":
		cmdWrite(os.Args[2:])
	case "query":
		cmdQuery(os.Args[2:])
	case "status":
		cmdStatus(os.Args[2:])
	case "bench":
		cmdBench(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `cardctl <command> [flags]
  write   --addr URL --metric NAME --value V [--ts MS]
  query   --addr URL --metric NAME [--agg sum|avg|...] [--start MS --end MS]
  status  --addr URL
  bench   --addr URL --metric NAME --n COUNT`)
	os.Exit(2)
}

func cmdWrite(args []string) {
	fs := flag.NewFlagSet("write", flag.ExitOnError)
	addr := fs.String("addr", "http://localhost:8080", "server URL")
	metric := fs.String("metric", "", "metric name")
	value := fs.Float64("value", 0, "sample value")
	ts := fs.Int64("ts", time.Now().UnixMilli(), "timestamp ms")
	fs.Parse(args)
	body := map[string]any{"series": []any{map[string]any{
		"metric": *metric, "samples": []any{map[string]any{"ts": *ts, "value": *value}},
	}}}
	post(*addr+"/api/v1/write", body)
}

func cmdQuery(args []string) {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	addr := fs.String("addr", "http://localhost:8080", "server URL")
	metric := fs.String("metric", "", "metric name")
	agg := fs.String("agg", "raw", "aggregation")
	start := fs.Int64("start", 0, "start ms")
	end := fs.Int64("end", math.MaxInt64/2, "end ms")
	fs.Parse(args)
	body := map[string]any{"metric": *metric, "agg": *agg, "start": *start, "end": *end}
	post(*addr+"/api/v1/query", body)
}

func cmdStatus(args []string) {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	addr := fs.String("addr", "http://localhost:8080", "server URL")
	fs.Parse(args)
	resp, err := http.Get(*addr + "/metrics")
	check(err)
	defer resp.Body.Close()
	io.Copy(os.Stdout, resp.Body)
}

func cmdBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	addr := fs.String("addr", "http://localhost:8080", "server URL")
	metric := fs.String("metric", "bench_metric", "metric name")
	n := fs.Int("n", 10000, "samples to write")
	fs.Parse(args)

	ts := time.Now().UnixMilli()
	v := 100.0
	samples := make([]any, 0, *n)
	for i := 0; i < *n; i++ {
		v += rand.NormFloat64()
		samples = append(samples, map[string]any{"ts": ts, "value": v})
		ts += 15000
	}
	body := map[string]any{"series": []any{map[string]any{"metric": *metric, "samples": samples}}}

	t0 := time.Now()
	post(*addr+"/api/v1/write", body)
	dt := time.Since(t0).Seconds()
	fmt.Printf("wrote %d samples in %.3fs (%.0f samples/s)\n", *n, dt, float64(*n)/dt)
}

func post(url string, body any) {
	buf, _ := json.Marshal(body)
	resp, err := http.Post(url, "application/json", bytes.NewReader(buf))
	check(err)
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "HTTP %d: %s", resp.StatusCode, out)
		os.Exit(1)
	}
	os.Stdout.Write(out)
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
