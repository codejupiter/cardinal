// Command cardinal is the control-plane API server / cluster coordinator. It
// connects to one or more carded engine nodes and serves the HTTP/JSON API
// plus self-metrics.
//
// Single node:
//
//	cardinal --engine /tmp/carde.sock
//
// Cluster (replication + sharding):
//
//	cardinal --peer node-0=/tmp/c0.sock --peer node-1=/tmp/c1.sock \
//	         --peer node-2=/tmp/c2.sock --rf 2 --write-quorum 2 --read-consistency quorum
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/codejupiter/cardinal/internal/api"
	"github.com/codejupiter/cardinal/internal/cluster"
	"github.com/codejupiter/cardinal/internal/metrics"
)

// peerList is a repeatable --peer name=addr flag.
type peerList []cluster.Peer

func (p *peerList) String() string { return fmt.Sprintf("%v", []cluster.Peer(*p)) }
func (p *peerList) Set(v string) error {
	i := strings.IndexByte(v, '=')
	if i <= 0 {
		return fmt.Errorf("peer must be name=addr, got %q", v)
	}
	*p = append(*p, cluster.Peer{Node: strings.TrimSpace(v[:i]), Addr: strings.TrimSpace(v[i+1:])})
	return nil
}

func main() {
	var (
		listen      = flag.String("listen", ":8080", "HTTP listen address")
		engineSock  = flag.String("engine", "", "single-node carded socket path (shorthand for one peer)")
		rf          = flag.Int("rf", 0, "replication factor (0 = auto: min(peers,3))")
		writeQuorum = flag.Int("write-quorum", 0, "acks required per write (0 = RF/2+1)")
		readConsis  = flag.String("read-consistency", "one", "read consistency: one|quorum")
		maxInflight = flag.Int("max-inflight", 256, "backpressure ceiling")
		maxSeries   = flag.Int("max-series", 0, "active-series cardinality limit (0=unlimited)")
	)
	var peers peerList
	flag.Var(&peers, "peer", "engine peer as name=addr (repeatable)")
	flag.Parse()

	if len(peers) == 0 {
		sock := *engineSock
		if sock == "" {
			sock = "/tmp/carde.sock"
		}
		peers = peerList{{Node: "node-0", Addr: sock}}
	}

	read := cluster.One
	if strings.EqualFold(*readConsis, "quorum") {
		read = cluster.Quorum
	}

	clus, err := cluster.New([]cluster.Peer(peers), cluster.Config{
		ReplicationFactor: *rf,
		WriteQuorum:       *writeQuorum,
		Read:              read,
		DialTimeout:       5 * time.Second,
	})
	if err != nil {
		log.Fatalf("cardinal: %v", err)
	}

	// Wait briefly for engines to come up (compose ordering).
	for i := 0; i < 50; i++ {
		if err := clus.Ping(); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	reg := metrics.NewRegistry()
	reg.Gauge("carde_series", func() float64 { st, _ := clus.Stats(); return float64(st.Series) })
	reg.Gauge("carde_samples", func() float64 { st, _ := clus.Stats(); return float64(st.Samples) })
	reg.Gauge("carde_chunks", func() float64 { st, _ := clus.Stats(); return float64(st.Chunks) })
	reg.Gauge("carde_chunk_bytes", func() float64 { st, _ := clus.Stats(); return float64(st.ChunkBytes) })
	reg.Gauge("cardinal_cluster_nodes", func() float64 { return float64(len(clus.Nodes())) })

	srv := api.New(clus, reg, api.Config{
		MaxInflight: *maxInflight,
		MaxSeries:   *maxSeries,
	})

	httpSrv := &http.Server{Addr: *listen, Handler: srv.Handler()}
	go func() {
		log.Printf("cardinal: listening on %s, nodes=%v read=%s", *listen, clus.Nodes(), *readConsis)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("cardinal: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpSrv.Shutdown(ctx)
	log.Printf("cardinal: shut down")
}
