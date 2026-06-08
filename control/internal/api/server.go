// Package api implements Cardinal's HTTP/JSON front door: ingest, query,
// health, and self-metrics. It applies backpressure (a bounded in-flight
// semaphore that sheds load with 429) and a per-series cardinality guard
// before any work reaches the engine.
package api

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/codejupiter/cardinal/internal/engineclient"
	"github.com/codejupiter/cardinal/internal/metrics"
)

// Engine is the subset of the engine client the API depends on. Defining it
// as an interface keeps the HTTP layer unit-testable with a fake (no real
// daemon needed in tests).
type Engine interface {
	Write(batch []engineclient.WriteSample) (uint64, error)
	Query(seriesID uint64, startMs, endMs int64, agg engineclient.Agg) (engineclient.QueryResult, error)
	Stats() (engineclient.Stats, error)
	Ping() error
}

// Config tunes the server.
type Config struct {
	MaxInflight    int // backpressure ceiling on concurrent engine calls
	MaxSeries      int // cardinality guard; 0 = unlimited
	EngineDeadline time.Duration
}

// Server wires HTTP handlers to an Engine via a Ring.
type Server struct {
	cfg    Config
	engine Engine
	reg    *metrics.Registry

	sem chan struct{} // backpressure token bucket

	mu        sync.Mutex
	seriesSet map[uint64]struct{} // observed series, for cardinality limiting

	mReqWrite, mReqQuery      *metrics.Counter
	mShed, mRejectCardinality *metrics.Counter
	mEngineErr                *metrics.Counter
	hWrite, hQuery            *metrics.Histogram
}

func New(engine Engine, reg *metrics.Registry, cfg Config) *Server {
	if cfg.MaxInflight <= 0 {
		cfg.MaxInflight = 256
	}
	s := &Server{
		cfg:       cfg,
		engine:    engine,
		reg:       reg,
		sem:       make(chan struct{}, cfg.MaxInflight),
		seriesSet: map[uint64]struct{}{},

		mReqWrite:          reg.Counter("cardinal_write_requests_total"),
		mReqQuery:          reg.Counter("cardinal_query_requests_total"),
		mShed:              reg.Counter("cardinal_load_shed_total"),
		mRejectCardinality: reg.Counter("cardinal_cardinality_rejected_total"),
		mEngineErr:         reg.Counter("cardinal_engine_errors_total"),
		hWrite:             reg.Histogram("cardinal_write_duration_seconds"),
		hQuery:             reg.Histogram("cardinal_query_duration_seconds"),
	}
	reg.Gauge("cardinal_active_series", func() float64 {
		s.mu.Lock()
		defer s.mu.Unlock()
		return float64(len(s.seriesSet))
	})
	return s
}

// Handler returns the configured http.ServeMux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/api/v1/write", s.handleWrite)
	mux.HandleFunc("/api/v1/query", s.handleQuery)
	return mux
}

// acquire takes a backpressure token; false means shed (429).
func (s *Server) acquire() bool {
	select {
	case s.sem <- struct{}{}:
		return true
	default:
		return false
	}
}
func (s *Server) release() { <-s.sem }

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	if err := s.engine.Ping(); err != nil {
		http.Error(w, "engine unreachable", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	w.Write([]byte(s.reg.Render()))
}

// --- Write ---

type writeReq struct {
	Series []struct {
		Metric  string                `json:"metric"`
		Labels  map[string]string     `json:"labels"`
		Samples []engineclient.Sample `json:"samples"`
	} `json:"series"`
}

func (s *Server) handleWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	s.mReqWrite.Inc()
	if !s.acquire() {
		s.mShed.Inc()
		http.Error(w, "overloaded", http.StatusTooManyRequests)
		return
	}
	defer s.release()
	start := time.Now()

	var req writeReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	batch := make([]engineclient.WriteSample, 0)
	for _, ts := range req.Series {
		if ts.Metric == "" {
			http.Error(w, "missing metric name", http.StatusBadRequest)
			return
		}
		id := engineclient.SeriesID(ts.Metric, ts.Labels)
		if !s.admitSeries(id) {
			s.mRejectCardinality.Inc()
			http.Error(w, "cardinality limit exceeded", http.StatusTooManyRequests)
			return
		}
		for _, smp := range ts.Samples {
			batch = append(batch, engineclient.WriteSample{SeriesID: id, TsMs: smp.TsMs, Value: smp.Value})
		}
	}

	accepted, err := s.engine.Write(batch)
	if err != nil {
		s.mEngineErr.Inc()
		http.Error(w, "engine error", http.StatusBadGateway)
		return
	}
	s.hWrite.Observe(time.Since(start).Seconds())
	writeJSON(w, map[string]any{"accepted": accepted})
}

// admitSeries enforces the cardinality guard. Returns false if a *new* series
// would exceed the limit; already-known series always pass.
func (s *Server) admitSeries(id uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seriesSet[id]; ok {
		return true
	}
	if s.cfg.MaxSeries > 0 && len(s.seriesSet) >= s.cfg.MaxSeries {
		return false
	}
	s.seriesSet[id] = struct{}{}
	return true
}

// --- Query ---

type queryReq struct {
	Metric  string            `json:"metric"`
	Labels  map[string]string `json:"labels"`
	StartMs int64             `json:"start"`
	EndMs   int64             `json:"end"`
	Agg     string            `json:"agg"`
}

func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	s.mReqQuery.Inc()
	if !s.acquire() {
		s.mShed.Inc()
		http.Error(w, "overloaded", http.StatusTooManyRequests)
		return
	}
	defer s.release()
	start := time.Now()

	var req queryReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	if req.Metric == "" {
		http.Error(w, "missing metric name", http.StatusBadRequest)
		return
	}
	agg, ok := engineclient.AggFromString(req.Agg)
	if !ok {
		http.Error(w, "unknown agg", http.StatusBadRequest)
		return
	}
	id := engineclient.SeriesID(req.Metric, req.Labels)

	res, err := s.engine.Query(id, req.StartMs, req.EndMs, agg)
	if err != nil {
		s.mEngineErr.Inc()
		http.Error(w, "engine error", http.StatusBadGateway)
		return
	}
	s.hQuery.Observe(time.Since(start).Seconds())

	out := map[string]any{"series_id": id, "agg": req.Agg}
	if agg == engineclient.AggRaw {
		out["points"] = res.Points
	} else {
		out["scalar"] = res.Scalar
	}
	writeJSON(w, out)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
