package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/codejupiter/cardinal/internal/engineclient"
	"github.com/codejupiter/cardinal/internal/metrics"
)

// fakeEngine implements the api.Engine interface for handler tests.
type fakeEngine struct {
	mu      sync.Mutex
	written int
	block   chan struct{} // if non-nil, Write blocks until closed (for backpressure test)
}

func (f *fakeEngine) Ping() error { return nil }
func (f *fakeEngine) Write(b []engineclient.WriteSample) (uint64, error) {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	f.written += len(b)
	f.mu.Unlock()
	return uint64(len(b)), nil
}
func (f *fakeEngine) Query(id uint64, s, e int64, a engineclient.Agg) (engineclient.QueryResult, error) {
	v := 7.0
	return engineclient.QueryResult{Scalar: &v}, nil
}
func (f *fakeEngine) Stats() (engineclient.Stats, error) { return engineclient.Stats{}, nil }

func newTestServer(eng Engine, cfg Config) *Server {
	return New(eng, metrics.NewRegistry(), cfg)
}

func TestWriteHappyPath(t *testing.T) {
	eng := &fakeEngine{}
	s := newTestServer(eng, Config{MaxInflight: 8})
	body := `{"series":[{"metric":"cpu","labels":{"host":"a"},"samples":[{"ts":1,"value":2},{"ts":2,"value":3}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body)
	}
	var out struct{ Accepted uint64 }
	json.Unmarshal(rec.Body.Bytes(), &out)
	if out.Accepted != 2 {
		t.Fatalf("want 2 accepted, got %d", out.Accepted)
	}
}

func TestQueryScalar(t *testing.T) {
	s := newTestServer(&fakeEngine{}, Config{})
	body := `{"metric":"cpu","agg":"sum","start":0,"end":100}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), `"scalar":7`) {
		t.Fatalf("unexpected body: %s", rec.Body)
	}
}

func TestBackpressureSheds429(t *testing.T) {
	block := make(chan struct{})
	eng := &fakeEngine{block: block}
	s := newTestServer(eng, Config{MaxInflight: 1})

	// First request occupies the single in-flight slot and blocks in Write.
	started := make(chan struct{})
	go func() {
		body := `{"series":[{"metric":"m","samples":[{"ts":1,"value":1}]}]}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", strings.NewReader(body))
		rec := httptest.NewRecorder()
		close(started)
		s.Handler().ServeHTTP(rec, req)
	}()
	<-started
	// Give the goroutine a moment to acquire the semaphore.
	for i := 0; i < 1000; i++ {
		if len(s.sem) == 1 {
			break
		}
	}

	body := `{"series":[{"metric":"m2","samples":[{"ts":1,"value":1}]}]}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", strings.NewReader(body))
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("want 429 under saturation, got %d", rec.Code)
	}
	close(block)
}

func TestCardinalityLimit(t *testing.T) {
	s := newTestServer(&fakeEngine{}, Config{MaxSeries: 2})
	post := func(metric string) int {
		b := `{"series":[{"metric":"` + metric + `","samples":[{"ts":1,"value":1}]}]}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader([]byte(b)))
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	if c := post("a"); c != 200 {
		t.Fatalf("series a: %d", c)
	}
	if c := post("b"); c != 200 {
		t.Fatalf("series b: %d", c)
	}
	if c := post("c"); c != http.StatusTooManyRequests {
		t.Fatalf("series c should be rejected, got %d", c)
	}
	if c := post("a"); c != 200 {
		t.Fatalf("known series a should still pass, got %d", c)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	s := newTestServer(&fakeEngine{}, Config{})
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "cardinal_write_requests_total") {
		t.Fatalf("metrics missing expected counter:\n%s", rec.Body)
	}
}
