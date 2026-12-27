package benchmarks

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/metrics"
	"github.com/colingraydon/continuum/internal/metrics/metricstest"
)

// BenchmarkMetricsHTTPRequest measures the observer call the API middleware
// makes once per served request.
func BenchmarkMetricsHTTPRequest(b *testing.B) {
	m, err := metrics.New()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		m.HTTPRequest("GET", "/keys/", 200, 3*time.Millisecond)
	}
}

// BenchmarkMetricsHTTPRequestParallel is the same call from every P at once,
// the way concurrent requests make it.
func BenchmarkMetricsHTTPRequestParallel(b *testing.B) {
	m, err := metrics.New()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.HTTPRequest("GET", "/keys/", 200, 3*time.Millisecond)
		}
	})
}

// BenchmarkMetricsScrape measures one GET /metrics of a node with every
// family populated and 16 HTTP request series.
func BenchmarkMetricsScrape(b *testing.B) {
	m, err := metricstest.Populated()
	if err != nil {
		b.Fatal(err)
	}
	for _, p := range []string{"/keys/", "/nodes", "/stats", "/health"} {
		for _, s := range []int{200, 204, 404, 503} {
			m.HTTPRequest("GET", p, s, time.Millisecond)
		}
	}
	h := m.Handler()
	b.ReportAllocs()
	for b.Loop() {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		_, _ = io.Copy(io.Discard, rec.Body)
	}
}
