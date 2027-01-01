package metrics

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/sstable"
)

func mustNew(t *testing.T) *Metrics {
	t.Helper()
	m, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return m
}

// scrape returns m's exposition as GET /metrics serves it.
func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics: %d", rec.Code)
	}
	return rec.Body.String()
}

// sampleValue returns the value of the sample line for series (a metric name
// with its labels, exactly as exposed), and whether it is present.
func sampleValue(t *testing.T, body, series string) (float64, bool) {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatalf("%s: value %q: %v", series, v, err)
			}
			return f, true
		}
	}
	return 0, false
}

// assertSamples scrapes m once and checks each series' value.
func assertSamples(t *testing.T, m *Metrics, want map[string]float64) {
	t.Helper()
	body := scrape(t, m)
	for series, w := range want {
		got, ok := sampleValue(t, body, series)
		if !ok {
			t.Errorf("%s is missing from the exposition", series)
		} else if got != w {
			t.Errorf("%s = %v, want %v", series, got, w)
		}
	}
}

// seriesCount counts the sample lines of the family name: its own series, not
// the _bucket, _sum and _count lines of a histogram.
func seriesCount(body, name string) int {
	n := 0
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, name+"{") || strings.HasPrefix(line, name+" ") {
			n++
		}
	}
	return n
}

func TestHTTPRequestAndKeyLookup(t *testing.T) {
	m := mustNew(t)

	m.HTTPRequest("GET", "/keys/", 200, 4*time.Millisecond)
	m.HTTPRequest("GET", "/keys/", 200, 20*time.Millisecond)
	m.HTTPRequest("PUT", "/keys/", 503, time.Millisecond)
	m.KeyLookup()

	assertSamples(t, m, map[string]float64{
		`continuum_http_requests_total{method="GET",path="/keys/",status="200"}`:                2,
		`continuum_http_requests_total{method="PUT",path="/keys/",status="503"}`:                1,
		`continuum_http_request_duration_seconds_bucket{method="GET",path="/keys/",le="0.005"}`: 1,
		`continuum_http_request_duration_seconds_bucket{method="GET",path="/keys/",le="0.025"}`: 2,
		`continuum_http_request_duration_seconds_bucket{method="GET",path="/keys/",le="+Inf"}`:  2,
		`continuum_http_request_duration_seconds_sum{method="GET",path="/keys/"}`:               0.024,
		`continuum_http_request_duration_seconds_count{method="GET",path="/keys/"}`:             2,
		`continuum_http_request_duration_seconds_count{method="PUT",path="/keys/"}`:             1,
		`continuum_ring_key_lookups_total`:                                                      1,
	})
}

func TestRegisterCluster_ReadsStatsAtScrape(t *testing.T) {
	// The bug this replaces: health and variance gauges were set only inside
	// GET /stats, so they went stale on a node nobody polled.
	m := mustNew(t)
	st := ring.RingStats{TotalNodes: 3, TotalVNodes: 450, HealthyNodes: 3, Variance: 0.5}
	if err := m.RegisterCluster(func() ring.RingStats { return st }); err != nil {
		t.Fatal(err)
	}
	health := func(healthy, suspect, leaving, dead float64) map[string]float64 {
		return map[string]float64{
			"continuum_ring_healthy_nodes": healthy,
			"continuum_ring_suspect_nodes": suspect,
			"continuum_ring_leaving_nodes": leaving,
			"continuum_ring_dead_nodes":    dead,
		}
	}
	assertSamples(t, m, health(3, 0, 0, 0))

	// Act: membership changes with no /stats call in between.
	st.HealthyNodes, st.SuspectNodes, st.LeavingNodes, st.DeadNodes = 1, 1, 1, 1

	assertSamples(t, m, health(1, 1, 1, 1))
	assertSamples(t, m, map[string]float64{
		"continuum_ring_node_count":            3,
		"continuum_ring_vnode_count":           450,
		"continuum_ring_distribution_variance": 0.5,
	})
}

func TestRegisterBlockCache_ReadsStatsAtScrape(t *testing.T) {
	m := mustNew(t)
	st := sstable.CacheStats{Hits: 3, Misses: 2, Bytes: 128, Entries: 1}
	if err := m.RegisterBlockCache(func() sstable.CacheStats { return st }); err != nil {
		t.Fatal(err)
	}
	assertSamples(t, m, map[string]float64{
		"continuum_block_cache_bytes":        128,
		"continuum_block_cache_entries":      1,
		"continuum_block_cache_hits_total":   3,
		"continuum_block_cache_misses_total": 2,
	})
	st.Hits = 10
	assertSamples(t, m, map[string]float64{"continuum_block_cache_hits_total": 10})
}

func TestNew_InstancesAreIndependent(t *testing.T) {
	// Two nodes in one process (the simulation and in-process api tests) used
	// to share global series, and registering twice panicked.
	a, b := mustNew(t), mustNew(t)
	stats := func() ring.RingStats { return ring.RingStats{} }
	for _, m := range []*Metrics{a, b} {
		if err := m.RegisterCluster(stats); err != nil {
			t.Fatalf("RegisterCluster: %v", err)
		}
		if err := m.RegisterBlockCache(func() sstable.CacheStats { return sstable.CacheStats{} }); err != nil {
			t.Fatalf("RegisterBlockCache: %v", err)
		}
	}
	a.HTTPRequest("GET", "/nodes", 200, time.Millisecond)
	if n := seriesCount(scrape(t, b), "continuum_http_requests_total"); n != 0 {
		t.Errorf("b has %d request series, want 0: it saw a's request", n)
	}
	// A second registration on the same instance is an error, not a panic.
	if err := a.RegisterCluster(stats); err == nil {
		t.Error("duplicate RegisterCluster returned nil, want an error")
	}
}

// textFormat is the exposition format promhttp negotiated for every scraper
// we have: text 0.0.4, with the name-escaping scheme the scraper asked for
// (underscores when it names none). A Prometheus 3 server fails a scrape whose
// content type is missing or invalid, so the header is part of the contract.
const textFormat = "text/plain; version=0.0.4; charset=utf-8; escaping="

// prometheus3Accept is the Accept header a Prometheus 3 server sends by
// default.
const prometheus3Accept = "application/openmetrics-text;version=1.0.0;escaping=allow-utf-8;q=0.5," +
	"application/openmetrics-text;version=0.0.1;q=0.4,text/plain;version=1.0.0;escaping=allow-utf-8;q=0.3," +
	"text/plain;version=0.0.4;q=0.2,*/*;q=0.1"

// negotiation is one scrape request and the headers it must be answered with.
type negotiation struct {
	name, accept, acceptEncoding string
	wantEscaping, wantEncoding   string
}

func TestHandler_ServesTextExposition(t *testing.T) {
	m := mustNew(t)
	m.HTTPRequest("GET", "/health", 200, time.Millisecond)
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	for _, c := range []negotiation{
		{name: "bare request", wantEscaping: "underscores"},
		{name: "prometheus 3", accept: prometheus3Accept, wantEscaping: "allow-utf-8"},
		{name: "prometheus 3 gzip", accept: prometheus3Accept, acceptEncoding: "gzip", wantEscaping: "allow-utf-8", wantEncoding: "gzip"},
		{name: "text with escaping", accept: "text/plain;version=0.0.4;escaping=dots", wantEscaping: "dots"},
		{name: "unknown escaping ignored", accept: "text/plain;escaping=bogus", wantEscaping: "underscores"},
		{name: "gzip preferred", acceptEncoding: "deflate, gzip;q=0.5", wantEscaping: "underscores", wantEncoding: "gzip"},
		{name: "gzip refused", acceptEncoding: "gzip;q=0", wantEscaping: "underscores"},
		{name: "identity preferred", acceptEncoding: "identity, gzip;q=0.9", wantEscaping: "underscores"},
		{name: "any encoding", acceptEncoding: "*", wantEscaping: "underscores"},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := get(t, srv.URL, c)
			for _, want := range []string{
				"# TYPE continuum_http_requests_total counter\n",
				`continuum_http_requests_total{method="GET",path="/health",status="200"} 1` + "\n",
				"go_goroutines", // runtime collector, formerly from the global registry
			} {
				if !strings.Contains(body, want) {
					t.Errorf("exposition is missing %q", want)
				}
			}
		})
	}
}

// get fetches url with c's request headers, checks the content type and
// encoding of the answer, and returns the decoded body.
func get(t *testing.T, url string, c negotiation) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.accept != "" {
		req.Header.Set("Accept", c.accept)
	}
	// Set explicitly so the transport neither adds gzip nor undoes it.
	req.Header.Set("Accept-Encoding", c.acceptEncoding)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got, want := resp.Header.Get("Content-Type"), textFormat+c.wantEscaping; got != want {
		t.Errorf("Content-Type = %q, want %q", got, want)
	}
	if got := resp.Header.Get("Content-Encoding"); got != c.wantEncoding {
		t.Errorf("Content-Encoding = %q, want %q", got, c.wantEncoding)
	}
	var r io.Reader = resp.Body
	if c.wantEncoding == "gzip" {
		gz, err := gzip.NewReader(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		r = gz
	}
	body, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestRegisterHints_ReadsAtScrape(t *testing.T) {
	m := mustNew(t)
	pending := map[string]int{"n2": 3}
	lost := map[string]int{"n3": 7}
	if err := m.RegisterHints(func() map[string]int { return pending }, func() map[string]int { return lost }); err != nil {
		t.Fatal(err)
	}
	assertSamples(t, m, map[string]float64{
		`continuum_hints_lost_total{node="n3"}`: 7,
		`continuum_hints_pending{node="n2"}`:    3,
	})

	// Delivered hints disappear from pending on the next scrape.
	pending = map[string]int{}
	if n := seriesCount(scrape(t, m), "continuum_hints_pending"); n != 0 {
		t.Errorf("pending series after delivery = %d, want 0", n)
	}
}

func TestAntiEntropyEvents(t *testing.T) {
	m := mustNew(t)

	m.VnodeSynced("in_sync", 0)
	m.VnodeSynced("repaired", 4)
	m.VnodeSynced("repaired", 1)
	m.TombstonesPurged(3)

	assertSamples(t, m, map[string]float64{
		`continuum_antientropy_vnode_syncs_total{result="repaired"}`: 2,
		`continuum_antientropy_vnode_syncs_total{result="in_sync"}`:  1,
		"continuum_antientropy_keys_pushed_total":                    5,
		"continuum_antientropy_tombstones_purged_total":              3,
	})
}

func TestWALEvents(t *testing.T) {
	m := mustNew(t)

	m.WALAppended(20)
	m.WALAppended(30)
	m.WALFsynced(2, 3*time.Millisecond)
	m.WALRotated()

	assertSamples(t, m, map[string]float64{
		"continuum_wal_appends_total":                       2,
		"continuum_wal_append_bytes_total":                  50,
		"continuum_wal_segment_rotations_total":             1,
		"continuum_wal_fsync_duration_seconds_count":        1,
		"continuum_wal_fsync_duration_seconds_sum":          0.003,
		"continuum_wal_group_commit_records_count":          1,
		"continuum_wal_group_commit_records_sum":            2,
		`continuum_wal_group_commit_records_bucket{le="1"}`: 0,
		`continuum_wal_group_commit_records_bucket{le="2"}`: 1,
	})
}

func TestStoreEvents(t *testing.T) {
	m := mustNew(t)
	tables := 3
	if err := m.RegisterTables(func() int { return tables }); err != nil {
		t.Fatal(err)
	}

	m.Flushed(4096, 10*time.Millisecond)
	m.Compacted(4, 1, 2, 50*time.Millisecond)
	m.Compacted(2, 0, 5, 50*time.Millisecond)
	tables = 5

	assertSamples(t, m, map[string]float64{
		"continuum_flush_duration_seconds_count":        1,
		"continuum_flush_duration_seconds_sum":          0.01,
		"continuum_compaction_duration_seconds_count":   2,
		"continuum_compaction_duration_seconds_sum":     0.1,
		"continuum_flush_bytes_total":                   4096,
		"continuum_compaction_tables_in_total":          6,
		"continuum_compaction_tables_out_total":         1,
		"continuum_compaction_tombstones_dropped_total": 7,
		"continuum_store_tables":                        5,
	})
}
