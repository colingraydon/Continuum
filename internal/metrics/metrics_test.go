package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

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

func TestHTTPRequestAndKeyLookup(t *testing.T) {
	m := mustNew(t)

	m.HTTPRequest("GET", "/keys/", 200, 5*time.Millisecond)
	m.HTTPRequest("GET", "/keys/", 200, time.Millisecond)
	m.HTTPRequest("PUT", "/keys/", 503, time.Millisecond)
	m.KeyLookup()

	if got := testutil.ToFloat64(m.httpRequests.WithLabelValues("GET", "/keys/", "200")); got != 2 {
		t.Errorf("GET /keys/ 200 = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.httpRequests.WithLabelValues("PUT", "/keys/", "503")); got != 1 {
		t.Errorf("PUT /keys/ 503 = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(m.httpDuration); n != 2 {
		t.Errorf("duration series = %d, want 2 (one per method and route)", n)
	}
	if got := testutil.ToFloat64(m.ringKeyLookups); got != 1 {
		t.Errorf("key lookups = %v, want 1", got)
	}
}

func TestRegisterCluster_ReadsStatsAtScrape(t *testing.T) {
	// The bug this replaces: health and variance gauges were set only inside
	// GET /stats, so they went stale on a node nobody polled.
	m := mustNew(t)
	st := ring.RingStats{TotalNodes: 3, TotalVNodes: 450, HealthyNodes: 3, Variance: 0.5}
	if err := m.RegisterCluster(func() ring.RingStats { return st }); err != nil {
		t.Fatal(err)
	}
	want := func(healthy, suspect, dead int) string {
		return `
		# HELP continuum_ring_dead_nodes Current number of dead nodes in the ring
		# TYPE continuum_ring_dead_nodes gauge
		continuum_ring_dead_nodes ` + strconv.Itoa(dead) + `
		# HELP continuum_ring_healthy_nodes Current number of healthy nodes in the ring
		# TYPE continuum_ring_healthy_nodes gauge
		continuum_ring_healthy_nodes ` + strconv.Itoa(healthy) + `
		# HELP continuum_ring_suspect_nodes Current number of suspect nodes in the ring
		# TYPE continuum_ring_suspect_nodes gauge
		continuum_ring_suspect_nodes ` + strconv.Itoa(suspect) + `
		`
	}
	names := []string{"continuum_ring_healthy_nodes", "continuum_ring_suspect_nodes", "continuum_ring_dead_nodes"}
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(want(3, 0, 0)), names...); err != nil {
		t.Errorf("first scrape: %v", err)
	}

	// Act: membership changes with no /stats call in between.
	st.HealthyNodes, st.SuspectNodes, st.DeadNodes = 1, 1, 1

	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(want(1, 1, 1)), names...); err != nil {
		t.Errorf("second scrape did not see the change: %v", err)
	}
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(`
		# HELP continuum_ring_node_count Current number of physical nodes in the ring
		# TYPE continuum_ring_node_count gauge
		continuum_ring_node_count 3
		# HELP continuum_ring_vnode_count Current number of virtual nodes in the ring
		# TYPE continuum_ring_vnode_count gauge
		continuum_ring_vnode_count 450
		# HELP continuum_ring_distribution_variance Current variance of key distribution across nodes
		# TYPE continuum_ring_distribution_variance gauge
		continuum_ring_distribution_variance 0.5
	`), "continuum_ring_node_count", "continuum_ring_vnode_count", "continuum_ring_distribution_variance"); err != nil {
		t.Errorf("ring size gauges: %v", err)
	}
}

func TestRegisterBlockCache_ReadsStatsAtScrape(t *testing.T) {
	m := mustNew(t)
	st := sstable.CacheStats{Hits: 3, Misses: 2, Bytes: 128, Entries: 1}
	if err := m.RegisterBlockCache(func() sstable.CacheStats { return st }); err != nil {
		t.Fatal(err)
	}
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(`
		# HELP continuum_block_cache_bytes Bytes of decompressed blocks currently held by the block cache, including per-entry overhead
		# TYPE continuum_block_cache_bytes gauge
		continuum_block_cache_bytes 128
		# HELP continuum_block_cache_entries Number of blocks currently held by the block cache
		# TYPE continuum_block_cache_entries gauge
		continuum_block_cache_entries 1
		# HELP continuum_block_cache_hits_total Total SSTable block cache hits
		# TYPE continuum_block_cache_hits_total counter
		continuum_block_cache_hits_total 3
		# HELP continuum_block_cache_misses_total Total SSTable block cache misses
		# TYPE continuum_block_cache_misses_total counter
		continuum_block_cache_misses_total 2
	`), "continuum_block_cache_bytes", "continuum_block_cache_entries", "continuum_block_cache_hits_total", "continuum_block_cache_misses_total"); err != nil {
		t.Errorf("block cache metrics: %v", err)
	}
	st.Hits = 10
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(`
		# HELP continuum_block_cache_hits_total Total SSTable block cache hits
		# TYPE continuum_block_cache_hits_total counter
		continuum_block_cache_hits_total 10
	`), "continuum_block_cache_hits_total"); err != nil {
		t.Errorf("hits after update: %v", err)
	}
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
	if got := testutil.ToFloat64(b.httpRequests.WithLabelValues("GET", "/nodes", "200")); got != 0 {
		t.Errorf("b saw a's request: %v", got)
	}
	// A second registration on the same instance is an error, not a panic.
	if err := a.RegisterCluster(stats); err == nil {
		t.Error("duplicate RegisterCluster returned nil, want an error")
	}
}

func TestHandler_ServesTextExposition(t *testing.T) {
	m := mustNew(t)
	m.HTTPRequest("GET", "/health", 200, time.Millisecond)
	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	for _, want := range []string{
		`continuum_http_requests_total{method="GET",path="/health",status="200"} 1`,
		"go_goroutines", // runtime collector, formerly from the global registry
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("exposition is missing %q", want)
		}
	}
}

func TestRegisterHints_ReadsAtScrape(t *testing.T) {
	m := mustNew(t)
	pending := map[string]int{"n2": 3}
	lost := map[string]int{"n3": 7}
	if err := m.RegisterHints(func() map[string]int { return pending }, func() map[string]int { return lost }); err != nil {
		t.Fatal(err)
	}
	want := `
		# HELP continuum_hints_lost_total Hints for a target node dropped undelivered (cap eviction or TTL expiry)
		# TYPE continuum_hints_lost_total counter
		continuum_hints_lost_total{node="n3"} 7
		# HELP continuum_hints_pending Hints buffered for a target node, awaiting delivery
		# TYPE continuum_hints_pending gauge
		continuum_hints_pending{node="n2"} 3
	`
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(want), "continuum_hints_pending", "continuum_hints_lost_total"); err != nil {
		t.Errorf("first scrape: %v", err)
	}

	// Delivered hints disappear from pending on the next scrape.
	pending = map[string]int{}
	if n, err := testutil.GatherAndCount(m.reg, "continuum_hints_pending"); err != nil || n != 0 {
		t.Errorf("pending series after delivery = %d (%v), want 0", n, err)
	}
}

func TestAntiEntropyEvents(t *testing.T) {
	m := mustNew(t)

	m.VnodeSynced("in_sync", 0)
	m.VnodeSynced("repaired", 4)
	m.VnodeSynced("repaired", 1)
	m.TombstonesPurged(3)

	if got := testutil.ToFloat64(m.aeVnodeSyncs.WithLabelValues("repaired")); got != 2 {
		t.Errorf("repaired syncs = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.aeVnodeSyncs.WithLabelValues("in_sync")); got != 1 {
		t.Errorf("in_sync syncs = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.aeKeysPushed); got != 5 {
		t.Errorf("keys pushed = %v, want 5", got)
	}
	if got := testutil.ToFloat64(m.aeTombstonesGCd); got != 3 {
		t.Errorf("tombstones purged = %v, want 3", got)
	}
}

func TestWALEvents(t *testing.T) {
	m := mustNew(t)

	m.WALAppended(20)
	m.WALAppended(30)
	m.WALFsynced(2, 3*time.Millisecond)
	m.WALRotated()

	if got := testutil.ToFloat64(m.walAppends); got != 2 {
		t.Errorf("appends = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.walBytes); got != 50 {
		t.Errorf("bytes = %v, want 50", got)
	}
	if got := testutil.ToFloat64(m.walRotations); got != 1 {
		t.Errorf("rotations = %v, want 1", got)
	}
	assertHistogram(t, m.walFsync, 1, 0.003)
	assertHistogram(t, m.walBatch, 1, 2)
}

// assertHistogram checks a histogram's sample count and sum.
func assertHistogram(t *testing.T, h prometheus.Histogram, count uint64, sum float64) {
	t.Helper()
	var pb dto.Metric
	if err := h.Write(&pb); err != nil {
		t.Fatal(err)
	}
	if got := pb.GetHistogram().GetSampleCount(); got != count {
		t.Errorf("sample count = %d, want %d", got, count)
	}
	if got := pb.GetHistogram().GetSampleSum(); got != sum {
		t.Errorf("sample sum = %v, want %v", got, sum)
	}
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

	assertHistogram(t, m.flushDuration, 1, 0.01)
	assertHistogram(t, m.compDuration, 2, 0.1)
	for _, c := range []struct {
		name string
		got  prometheus.Counter
		want float64
	}{
		{"flush bytes", m.flushBytes, 4096},
		{"tables in", m.compTablesIn, 6},
		{"tables out", m.compTablesOut, 1},
		{"tombstones dropped", m.compTombstones, 7},
	} {
		if got := testutil.ToFloat64(c.got); got != c.want {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
	tables = 5
	if err := testutil.GatherAndCompare(m.reg, strings.NewReader(`
		# HELP continuum_store_tables SSTables currently attached to the store
		# TYPE continuum_store_tables gauge
		continuum_store_tables 5
	`), "continuum_store_tables"); err != nil {
		t.Error(err)
	}
}
