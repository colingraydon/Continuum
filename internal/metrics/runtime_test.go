package metrics

import (
	"runtime"
	rtmetrics "runtime/metrics"
	"testing"
)

// TestRuntimeMetricNamesExist fails when a Go upgrade drops or renames a
// runtime/metrics name the go_* families read. Without it the family would
// quietly read zero (or, for the exposed ones, disappear).
func TestRuntimeMetricNamesExist(t *testing.T) {
	known := map[string]bool{}
	for _, d := range rtmetrics.All() {
		known[d.Name] = true
	}
	for _, n := range rmNames {
		if !known[n] {
			t.Errorf("runtime/metrics has no %s", n)
		}
	}
	if got := len(exposedFamilies()); got != len(exposedRM) {
		t.Errorf("resolved %d exposed families, want %d", got, len(exposedRM))
	}
}

func TestGoCollector_OneSnapshotPerScrape(t *testing.T) {
	c := goCollector()
	got := map[string]family{}
	c.collect(func(f family) { got[f.name] = f })
	if len(got) != len(c.names) {
		t.Errorf("collected %d families, named %d", len(got), len(c.names))
	}
	value := func(name string) float64 { return got[name].samples[0].value }

	if value("go_goroutines") < 1 || value("go_sched_gomaxprocs_threads") != float64(runtime.GOMAXPROCS(0)) {
		t.Errorf("goroutines %v, gomaxprocs %v", value("go_goroutines"), value("go_sched_gomaxprocs_threads"))
	}
	// Derived values hold exactly because they come from one reading.
	if value("go_memstats_heap_sys_bytes") != value("go_memstats_heap_inuse_bytes")+value("go_memstats_heap_idle_bytes") {
		t.Error("heap_sys != heap_inuse + heap_idle")
	}
	if value("go_memstats_alloc_bytes") != value("go_memstats_heap_alloc_bytes") {
		t.Error("alloc_bytes != heap_alloc_bytes")
	}
	if l := got["go_info"].samples[0].labels; len(l) != 1 || l[0] != (label{"version", runtime.Version()}) {
		t.Errorf("go_info labels = %v", l)
	}
	gc := got["go_gc_duration_seconds"]
	if gc.kind != kindSummary || len(gc.samples) != 7 || gc.samples[1].labels[0].value != "0.25" {
		t.Errorf("go_gc_duration_seconds = %+v", gc)
	}
}
