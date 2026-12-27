package metrics

import (
	"runtime"
	"runtime/debug"
	rtmetrics "runtime/metrics"
	"time"
)

// The go_* families, as client_golang's default Go collector (v1.25) exported
// them. Names, HELP text and types are copied from it; testdata/families.golden
// holds the result. Each go_memstats_* value is derived from runtime/metrics
// the way client_golang's memStatsFromRM derives it.

// runtime/metrics names the go_memstats_* families are derived from.
const (
	rmTinyAllocs    = "/gc/heap/tiny/allocs:objects"
	rmAllocsObjects = "/gc/heap/allocs:objects"
	rmFreesObjects  = "/gc/heap/frees:objects"
	rmAllocsBytes   = "/gc/heap/allocs:bytes"
	rmHeapObjects   = "/gc/heap/objects:objects"
	rmHeapGoal      = "/gc/heap/goal:bytes"
	rmTotal         = "/memory/classes/total:bytes"
	rmHeapObjBytes  = "/memory/classes/heap/objects:bytes"
	rmHeapUnused    = "/memory/classes/heap/unused:bytes"
	rmHeapReleased  = "/memory/classes/heap/released:bytes"
	rmHeapFree      = "/memory/classes/heap/free:bytes"
	rmHeapStacks    = "/memory/classes/heap/stacks:bytes"
	rmOSStacks      = "/memory/classes/os-stacks:bytes"
	rmMSpanInuse    = "/memory/classes/metadata/mspan/inuse:bytes"
	rmMSpanFree     = "/memory/classes/metadata/mspan/free:bytes"
	rmMCacheInuse   = "/memory/classes/metadata/mcache/inuse:bytes"
	rmMCacheFree    = "/memory/classes/metadata/mcache/free:bytes"
	rmProfBuckets   = "/memory/classes/profiling/buckets:bytes"
	rmMetadataOther = "/memory/classes/metadata/other:bytes"
	rmOther         = "/memory/classes/other:bytes"
	rmGOGC          = "/gc/gogc:percent"
	rmGOMEMLIMIT    = "/gc/gomemlimit:bytes"
	rmGOMAXPROCS    = "/sched/gomaxprocs:threads"
	sourcedFrom     = " Sourced from "
)

// rmValues holds one scrape's runtime/metrics readings by name. A name the
// running Go version does not support reads zero, as in client_golang.
type rmValues map[string]float64

// sum returns a value that adds the named readings.
func sum(names ...string) func(rmValues) float64 {
	return func(v rmValues) float64 {
		var t float64
		for _, n := range names {
			t += v[n]
		}
		return t
	}
}

// memStat is one go_memstats_* family.
type memStat struct {
	desc
	kind kind
	eval func(rmValues) float64
}

var memStats = []memStat{
	{desc{"go_memstats_alloc_bytes", "Number of bytes allocated in heap and currently in use. Equals to /memory/classes/heap/objects:bytes."}, kindGauge, sum(rmHeapObjBytes)},
	{desc{"go_memstats_alloc_bytes_total", "Total number of bytes allocated in heap until now, even if released already. Equals to /gc/heap/allocs:bytes."}, kindCounter, sum(rmAllocsBytes)},
	{desc{"go_memstats_sys_bytes", "Number of bytes obtained from system. Equals to /memory/classes/total:byte."}, kindGauge, sum(rmTotal)},
	{desc{"go_memstats_mallocs_total", "Total number of heap objects allocated, both live and gc-ed. Semantically a counter version for go_memstats_heap_objects gauge. Equals to /gc/heap/allocs:objects + /gc/heap/tiny/allocs:objects."}, kindCounter, sum(rmAllocsObjects, rmTinyAllocs)},
	{desc{"go_memstats_frees_total", "Total number of heap objects frees. Equals to /gc/heap/frees:objects + /gc/heap/tiny/allocs:objects."}, kindCounter, sum(rmFreesObjects, rmTinyAllocs)},
	{desc{"go_memstats_heap_alloc_bytes", "Number of heap bytes allocated and currently in use, same as go_memstats_alloc_bytes. Equals to /memory/classes/heap/objects:bytes."}, kindGauge, sum(rmHeapObjBytes)},
	{desc{"go_memstats_heap_sys_bytes", "Number of heap bytes obtained from system. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes + /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes."}, kindGauge, sum(rmHeapObjBytes, rmHeapUnused, rmHeapReleased, rmHeapFree)},
	{desc{"go_memstats_heap_idle_bytes", "Number of heap bytes waiting to be used. Equals to /memory/classes/heap/released:bytes + /memory/classes/heap/free:bytes."}, kindGauge, sum(rmHeapReleased, rmHeapFree)},
	{desc{"go_memstats_heap_inuse_bytes", "Number of heap bytes that are in use. Equals to /memory/classes/heap/objects:bytes + /memory/classes/heap/unused:bytes"}, kindGauge, sum(rmHeapObjBytes, rmHeapUnused)},
	{desc{"go_memstats_heap_released_bytes", "Number of heap bytes released to OS. Equals to /memory/classes/heap/released:bytes."}, kindGauge, sum(rmHeapReleased)},
	{desc{"go_memstats_heap_objects", "Number of currently allocated objects. Equals to /gc/heap/objects:objects."}, kindGauge, sum(rmHeapObjects)},
	{desc{"go_memstats_stack_inuse_bytes", "Number of bytes obtained from system for stack allocator in non-CGO environments. Equals to /memory/classes/heap/stacks:bytes."}, kindGauge, sum(rmHeapStacks)},
	{desc{"go_memstats_stack_sys_bytes", "Number of bytes obtained from system for stack allocator. Equals to /memory/classes/heap/stacks:bytes + /memory/classes/os-stacks:bytes."}, kindGauge, sum(rmHeapStacks, rmOSStacks)},
	{desc{"go_memstats_mspan_inuse_bytes", "Number of bytes in use by mspan structures. Equals to /memory/classes/metadata/mspan/inuse:bytes."}, kindGauge, sum(rmMSpanInuse)},
	{desc{"go_memstats_mspan_sys_bytes", "Number of bytes used for mspan structures obtained from system. Equals to /memory/classes/metadata/mspan/inuse:bytes + /memory/classes/metadata/mspan/free:bytes."}, kindGauge, sum(rmMSpanInuse, rmMSpanFree)},
	{desc{"go_memstats_mcache_inuse_bytes", "Number of bytes in use by mcache structures. Equals to /memory/classes/metadata/mcache/inuse:bytes."}, kindGauge, sum(rmMCacheInuse)},
	{desc{"go_memstats_mcache_sys_bytes", "Number of bytes used for mcache structures obtained from system. Equals to /memory/classes/metadata/mcache/inuse:bytes + /memory/classes/metadata/mcache/free:bytes."}, kindGauge, sum(rmMCacheInuse, rmMCacheFree)},
	{desc{"go_memstats_buck_hash_sys_bytes", "Number of bytes used by the profiling bucket hash table. Equals to /memory/classes/profiling/buckets:bytes."}, kindGauge, sum(rmProfBuckets)},
	{desc{"go_memstats_gc_sys_bytes", "Number of bytes used for garbage collection system metadata. Equals to /memory/classes/metadata/other:bytes."}, kindGauge, sum(rmMetadataOther)},
	{desc{"go_memstats_other_sys_bytes", "Number of bytes used for other system allocations. Equals to /memory/classes/other:bytes."}, kindGauge, sum(rmOther)},
	{desc{"go_memstats_next_gc_bytes", "Number of heap bytes when next garbage collection will take place. Equals to /gc/heap/goal:bytes."}, kindGauge, sum(rmHeapGoal)},
}

// exposedRM are the runtime/metrics client_golang exported under their own
// names by default. Their HELP is the runtime's description of the metric
// plus where it came from, so it is built from runtime/metrics.All().
var exposedRM = []struct{ rm, name string }{
	{rmGOGC, "go_gc_gogc_percent"},
	{rmGOMEMLIMIT, "go_gc_gomemlimit_bytes"},
	{rmGOMAXPROCS, "go_sched_gomaxprocs_threads"},
}

// rmNames lists every runtime/metrics name read per scrape.
var rmNames = []string{
	rmTinyAllocs, rmAllocsObjects, rmFreesObjects, rmAllocsBytes, rmHeapObjects, rmHeapGoal,
	rmTotal, rmHeapObjBytes, rmHeapUnused, rmHeapReleased, rmHeapFree, rmHeapStacks, rmOSStacks,
	rmMSpanInuse, rmMSpanFree, rmMCacheInuse, rmMCacheFree, rmProfBuckets, rmMetadataOther, rmOther,
	rmGOGC, rmGOMEMLIMIT, rmGOMAXPROCS,
}

var (
	descGoroutines = desc{"go_goroutines", "Number of goroutines that currently exist."}
	descThreads    = desc{"go_threads", "Number of OS threads created."}
	descGCDuration = desc{"go_gc_duration_seconds", "A summary of the wall-time pause (stop-the-world) duration in garbage collection cycles."}
	descLastGC     = desc{"go_memstats_last_gc_time_seconds", "Number of seconds since 1970 of last garbage collection."}
	descGoInfo     = desc{"go_info", "Information about the Go environment."}
)

// exposedFamily is one runtime/metrics value exported under its own name.
type exposedFamily struct {
	desc
	rm   string
	kind kind
}

// exposedFamilies resolves exposedRM against the running Go version's
// runtime/metrics. One it does not know is left out, as client_golang did.
func exposedFamilies() []exposedFamily {
	var out []exposedFamily
	for _, d := range rtmetrics.All() {
		for _, e := range exposedRM {
			if d.Name != e.rm {
				continue
			}
			k := kindGauge
			if d.Cumulative {
				k = kindCounter
			}
			out = append(out, exposedFamily{desc{e.name, d.Description + sourcedFrom + d.Name + "."}, e.rm, k})
		}
	}
	return out
}

// goCollector exports the go_* families. runtime/metrics is read once per
// scrape, so every go_memstats_* value comes from the same snapshot.
func goCollector() collector {
	exposed := exposedFamilies()
	names := []string{descGoroutines.name, descThreads.name, descGCDuration.name, descLastGC.name, descGoInfo.name}
	for _, s := range memStats {
		names = append(names, s.name)
	}
	for _, e := range exposed {
		names = append(names, e.name)
	}
	return collector{names: names, collect: func(add func(family)) {
		collectGoBase(add)
		v := readRuntimeMetrics()
		for _, s := range memStats {
			add(family{name: s.name, help: s.help, kind: s.kind, samples: []sample{{value: s.eval(v)}}})
		}
		for _, e := range exposed {
			add(family{name: e.name, help: e.help, kind: e.kind, samples: []sample{{value: v[e.rm]}}})
		}
	}}
}

// collectGoBase exports the families that come from runtime and runtime/debug
// rather than runtime/metrics.
func collectGoBase(add func(family)) {
	gauge := func(d desc, v float64, labels ...label) {
		add(family{name: d.name, help: d.help, kind: kindGauge, samples: []sample{{labels: labels, value: v}}})
	}
	gauge(descGoroutines, float64(runtime.NumGoroutine()))
	threads, _ := runtime.ThreadCreateProfile(nil)
	gauge(descThreads, float64(threads))

	st := debug.GCStats{PauseQuantiles: make([]time.Duration, 5)}
	debug.ReadGCStats(&st)
	gc := family{name: descGCDuration.name, help: descGCDuration.help, kind: kindSummary}
	for i, q := range st.PauseQuantiles {
		gc.samples = append(gc.samples, sample{
			labels: []label{{"quantile", formatFloat(float64(i) / float64(len(st.PauseQuantiles)-1))}},
			value:  q.Seconds(),
		})
	}
	gc.samples = append(gc.samples,
		sample{suffix: "_sum", value: st.PauseTotal.Seconds()},
		sample{suffix: "_count", value: float64(st.NumGC)},
	)
	add(gc)
	gauge(descLastGC, float64(st.LastGC.UnixNano())/1e9)
	gauge(descGoInfo, 1, label{"version", runtime.Version()})
}

// readRuntimeMetrics reads every name in rmNames once.
func readRuntimeMetrics() rmValues {
	samples := make([]rtmetrics.Sample, len(rmNames))
	for i, n := range rmNames {
		samples[i].Name = n
	}
	rtmetrics.Read(samples)
	v := make(rmValues, len(samples))
	for _, s := range samples {
		switch s.Value.Kind() {
		case rtmetrics.KindUint64:
			v[s.Name] = float64(s.Value.Uint64())
		case rtmetrics.KindFloat64:
			v[s.Name] = s.Value.Float64()
		default: // KindBad: not supported by this Go version; reads zero
		}
	}
	return v
}
