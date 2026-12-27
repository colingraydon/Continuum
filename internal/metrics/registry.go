package metrics

import (
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// kind is a family's exposition TYPE.
type kind uint8

const (
	kindCounter kind = iota
	kindGauge
	kindHistogram
	kindSummary
)

func (k kind) String() string {
	switch k {
	case kindCounter:
		return "counter"
	case kindGauge:
		return "gauge"
	case kindHistogram:
		return "histogram"
	default:
		return "summary"
	}
}

// label is one name="value" pair of a series.
type label struct{ name, value string }

// sample is one exposition line: the family name plus suffix (such as
// "_bucket"), its labels, and its value.
type sample struct {
	suffix string
	labels []label
	value  float64
}

// family is one metric family as gathered for a scrape.
type family struct {
	name, help string
	kind       kind
	samples    []sample
}

// collector produces families at scrape time. names lists every family it
// can produce, so the registry can refuse a second collector for one name.
type collector struct {
	names   []string
	collect func(add func(family))
}

// registry holds a node's collectors. Each Metrics owns one, so two nodes in
// one process never share series.
type registry struct {
	mu         sync.Mutex
	names      map[string]bool
	collectors []collector
}

func newRegistry() *registry { return &registry{names: map[string]bool{}} }

// register adds c, or fails without adding anything if one of its family
// names is already taken.
func (r *registry) register(c collector) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, n := range c.names {
		if r.names[n] || slices.Contains(c.names[:i], n) {
			return errors.New("metrics: duplicate family " + n)
		}
	}
	for _, n := range c.names {
		r.names[n] = true
	}
	r.collectors = append(r.collectors, c)
	return nil
}

// registerAll registers each collector in order and stops at the first error.
func (r *registry) registerAll(cs ...collector) error {
	for _, c := range cs {
		if err := r.register(c); err != nil {
			return err
		}
	}
	return nil
}

// gather runs every collector and returns the families that have at least
// one sample, sorted by name. client_golang dropped empty families the same
// way: a labelled family with no series yet has no HELP or TYPE line either.
func (r *registry) gather() []family {
	r.mu.Lock()
	cs := slices.Clone(r.collectors)
	r.mu.Unlock()
	var out []family
	add := func(f family) {
		if len(f.samples) > 0 {
			out = append(out, f)
		}
	}
	for _, c := range cs {
		c.collect(add)
	}
	slices.SortFunc(out, func(a, b family) int { return strings.Compare(a.name, b.name) })
	return out
}

// desc names a family and gives its HELP text.
type desc struct{ name, help string }

// counter is a monotonically increasing count.
type counter struct{ v atomic.Uint64 }

func (c *counter) inc() { c.v.Add(1) }

// add adds n. Counters only go up, so a negative n is ignored.
func (c *counter) add(n int64) {
	if n > 0 {
		c.v.Add(uint64(n))
	}
}

func (c *counter) value() float64 { return float64(c.v.Load()) }

// counterFamily exports one unlabelled counter.
func counterFamily(d desc, c *counter) collector {
	return valueFamily(d, kindCounter, c.value)
}

// valueFamily exports one unlabelled sample whose value fn reads at scrape
// time.
func valueFamily(d desc, k kind, fn func() float64) collector {
	return collector{names: []string{d.name}, collect: func(add func(family)) {
		add(family{name: d.name, help: d.help, kind: k, samples: []sample{{value: fn()}}})
	}}
}

// scrapeValue is one unlabelled value of a snapshot collector.
type scrapeValue struct {
	desc
	kind  kind
	value float64
}

// snapshotCollector exports up to one sample for each family in descs, all
// from one call to read per scrape, so the values are consistent with each
// other. read leaves out a value it cannot get.
func snapshotCollector(descs []desc, read func() []scrapeValue) collector {
	names := make([]string, len(descs))
	for i, d := range descs {
		names[i] = d.name
	}
	return collector{names: names, collect: func(add func(family)) {
		for _, v := range read() {
			add(family{name: v.name, help: v.help, kind: v.kind, samples: []sample{{value: v.value}}})
		}
	}}
}

// mapFamily exports one series per key of the map fn returns at scrape time,
// with the key as the value of labelName.
func mapFamily(d desc, k kind, labelName string, fn func() map[string]int) collector {
	return collector{names: []string{d.name}, collect: func(add func(family)) {
		m := fn()
		keys := slices.Sorted(maps.Keys(m))
		f := family{name: d.name, help: d.help, kind: k, samples: make([]sample, 0, len(keys))}
		for _, key := range keys {
			f.samples = append(f.samples, sample{labels: []label{{labelName, key}}, value: float64(m[key])})
		}
		add(f)
	}}
}

// formatFloat writes a value or bound the way client_golang's text encoder
// did: shortest round-trip form, and +Inf, -Inf and NaN for the special
// values.
func formatFloat(f float64) string {
	switch {
	case f == 0: // also -0, which 'g' would print as "-0"
		return "0"
	case math.IsInf(f, +1):
		return "+Inf"
	case math.IsInf(f, -1):
		return "-Inf"
	case math.IsNaN(f):
		return "NaN"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// histogram counts observations into fixed buckets. Each bucket is counted
// on its own and the cumulative counts, +Inf and _count are derived at scrape
// time, so a scrape can never see a bucket above +Inf. _sum is a separate
// word and can trail the buckets by an in-flight observation, which rate()
// does not notice.
//
// A duration is summed as integer nanoseconds, which an atomic add does in
// one step; any other value is summed as float64 bits with a compare-and-swap
// loop, which retries under contention. The per-request latency histogram is
// the hot one, so it takes the first path.
type histogram struct {
	upper    []float64       // bucket upper bounds, ascending, +Inf excluded
	counts   []atomic.Uint64 // per bucket, not cumulative; the last is above every bound
	sumBits  atomic.Uint64   // float64 bits of the sum of observe values
	sumNanos atomic.Int64    // sum of observeDuration values
}

func newHistogram(upper []float64) *histogram {
	return &histogram{upper: upper, counts: make([]atomic.Uint64, len(upper)+1)}
}

// bucket returns the index of the bucket v falls in. A linear scan beats a
// binary search at these bucket counts, and neither allocates.
func (h *histogram) bucket(v float64) int {
	i := 0
	for i < len(h.upper) && v > h.upper[i] {
		i++
	}
	return i
}

// observe records v.
func (h *histogram) observe(v float64) {
	h.counts[h.bucket(v)].Add(1)
	for {
		old := h.sumBits.Load()
		if h.sumBits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// observeDuration records d, in seconds.
func (h *histogram) observeDuration(d time.Duration) {
	h.counts[h.bucket(d.Seconds())].Add(1)
	h.sumNanos.Add(int64(d))
}

// sum returns the sum of every observation, in the unit of the bounds.
func (h *histogram) sum() float64 {
	return math.Float64frombits(h.sumBits.Load()) + time.Duration(h.sumNanos.Load()).Seconds()
}

// samples returns the _bucket, _sum and _count lines for one series. le is
// the last label, as client_golang wrote it.
func (h *histogram) samples(labels []label) []sample {
	out := make([]sample, 0, len(h.upper)+3)
	var cum uint64
	for i, b := range h.upper {
		cum += h.counts[i].Load()
		out = append(out, sample{suffix: "_bucket", labels: withLabel(labels, "le", formatFloat(b)), value: float64(cum)})
	}
	cum += h.counts[len(h.upper)].Load()
	return append(out,
		sample{suffix: "_bucket", labels: withLabel(labels, "le", "+Inf"), value: float64(cum)},
		sample{suffix: "_sum", labels: labels, value: h.sum()},
		sample{suffix: "_count", labels: labels, value: float64(cum)},
	)
}

// withLabel returns labels plus one more pair, without touching labels'
// backing array.
func withLabel(labels []label, name, value string) []label {
	return append(labels[:len(labels):len(labels)], label{name, value})
}

// histogramFamily exports one unlabelled histogram.
func histogramFamily(d desc, h *histogram) collector {
	return collector{names: []string{d.name}, collect: func(add func(family)) {
		add(family{name: d.name, help: d.help, kind: kindHistogram, samples: h.samples(nil)})
	}}
}

// defBuckets are client_golang's prometheus.DefBuckets, for latencies from
// 5ms to 10s.
var defBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

// exponentialBuckets returns count bounds starting at start, each factor times
// the one before. It computes them the way client_golang's
// prometheus.ExponentialBuckets does, so the le values print the same.
func exponentialBuckets(start, factor float64, count int) []float64 {
	b := make([]float64, count)
	for i := range b {
		b[i] = start
		start *= factor
	}
	return b
}

// vec holds one child per distinct label key K. Reads are a lock-free
// lookup in an immutable map; adding a child copies the map under a mutex.
// The label sets are bounded (by the API's route table, fixed outcome lists
// and cluster membership), so copies are rare and small, and the hot path is
// an atomic load and a map lookup with no allocation.
type vec[K comparable, T any] struct {
	labelNames []string
	values     func(K) []string // label values, in labelNames order
	newChild   func(K) *T
	mu         sync.Mutex
	children   atomic.Pointer[map[K]*T]
}

func newVec[K comparable, T any](labelNames []string, values func(K) []string, newChild func(K) *T) *vec[K, T] {
	v := &vec[K, T]{labelNames: labelNames, values: values, newChild: newChild}
	v.children.Store(&map[K]*T{})
	return v
}

// with returns the child for k, creating it on first use.
func (v *vec[K, T]) with(k K) *T {
	if c, ok := (*v.children.Load())[k]; ok {
		return c
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	old := *v.children.Load()
	if c, ok := old[k]; ok {
		return c
	}
	c := v.newChild(k)
	next := make(map[K]*T, len(old)+1)
	for key, child := range old {
		next[key] = child
	}
	next[k] = c
	v.children.Store(&next)
	return c
}

// each calls fn for every child with its labels, in label-value order, the
// order client_golang sorted series in.
func (v *vec[K, T]) each(fn func(labels []label, child *T)) {
	type entry struct {
		values []string
		child  *T
	}
	m := *v.children.Load()
	entries := make([]entry, 0, len(m))
	for k, c := range m {
		entries = append(entries, entry{v.values(k), c})
	}
	slices.SortFunc(entries, func(a, b entry) int { return slices.Compare(a.values, b.values) })
	for _, e := range entries {
		labels := make([]label, len(v.labelNames))
		for i, n := range v.labelNames {
			labels[i] = label{n, e.values[i]}
		}
		fn(labels, e.child)
	}
}

// counterVecFamily exports a labelled counter whose children read their
// value with get.
func counterVecFamily[K comparable, T any](d desc, v *vec[K, T], get func(*T) *counter) collector {
	return collector{names: []string{d.name}, collect: func(add func(family)) {
		f := family{name: d.name, help: d.help, kind: kindCounter}
		v.each(func(labels []label, c *T) {
			f.samples = append(f.samples, sample{labels: labels, value: get(c).value()})
		})
		add(f)
	}}
}

// histogramVecFamily exports a labelled histogram.
func histogramVecFamily[K comparable](d desc, v *vec[K, histogram]) collector {
	return collector{names: []string{d.name}, collect: func(add func(family)) {
		f := family{name: d.name, help: d.help, kind: kindHistogram}
		v.each(func(labels []label, h *histogram) {
			f.samples = append(f.samples, h.samples(labels)...)
		})
		add(f)
	}}
}

// self returns its argument; it is the get for a vec whose children are the
// counters themselves.
func self[T any](t *T) *T { return t }

// stringKey is the label-values function for a vec keyed by its one label.
func stringKey(k string) []string { return []string{k} }

// newCounter is the child constructor for a vec of counters.
func newCounter[K any](K) *counter { return new(counter) }

// newHistogramFunc returns the child constructor for a vec of histograms with
// the given bounds.
func newHistogramFunc[K any](upper []float64) func(K) *histogram {
	return func(K) *histogram { return newHistogram(upper) }
}
