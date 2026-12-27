package metrics

import (
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestRegistry_RejectsDuplicateNames(t *testing.T) {
	r := newRegistry()
	a := counterFamily(desc{"a_total", "a"}, new(counter))
	if err := r.register(a); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]collector{
		"taken name":         a,
		"repeated in itself": {names: []string{"b", "b"}},
	} {
		if err := r.register(c); err == nil {
			t.Errorf("%s: registered without error", name)
		}
	}
	// A failed registration adds none of its names.
	if err := r.register(collector{names: []string{"b"}, collect: func(func(family)) {}}); err != nil {
		t.Errorf("b after the failed registration: %v", err)
	}
}

func TestRegistry_GatherSortsAndDropsEmpty(t *testing.T) {
	r := newRegistry()
	empty := newVec([]string{"x"}, stringKey, newCounter[string])
	if err := r.registerAll(
		valueFamily(desc{"zeta", "z"}, kindGauge, func() float64 { return 1 }),
		counterVecFamily(desc{"empty_total", "e"}, empty, self[counter]),
		valueFamily(desc{"alpha", "a"}, kindGauge, func() float64 { return 2 }),
	); err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range r.gather() {
		names = append(names, f.name)
	}
	if want := []string{"alpha", "zeta"}; !slices.Equal(names, want) {
		t.Errorf("gathered %v, want %v", names, want)
	}
}

func TestCounter_IgnoresNegative(t *testing.T) {
	var c counter
	c.inc()
	c.add(4)
	c.add(-3)
	c.add(0)
	if got := c.value(); got != 5 {
		t.Errorf("counter = %v, want 5", got)
	}
}

func TestHistogram_Samples(t *testing.T) {
	h := newHistogram([]float64{1, 2.5})
	for _, v := range []float64{0.5, 1, 2, 3} { // 1 is on a bound: it counts as le="1"
		h.observe(v)
	}
	got := h.samples([]label{{"phase", "prepare"}})
	want := []struct {
		suffix, le string
		value      float64
	}{
		{"_bucket", "1", 2}, {"_bucket", "2.5", 3}, {"_bucket", "+Inf", 4}, {"_sum", "", 6.5}, {"_count", "", 4},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d samples, want %d", len(got), len(want))
	}
	for i, w := range want {
		s := got[i]
		wantLabels := []label{{"phase", "prepare"}}
		if w.le != "" {
			wantLabels = append(wantLabels, label{"le", w.le})
		}
		if s.suffix != w.suffix || s.value != w.value || !slices.Equal(s.labels, wantLabels) {
			t.Errorf("sample %d = %+v, want %s %v %v", i, s, w.suffix, wantLabels, w.value)
		}
	}
}

func TestHistogram_ObserveDuration(t *testing.T) {
	h := newHistogram([]float64{0.005, 0.01})
	h.observeDuration(5 * time.Millisecond) // on the bound
	h.observeDuration(7 * time.Millisecond)
	h.observeDuration(time.Second)
	s := h.samples(nil)
	for i, want := range []float64{1, 2, 3, 1.012, 3} {
		if s[i].value != want {
			t.Errorf("%s%v = %v, want %v", s[i].suffix, s[i].labels, s[i].value, want)
		}
	}
}

func TestHistogramFamilies(t *testing.T) {
	r := newRegistry()
	plain := newHistogram([]float64{1})
	labelled := newVec([]string{"phase"}, stringKey, newHistogramFunc[string]([]float64{1}))
	if err := r.registerAll(
		histogramFamily(desc{"plain_seconds", "p"}, plain),
		histogramVecFamily(desc{"labelled_seconds", "l"}, labelled),
	); err != nil {
		t.Fatal(err)
	}
	plain.observe(0.5)
	labelled.with("b").observe(2)
	labelled.with("a").observe(0.5)

	fams := r.gather()
	if len(fams) != 2 || fams[0].name != "labelled_seconds" || fams[0].kind != kindHistogram {
		t.Fatalf("gathered %+v", fams)
	}
	// Two series of four lines each (le="1", le="+Inf", _sum, _count), a first.
	if s := fams[0].samples; len(s) != 8 || s[0].labels[0].value != "a" || s[4].labels[0].value != "b" {
		t.Errorf("labelled samples = %+v", s)
	}
	if s := fams[1].samples; len(s) != 4 || s[3].value != 1 {
		t.Errorf("plain samples = %+v", s)
	}
}

func TestHistogram_ConcurrentObserve(t *testing.T) {
	h := newHistogram(defBuckets)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 1000 {
				h.observe(0.5)
			}
		})
	}
	wg.Wait()
	s := h.samples(nil)
	if sum, count := s[len(s)-2].value, s[len(s)-1].value; sum != 4000 || count != 8000 {
		t.Errorf("sum = %v, count = %v; want 4000, 8000", sum, count)
	}
}

func TestExponentialBuckets_MatchClientGolang(t *testing.T) {
	// The le values client_golang printed for these buckets, from
	// testdata/families.golden.
	got := exponentialBuckets(0.0001, 2, 15)
	want := []string{"0.0001", "0.0002", "0.0004", "0.0008", "0.0016", "0.0032", "0.0064", "0.0128",
		"0.0256", "0.0512", "0.1024", "0.2048", "0.4096", "0.8192", "1.6384"}
	for i, b := range got {
		if formatFloat(b) != want[i] {
			t.Errorf("bucket %d = %s, want %s", i, formatFloat(b), want[i])
		}
	}
}

func TestFormatFloat(t *testing.T) {
	for in, want := range map[float64]string{
		0: "0", math.Copysign(0, -1): "0", 1: "1", -1: "-1", 0.005: "0.005", 2.5: "2.5",
		1e6: "1e+06", 123456: "123456", unlimited: "1.8446744073709552e+19",
		math.Inf(1): "+Inf", math.Inf(-1): "-Inf",
	} {
		if got := formatFloat(in); got != want {
			t.Errorf("formatFloat(%v) = %q, want %q", in, got, want)
		}
	}
	if got := formatFloat(math.NaN()); got != "NaN" {
		t.Errorf("formatFloat(NaN) = %q", got)
	}
}

func TestVec_ChildrenAndOrder(t *testing.T) {
	type key struct {
		a string
		n int
	}
	created := 0
	v := newVec([]string{"a", "n"}, func(k key) []string { return []string{k.a, strconv.Itoa(k.n)} },
		func(key) *counter { created++; return new(counter) })

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			v.with(key{"b", 2}).inc()
			v.with(key{"a", i % 2}).inc()
		})
	}
	wg.Wait()
	if first := v.with(key{"b", 2}); v.with(key{"b", 2}) != first {
		t.Error("with returned two children for one key")
	}
	if created != 3 {
		t.Errorf("created %d children, want 3", created)
	}
	var got []string
	v.each(func(labels []label, c *counter) {
		got = append(got, labels[0].value+labels[1].value+"="+formatFloat(c.value()))
	})
	if want := []string{"a0=4", "a1=4", "b2=8"}; !slices.Equal(got, want) {
		t.Errorf("each = %v, want %v", got, want)
	}
}

func TestMapFamily_SortedByKey(t *testing.T) {
	c := mapFamily(desc{"h", "h"}, kindGauge, "node", func() map[string]int { return map[string]int{"n3": 1, "n1": 2} })
	var f family
	c.collect(func(got family) { f = got })
	if len(f.samples) != 2 || f.samples[0].labels[0].value != "n1" || f.samples[1].value != 1 {
		t.Errorf("samples = %+v", f.samples)
	}
}

func TestKindString(t *testing.T) {
	for k, want := range map[kind]string{kindCounter: "counter", kindGauge: "gauge", kindHistogram: "histogram", kindSummary: "summary"} {
		if k.String() != want {
			t.Errorf("%d: %q, want %q", k, k.String(), want)
		}
	}
}
