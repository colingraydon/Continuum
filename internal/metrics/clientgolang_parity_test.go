package metrics

// This file runs the stdlib exporter side by side with client_golang while
// both are still in the module. It goes when client_golang does; the golden
// files and the tests that pin the headers keep the contract after that.

import (
	"math"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestParity_NegotiationMatchesPromhttp(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewCounter(prometheus.CounterOpts{Name: "x_total", Help: "x"}))
	theirs := promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
	r := newRegistry()
	if err := r.register(counterFamily(desc{"x_total", "x"}, new(counter))); err != nil {
		t.Fatal(err)
	}
	ours := r.handler()

	accepts := []string{"", prometheus3Accept, "text/plain;escaping=values", "*;escaping=dots", "text;escaping=dots",
		"a/b/c;escaping=dots", "text/plain;version=1.0.0;escaping=dots", "text/plain;q=0.1,text/html;escaping=dots",
		"text/plain;version=0.0.4;q=0.9,text/html;escaping=dots;q=0.5", "*/*", "text/*;escaping=values",
		"text/plain;escaping=dots;q=0.5,application/openmetrics-text;version=1.0.0;escaping=allow-utf-8"}
	encodings := []string{"", "gzip", "GZIP", "x-gzip", "deflate", "br, gzip;q=0.8", "br ;q=0.5 , gzip ; q=1.",
		"br;level=1, gzip", "br;q=2, gzip", "br;q=, gzip", "br, gzip;q=0.25x", "gzip;q=0", "*",
		"identity;q=0, *;q=0.5", "identity;q=0.5, gzip", "gzip;q=0.5, identity", " , gzip"}
	for _, a := range accepts {
		for _, e := range encodings {
			req := httptest.NewRequest("GET", "/metrics", nil)
			req.Header.Set("Accept", a)
			req.Header.Set("Accept-Encoding", e)
			want, got := httptest.NewRecorder(), httptest.NewRecorder()
			theirs.ServeHTTP(want, req)
			ours.ServeHTTP(got, req)
			for _, h := range []string{"Content-Type", "Content-Encoding", "Vary"} {
				if w, g := want.Header().Values(h), got.Header().Values(h); !equalStrings(w, g) {
					t.Errorf("Accept %q, Accept-Encoding %q: %s = %q, promhttp sent %q", a, e, h, g, w)
				}
			}
		}
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestParity_ProcessValuesMatchClientGolang reads the process families both
// ways in one process. Values that do not move between the two reads (limits,
// start time, open descriptors) must be equal; memory and CPU only close.
func TestParity_ProcessValuesMatchClientGolang(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	_, ours := collectProcess(t)
	exact := map[string]bool{descMaxFDs.name: true, descMaxVSize.name: true, descOpenFDs.name: true}
	for _, mf := range mfs {
		m := mf.GetMetric()[0]
		want := m.GetGauge().GetValue() + m.GetCounter().GetValue()
		got, ok := ours[mf.GetName()]
		switch {
		case !ok:
			// darwin: client_golang reads rss and vsize through cgo.
			t.Logf("%s: not exported here (client_golang: %v)", mf.GetName(), want)
		case exact[mf.GetName()] && got != want:
			t.Errorf("%s = %v, client_golang %v", mf.GetName(), got, want)
		case math.Abs(got-want) > 0.25*math.Max(math.Abs(want), 1):
			t.Errorf("%s = %v, client_golang %v", mf.GetName(), got, want)
		}
	}
}
