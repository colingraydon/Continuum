package metrics

import (
	"errors"
	"math"
	"strings"
	"testing"
)

func TestWriteText_Bytes(t *testing.T) {
	// One family of each kind, with every character the format escapes.
	h := newHistogram([]float64{0.5, 1})
	h.observe(0.25)
	h.observe(2)
	fams := []family{
		{name: "a_total", help: `with \ and` + "\nnewline", kind: kindCounter, samples: []sample{
			{labels: []label{{"node", `q"uote\back` + "\nnl"}}, value: 3},
		}},
		{name: "b", help: "gauge", kind: kindGauge, samples: []sample{{value: math.Inf(-1)}, {value: 1e21}}},
		{name: "c_seconds", help: "hist", kind: kindHistogram, samples: h.samples([]label{{"phase", "x"}})},
		{name: "d", help: "summary", kind: kindSummary, samples: []sample{
			{labels: []label{{"quantile", "0.5"}}, value: math.NaN()},
			{suffix: "_sum", value: 0},
			{suffix: "_count", value: 0},
		}},
	}
	want := `# HELP a_total with \\ and\nnewline
# TYPE a_total counter
a_total{node="q\"uote\\back\nnl"} 3
# HELP b gauge
# TYPE b gauge
b -Inf
b 1e+21
# HELP c_seconds hist
# TYPE c_seconds histogram
c_seconds_bucket{phase="x",le="0.5"} 1
c_seconds_bucket{phase="x",le="1"} 1
c_seconds_bucket{phase="x",le="+Inf"} 2
c_seconds_sum{phase="x"} 2.25
c_seconds_count{phase="x"} 2
# HELP d summary
# TYPE d summary
d{quantile="0.5"} NaN
d_sum 0
d_count 0
`
	var b strings.Builder
	if err := writeText(&b, fams); err != nil {
		t.Fatal(err)
	}
	if b.String() != want {
		t.Errorf("got\n%s\nwant\n%s", b.String(), want)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("gone") }

func TestWriteText_ReturnsWriteError(t *testing.T) {
	if err := writeText(failWriter{}, []family{{name: "x", help: "x", samples: []sample{{}}}}); err == nil {
		t.Error("write error was not returned")
	}
}

func TestNegotiateEscaping(t *testing.T) {
	for accept, want := range map[string]string{
		"":                                       "underscores",
		"text/plain;escaping=values":             "values",
		"*;escaping=dots":                        "dots",        // a bare * is */*
		"text;escaping=dots":                     "underscores", // no subtype: skipped
		"a/b/c;escaping=dots":                    "underscores", // malformed: skipped
		"text/plain;version=1.0.0;escaping=dots": "dots",        // not served, but seen first
		"text/plain;q=0.1,text/html;escaping=dots": "dots", // higher q is seen first
		// The clause promhttp would serve stops the search: later
		// (lower q) clauses do not change the scheme.
		"text/plain;version=0.0.4;q=0.9,text/html;escaping=dots;q=0.5": "underscores",
		"application/vnd.google.protobuf;proto=io.prometheus.client.MetricFamily;encoding=delimited;escaping=allow-utf-8," +
			"text/plain;escaping=dots;q=0.5": "allow-utf-8",
		"application/vnd.google.protobuf;encoding=bogus;escaping=values,text/plain;escaping=dots;q=0.5": "dots",
	} {
		if got := negotiateEscaping(accept); got != want {
			t.Errorf("Accept %q: escaping %q, want %q", accept, got, want)
		}
	}
}

func TestAcceptsGzip(t *testing.T) {
	// Each answer is what promhttp chose for the same header.
	for header, want := range map[string]bool{
		"":                        false,
		"gzip":                    true,
		"GZIP":                    false, // codings match case-sensitively
		"br, gzip;q=0.8":          true,
		"br ;q=0.5 , gzip ; q=1.": true,
		"gzip;q=0":                false,
		"*":                       false, // identity is offered first and wins the tie
		"identity;q=0, *;q=0.5":   false, // * matches identity too
		"identity;q=0.5, gzip":    true,
		"gzip;q=0.5, identity":    false,
		" , gzip":                 false, // parsing stops at the first bad clause
		"br;level=1, gzip":        false,
		"br;q=2, gzip":            false,
		"br;q=, gzip":             false,
		"br, gzip;q=0.25x":        true,
	} {
		if got := acceptsGzip([]string{header}); got != want {
			t.Errorf("Accept-Encoding %q: gzip %v, want %v", header, got, want)
		}
	}
	if !acceptsGzip([]string{"br", "gzip"}) {
		t.Error("gzip in a second Accept-Encoding line was not seen")
	}
}
