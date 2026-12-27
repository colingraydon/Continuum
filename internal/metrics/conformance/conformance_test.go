// Package conformance parses the node's GET /metrics with Prometheus's own
// text parser (github.com/prometheus/common/expfmt) and checks the result
// against the golden files the metrics package records. The metrics package
// writes the format by hand; this is the check that a Prometheus server reads
// it the way we mean, without the parser becoming a dependency of the node.
package conformance

import (
	"compress/gzip"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"

	"github.com/colingraydon/continuum/internal/metrics"
	"github.com/colingraydon/continuum/internal/metrics/metricstest"
)

// scrape fetches h's exposition, gzipped or not, checks Prometheus reads the
// Content-Type as the text format, and parses the body.
func scrape(t *testing.T, h http.Handler, gzipped bool) map[string]*dto.MetricFamily {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	if gzipped {
		req.Header.Set("Accept-Encoding", "gzip")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if f := expfmt.ResponseFormat(rec.Header()); f.FormatType() != expfmt.TypeTextPlain {
		t.Fatalf("Content-Type %q is format %v, want text", rec.Header().Get("Content-Type"), f.FormatType())
	}
	var body io.Reader = rec.Body
	if gzipped {
		if rec.Header().Get("Content-Encoding") != "gzip" {
			t.Fatal("asked for gzip, got an uncompressed answer")
		}
		gz, err := gzip.NewReader(rec.Body)
		if err != nil {
			t.Fatal(err)
		}
		body = gz
	}
	p := expfmt.NewTextParser(model.LegacyValidation)
	mfs, err := p.TextToMetricFamilies(body)
	if err != nil {
		t.Fatalf("expfmt cannot parse the exposition: %v", err)
	}
	return mfs
}

func TestExpositionParsesAndMatchesGolden(t *testing.T) {
	m, err := metricstest.Populated()
	if err != nil {
		t.Fatal(err)
	}
	for _, gzipped := range []bool{false, true} {
		mfs := scrape(t, m.Handler(), gzipped)
		rest, process := splitProcess(shape(mfs))
		if want := readFile(t, "../testdata/families.golden"); rest != want {
			t.Errorf("gzip=%v: parsed families differ from families.golden:\ngot:\n%s", gzipped, rest)
		}
		wantProcess := readFile(t, "../testdata/process_linux.golden")
		if runtime.GOOS == "linux" {
			if process != wantProcess {
				t.Errorf("gzip=%v: parsed process families differ from process_linux.golden:\ngot:\n%s", gzipped, process)
			}
			continue
		}
		// Elsewhere only a subset is exported; each family must match Linux.
		for _, b := range blocks(process) {
			if !strings.Contains(wantProcess, b) {
				t.Errorf("gzip=%v: process family not in process_linux.golden:\n%s", gzipped, b)
			}
		}
	}
}

func TestLabelValuesRoundTrip(t *testing.T) {
	m, err := metrics.New()
	if err != nil {
		t.Fatal(err)
	}
	node := "quote\" back\\slash\nnewline {}=, ünïcode"
	if err := m.RegisterHints(func() map[string]int { return map[string]int{node: 2} }, func() map[string]int { return nil }); err != nil {
		t.Fatal(err)
	}
	mf := scrape(t, m.Handler(), false)["continuum_hints_pending"]
	if mf == nil || len(mf.GetMetric()) != 1 {
		t.Fatalf("continuum_hints_pending = %v", mf)
	}
	l := mf.GetMetric()[0].GetLabel()
	if len(l) != 1 || l[0].GetName() != "node" || l[0].GetValue() != node {
		t.Errorf("label = %v, want node=%q", l, node)
	}
	if v := mf.GetMetric()[0].GetGauge().GetValue(); v != 2 {
		t.Errorf("value = %v, want 2", v)
	}
}

func TestHistogramValuesParse(t *testing.T) {
	m, err := metricstest.Populated()
	if err != nil {
		t.Fatal(err)
	}
	mf := scrape(t, m.Handler(), false)["continuum_http_request_duration_seconds"]
	h := mf.GetMetric()[0].GetHistogram()
	// metricstest observes one 3ms GET /keys/.
	if h.GetSampleCount() != 1 || h.GetSampleSum() != 0.003 {
		t.Errorf("count %d, sum %v; want 1, 0.003", h.GetSampleCount(), h.GetSampleSum())
	}
	for _, b := range h.GetBucket() {
		if want := uint64(1); b.GetCumulativeCount() != want {
			t.Errorf("le=%v: %d, want %d (3ms is under every bound)", b.GetUpperBound(), b.GetCumulativeCount(), want)
		}
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// shape renders parsed families in the golden files' form: HELP and TYPE,
// then each distinct series shape (label names, with the le and quantile
// values), families in name order.
func shape(mfs map[string]*dto.MetricFamily) string {
	var b strings.Builder
	for _, name := range slices.Sorted(maps.Keys(mfs)) {
		mf := mfs[name]
		b.WriteString("# HELP " + name + " " + escapeHelp(mf.GetHelp()) + "\n")
		b.WriteString("# TYPE " + name + " " + strings.ToLower(mf.GetType().String()) + "\n")
		seen := map[string]bool{}
		for _, m := range mf.GetMetric() {
			for _, line := range seriesShapes(name, mf.GetType(), m) {
				if !seen[line] {
					seen[line] = true
					b.WriteString(line + "\n")
				}
			}
		}
	}
	return b.String()
}

// seriesShapes returns the sample lines one parsed series stands for.
func seriesShapes(name string, typ dto.MetricType, m *dto.Metric) []string {
	var labels []string
	for _, l := range m.GetLabel() {
		labels = append(labels, l.GetName())
	}
	line := func(suffix string, extra ...string) string {
		all := append(slices.Clone(labels), extra...)
		if len(all) == 0 {
			return name + suffix
		}
		return name + suffix + "{" + strings.Join(all, ",") + "}"
	}
	var out []string
	switch typ {
	case dto.MetricType_HISTOGRAM:
		for _, bk := range m.GetHistogram().GetBucket() {
			out = append(out, line("_bucket", `le="`+formatFloat(bk.GetUpperBound())+`"`))
		}
		out = append(out, line("_sum"), line("_count"))
	case dto.MetricType_SUMMARY:
		for _, q := range m.GetSummary().GetQuantile() {
			out = append(out, line("", `quantile="`+formatFloat(q.GetQuantile())+`"`))
		}
		out = append(out, line("_sum"), line("_count"))
	default:
		out = append(out, line(""))
	}
	return out
}

func formatFloat(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func escapeHelp(s string) string {
	return strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(s)
}

// splitProcess separates the process_* family blocks from the rest.
func splitProcess(s string) (rest, process string) {
	for _, b := range blocks(s) {
		if strings.HasPrefix(b, "# HELP process_") {
			process += b
		} else {
			rest += b
		}
	}
	return rest, process
}

// blocks splits a shape into one string per family, each from its HELP line.
func blocks(s string) []string {
	var out []string
	for line := range strings.Lines(s) {
		if strings.HasPrefix(line, "# HELP ") || len(out) == 0 {
			out = append(out, line)
		} else {
			out[len(out)-1] += line
		}
	}
	return out
}
