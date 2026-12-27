package metrics_test

import (
	"bufio"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/colingraydon/continuum/internal/metrics/metricstest"
)

var update = flag.Bool("update", false, "rewrite the golden files from the current exposition")

// The golden files pin the shape of GET /metrics: every family's name, HELP
// text and TYPE, each series' label names, and the histogram buckets and
// summary quantiles. Values are left out. families.golden holds everything but
// process_*, which depends on the OS; process_linux.golden holds the Linux
// process families, the set production (a Linux image) exports.
const (
	familiesGolden = "testdata/families.golden"
	processGolden  = "testdata/process_linux.golden"
)

func TestExpositionMatchesGolden(t *testing.T) {
	m, err := metricstest.Populated()
	if err != nil {
		t.Fatal(err)
	}
	shape := normalize(t, scrapeBody(t, m.Handler()))
	rest, process := splitProcess(shape)

	compareGolden(t, familiesGolden, rest)
	if runtime.GOOS == "linux" {
		compareGolden(t, processGolden, process)
		return
	}
	// Elsewhere the process collector reports a subset of the Linux families
	// (see process_other.go); each one it does report must match Linux.
	want := readGolden(t, processGolden)
	for _, block := range blocks(process) {
		if !strings.Contains(want, block) {
			t.Errorf("process family on %s is not in %s:\n%s", runtime.GOOS, processGolden, block)
		}
	}
}

// compareGolden checks got against the golden file at path, or rewrites the
// file under -update.
func compareGolden(t *testing.T, path, got string) {
	t.Helper()
	if *update {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if want := readGolden(t, path); got != want {
		t.Errorf("exposition shape differs from %s (rerun with -update only if the change is intended):\n%s",
			filepath.Base(path), lineDiff(want, got))
	}
}

func readGolden(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func scrapeBody(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// normalize reduces a text exposition to its shape: HELP and TYPE lines as
// they are, and each sample line as its name and label names, keeping the
// value only of le and quantile. Repeated shapes (two series of one family)
// collapse to one line.
func normalize(t *testing.T, text string) string {
	t.Helper()
	var out strings.Builder
	seen := map[string]bool{}
	sc := bufio.NewScanner(strings.NewReader(text))
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			out.WriteString(line + "\n")
			continue
		}
		s, err := sampleShape(line)
		if err != nil {
			t.Fatalf("%v in line %q", err, line)
		}
		if !seen[s] {
			seen[s] = true
			out.WriteString(s + "\n")
		}
	}
	return out.String()
}

// sampleShape turns `name{a="x",le="0.5"} 3` into `name{a,le="0.5"}`.
func sampleShape(line string) (string, error) {
	name, rest, hasLabels := strings.Cut(line, "{")
	if !hasLabels {
		name, _, _ = strings.Cut(line, " ")
		return name, nil
	}
	var labels []string
	for !strings.HasPrefix(rest, "}") {
		lname, after, ok := strings.Cut(rest, `="`)
		if !ok {
			return "", errMalformed
		}
		value, after, err := cutQuoted(after)
		if err != nil {
			return "", err
		}
		if lname == "le" || lname == "quantile" {
			lname += `="` + value + `"`
		}
		labels = append(labels, lname)
		rest = strings.TrimPrefix(after, ",")
	}
	return name + "{" + strings.Join(labels, ",") + "}", nil
}

type parseError string

func (e parseError) Error() string { return string(e) }

const errMalformed = parseError("malformed label")

// cutQuoted returns the escaped label value up to the closing quote and the
// text after it.
func cutQuoted(s string) (value, rest string, err error) {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\':
			i++
		case '"':
			return s[:i], s[i+1:], nil
		}
	}
	return "", "", errMalformed
}

// splitProcess separates the process_* family blocks from the rest.
func splitProcess(shape string) (rest, process string) {
	var r, p strings.Builder
	for _, block := range blocks(shape) {
		if strings.HasPrefix(block, "# HELP process_") {
			p.WriteString(block)
		} else {
			r.WriteString(block)
		}
	}
	return r.String(), p.String()
}

// blocks splits a normalized exposition into one string per family, each
// starting at its HELP line.
func blocks(shape string) []string {
	var out []string
	for _, b := range strings.SplitAfter(shape, "\n") {
		if strings.HasPrefix(b, "# HELP ") || len(out) == 0 {
			out = append(out, b)
			continue
		}
		out[len(out)-1] += b
	}
	if n := len(out); n > 0 && out[n-1] == "" {
		out = out[:n-1]
	}
	return out
}

// lineDiff lists the lines only in want (-) and only in got (+).
func lineDiff(want, got string) string {
	in := func(s string) map[string]bool {
		m := map[string]bool{}
		for _, l := range strings.Split(s, "\n") {
			m[l] = true
		}
		return m
	}
	w, g := in(want), in(got)
	var b strings.Builder
	for _, l := range strings.Split(want, "\n") {
		if !g[l] {
			b.WriteString("- " + l + "\n")
		}
	}
	for _, l := range strings.Split(got, "\n") {
		if !w[l] {
			b.WriteString("+ " + l + "\n")
		}
	}
	if b.Len() == 0 {
		return "(same lines, different order)"
	}
	return b.String()
}
