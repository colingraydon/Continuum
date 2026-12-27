package metrics

import (
	"math"
	"testing"
)

// samplesByName indexes process samples by family name.
func samplesByName(ss []processSample) map[string]processSample {
	m := make(map[string]processSample, len(ss))
	for _, s := range ss {
		m[s.name] = s
	}
	return m
}

func TestProcFS_ReadsFixture(t *testing.T) {
	// testdata/proc is a trimmed copy of a real /proc tree. Its comm contains
	// spaces and parentheses, which shift naive field counting.
	p := procFS{root: "testdata/proc", pageSize: 4096}
	got := samplesByName(p.read())

	for _, w := range []processSample{
		{descCPU, kindCounter, 4},                   // (250 + 150) / USER_HZ
		{descVSize, kindGauge, 104857600},           // field 23
		{descRSS, kindGauge, 2560 * 4096},           // pages times the page size
		{descStartTime, kindGauge, 1700000000 + 50}, // btime + 5000 / USER_HZ
		{descOpenFDs, kindGauge, 3},
		{descMaxFDs, kindGauge, 1048576},
		// procfs reads "unlimited" as the largest uint64, not +Inf.
		{descMaxVSize, kindGauge, 18446744073709551615},
		{descNetRx, kindCounter, 123456},
		{descNetTx, kindCounter, 654321},
	} {
		g, ok := got[w.name]
		switch {
		case !ok:
			t.Errorf("%s missing", w.name)
		case g != w:
			t.Errorf("%s = %+v, want %+v", w.name, g, w)
		}
	}
	if len(got) != len(procDescs) {
		t.Errorf("read %d families, want %d", len(got), len(procDescs))
	}
	if math.IsInf(got[descMaxVSize.name].value, 1) {
		t.Error("unlimited exported as +Inf")
	}
}

func TestProcFS_MissingTreeExportsNothing(t *testing.T) {
	if got := (procFS{root: "testdata/no-such-proc"}).read(); len(got) != 0 {
		t.Errorf("read %d samples from a missing tree, want 0", len(got))
	}
}

func TestParseProcStat_Malformed(t *testing.T) {
	for name, in := range map[string]string{
		"no comm":     "1234 S 1 2 3",
		"too short":   "1234 (sh) S 1 2 3",
		"not numeric": "1 (sh) S 1 1 1 0 -1 0 0 0 0 0 x 1 0 0 20 0 1 0 5 6 7",
	} {
		if _, err := parseProcStat([]byte(in)); err == nil {
			t.Errorf("%s: parsed without error", name)
		}
	}
}

func TestParseBootTime_Missing(t *testing.T) {
	if _, err := parseBootTime([]byte("cpu 1 2 3\nintr 4\n")); err == nil {
		t.Error("parsed a boot time from a file without btime")
	}
}

func TestParseLimit(t *testing.T) {
	limits := "Limit                     Soft Limit           Hard Limit           Units\n" +
		"Max file size             unlimited            unlimited            bytes\n" +
		"Max open files            1024                 4096                 files\n" +
		"Max file locks            12                   12                   locks\n" +
		"Max address space         bogus                unlimited            bytes\n"
	for _, c := range []struct {
		row     string
		want    float64
		wantErr bool
	}{
		{"Max open files", 1024, false}, // the soft limit, not the hard one
		{"Max file size", unlimited, false},
		{"Max file locks", 12, false},
		{"Max address space", 0, true},
		{"Max processes", 0, true}, // absent
	} {
		got, err := parseLimit([]byte(limits), c.row)
		if (err != nil) != c.wantErr || got != c.want {
			t.Errorf("%s = %v, %v; want %v, error %v", c.row, got, err, c.want, c.wantErr)
		}
	}
}

func TestParseNetstat(t *testing.T) {
	for _, c := range []struct {
		name, in        string
		wantIn, wantOut float64
		wantErr         bool
	}{
		{"no IpExt", "TcpExt: A B\nTcpExt: 1 2\n", 0, 0, false},
		{"missing field", "IpExt: InOctets\nIpExt: 7\n", 7, 0, false},
		{"bad value", "IpExt: InOctets OutOctets\nIpExt: 7 x\n", 0, 0, true},
	} {
		in, out, err := parseNetstat([]byte(c.in))
		if (err != nil) != c.wantErr || in != c.wantIn || out != c.wantOut {
			t.Errorf("%s: got %v, %v, %v; want %v, %v, error %v", c.name, in, out, err, c.wantIn, c.wantOut, c.wantErr)
		}
	}
}

func TestCountFDs_MissingDir(t *testing.T) {
	for _, realProc := range []bool{true, false} {
		if _, err := countFDs("testdata/no-such-dir", realProc); err == nil {
			t.Errorf("realProc=%v: counted a missing directory", realProc)
		}
	}
}
