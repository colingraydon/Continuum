package metrics

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// This file reads the Linux process_* values from a /proc tree, following
// github.com/prometheus/procfs (v0.22), which client_golang used. It builds
// on every OS so its tests can run against the fixture in testdata/proc;
// only Linux wires it to the real /proc (process_linux.go).

// userHZ is the kernel's USER_HZ, the unit of the CPU and start times in
// /proc/<pid>/stat. procfs hardcodes 100, which every mainstream Linux
// architecture uses.
const userHZ = 100

// unlimited is what procfs reports for an "unlimited" rlimit: the largest
// uint64, which client_golang then exported as a float64.
const unlimited = float64(^uint64(0))

var errProcParse = errors.New("metrics: unexpected /proc format")

// procStat holds the fields of /proc/<pid>/stat the process families use.
type procStat struct {
	utime, stime, starttime, vsize, rss uint64
}

// parseProcStat parses /proc/<pid>/stat. The command name (field 2) can
// contain spaces and parentheses, so fields are counted from the last ')'.
func parseProcStat(b []byte) (procStat, error) {
	i := bytes.LastIndexByte(b, ')')
	if i < 0 {
		return procStat{}, errProcParse
	}
	// f[0] is field 3 (state); utime is field 14, so f[11].
	f := strings.Fields(string(b[i+1:]))
	if len(f) < 22 {
		return procStat{}, errProcParse
	}
	var st procStat
	for _, p := range []struct {
		dst *uint64
		idx int
	}{{&st.utime, 11}, {&st.stime, 12}, {&st.starttime, 19}, {&st.vsize, 20}, {&st.rss, 21}} {
		v, err := strconv.ParseUint(f[p.idx], 10, 64)
		if err != nil {
			return procStat{}, err
		}
		*p.dst = v
	}
	return st, nil
}

// parseBootTime returns the btime line of /proc/stat, in seconds since the
// epoch.
func parseBootTime(b []byte) (uint64, error) {
	for line := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(line, "btime "); ok {
			return strconv.ParseUint(strings.TrimSpace(v), 10, 64)
		}
	}
	return 0, errProcParse
}

// parseLimit returns the soft limit of the named row of /proc/<pid>/limits
// ("Max open files"), with "unlimited" as procfs reported it.
func parseLimit(b []byte, name string) (float64, error) {
	for line := range strings.Lines(string(b)) {
		rest, ok := strings.CutPrefix(line, name)
		if !ok || !strings.HasPrefix(rest, "  ") {
			continue // "Max file size" must not match "Max file locks"
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			return 0, errProcParse
		}
		if f[0] == "unlimited" {
			return unlimited, nil
		}
		v, err := strconv.ParseUint(f[0], 10, 64)
		return float64(v), err
	}
	return 0, errProcParse
}

// parseNetstat returns IpExt InOctets and OutOctets from
// /proc/<pid>/net/netstat, where each protocol is a header line of field
// names followed by a line of values. A missing field reads zero, as in
// client_golang.
func parseNetstat(b []byte) (in, out float64, err error) {
	var names []string
	for line := range strings.Lines(string(b)) {
		f := strings.Fields(line)
		if len(f) == 0 || f[0] != "IpExt:" {
			names = nil
			continue
		}
		if names == nil {
			names = f
			continue
		}
		for i := 1; i < len(names) && i < len(f); i++ {
			switch names[i] {
			case "InOctets":
				in, err = strconv.ParseFloat(f[i], 64)
			case "OutOctets":
				out, err = strconv.ParseFloat(f[i], 64)
			}
			if err != nil {
				return 0, 0, err
			}
		}
		return in, out, nil
	}
	return 0, 0, nil
}

// countFDs returns the number of open descriptors under dir
// (/proc/<pid>/fd). On a real /proc, Linux 6.2 and later report the count as
// the directory's size, which procfs uses when it is non-zero; otherwise the
// entries are listed, which counts the descriptor of the listing itself too,
// as procfs does.
func countFDs(dir string, realProc bool) (float64, error) {
	if realProc {
		fi, err := os.Stat(dir)
		if err != nil {
			return 0, err
		}
		if fi.Size() > 0 {
			return float64(fi.Size()), nil
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return 0, err
	}
	defer func() { _ = d.Close() }()
	names, err := d.Readdirnames(-1)
	return float64(len(names)), err
}

// procFS reads the process families from a /proc tree at root for the
// process self.
type procFS struct {
	root     string
	realProc bool // root is a mounted procfs, so the fd-count fast path applies
	pageSize int
}

func (p procFS) path(elem ...string) string {
	return filepath.Join(append([]string{p.root}, elem...)...)
}

// read returns every process value it can get. Each source file is read on
// its own, so one that fails drops only the values that come from it.
func (p procFS) read() []processSample {
	var out []processSample
	add := func(d desc, k kind, v float64) { out = append(out, processSample{d, k, v}) }
	p.readStat(add)
	if n, err := countFDs(p.path("self", "fd"), p.realProc); err == nil {
		add(descOpenFDs, kindGauge, n)
	}
	p.readLimits(add)
	if b, err := os.ReadFile(p.path("self", "net", "netstat")); err == nil {
		if in, out, err := parseNetstat(b); err == nil {
			add(descNetRx, kindCounter, in)
			add(descNetTx, kindCounter, out)
		}
	}
	return out
}

// readStat adds the values from /proc/self/stat, plus /proc/stat's boot time
// for the start time.
func (p procFS) readStat(add func(desc, kind, float64)) {
	st, err := readParsed(p.path("self", "stat"), parseProcStat)
	if err != nil {
		return
	}
	add(descCPU, kindCounter, float64(st.utime+st.stime)/userHZ)
	add(descVSize, kindGauge, float64(st.vsize))
	add(descRSS, kindGauge, float64(st.rss)*float64(p.pageSize))
	if bt, err := readParsed(p.path("stat"), parseBootTime); err == nil {
		add(descStartTime, kindGauge, float64(bt)+float64(st.starttime)/userHZ)
	}
}

// readLimits adds the soft limits from /proc/self/limits.
func (p procFS) readLimits(add func(desc, kind, float64)) {
	b, err := os.ReadFile(p.path("self", "limits"))
	if err != nil {
		return
	}
	for _, l := range []struct {
		d   desc
		row string
	}{{descMaxFDs, "Max open files"}, {descMaxVSize, "Max address space"}} {
		if v, err := parseLimit(b, l.row); err == nil {
			add(l.d, kindGauge, v)
		}
	}
}

// readParsed reads the file at path and parses it.
func readParsed[T any](path string, parse func([]byte) (T, error)) (T, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		var zero T
		return zero, err
	}
	return parse(b)
}

// procDescs are the families procFS exports, in client_golang's order.
var procDescs = []desc{descCPU, descOpenFDs, descMaxFDs, descVSize, descMaxVSize, descRSS, descStartTime, descNetRx, descNetTx}
