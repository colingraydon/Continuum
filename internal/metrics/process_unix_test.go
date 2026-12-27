//go:build linux || darwin

package metrics

import (
	"math"
	"syscall"
	"testing"
	"time"
)

// TestProcessCollector_MatchesSyscalls checks the collected values against
// ones the test reads itself through system calls. On Linux the collector
// reads /proc instead, so this is an independent check of the parsing: in
// particular an "unlimited" address space, which getrlimit reports as
// RLIM_INFINITY (the largest uint64), must come out as that number and not as
// +Inf.
func TestProcessCollector_MatchesSyscalls(t *testing.T) {
	_, got := collectProcess(t)
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		t.Fatal(err)
	}
	cpu := time.Duration(ru.Utime.Nano() + ru.Stime.Nano()).Seconds()
	// /proc counts in 10ms ticks and was read first.
	if c := got[descCPU.name]; c > cpu+0.02 || c < cpu-0.1 {
		t.Errorf("cpu seconds = %v, getrusage says %v", c, cpu)
	}
	for _, l := range []struct {
		d        desc
		resource int
	}{{descMaxFDs, syscall.RLIMIT_NOFILE}, {descMaxVSize, syscall.RLIMIT_AS}} {
		var rl syscall.Rlimit
		if err := syscall.Getrlimit(l.resource, &rl); err != nil {
			t.Fatal(err)
		}
		if g := got[l.d.name]; g != float64(rl.Cur) || math.IsInf(g, 0) {
			t.Errorf("%s = %v, getrlimit says %d", l.d.name, g, rl.Cur)
		}
	}
	if n := got[descOpenFDs.name]; n < 3 {
		t.Errorf("open fds = %v, want at least stdin, stdout and stderr", n)
	}
}
