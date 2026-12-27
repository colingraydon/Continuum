package metrics

import (
	"os"
	"syscall"
	"time"
)

// On darwin (local development builds) the standard library reaches five of
// the nine process families: CPU time, open and maximum descriptors, the
// address-space limit and the start time. That is the set client_golang
// exported on darwin without cgo. Resident and virtual memory need the Mach
// task_info call (client_golang used cgo for it), and darwin has no
// per-process network counters, so those four are not exported here.
// Production runs the Linux image, which exports all nine.
var darwinDescs = []desc{descCPU, descOpenFDs, descMaxFDs, descMaxVSize, descStartTime}

// processStart stands in for the process start time, which darwin only
// reports through a sysctl the standard library cannot make. Package init runs
// within milliseconds of exec, and the value is whole seconds, as
// client_golang reported it on darwin.
var processStart = float64(time.Now().Unix())

func newProcessCollector() collector {
	return processCollector(darwinDescs, readDarwinProcess)
}

func readDarwinProcess() []processSample {
	var out []processSample
	add := func(d desc, k kind, v float64) { out = append(out, processSample{d, k, v}) }
	var ru syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &ru) == nil {
		add(descCPU, kindCounter, time.Duration(ru.Utime.Nano()+ru.Stime.Nano()).Seconds())
	}
	if n, err := countDevFD(); err == nil {
		add(descOpenFDs, kindGauge, n)
	}
	for _, l := range []struct {
		d        desc
		resource int
	}{{descMaxFDs, syscall.RLIMIT_NOFILE}, {descMaxVSize, syscall.RLIMIT_AS}} {
		var rl syscall.Rlimit
		if syscall.Getrlimit(l.resource, &rl) == nil {
			add(l.d, kindGauge, float64(rl.Cur))
		}
	}
	add(descStartTime, kindGauge, processStart)
	return out
}

// countDevFD counts the entries of /dev/fd, less the one the listing itself
// holds open. Readdirnames does not stat each entry: some descriptors
// (kqueues) fail stat, which would fail the whole count.
func countDevFD() (float64, error) {
	d, err := os.Open("/dev/fd")
	if err != nil {
		return 0, err
	}
	defer func() { _ = d.Close() }()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return 0, err
	}
	return float64(len(names) - 1), nil
}
