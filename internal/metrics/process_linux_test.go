package metrics

import (
	"testing"
	"time"
)

// TestProcessCollector_LinuxMemoryAndStart sanity-checks the /proc values
// no system call reports independently.
func TestProcessCollector_LinuxMemoryAndStart(t *testing.T) {
	_, got := collectProcess(t)
	rss, vsize := got[descRSS.name], got[descVSize.name]
	if rss <= 0 || vsize < rss {
		t.Errorf("rss = %v, vsize = %v; want 0 < rss <= vsize", rss, vsize)
	}
	// The test binary started moments ago; a wrong USER_HZ or boot time
	// would put the start years off.
	now := float64(time.Now().Unix())
	if start := got[descStartTime.name]; start < now-3600 || start > now+1 {
		t.Errorf("start time = %v, want within the last hour of %v", start, now)
	}
}
