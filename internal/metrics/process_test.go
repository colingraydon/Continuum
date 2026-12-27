package metrics

import (
	"testing"
	"time"
)

// collectProcess runs this OS's process collector once and indexes the
// families by name.
func collectProcess(t *testing.T) (collector, map[string]float64) {
	t.Helper()
	c := newProcessCollector()
	got := map[string]float64{}
	c.collect(func(f family) {
		if len(f.samples) != 1 || len(f.samples[0].labels) != 0 {
			t.Errorf("%s: want one unlabelled sample, got %+v", f.name, f.samples)
		}
		got[f.name] = f.samples[0].value
	})
	return c, got
}

func TestProcessCollector_ExportsEveryFamilyItNames(t *testing.T) {
	c, got := collectProcess(t)
	for _, n := range c.names {
		if _, ok := got[n]; !ok {
			t.Errorf("%s is named but was not collected", n)
		}
	}
	if len(got) != len(c.names) {
		t.Errorf("collected %d families, named %d", len(got), len(c.names))
	}
	start := got[descStartTime.name]
	// /proc reports the start in clock ticks (10ms) since boot, and boot time
	// in whole seconds, so allow a second of slack against the wall clock.
	if now := float64(time.Now().UnixNano()) / 1e9; start <= 0 || start > now+1 {
		t.Errorf("start time %v is not in the past (now %v)", start, now)
	}
}
