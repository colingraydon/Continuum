//go:build !linux && !darwin

package metrics

import "time"

// On systems other than Linux and darwin (Windows, the BSDs, wasm) the only
// process family exported is the start time, taken at package init. No node
// runs in production there; this keeps the package building everywhere it
// built before.
var processStart = float64(time.Now().Unix())

func newProcessCollector() collector {
	return processCollector([]desc{descStartTime}, func() []processSample {
		return []processSample{{descStartTime, kindGauge, processStart}}
	})
}
