package hintstore

import (
	"testing"
	"time"
)

// FuzzApplyReplayRecord replays an arbitrary hint-log record. It must be
// rejected with an error, never a panic.
func FuzzApplyReplayRecord(f *testing.F) {
	f.Add(encodeStore("n1", storedHint{Hint: Hint{Key: "k", Value: "v", At: time.Unix(1, 0), Clocks: map[string]uint64{"n1": 1}}, seq: 1}))
	f.Add(encodeRemove("n1", []uint64{1, 2}))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, payload []byte) {
		_, _ = applyReplayRecord(map[string][]storedHint{}, payload, 0)
	})
}
