package hintstore

import (
	"runtime"
	"testing"
)

// The hint log's string lengths and removal counts are read before anything
// vouches for them. A record claiming an enormous one must fail without
// allocating it, or the node dies of OOM replaying its hint log.
func TestDecodersDoNotAllocateClaimedSizes(t *testing.T) {
	cases := map[string][]byte{
		// opRemove for node "n" claiming 0xFFFFFFFF sequence numbers.
		"remove count": {opRemove, 0x00, 0x01, 'n', 0xFF, 0xFF, 0xFF, 0xFF},
		// opStore whose node ID length is fine but whose value claims 4 GiB.
		"value length": append([]byte{opStore, 0x00, 0x01, 'n', 0, 0, 0, 0, 0, 0, 0, 1, 0x00, 0x01, 'k'}, 0xFF, 0xFF, 0xFF, 0xFF),
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, err := applyReplayRecord(map[string][]storedHint{}, payload, 0)
			runtime.ReadMemStats(&after)
			if grew := after.TotalAlloc - before.TotalAlloc; grew > 64<<20 {
				t.Fatalf("allocated %d MiB decoding a few bytes", grew>>20)
			}
			if err == nil {
				t.Fatal("decoding a truncated record succeeded")
			}
		})
	}
}
