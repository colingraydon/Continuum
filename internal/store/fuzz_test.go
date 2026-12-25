package store

import (
	"testing"
	"time"
)

// FuzzApplyWALRecord replays an arbitrary record into an empty store. The
// frame CRC only proves the bytes are what was written, so a record from a
// buggy or older writer must be rejected with an error, never a panic.
func FuzzApplyWALRecord(f *testing.F) {
	v := VectorClockVersion{Clocks: map[string]uint64{"n1": 3}}
	put, _ := encodePut("k", "v", v)
	del, _ := encodeDelete("k", time.Unix(1, 0), v)
	evict, _ := encodeEvict("k")
	gc, _ := encodeGC([]string{"a", "b"})
	for _, seed := range [][]byte{put, del, evict, gc, encodeCheckpoint(9), {}} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, payload []byte) {
		s := New()
		s.mu.Lock()
		_ = s.applyWALRecord(payload)
		s.mu.Unlock()
	})
}

// FuzzDecodeTableEntry decodes an arbitrary SSTable value as a store entry.
func FuzzDecodeTableEntry(f *testing.F) {
	v := VectorClockVersion{Clocks: map[string]uint64{"n1": 3}}
	enc, _ := encodeTableEntry("k", Entry{Siblings: []Sibling{{Value: "v", Version: v}}}, time.Unix(1, 0))
	f.Add(enc)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, val []byte) {
		_, _, _, _, _ = decodeTableEntryFull(val)
	})
}
