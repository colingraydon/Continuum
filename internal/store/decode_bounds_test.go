package store

import (
	"runtime"
	"testing"
)

// allocDuring returns how many bytes f allocated.
func allocDuring(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Counts and lengths in WAL records and SSTable values are read before
// anything vouches for them. Each input here, found by fuzzing, claims an
// enormous count or length over a few bytes: decoding must fail without
// allocating what it claims, or recovery dies of OOM.
func TestDecodersDoNotAllocateClaimedSizes(t *testing.T) {
	cases := map[string]func() error{
		// recGC claiming 0x2B007465 (~721M) keys.
		"gc key count": func() error { return New().applyLocked([]byte("\x04+\x00test")) },
		// A table entry whose one sibling claims a ~1.9 GiB value.
		"sibling value length": func() error {
			_, _, _, _, err := decodeTableEntryFull([]byte("\x00\x00\x01v\x00\x00\x01\x00\x02n1\x00\x00\x00\x00\x00\x00\x00\x03\x00"))
			return err
		},
	}
	for name, decode := range cases {
		t.Run(name, func(t *testing.T) {
			var err error
			if grew := allocDuring(func() { err = decode() }); grew > 64<<20 {
				t.Fatalf("allocated %d MiB decoding a few bytes", grew>>20)
			}
			if err == nil {
				t.Fatal("decoding a truncated record succeeded")
			}
		})
	}
}

// applyLocked applies one WAL record with s.mu held, as Replay does.
func (s *Store) applyLocked(payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyWALRecord(payload)
}
