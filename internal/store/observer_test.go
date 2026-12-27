package store

import (
	"testing"
	"time"
)

// recordingObserver keeps the store's flush and compaction events.
type recordingObserver struct {
	flushes    int
	flushBytes int64
	compacted  [][3]int // tablesIn, tablesOut, tombstonesDropped
}

func (o *recordingObserver) Flushed(n int64, _ time.Duration) {
	o.flushes++
	o.flushBytes += n
}

func (o *recordingObserver) Compacted(in, out, tombstones int, _ time.Duration) {
	o.compacted = append(o.compacted, [3]int{in, out, tombstones})
}

func TestObserver_ReportsFlushesAndCompaction(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	s.SetCompactionPolicy(2, 32, 1e9)
	obs := &recordingObserver{}
	s.SetObserver(obs)

	// Three tables: "a" with an aged tombstone, then "b" and "c" live.
	if err := s.Delete("a", vclock("c", 1)); err != nil {
		t.Fatal(err)
	}
	s.SetTombstoneAge("a", time.Now().Add(-48*time.Hour))
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	putFlush(t, s, "b", "1", 1)
	putFlush(t, s, "c", "1", 1)

	if obs.flushes != 3 || obs.flushBytes <= 0 {
		t.Errorf("flushes=%d bytes=%d, want 3 and > 0", obs.flushes, obs.flushBytes)
	}

	if merged, err := s.Compact(24 * time.Hour); err != nil || !merged {
		t.Fatalf("Compact = (%v, %v)", merged, err)
	}
	if len(obs.compacted) != 1 || obs.compacted[0] != [3]int{3, 1, 1} {
		t.Errorf("compactions = %v, want [[3 1 1]]", obs.compacted)
	}
}

func TestObserver_CompactionDroppingEverythingWritesNoTable(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	s.SetCompactionPolicy(2, 32, 1e9)
	obs := &recordingObserver{}
	s.SetObserver(obs)
	for _, k := range []string{"a", "b"} {
		if err := s.Delete(k, vclock("c", 1)); err != nil {
			t.Fatal(err)
		}
		s.SetTombstoneAge(k, time.Now().Add(-48*time.Hour))
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if merged, err := s.Compact(24 * time.Hour); err != nil || !merged {
		t.Fatalf("Compact = (%v, %v)", merged, err)
	}

	if len(obs.compacted) != 1 || obs.compacted[0] != [3]int{2, 0, 2} {
		t.Errorf("compactions = %v, want [[2 0 2]]", obs.compacted)
	}
}

func TestSetObserver_NilRestoresNop(t *testing.T) {
	s := New()
	s.SetObserver(nil)
	s.observer.Flushed(0, 0) // must not panic
}
