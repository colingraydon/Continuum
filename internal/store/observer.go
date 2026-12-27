package store

import "time"

// Observer receives the store's flush and compaction events. The node wires
// in internal/metrics; a store with none set reports to a no-op. The table
// count is not an event: the metrics adapter reads TableCount at scrape time.
type Observer interface {
	// Flushed reports one memtable written out as an SSTable of tableBytes,
	// elapsed from the freeze to the table's install in the manifest.
	Flushed(tableBytes int64, elapsed time.Duration)
	// Compacted reports one finished compaction round: tablesIn tables merged
	// into tablesOut (0 when every entry was dropped, else 1), with
	// tombstonesDropped aged tombstones removed at the bottom of the LSM.
	Compacted(tablesIn, tablesOut, tombstonesDropped int, elapsed time.Duration)
}

type nopObserver struct{}

func (nopObserver) Flushed(int64, time.Duration)           {}
func (nopObserver) Compacted(int, int, int, time.Duration) {}

// SetObserver installs o for flush and compaction events. Nil restores the
// no-op.
func (s *Store) SetObserver(o Observer) {
	if o == nil {
		o = nopObserver{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observer = o
}
