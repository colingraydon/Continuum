package wal

import "time"

// Observer receives a writer's instrumentation events. The node wires in
// internal/metrics for the store's log; a writer with none set reports to a
// no-op. Events fire with the writer's lock held, so implementations must be
// cheap and must not call back into the writer.
type Observer interface {
	// WALAppended reports one record written, frameBytes long on disk
	// (header included).
	WALAppended(frameBytes int)
	// WALFsynced reports one fsync of the active segment that took elapsed.
	// records is how many appended records it made durable: under group
	// commit one fsync covers every caller waiting on it. A failed fsync is
	// reported too, with the records it tried to cover.
	WALFsynced(records int, elapsed time.Duration)
	// WALRotated reports that the writer closed its active segment and
	// started a new one.
	WALRotated()
}

type nopObserver struct{}

func (nopObserver) WALAppended(int)               {}
func (nopObserver) WALFsynced(int, time.Duration) {}
func (nopObserver) WALRotated()                   {}

// SetObserver installs o for append, fsync and rotation events. Nil restores
// the no-op.
func (w *Writer) SetObserver(o Observer) {
	if o == nil {
		o = nopObserver{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.obs = o
}
