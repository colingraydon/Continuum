package wal

import (
	"sync"
	"testing"
	"time"
)

// recordingObserver keeps every WAL event it receives.
type recordingObserver struct {
	mu      sync.Mutex
	appends int
	bytes   int
	batches []int
	rotated int
}

func (o *recordingObserver) WALAppended(n int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.appends++
	o.bytes += n
}

func (o *recordingObserver) WALFsynced(records int, _ time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.batches = append(o.batches, records)
}

func (o *recordingObserver) WALRotated() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.rotated++
}

func openObserved(t *testing.T) (*Writer, *recordingObserver) {
	t.Helper()
	w, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	obs := &recordingObserver{}
	w.SetObserver(obs)
	return w, obs
}

func mustAppend(t *testing.T, w *Writer, payload string) uint64 {
	t.Helper()
	seq, err := w.Append([]byte(payload))
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	return seq
}

func TestObserver_ReportsAppendsAndGroupCommitBatch(t *testing.T) {
	w, obs := openObserved(t)
	defer w.Close()

	mustAppend(t, w, "a")
	mustAppend(t, w, "bb")
	last := mustAppend(t, w, "ccc")
	if err := w.SyncUpTo(last); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, w, "d")
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}

	if obs.appends != 4 || obs.bytes != 4*headerSize+7 {
		t.Errorf("appends=%d bytes=%d, want 4 and %d", obs.appends, obs.bytes, 4*headerSize+7)
	}
	// One fsync covered the first three records, the next only the fourth.
	if len(obs.batches) != 2 || obs.batches[0] != 3 || obs.batches[1] != 1 {
		t.Errorf("fsync batches = %v, want [3 1]", obs.batches)
	}
}

func TestObserver_ReportsRotationAndItsFsync(t *testing.T) {
	w, obs := openObserved(t)
	defer w.Close()
	w.SetMaxSegmentBytes(int64(headerSize + 1))

	mustAppend(t, w, "a")
	mustAppend(t, w, "b") // does not fit: rotates, fsyncing "a" first

	if obs.rotated != 1 {
		t.Errorf("rotations = %d, want 1", obs.rotated)
	}
	if len(obs.batches) != 1 || obs.batches[0] != 1 {
		t.Errorf("fsync batches = %v, want [1] (the pre-rotation fsync)", obs.batches)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if len(obs.batches) != 2 || obs.batches[1] != 1 {
		t.Errorf("fsync batches after Close = %v, want [1 1]", obs.batches)
	}
}

func TestObserver_FailedFsyncKeepsBatchForRetry(t *testing.T) {
	w, obs := openObserved(t)
	mustAppend(t, w, "x")
	if err := w.f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := w.SyncUpTo(1); err == nil {
		t.Fatal("expected fsync error")
	}

	if len(obs.batches) != 1 || obs.batches[0] != 1 || w.unsynced != 1 {
		t.Errorf("batches=%v unsynced=%d, want [1] and 1", obs.batches, w.unsynced)
	}
}

func TestSetObserver_NilRestoresNop(t *testing.T) {
	w, _ := openObserved(t)
	defer w.Close()
	w.SetObserver(nil)
	mustAppend(t, w, "x") // must not panic
}
