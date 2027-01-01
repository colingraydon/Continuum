package store

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// blockWindow is how long assertBlocked watches a call that must not return
// yet. A correct implementation never returns inside it, so the window only
// bounds how quickly a regression is caught; it cannot cause a false failure.
const blockWindow = 100 * time.Millisecond

// assertBlocked fails if done closes within blockWindow.
func assertBlocked(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("%s returned while it should still be waiting", what)
	case <-time.After(blockWindow):
	}
}

// backgroundFlush is a flush caught between freezing the memtable and
// committing its table, as a write-triggered flush looks from another
// goroutine.
type backgroundFlush struct {
	s       *Store
	frozen  *memtable
	dir     string
	fileNum uint64
}

// startBackgroundFlush freezes the memtable the way flushIfNeeded would and
// returns before the table is written.
func startBackgroundFlush(t *testing.T, s *Store) *backgroundFlush {
	t.Helper()
	frozen, dir, fileNum, ok := s.beginFlush(true)
	if !ok {
		t.Fatal("beginFlush: nothing to flush")
	}
	return &backgroundFlush{s: s, frozen: frozen, dir: dir, fileNum: fileNum}
}

// finish writes the frozen memtable and commits it, as flush does.
func (b *backgroundFlush) finish(t *testing.T) error {
	t.Helper()
	reader, writeErr := writeTable(b.dir, b.fileNum, b.frozen, nil)
	_, err := b.s.finishFlush(reader, writeErr, b.fileNum, b.frozen, b.dir)
	return err
}

// putFlushed writes key and flushes it into its own table.
func putFlushed(t *testing.T, s *Store, key string, c uint64) {
	t.Helper()
	if err := s.Put(key, "v-"+key, vclock("n", c)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func mustPut(t *testing.T, s *Store, key string, c uint64) {
	t.Helper()
	if err := s.Put(key, "v-"+key, vclock("n", c)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

// assertTablesHold reopens tablesDir in a fresh store (tables only, no WAL)
// and checks every key is there.
func assertTablesHold(t *testing.T, tablesDir string, keys ...string) {
	t.Helper()
	r := openRestored(t, tablesDir)
	for _, k := range keys {
		if _, ok := mustGet(t, r, k); !ok {
			t.Fatalf("key %q lost from the table set after reopen", k)
		}
	}
}

// finishWhileBlocked checks the call behind done is waiting on bg, then
// completes bg and waits for the call to return.
func finishWhileBlocked(t *testing.T, bg *backgroundFlush, done <-chan struct{}, what string) {
	t.Helper()
	assertBlocked(t, done, what)
	if err := bg.finish(t); err != nil {
		t.Fatalf("background flush: %v", err)
	}
	<-done
}

func runAsync(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}

// TestFlushWaitsForBackgroundFlush is the shutdown path of #207: finalize
// calls Flush then CloseTables while a write-triggered flush is running.
// Flush must wait for it instead of returning nil, so the final manifest
// names every table.
func TestFlushWaitsForBackgroundFlush(t *testing.T) {
	s, _, tablesDir := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	mustPut(t, s, "b", 2)
	bg := startBackgroundFlush(t, s)
	mustPut(t, s, "c", 3)

	var flushErr, closeErr error
	done := runAsync(func() {
		flushErr = s.Flush()
		closeErr = s.CloseTables()
	})
	finishWhileBlocked(t, bg, done, "Flush")
	if flushErr != nil || closeErr != nil {
		t.Fatalf("Flush = %v, CloseTables = %v", flushErr, closeErr)
	}
	assertTablesHold(t, tablesDir, "a", "b", "c")
}

// TestCloseTablesWaitsForBackgroundFlush: CloseTables alone must also wait,
// or the flush commits a manifest built from the released (nil) table set.
func TestCloseTablesWaitsForBackgroundFlush(t *testing.T) {
	s, _, tablesDir := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	mustPut(t, s, "b", 2)
	bg := startBackgroundFlush(t, s)

	done := runAsync(func() { _ = s.CloseTables() })
	finishWhileBlocked(t, bg, done, "CloseTables")
	assertTablesHold(t, tablesDir, "a", "b")
}

// TestFinishFlushAfterCloseKeepsManifest: a flush that reaches its commit
// after the tables are closed must not write a manifest. Before the fix it
// wrote one naming only its own table, and the next startup deleted the rest.
func TestFinishFlushAfterCloseKeepsManifest(t *testing.T) {
	s, _, tablesDir := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	mustPut(t, s, "b", 2)
	if err := s.CloseTables(); err != nil {
		t.Fatalf("CloseTables: %v", err)
	}
	bg := &backgroundFlush{s: s, frozen: s.mem, dir: tablesDir, fileNum: 99}
	if err := bg.finish(t); !errors.Is(err, errStoreClosed) {
		t.Fatalf("finishFlush after close = %v, want errStoreClosed", err)
	}
	assertTablesHold(t, tablesDir, "a")
	if m, _ := filepath.Glob(filepath.Join(tablesDir, tableName(99))); len(m) != 0 {
		t.Fatalf("refused flush left its table file behind: %v", m)
	}
}

// TestCloseTablesStopsNewFlushAndCompaction: after CloseTables, Flush and
// Compact are no-ops, and a compaction commit is refused.
func TestCloseTablesStopsNewFlushAndCompaction(t *testing.T) {
	s, _, tablesDir := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	mustPut(t, s, "b", 2)
	if err := s.CloseTables(); err != nil {
		t.Fatalf("CloseTables: %v", err)
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush after close: %v", err)
	}
	if ran, err := s.Compact(time.Hour); ran || err != nil {
		t.Fatalf("Compact after close = (%v, %v), want (false, nil)", ran, err)
	}
	err := s.commitCompaction(tablesDir, nil, liveTable{}, false)
	if !errors.Is(err, errStoreClosed) {
		t.Fatalf("commitCompaction after close = %v, want errStoreClosed", err)
	}
	assertTablesHold(t, tablesDir, "a")
}

// TestCloseTablesWaitsForReaders: a lock-free read holding tablesRW must
// finish before CloseTables closes the readers under it.
func TestCloseTablesWaitsForReaders(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	s.tablesRW.RLock()
	done := runAsync(func() { _ = s.CloseTables() })
	assertBlocked(t, done, "CloseTables")
	s.tablesRW.RUnlock()
	<-done
}

// TestBackupWaitsForBackgroundFlush: Backup's flush must not be skipped
// because a background flush is running, or the backup misses its writes.
func TestBackupWaitsForBackgroundFlush(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	mustPut(t, s, "b", 2)
	bg := startBackgroundFlush(t, s)

	dest := filepath.Join(t.TempDir(), "backup")
	var backupErr error
	done := runAsync(func() { _, backupErr = s.Backup(dest) })
	finishWhileBlocked(t, bg, done, "Backup")
	if backupErr != nil {
		t.Fatalf("Backup: %v", backupErr)
	}
	assertTablesHold(t, dest, "a", "b")
}

// TestBackupAfterCloseRefuses: a closed store has no table set to copy.
func TestBackupAfterCloseRefuses(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	if err := s.CloseTables(); err != nil {
		t.Fatalf("CloseTables: %v", err)
	}
	if _, err := s.Backup(filepath.Join(t.TempDir(), "backup")); !errors.Is(err, errStoreClosed) {
		t.Fatalf("Backup after close = %v, want errStoreClosed", err)
	}
}

// TestKeyHashesAfterCloseTables: with the table set released, a scan would
// miss every table-resident key, so it must fail instead of returning a
// partial map that an anti-entropy rebuild would treat as complete.
func TestKeyHashesAfterCloseTables(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	putFlushed(t, s, "a", 1)
	if err := s.CloseTables(); err != nil {
		t.Fatalf("CloseTables: %v", err)
	}
	if _, err := s.KeyHashes(); !errors.Is(err, errStoreClosed) {
		t.Fatalf("KeyHashes after close = %v, want errStoreClosed", err)
	}
}
