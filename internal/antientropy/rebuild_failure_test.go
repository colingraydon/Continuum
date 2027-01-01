package antientropy

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// newTableBackedManager returns a single-node manager over a store whose n
// keys all live in one SSTable, plus that table's path.
func newTableBackedManager(t *testing.T, n int) (*ring.Ring, *store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	s := store.New()
	s.SetFlushPolicy(dir, 0)
	t.Cleanup(func() { _ = s.CloseTables() })
	for i := 0; i < n; i++ {
		if err := s.Put(fmt.Sprintf("rf-%03d", i), "v", store.VectorClockVersion{Clocks: map[string]uint64{"w": 1}}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil || len(files) != 1 {
		t.Fatalf("want one table, got %v (%v)", files, err)
	}
	r := ring.NewRing(16)
	r.AddNode("self", "127.0.0.1:1")
	return r, s, files[0]
}

// corruptFile zeroes path in place and returns its original bytes. The open
// reader keeps its in-memory index, so the next block read fails its CRC.
func corruptFile(t *testing.T, path string) []byte {
	t.Helper()
	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read table: %v", err)
	}
	if err := os.WriteFile(path, make([]byte, len(orig)), 0o644); err != nil {
		t.Fatalf("corrupt table: %v", err)
	}
	return orig
}

// servedKeys counts keys served across every vnode and bucket, and reports
// whether any vnode was servable at all.
func servedKeys(m *Manager, r *ring.Ring) (keys int, anyServable bool) {
	for _, vr := range r.GetReplicaVnodeRanges("self", 1) {
		if _, _, ok := m.SyncState(vr.End); ok {
			anyServable = true
		}
		for b := 0; b < merkle.BucketCount; b++ {
			ks, _ := m.BucketKeys(vr.End, b)
			keys += len(ks)
		}
	}
	return keys, anyServable
}

// TestRebuildScanFailureKeepsTreesUnservable is #208: a rebuild whose store
// scan fails must not mark its empty trees servable, because a peer would
// take every missing key as absent. The next sync round retries it.
func TestRebuildScanFailureKeepsTreesUnservable(t *testing.T) {
	const n = 20
	r, s, table := newTableBackedManager(t, n)
	orig := corruptFile(t, table)

	m := New(r, s, "self", 1, time.Second)
	if _, servable := servedKeys(m, r); servable {
		t.Fatal("trees from a failed rebuild scan are servable")
	}
	path := snapshotPath(t)
	if err := m.SaveSnapshot(path); !errors.Is(err, errTreesIncomplete) {
		t.Fatalf("SaveSnapshot after failed rebuild = %v, want errTreesIncomplete", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("SaveSnapshot wrote partial trees: stat err = %v", err)
	}

	// While the scan keeps failing, a sync round retries, fails again, and
	// syncs nothing: the round-robin cursor does not move.
	m.syncRound()
	if _, servable := servedKeys(m, r); servable || m.cursor != 0 {
		t.Fatalf("after a failed retry: servable=%v cursor=%d, want false and 0", servable, m.cursor)
	}

	if err := os.WriteFile(table, orig, 0o644); err != nil {
		t.Fatalf("restore table: %v", err)
	}
	m.syncRound() // ranges unchanged: only the pending retry rebuilds
	keys, servable := servedKeys(m, r)
	if !servable || keys != n {
		t.Fatalf("after retry: servable=%v keys=%d, want true and %d", servable, keys, n)
	}
}

// TestSaveSnapshotWaitsForRebuild: a snapshot taken while a rebuild runs
// would persist half-filled trees, so SaveSnapshot waits for it.
func TestSaveSnapshotWaitsForRebuild(t *testing.T) {
	m, _, _ := newSnapshotFixture(t, 5)
	m.rebuildMu.Lock()
	path := snapshotPath(t)
	done := make(chan error, 1)
	go func() { done <- m.SaveSnapshot(path) }()
	select {
	case err := <-done:
		m.rebuildMu.Unlock()
		t.Fatalf("SaveSnapshot returned (%v) while a rebuild held rebuildMu", err)
	case <-time.After(100 * time.Millisecond):
	}
	m.rebuildMu.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
}
