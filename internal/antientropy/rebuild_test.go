package antientropy

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// treeHash returns the hash the manager's trees hold for key.
func treeHash(m *Manager, key string) (uint32, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if tree := m.treeForLocked(merkle.HashKey(key)); tree != nil {
		h, ok := tree.Dump()[key]
		return h, ok
	}
	return 0, false
}

// newBulkManager returns a single-node manager over a store holding n keys,
// wired to the store's callbacks, so a rebuild scan takes long enough for a
// concurrent write to land inside it.
func newBulkManager(n int) (*Manager, *store.Store) {
	r := ring.NewRing(16)
	r.AddNode("self", "127.0.0.1:1")
	s := store.New()
	for i := 0; i < n; i++ {
		_ = s.Put(fmt.Sprintf("bulk-%05d", i), "v", store.VectorClockVersion{Clocks: map[string]uint64{"w": 1}})
	}
	m := New(r, s, "self", 1, time.Second)
	s.SetOnUpdate(m.Update)
	s.SetOnEvict(m.RemoveFromTrees)
	return m, s
}

// rebuildDuring runs a full rebuild in the background and calls write at a
// growing offset into it, so across trials the write lands before, during and
// after the scan.
func rebuildDuring(m *Manager, trial int, write func()) {
	ranges := m.r.GetReplicaVnodeRanges(m.selfID, m.replicationFactor)
	ends := vnodeEnds(m.r.GetPrimaryVnodeRanges(m.selfID))
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); m.rebuild(ranges, ends) }()
	time.Sleep(time.Duration(trial) * 200 * time.Microsecond)
	write()
	wg.Wait()
}

// A write or eviction that lands while rebuild is scanning the store must not
// be undone in the tree by the scan's older view of the same key.
func TestRebuildKeepsConcurrentChanges(t *testing.T) {
	const hot = "hot-key"
	cases := []struct {
		name  string
		write func(s *store.Store, c uint64)
	}{
		{"put", func(s *store.Store, c uint64) {
			_ = s.Put(hot, fmt.Sprintf("v%d", c), store.VectorClockVersion{Clocks: map[string]uint64{"w": c}})
		}},
		{"evict", func(s *store.Store, _ uint64) { _ = s.Evict(hot) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, s := newBulkManager(20000)
			for trial := 0; trial < 50; trial++ {
				c := uint64(trial + 2)
				// Re-seed so every trial starts with the key present.
				_ = s.Put(hot, "seed", store.VectorClockVersion{Clocks: map[string]uint64{"w": c, "seed": c}})
				rebuildDuring(m, trial, func() { tc.write(s, c+1000) })

				want, _ := s.KeyHashes()
				wantHash, wantFound := want[hot]
				got, found := treeHash(m, hot)
				if found != wantFound || got != wantHash {
					t.Fatalf("trial %d: tree has %s=%d (found=%v), store has %d (found=%v)", trial, hot, got, found, wantHash, wantFound)
				}
			}
		})
	}
}

// While a rebuild is filling its new trees, the trees are incomplete, and a
// peer must not be served them: a joining node pulling its ranges through
// GET /sync/bucket-keys would see a bucket as empty, mark the range done and
// leave bootstrapping without the keys. Until the replay ends, BucketKeys and
// SyncState must report no tree, so the handler falls back to a store scan.
func TestRebuildDoesNotServePartialTrees(t *testing.T) {
	m, _ := newBulkManager(20000)
	const probe = "bulk-00000"
	keyHash := merkle.HashKey(probe)
	bucket := merkle.BucketIndex(probe)
	var end uint32
	for _, vr := range m.r.GetReplicaVnodeRanges(m.selfID, m.replicationFactor) {
		if vr.Contains(keyHash) {
			end = vr.End
		}
	}
	_, wantBuckets, _ := m.SyncState(end)
	// partial reports what a peer would be served wrongly right now, or "".
	partial := func() string {
		if keys, ok := m.BucketKeys(end, bucket); ok && !slices.Contains(keys, probe) {
			return "BucketKeys served a tree without " + probe
		}
		if _, buckets, ok := m.SyncState(end); ok && buckets[bucket] != wantBuckets[bucket] {
			return "SyncState served a partial bucket hash"
		}
		return ""
	}

	for trial := 0; trial < 20; trial++ {
		if got := pollDuringRebuild(m, partial); got != "" {
			t.Fatalf("trial %d: %s during a rebuild", trial, got)
		}
	}
}

// pollDuringRebuild runs a rebuild in the background and calls check until
// the rebuild ends, returning the first non-empty result.
func pollDuringRebuild(m *Manager, check func() string) string {
	done := make(chan struct{})
	go func() {
		defer close(done)
		rebuildDuring(m, 0, func() { /* no concurrent write */ })
	}()
	for {
		select {
		case <-done:
			return check()
		default:
		}
		if got := check(); got != "" {
			<-done
			return got
		}
	}
}
