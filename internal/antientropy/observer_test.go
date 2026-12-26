package antientropy

import (
	"sync"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// recordingObserver counts sync results, pushed keys and purged tombstones.
type recordingObserver struct {
	mu      sync.Mutex
	results map[string]int
	pushed  int
	purged  int
}

func (o *recordingObserver) VnodeSynced(result string, keysPushed int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.results == nil {
		o.results = map[string]int{}
	}
	o.results[result]++
	o.pushed += keysPushed
}

func (o *recordingObserver) TombstonesPurged(n int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.purged += n
}

func TestObserver_ReportsSyncResults(t *testing.T) {
	// Arrange: node1 holds one key node2 lacks, so exactly one vnode diverges
	// and is repaired by pushing that key; every other vnode is in sync.
	r1, s1, _ := newSyncNode(t, "node1")
	r2, _, srv2 := newSyncNode(t, "node2")
	addr2 := aeServerAddr(srv2)
	for _, r := range []*ring.Ring{r1, r2} {
		r.AddNode("node1", "127.0.0.1:0")
		r.AddNode("node2", addr2)
	}
	key := firstPrimaryKey(r1, "node1")
	s1.Put(key, "v", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	mgr := New(r1, s1, "node1", 2, time.Second)
	obs := &recordingObserver{}
	mgr.SetObserver(obs)

	// Act
	syncAll(t, mgr)

	// Assert
	obs.mu.Lock()
	defer obs.mu.Unlock()
	if obs.results[SyncRepaired] != 1 || obs.pushed != 1 {
		t.Errorf("repaired=%d pushed=%d, want 1 and 1", obs.results[SyncRepaired], obs.pushed)
	}
	if obs.results[SyncInSync] == 0 || obs.results[SyncFailed] != 0 {
		t.Errorf("results = %v, want in_sync for the other vnodes and no failures", obs.results)
	}
}

func TestObserver_ReportsFailedSync(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")
	mgr := New(r, s, "node1", 2, 200*time.Millisecond)
	obs := &recordingObserver{}
	mgr.SetObserver(obs)
	tree := mgrTreeFor(t, mgr)

	_ = mgr.syncWithReplica("127.0.0.1:1", 42, tree) // nothing listens on port 1

	obs.mu.Lock()
	defer obs.mu.Unlock()
	if obs.results[SyncFailed] != 1 {
		t.Errorf("results = %v, want one failed", obs.results)
	}
}

// mgrTreeFor returns one of mgr's vnode trees after a rebuild.
func mgrTreeFor(t *testing.T, mgr *Manager) *merkle.Tree {
	t.Helper()
	mgr.maybeRebuild()
	mgr.mu.RLock()
	defer mgr.mu.RUnlock()
	for _, tree := range mgr.trees {
		return tree
	}
	t.Fatal("manager has no vnode trees")
	return nil
}

func TestObserver_ReportsPurgedTombstones(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")
	key := firstPrimaryKey(r, "node1")
	s.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	s.SetTombstoneAge(key, time.Now().Add(-2*GCTTL))
	mgr := New(r, s, "node1", 1, time.Second)
	obs := &recordingObserver{}
	mgr.SetObserver(obs)

	mgr.runGC()

	if obs.purged != 1 {
		t.Errorf("purged = %d, want 1", obs.purged)
	}
}

func TestSetObserver_NilRestoresNop(t *testing.T) {
	mgr := New(ring.NewRing(10), store.New(), "self", 1, time.Second)
	mgr.SetObserver(nil)
	mgr.obs().VnodeSynced(SyncInSync, 0) // must not panic
}
