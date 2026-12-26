package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// openWithTrees recovers the store in dir and builds the anti-entropy manager
// the way startAntiEntropy does, restoring the Merkle snapshot when it matches.
func openWithTrees(t *testing.T, dir string) (*store.Store, *persistence, *antientropy.Manager) {
	t.Helper()
	const self = "n1"
	s, p, err := recoverStore(dir, self, antientropy.GCTTL, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	r := ring.NewRing(8)
	r.AddNode(self, "localhost:1")
	ae := antientropy.NewWithSnapshot(r, s, self, 1, time.Second, merkleSnapshotPath(dir))
	s.SetOnUpdate(ae.Update)
	s.SetOnEvict(ae.RemoveFromTrees)
	return s, p, ae
}

// treesHold reports whether the manager's trees contain key, read back through
// a snapshot written to a scratch path.
func treesHold(t *testing.T, ae *antientropy.Manager, key string) bool {
	t.Helper()
	path := filepath.Join(t.TempDir(), "probe.json")
	if err := ae.SaveSnapshot(path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var snap struct {
		Trees map[string]map[string]uint32 `json:"trees"`
	}
	if err := json.Unmarshal(data, &snap); err != nil {
		t.Fatal(err)
	}
	for _, tr := range snap.Trees {
		if _, ok := tr[key]; ok {
			return true
		}
	}
	return false
}

// A compaction that drops an aged tombstone changes the store without
// advancing LastSeq. If the run then crashes, the clean-shutdown snapshot from
// before it still matches LastSeq, so the next start must not restore it: the
// trees would hold a key the store no longer has.
func TestMerkleSnapshotNotReusedAfterCrash(t *testing.T) {
	dir := t.TempDir()

	// Run 1: an aged tombstone for "dead" in the tables, then a clean shutdown.
	s, p, ae := openWithTrees(t, dir)
	c := store.NewClock().Increment("n1")
	_ = s.Put("dead", "v", c)
	_ = s.Delete("dead", c.Increment("n1"))
	s.SetTombstoneAge("dead", time.Now().Add(-48*time.Hour))
	_ = s.Flush()
	_ = s.Put("live", "v", c)
	_ = s.Flush()
	if err := p.finalize(); err != nil {
		t.Fatal(err)
	}
	if err := ae.SaveSnapshot(merkleSnapshotPath(dir)); err != nil {
		t.Fatal(err)
	}

	// Run 2: restores the snapshot, compaction drops the tombstone, crash.
	s, p, ae = openWithTrees(t, dir)
	if !treesHold(t, ae, "dead") {
		t.Fatal("setup: restored trees should hold the tombstone")
	}
	s.SetCompactionPolicy(2, 32, 100)
	if merged, err := s.Compact(antientropy.GCTTL); err != nil || !merged {
		t.Fatalf("compact: merged=%v err=%v", merged, err)
	}
	if treesHold(t, ae, "dead") {
		t.Fatal("setup: live trees should drop the compacted tombstone")
	}
	_ = s.CloseTables()
	crashWAL(t, p)

	// Run 3: the trees must match the store, which no longer has "dead".
	s, _, ae = openWithTrees(t, dir)
	if _, found, _ := s.Get("dead"); found {
		t.Fatal("setup: dropped tombstone came back in the store")
	}
	if treesHold(t, ae, "dead") {
		t.Fatalf("restored trees hold %q, which the store no longer has", "dead")
	}
}
