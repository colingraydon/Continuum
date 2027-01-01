package store

import (
	"sync"
	"testing"
	"time"
)

// fakeTree mirrors the anti-entropy Merkle trees: onUpdate sets a key and
// onEvict removes it. The store must order both callbacks with its writes,
// or a removal can land after a newer write and drop a key the store holds.
type fakeTree struct {
	mu   sync.Mutex
	keys map[string]bool
}

func (f *fakeTree) has(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keys[key]
}

func (f *fakeTree) set(key string, present bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.keys[key] = present
}

// wireRacingPut connects s to a fakeTree. On the first removal of key, the
// removal callback starts a newer Put of key and gives it blockWindow to land
// before the removal applies. A removal that runs outside the store lock lets
// the Put finish first, and the tree then loses the key. A removal under the
// lock holds the Put back until after it, so the Put's update wins. Returns
// the tree and a wait for the Put.
func wireRacingPut(t *testing.T, s *Store, key string, clock uint64) (*fakeTree, func()) {
	t.Helper()
	tree := &fakeTree{keys: map[string]bool{}}
	s.SetOnUpdate(func(k string, _ uint32) { tree.set(k, true) })
	var once sync.Once
	var putDone <-chan struct{}
	s.SetOnEvict(func(k string) {
		if k == key {
			once.Do(func() {
				putDone = runAsync(func() {
					if err := s.Put(key, "newer", vclock("n", clock)); err != nil {
						t.Errorf("racing Put: %v", err)
					}
				})
				select {
				case <-putDone:
				case <-time.After(blockWindow):
				}
			})
		}
		tree.set(k, false)
	})
	return tree, func() {
		if putDone == nil {
			t.Fatal("removal callback never fired")
		}
		<-putDone
	}
}

func assertTreeMatchesStore(t *testing.T, s *Store, tree *fakeTree, key string) {
	t.Helper()
	_, inStore := mustGet(t, s, key)
	if inStore != tree.has(key) {
		t.Fatalf("key %q: inStore=%v inTree=%v; a removal callback overtook a newer write", key, inStore, tree.has(key))
	}
}

// TestEvictCallbackOrderedWithWrites is #209 for Evict.
func TestEvictCallbackOrderedWithWrites(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	mustPut(t, s, "k", 1)
	tree, wait := wireRacingPut(t, s, "k", 2)
	if err := s.Evict("k"); err != nil {
		t.Fatalf("Evict: %v", err)
	}
	wait()
	assertTreeMatchesStore(t, s, tree, "k")
}

// TestGCCallbackOrderedWithWrites is #209 for tombstone GC.
func TestGCCallbackOrderedWithWrites(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	if err := s.Delete("k", vclock("n", 1)); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	tree, wait := wireRacingPut(t, s, "k", 2)
	purged, err := s.GCTombstonesFunc(-1, s.onEvictForTest())
	if err != nil || len(purged) != 1 {
		t.Fatalf("GCTombstonesFunc = (%v, %v), want one key", purged, err)
	}
	wait()
	assertTreeMatchesStore(t, s, tree, "k")
}

// TestCompactionCallbackOrderedWithWrites is #209 for keys compaction drops.
func TestCompactionCallbackOrderedWithWrites(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	s.SetCompactionPolicy(2, 32, 1e9)
	if err := s.Delete("k", vclock("n", 1)); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	s.SetTombstoneAge("k", time.Now().Add(-48*time.Hour))
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	putFlushed(t, s, "other", 1)
	tree, wait := wireRacingPut(t, s, "k", 2)
	if ran, err := s.Compact(24 * time.Hour); !ran || err != nil {
		t.Fatalf("Compact = (%v, %v)", ran, err)
	}
	wait()
	assertTreeMatchesStore(t, s, tree, "k")
}

// onEvictForTest returns the installed evict callback.
func (s *Store) onEvictForTest() func(string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.onEvict
}
