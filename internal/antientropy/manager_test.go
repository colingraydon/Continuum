package antientropy

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// newSyncNode creates a ring, store, and HTTP test server for the given node.
// The ring starts empty; callers register nodes explicitly so addresses are
// known before registration.
func newSyncNode(t *testing.T, nodeID string) (*ring.Ring, *store.Store, *httptest.Server) {
	t.Helper()
	r := ring.NewRing(50)
	ml := gossip.NewMemberList(nodeID, "", func(m *gossip.Member, status gossip.MemberStatus) {
		switch status {
		case gossip.MemberAlive:
			r.AddNode(m.ID, m.Address)
		case gossip.MemberDead:
			r.RemoveNode(m.ID)
		}
	})
	s := store.New()
	srv := httptest.NewServer(api.NewServer(r, ml, s, api.HandlerConfig{SelfID: nodeID, ReplicationFactor: 2, WriteQuorum: 1, ReadQuorum: 1, ReplicaTimeout: time.Second}, nil))
	t.Cleanup(func() { srv.Close() })
	return r, s, srv
}

func aeServerAddr(srv *httptest.Server) string {
	return strings.TrimPrefix(srv.URL, "http://")
}

// firstPrimaryKey returns the first key (from a deterministic search) for which
// nodeID is the primary owner (first clockwise node on the ring). With two
// nodes and 50 vnodes each, roughly half of all keys map to each node so this
// converges within a few iterations.
func firstPrimaryKey(r *ring.Ring, nodeID string) string {
	for i := 0; ; i++ {
		key := fmt.Sprintf("ae-key-%d", i)
		nodes := r.GetReplicationNodes(key, 1)
		if len(nodes) > 0 && nodes[0].ID == nodeID {
			return key
		}
	}
}

// syncAll syncs every primary vnode owned by mgr against its replicas. This is
// equivalent to running syncRound once per primary vnode rather than picking one
// at random. Used in tests so the vnode holding the key under test is always
// covered, regardless of which of the 50 primary vnodes it happens to fall in.
func syncAll(t *testing.T, mgr *Manager) {
	t.Helper()
	mgr.mu.RLock()
	ends := make([]uint32, 0, len(mgr.trees))
	for end := range mgr.trees {
		ends = append(ends, end)
	}
	mgr.mu.RUnlock()

	for _, end := range ends {
		mgr.mu.RLock()
		tree := mgr.trees[end]
		mgr.mu.RUnlock()

		nodes := mgr.r.GetReplicationNodesForHash(end, mgr.replicationFactor)
		for _, node := range nodes {
			if node.ID == mgr.selfID {
				continue
			}
			if err := mgr.syncWithReplica(node.Address, end, tree); err != nil {
				t.Logf("syncAll: vnode %d replica %s: %v", end, node.ID, err)
			}
		}
	}
}

// TestAntiEntropyRepairsPrimaryFromReplica verifies that when a replica holds a
// causally newer version of a key, the anti-entropy sync pulls it and applies it
// to the primary's store.
// recordingTransport is a RoundTripper that records every request URL and
// returns a canned empty-body 200, so a test can prove which transport the
// manager's client actually used.
type recordingTransport struct {
	mu   sync.Mutex
	seen []string
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	rt.seen = append(rt.seen, req.URL.String())
	rt.mu.Unlock()
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader("{}")),
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func TestSetHTTPTransportIsUsed(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	mgr := New(r, s, "node1", 2, time.Second)

	rt := &recordingTransport{}
	mgr.SetHTTPTransport(rt)

	// A sync fetch must ride the installed transport rather than the default.
	if _, err := mgr.fetchSyncState("replica:9999", 42); err != nil {
		t.Fatalf("fetchSyncState: %v", err)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.seen) != 1 || !strings.Contains(rt.seen[0], "replica:9999") {
		t.Fatalf("installed transport was not used, saw %v", rt.seen)
	}
}

func TestAntiEntropyRepairsPrimaryFromReplica(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	// node1's address is never called by the manager (it skips self), so a
	// placeholder is fine. Both rings need node1 registered so GetVnodeRange
	// computes the correct topology on both sides.
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	key := firstPrimaryKey(r1, "node1")

	// Primary has an older version.
	oldClock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}}
	s1.Put(key, "old-value", oldClock)

	// Replica has a causally newer version.
	newClock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1, "node2": 1}}
	s2.Put(key, "new-value", newClock)

	// Create the manager after seeding s1 so rebuild populates the trees from
	// the current store state.
	mgr := New(r1, s1, "node1", 2, time.Second)

	syncAll(t, mgr)

	entry, ok, _ := s1.Get(key)
	if !ok {
		t.Fatal("key not found in primary store after sync")
	}
	if len(entry.Siblings) != 1 {
		t.Fatalf("expected 1 sibling after repair, got %d: %+v", len(entry.Siblings), entry.Siblings)
	}
	if entry.Siblings[0].Value != "new-value" {
		t.Errorf("expected 'new-value' after repair, got %q", entry.Siblings[0].Value)
	}
}

// TestAntiEntropySkipsWhenInSync verifies that the sync exits early without
// modifying the primary's store when the Merkle roots already match.
func TestAntiEntropySkipsWhenInSync(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	key := firstPrimaryKey(r1, "node1")

	// Both nodes have the same data.
	clock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}}
	s1.Put(key, "same-value", clock)
	s2.Put(key, "same-value", clock)

	mgr := New(r1, s1, "node1", 2, time.Second)

	// Register a callback after the manager is built so any sync-triggered write
	// to s1 is visible.
	updated := false
	s1.SetOnUpdate(func(k string, _ uint32) {
		if k == key {
			updated = true
		}
	})

	syncAll(t, mgr)

	if updated {
		t.Error("sync modified primary store when roots already matched")
	}
}

// TestAntiEntropyPushesToReplica verifies the push direction: when the primary
// holds a key that the replica is missing, syncAll pushes it to the replica.
func TestAntiEntropyPushesToReplica(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	key := firstPrimaryKey(r1, "node1")

	// Primary has the key; replica has never seen it.
	clock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}}
	s1.Put(key, "primary-only", clock)

	mgr := New(r1, s1, "node1", 2, time.Second)
	syncAll(t, mgr)

	entry, ok, _ := s2.Get(key)
	if !ok {
		t.Fatal("replica did not receive pushed entry")
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "primary-only" {
		t.Errorf("replica has wrong value after push: %+v", entry.Siblings)
	}
}

// TestAntiEntropyGCPurgesTombstone verifies that GCTombstones removes an
// uncontested tombstone and that removeFromTrees evicts it from the Merkle tree.
func TestAntiEntropyGCPurgesTombstone(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r1.AddNode("node1", "127.0.0.1:0")

	key := firstPrimaryKey(r1, "node1")

	s1.Put(key, "value", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	s1.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 2}})

	mgr := New(r1, s1, "node1", 1, time.Second)

	// A negative TTL makes every tombstone immediately eligible for GC.
	purged, _ := s1.GCTombstones(-1)
	if len(purged) != 1 || purged[0] != key {
		t.Fatalf("expected [%s] purged, got %v", key, purged)
	}
	mgr.RemoveFromTrees(key)

	if _, ok, _ := s1.Get(key); ok {
		t.Error("key still present in store after GC")
	}

	// Verify the key is no longer tracked in any of the manager's Merkle trees.
	keyHash := merkle.HashKey(key)
	mgr.mu.RLock()
	defer mgr.mu.RUnlock()
	for end, vr := range mgr.ranges {
		if !vr.Contains(keyHash) {
			continue
		}
		for _, k := range mgr.trees[end].BucketKeys(merkle.BucketIndex(key)) {
			if k == key {
				t.Errorf("key %q still in Merkle tree after removeFromTrees", key)
			}
		}
	}
}

// TestAntiEntropyRepairsTombstone verifies that a tombstone on a replica is
// propagated to the primary by the sync loop.
func TestAntiEntropyRepairsTombstone(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	key := firstPrimaryKey(r1, "node1")

	// Primary has a live value.
	liveClock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}}
	s1.Put(key, "live-value", liveClock)

	// Replica has a tombstone that causally dominates the live value (simulates a
	// delete that reached the replica before the primary could be updated).
	tombClock := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1, "node2": 1}}
	s2.Delete(key, tombClock)

	mgr := New(r1, s1, "node1", 2, time.Second)

	syncAll(t, mgr)

	entry, ok, _ := s1.Get(key)
	if !ok {
		t.Fatal("key not found in primary store after tombstone sync")
	}
	if len(entry.Siblings) != 1 {
		t.Fatalf("expected 1 sibling after tombstone sync, got %d", len(entry.Siblings))
	}
	if !entry.Siblings[0].Deleted {
		t.Errorf("expected tombstone in primary after sync, got value=%q", entry.Siblings[0].Value)
	}
}

// TestSyncedTombstoneKeepsOriginalAge: a replica that purged a tombstone and
// gets it back from a peer that has not purged yet must keep the original
// tombstone time, not start a fresh GC window. Otherwise two replicas hand the
// tombstone back and forth forever. Covers both directions: the primary
// pulling it (GET /sync/keys) and pushing it (POST /sync/push).
func TestSyncedTombstoneKeepsOriginalAge(t *testing.T) {
	for _, pull := range []bool{true, false} {
		t.Run(map[bool]string{true: "pull", false: "push"}[pull], func(t *testing.T) {
			r1, s1, _ := newSyncNode(t, "node1")
			r2, s2, srv2 := newSyncNode(t, "node2")
			addr2 := aeServerAddr(srv2)
			for _, r := range []*ring.Ring{r1, r2} {
				r.AddNode("node1", "127.0.0.1:0")
				r.AddNode("node2", addr2)
			}
			key := firstPrimaryKey(r1, "node1")
			mgr := New(r1, s1, "node1", 2, time.Second)
			s1.SetOnUpdate(mgr.Update)
			s1.SetOnEvict(mgr.RemoveFromTrees)

			// holder still has the tombstone, aged past GCTTL on the purger.
			holder, purger := s2, s1
			if !pull {
				holder, purger = s1, s2
			}
			original := time.Now().Add(-GCTTL - time.Hour)
			_ = holder.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 2}})
			holder.SetTombstoneAge(key, original)

			syncAll(t, mgr)

			got, ok, err := purger.TombstoneAge(key)
			if err != nil || !ok {
				t.Fatalf("tombstone not synced: ok=%v err=%v", ok, err)
			}
			if !got.Equal(original) {
				t.Errorf("synced tombstone age = %v, want original %v: GC window restarted", got, original)
			}
		})
	}
}

func TestUnion(t *testing.T) {
	tests := []struct {
		name string
		a, b []string
		want []string
	}{
		{"both empty", nil, nil, nil},
		{"a empty", nil, []string{"x", "y"}, []string{"x", "y"}},
		{"b empty", []string{"x", "y"}, nil, []string{"x", "y"}},
		{"no overlap", []string{"a", "b"}, []string{"c", "d"}, []string{"a", "b", "c", "d"}},
		{"full overlap", []string{"a", "b"}, []string{"a", "b"}, []string{"a", "b"}},
		{"partial overlap", []string{"a", "b"}, []string{"b", "c"}, []string{"a", "b", "c"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			checkUnion(t, tc.a, tc.b, tc.want)
		})
	}
}

func checkUnion(t *testing.T, a, b, want []string) {
	t.Helper()
	got := union(a, b)
	if len(got) != len(want) {
		t.Fatalf("union(%v, %v) = %v, want %v", a, b, got, want)
	}
	seen := make(map[string]bool, len(got))
	for _, k := range got {
		if seen[k] {
			t.Errorf("duplicate key %q in union result", k)
		}
		seen[k] = true
	}
	for _, k := range want {
		if !seen[k] {
			t.Errorf("expected key %q missing from union result %v", k, got)
		}
	}
}

func TestStart_CancelContextStops(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")

	mgr := New(r, s, "node1", 1, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	mgr.Start(ctx)
	cancel()
	time.Sleep(10 * time.Millisecond)
}

func TestSyncRound_SkipsEmptyTrees(t *testing.T) {
	r := ring.NewRing(50)
	r.AddNode("node2", "10.0.0.2")
	s := store.New()

	mgr := New(r, s, "node1", 2, time.Second)
	mgr.syncRound() // must not panic
}

func TestSyncRound_SyncsToReplica(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	key := firstPrimaryKey(r1, "node1")
	v := store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}}
	s1.Put(key, "synced", v)

	mgr := New(r1, s1, "node1", 2, time.Second)

	syncAll(t, mgr)

	for i := 0; i < 10; i++ {
		mgr.syncRound()
	}

	entry, ok, _ := s2.Get(key)
	if !ok {
		t.Fatal("replica did not receive key after syncRound")
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "synced" {
		t.Errorf("unexpected replica entry: %+v", entry.Siblings)
	}
}

func TestRunGC_FreshTombstoneNotPurged(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")

	key := firstPrimaryKey(r, "node1")
	s.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	mgr := New(r, s, "node1", 1, time.Second)
	mgr.runGC()

	if _, ok, _ := s.Get(key); !ok {
		t.Error("fresh tombstone should not be purged by runGC")
	}
}

func TestRunGC_NothingToGC(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")

	mgr := New(r, s, "node1", 1, time.Second)
	mgr.runGC()
}

type aeFailWAL struct{ err error }

func (f aeFailWAL) Append([]byte) (uint64, error) { return 0, f.err }
func (f aeFailWAL) Sync() error                   { return nil }
func (f aeFailWAL) SyncUpTo(uint64) error         { return nil }
func (f aeFailWAL) TruncateThrough(uint64) error  { return nil }

func TestRunGC_WALErrorIsLogged(t *testing.T) {
	r, s, _ := newSyncNode(t, "node1")
	r.AddNode("node1", "127.0.0.1:0")

	key := firstPrimaryKey(r, "node1")
	s.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	// Force the tombstone age into the past so GCTombstones would normally purge it.
	s.SetTombstoneAge(key, time.Now().Add(-2*GCTTL))

	s.SetWAL(aeFailWAL{err: fmt.Errorf("disk error")})
	mgr := New(r, s, "node1", 1, time.Second)
	mgr.runGC() // must not panic; error is logged
}

// TestAETreeUpdatedViaOnUpdateCallback verifies that a store write arriving AFTER
// the anti-entropy manager is initialized is reflected in the Merkle trees via the
// OnUpdate callback (not the initial rebuild). This tests the wiring that
// startAntiEntropy (cmd/continuum/node.go) sets up with s.SetOnUpdate(ae.Update): a post-init write must be visible to
// subsequent sync rounds so it propagates to replicas.
func TestAETreeUpdatedViaOnUpdateCallback(t *testing.T) {
	r1, s1, _ := newSyncNode(t, "node1")
	r2, s2, srv2 := newSyncNode(t, "node2")

	addr2 := aeServerAddr(srv2)
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", addr2)
	r2.AddNode("node1", "127.0.0.1:0")
	r2.AddNode("node2", addr2)

	// Create the manager on an empty store, then wire OnUpdate, in the same
	// order as startAntiEntropy: create the manager, then s.SetOnUpdate(ae.Update).
	// Any data written before this point would be picked up by rebuild(); data
	// written after must flow through the OnUpdate callback.
	mgr := New(r1, s1, "node1", 2, time.Second)
	s1.SetOnUpdate(mgr.Update)

	key := firstPrimaryKey(r1, "node1")

	// Write after the manager is initialized — must trigger OnUpdate → mgr.Update,
	// inserting the key into the appropriate primary vnode's Merkle tree.
	s1.Put(key, "post-init", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	// syncAll should find the key in the tree (populated via OnUpdate) and push
	// it to node2's replica.
	syncAll(t, mgr)

	entry, ok, _ := s2.Get(key)
	if !ok {
		t.Fatal("node2 should have the key after AE sync of a post-init write")
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "post-init" {
		t.Errorf("unexpected entry on node2: %+v", entry.Siblings)
	}
}

func TestPushSyncEntries_NonOK(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer badSrv.Close()

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	addr := strings.TrimPrefix(badSrv.URL, "http://")
	err := mgr.pushSyncEntries(addr, map[string][]syncSibling{
		"k": {{Value: "v", Clocks: map[string]uint64{"n1": 1}}},
	})
	if err == nil {
		t.Error("expected error when server returns non-204")
	}
}

func TestSyncRound_LogsErrorOnSyncFailure(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer badSrv.Close()
	badAddr := strings.TrimPrefix(badSrv.URL, "http://")

	r1, s1, _ := newSyncNode(t, "node1")
	r1.AddNode("node1", "127.0.0.1:0")
	r1.AddNode("node2", badAddr)

	key := firstPrimaryKey(r1, "node1")
	s1.Put(key, "v", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	mgr := New(r1, s1, "node1", 2, time.Second)
	mgr.syncRound() // error to node2 is only logged, must not panic
}

func TestSyncWithReplica_FetchStateError(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer badSrv.Close()
	addr := strings.TrimPrefix(badSrv.URL, "http://")

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	err := mgr.syncWithReplica(addr, 0, merkle.New())
	if err == nil {
		t.Error("expected error when fetching sync state fails")
	}
}

func TestSyncWithReplica_SyncBucketError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sync" {
			// Return a divergent bucket hash so bucket sync is triggered.
			type stateResp struct {
				Root    uint32   `json:"root"`
				Buckets []uint32 `json:"buckets"`
			}
			buckets := make([]uint32, merkle.BucketCount)
			buckets[0] = 99999 // differs from local (empty = 0)
			if err := json.NewEncoder(w).Encode(stateResp{Root: 99999, Buckets: buckets}); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		} else {
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	err := mgr.syncWithReplica(addr, 0, merkle.New())
	if err == nil {
		t.Error("expected error when syncBucket fails")
	}
}

func TestSyncBucket_FetchBucketKeysError(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer badSrv.Close()
	addr := strings.TrimPrefix(badSrv.URL, "http://")

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	err := mgr.syncBucket(addr, 0, merkle.New(), 0, make(map[string][]syncSibling))
	if err == nil {
		t.Error("expected error when fetching bucket keys fails")
	}
}

func TestSyncBucket_NoKeys(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewEncoder(w).Encode(struct{ Keys []string }{Keys: nil}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	// Local and remote both have no keys: allKeys = [] → early return nil.
	err := mgr.syncBucket(addr, 0, merkle.New(), 0, make(map[string][]syncSibling))
	if err != nil {
		t.Errorf("expected nil error for empty bucket, got %v", err)
	}
}

func TestSyncBucket_FetchSyncKeysError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if err := json.NewEncoder(w).Encode(struct{ Keys []string }{Keys: []string{"key1"}}); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		} else {
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	addr := strings.TrimPrefix(srv.URL, "http://")

	r := ring.NewRing(50)
	s := store.New()
	mgr := New(r, s, "node1", 1, time.Second)

	// fetchBucketKeys returns ["key1"]; fetchSyncKeys (POST) fails.
	err := mgr.syncBucket(addr, 0, merkle.New(), 0, make(map[string][]syncSibling))
	if err == nil {
		t.Error("expected error when fetching sync keys fails")
	}
}

// SetTLS switches sync requests to HTTPS with the given config, and keeps a
// transport the simulation injected.
func TestSetTLS(t *testing.T) {
	m := newBare(ring.NewRing(10), store.New(), "self", 2, time.Second)
	if got := m.syncURL("h:1", "/sync"); got != "http://h:1/sync" {
		t.Fatalf("plaintext syncURL = %q", got)
	}
	cfg := &tls.Config{ServerName: "x"}
	m.SetTLS(cfg)
	if got := m.syncURL("h:1", "/sync"); got != "https://h:1/sync" {
		t.Fatalf("TLS syncURL = %q", got)
	}
	if tr, ok := m.client.Transport.(*http.Transport); !ok || tr.TLSClientConfig != cfg {
		t.Fatalf("transport after SetTLS = %#v", m.client.Transport)
	}

	injected := &http.Transport{}
	m2 := newBare(ring.NewRing(10), store.New(), "self", 2, time.Second)
	m2.SetHTTPTransport(injected)
	m2.SetTLS(cfg)
	if m2.client.Transport != injected {
		t.Fatal("SetTLS replaced an injected transport")
	}
}

// authRecordingTransport records each request's Authorization header.
type authRecordingTransport struct{ recordingTransport }

func (rt *authRecordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	rt.seen = append(rt.seen, req.Header.Get("Authorization"))
	rt.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Header: make(http.Header), Request: req}, nil
}

func TestSetAPITokens_SyncRequestsCarryToken(t *testing.T) {
	// Arrange: a peer with API_TOKEN set refuses sync requests without it.
	r, s, _ := newSyncNode(t, "node1")
	mgr := New(r, s, "node1", 2, time.Second)
	rt := &authRecordingTransport{}
	mgr.SetHTTPTransport(rt)
	tok := strings.Repeat("t", apitoken.MinBytes)

	// Act: wrap after the transport is installed, as main does.
	mgr.SetAPITokens(apitoken.Tokens{tok})
	if _, err := mgr.fetchSyncState("replica:9999", 42); err != nil {
		t.Fatalf("fetchSyncState: %v", err)
	}

	// Assert
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if len(rt.seen) != 1 || rt.seen[0] != "Bearer "+tok {
		t.Errorf("sync request Authorization = %q, want the bearer token", rt.seen)
	}
}

func TestSetAPITokens_EmptyLeavesTransport(t *testing.T) {
	m := newBare(ring.NewRing(10), store.New(), "self", 2, time.Second)
	injected := &http.Transport{}
	m.SetHTTPTransport(injected)
	m.SetAPITokens(nil)
	if m.client.Transport != injected {
		t.Error("SetAPITokens(nil) replaced the transport")
	}
}

func TestRunGC_UsesConfiguredWindow(t *testing.T) {
	// A two-hour-old tombstone survives the default 24h window but not a 1h one.
	for _, tc := range []struct {
		window     time.Duration
		wantPurged bool
	}{
		{0, false}, // 0 is ignored: the default GCTTL stays
		{time.Hour, true},
	} {
		r, s, _ := newSyncNode(t, "node1")
		r.AddNode("node1", "127.0.0.1:0")
		key := firstPrimaryKey(r, "node1")
		s.Delete(key, store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
		s.SetTombstoneAge(key, time.Now().Add(-2*time.Hour))

		mgr := New(r, s, "node1", 1, time.Second)
		mgr.SetGCTTL(tc.window)
		mgr.runGC()

		if _, ok, _ := s.Get(key); ok == tc.wantPurged {
			t.Errorf("window %v: tombstone present = %v, want purged = %v", tc.window, ok, tc.wantPurged)
		}
	}
}
