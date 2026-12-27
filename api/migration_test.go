package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// newMigrationTestNode creates a handler+server with configurable RF/WQ/RQ.
func newMigrationTestNode(t *testing.T, selfID string, rf, wq, rq int) (*httptest.Server, *Handler) {
	t.Helper()
	return startTestNode(t, withSelf(selfID), withVnodes(50), withGossipAddr(""), withQuorum(rf, wq, rq))
}

// TestCleanupStaleKeys_EvictsNonOwned verifies that a key not in this node's
// replica set is removed from the local store.
func TestCleanupStaleKeys_EvictsNonOwned(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	h.ring.AddNode("node1", "addr1")
	h.ring.AddNode("node2", "addr2")

	// Find a key that hashes to node2 (RF=1, so node2 is the sole owner).
	var node2Key string
	for _, candidate := range []string{"alpha", "beta", "gamma", "delta", "epsilon"} {
		nodes := h.ring.GetReplicationNodes(candidate, 1)
		if len(nodes) > 0 && nodes[0].ID == "node2" {
			node2Key = candidate
			break
		}
	}
	if node2Key == "" {
		t.Skip("no test key found that routes to node2 with this ring config")
	}

	h.store.Put(node2Key, "stale", store.VectorClockVersion{Clocks: map[string]uint64{"node2": 1}})
	h.CleanupStaleKeys()

	if _, ok, _ := h.store.Get(node2Key); ok {
		t.Errorf("key %q should have been evicted (owned by node2, not node1)", node2Key)
	}
}

// TestCleanupStaleKeys_KeepsOwnedKeys verifies that keys this node owns are
// not evicted.
func TestCleanupStaleKeys_KeepsOwnedKeys(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	h.ring.AddNode("node1", "addr1")
	h.ring.AddNode("node2", "addr2")

	var node1Key string
	for _, candidate := range []string{"alpha", "beta", "gamma", "delta", "epsilon"} {
		nodes := h.ring.GetReplicationNodes(candidate, 1)
		if len(nodes) > 0 && nodes[0].ID == "node1" {
			node1Key = candidate
			break
		}
	}
	if node1Key == "" {
		t.Skip("no test key found that routes to node1 with this ring config")
	}

	h.store.Put(node1Key, "mine", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	h.CleanupStaleKeys()

	if _, ok, _ := h.store.Get(node1Key); !ok {
		t.Errorf("key %q should NOT have been evicted (owned by node1)", node1Key)
	}
}

// TestCleanupStaleKeys_EmptyStore verifies cleanup is a no-op on an empty store.
func TestCleanupStaleKeys_EmptyStore(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	h.ring.AddNode("node1", "addr1")
	h.CleanupStaleKeys() // must not panic
}

// TestBootstrap_PullsFromSources verifies that Bootstrap fetches keys in the
// joining node's primary vnode ranges from the existing nodes.
func TestBootstrap_PullsFromSources(t *testing.T) {
	existSrv, existHandler := newMigrationTestNode(t, "existing", 2, 1, 1)
	existAddr := serverAddress(existSrv)

	joinSrv, joinHandler := newMigrationTestNode(t, "joining", 2, 1, 1)
	joinAddr := serverAddress(joinSrv)

	for _, h := range []*Handler{existHandler, joinHandler} {
		h.ring.AddNode("existing", existAddr)
		h.ring.AddNode("joining", joinAddr)
	}

	// Find a key in the joining node's primary vnode ranges to seed on existing.
	var migrKey string
	for _, vr := range joinHandler.ring.GetPrimaryVnodeRanges("joining") {
		for _, c := range []string{"apple", "banana", "cherry", "date", "elderberry", "fig", "grape"} {
			if vr.Contains(merkle.HashKey(c)) {
				migrKey = c
				break
			}
		}
		if migrKey != "" {
			break
		}
	}
	if migrKey == "" {
		t.Skip("no test key found in joining node's primary ranges")
	}

	existHandler.store.Put(migrKey, "migrated-value",
		store.VectorClockVersion{Clocks: map[string]uint64{"existing": 1}})

	mustBootstrap(t, joinHandler)

	entry, ok, _ := joinHandler.store.Get(migrKey)
	if !ok {
		t.Fatalf("Bootstrap should have pulled %q from existing into joining", migrKey)
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "migrated-value" {
		t.Errorf("unexpected entry after bootstrap: %+v", entry)
	}
}

// TestPushKeysToSuccessors_SendsToAliveReplicas verifies that PushKeysToSuccessors
// delivers all locally-held keys to alive replica nodes.
func TestPushKeysToSuccessors_SendsToAliveReplicas(t *testing.T) {
	node2Srv, node2Handler := newMigrationTestNode(t, "node2", 2, 1, 1)
	addr2 := serverAddress(node2Srv)

	_, node1Handler := newMigrationTestNode(t, "node1", 2, 1, 1)

	node1Handler.ring.AddNode("node1", "127.0.0.1:0")
	node1Handler.ring.AddNode("node2", addr2)
	node2Handler.ring.AddNode("node1", "127.0.0.1:0")
	node2Handler.ring.AddNode("node2", addr2)
	node1Handler.memberList.Add("node2", addr2)

	node1Handler.store.Put("push-key", "push-value",
		store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	node1Handler.PushKeysToSuccessors()

	entry, ok, _ := node2Handler.store.Get("push-key")
	if !ok {
		t.Fatal("node2 should have received push-key from PushKeysToSuccessors")
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "push-value" {
		t.Errorf("unexpected entry on node2: %+v", entry)
	}
}

// leaveCluster is a three-node ring a, b, c at the given RF, seen from a (the
// node about to leave). b and c run real servers so pushes land in their
// stores.
type leaveCluster struct {
	leaving *Handler
	peers   map[string]*Handler
}

func newLeaveCluster(t *testing.T, rf int) leaveCluster {
	t.Helper()
	_, a := newMigrationTestNode(t, "a", rf, 1, 1)
	lc := leaveCluster{leaving: a, peers: map[string]*Handler{}}
	addrs := map[string]string{"a": "127.0.0.1:0"}
	for _, id := range []string{"b", "c"} {
		srv, h := newMigrationTestNode(t, id, rf, 1, 1)
		lc.peers[id] = h
		addrs[id] = serverAddress(srv)
		a.memberList.Add(id, addrs[id])
	}
	for _, h := range []*Handler{a, lc.peers["b"], lc.peers["c"]} {
		for id, addr := range addrs {
			h.ring.AddNode(id, addr)
		}
	}
	return lc
}

// heirKey finds a key a replicates now whose replica set without a holds a
// node that does not replicate it now: the node that inherits a's slot.
func (lc leaveCluster) heirKey(t *testing.T, rf int) (key, heir string) {
	t.Helper()
	after := lc.leaving.ring.Without("a")
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("leave-%d", i)
		now := lc.leaving.ring.GetReplicationNodes(k, rf)
		if !nodeInList(now, "a") {
			continue
		}
		for _, n := range after.GetReplicationNodes(k, rf) {
			if !nodeInList(now, n.ID) {
				return k, n.ID
			}
		}
	}
	t.Fatal("no key with a new heir found")
	return "", ""
}

func nodeInList(nodes []*ring.Node, id string) bool {
	for _, n := range nodes {
		if n.ID == id {
			return true
		}
	}
	return false
}

// TestPushKeysToSuccessors_ReachesNodeThatTakesOver covers #155: a graceful
// leave must push each key to the node that inherits the leaving node's slot,
// not only to the replicas that already hold it. At RF=1 the current replica
// set minus self is empty, so without this every key on the leaving node was
// lost.
func TestPushKeysToSuccessors_ReachesNodeThatTakesOver(t *testing.T) {
	for _, rf := range []int{1, 2} {
		t.Run(fmt.Sprintf("rf=%d", rf), func(t *testing.T) {
			lc := newLeaveCluster(t, rf)
			key, heir := lc.heirKey(t, rf)
			lc.leaving.store.Put(key, "survives", store.VectorClockVersion{Clocks: map[string]uint64{"a": 1}})

			lc.leaving.PushKeysToSuccessors()

			entry, ok, _ := lc.peers[heir].store.Get(key)
			if !ok || len(entry.Siblings) != 1 || entry.Siblings[0].Value != "survives" {
				t.Fatalf("heir %s must receive %q on leave, got ok=%v %+v", heir, key, ok, entry)
			}
		})
	}
}

// TestPushKeysToSuccessors_SkipsDeadNodes verifies that dead nodes are not pushed to.
func TestPushKeysToSuccessors_SkipsDeadNodes(t *testing.T) {
	called := false
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		http.Error(w, "should not be called", http.StatusInternalServerError)
	}))
	t.Cleanup(dead.Close)
	deadAddr := serverAddress(dead)

	_, node1Handler := newMigrationTestNode(t, "node1", 2, 1, 1)
	node1Handler.ring.AddNode("node1", "127.0.0.1:0")
	node1Handler.ring.AddNode("node2", deadAddr)
	node1Handler.store.Put("k", "v", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})
	node1Handler.memberList.Add("node2", deadAddr)
	node1Handler.memberList.MarkDead("node2")

	node1Handler.PushKeysToSuccessors()

	if called {
		t.Error("PushKeysToSuccessors should not push to dead nodes")
	}
}

// TestE2EMigrationOnJoin is an end-to-end test of the full join flow: an
// existing node has data, a joining node bootstraps, and acquires the keys
// that fall in its primary vnode ranges.
func TestE2EMigrationOnJoin(t *testing.T) {
	existSrv, existHandler := newMigrationTestNode(t, "existing", 2, 1, 1)
	existAddr := serverAddress(existSrv)

	joinSrv, joinHandler := newMigrationTestNode(t, "joining", 2, 1, 1)
	joinAddr := serverAddress(joinSrv)

	for _, h := range []*Handler{existHandler, joinHandler} {
		h.ring.AddNode("existing", existAddr)
		h.ring.AddNode("joining", joinAddr)
	}

	var migrKey string
	for _, vr := range joinHandler.ring.GetPrimaryVnodeRanges("joining") {
		for _, c := range []string{"w", "x", "y", "z", "join", "migrate", "transfer"} {
			if vr.Contains(merkle.HashKey(c)) {
				migrKey = c
				break
			}
		}
		if migrKey != "" {
			break
		}
	}
	if migrKey == "" {
		t.Skip("no test key found in joining node's primary ranges")
	}

	existHandler.store.Put(migrKey, "original",
		store.VectorClockVersion{Clocks: map[string]uint64{"existing": 1}})

	mustBootstrap(t, joinHandler)

	entry, ok, _ := joinHandler.store.Get(migrKey)
	if !ok {
		t.Fatalf("joining node should have %q after Bootstrap", migrKey)
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "original" {
		t.Errorf("unexpected entry on joining node: %+v", entry)
	}
}

// TestE2ELeaveDataPreserved verifies the graceful leave flow: a node pushes its
// keys to successors before leaving so data survives the departure.
func TestE2ELeaveDataPreserved(t *testing.T) {
	node2Srv, node2Handler := newMigrationTestNode(t, "node2", 2, 1, 1)
	addr2 := serverAddress(node2Srv)

	_, node1Handler := newMigrationTestNode(t, "node1", 2, 1, 1)

	node1Handler.ring.AddNode("node1", "127.0.0.1:0")
	node1Handler.ring.AddNode("node2", addr2)
	node2Handler.ring.AddNode("node1", "127.0.0.1:0")
	node2Handler.ring.AddNode("node2", addr2)
	node1Handler.memberList.Add("node2", addr2)

	node1Handler.store.Put("leave-key", "leave-value",
		store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	node1Handler.PushKeysToSuccessors()

	entry, ok, _ := node2Handler.store.Get("leave-key")
	if !ok {
		t.Fatal("node2 should have leave-key after node1's graceful leave")
	}
	if len(entry.Siblings) != 1 || entry.Siblings[0].Value != "leave-value" {
		t.Errorf("unexpected entry: %+v", entry)
	}
}

// TestBootstrappingNodeRejectedAsCoordinator verifies that a bootstrapping node
// returns 503 for client reads and writes but still accepts replica sub-requests.
func TestBootstrappingNodeRejectedAsCoordinator(t *testing.T) {
	srv, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	addr := serverAddress(srv)
	h.ring.AddNode("node1", addr)
	h.memberList.SetBootstrapping("node1", true)

	// Coordinator PUT should be rejected.
	req, _ := http.NewRequest(http.MethodPut, srv.URL+"/keys/k",
		strings.NewReader(`{"value":"v"}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503 for coordinator PUT during bootstrap, got %d", resp.StatusCode)
	}

	// Coordinator GET should be rejected.
	getResp, err := http.Get(srv.URL + "/keys/k")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected 503 for coordinator GET during bootstrap, got %d", getResp.StatusCode)
	}

	// Replica PUT (X-Proxied-From) should still be accepted.
	req2, _ := http.NewRequest(http.MethodPut, srv.URL+"/keys/k",
		strings.NewReader(`{"value":"v"}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Proxied-From", "coordinator")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("replica PUT failed: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusNoContent {
		t.Errorf("expected 204 for replica PUT during bootstrap, got %d", resp2.StatusCode)
	}
}

// TestBootstrappingNodeExcludedFromReads verifies that a bootstrapping node is
// not included in the read replica set when another node coordinates a read.
func TestBootstrappingNodeExcludedFromReads(t *testing.T) {
	// node1 is the coordinator. node2 is bootstrapping (excluded from reads).
	// With RF=2 and RQ=2, excluding node2 leaves only 1 node — quorum should
	// drop to 1 (min of RQ and available non-bootstrapping nodes).
	node1Srv, node1Handler := newMigrationTestNode(t, "node1", 2, 1, 1)
	node2Srv, node2Handler := newMigrationTestNode(t, "node2", 2, 1, 1)
	addr1 := serverAddress(node1Srv)
	addr2 := serverAddress(node2Srv)

	for _, h := range []*Handler{node1Handler, node2Handler} {
		h.ring.AddNode("node1", addr1)
		h.ring.AddNode("node2", addr2)
	}

	// Mark node2 as bootstrapping via its own member list, then propagate.
	node2Handler.memberList.SetBootstrapping("node2", true)
	node1Handler.memberList.Add("node2", addr2)
	// Manually set bootstrapping on node1's view of node2.
	if m, ok := node1Handler.memberList.Get("node2"); ok {
		m.Bootstrapping = true
	}

	// Seed node1 with a value.
	node1Handler.store.Put("b-key", "b-val",
		store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	// Read from node1: should succeed using only node1 (node2 excluded).
	getResp, err := http.Get(node1Srv.URL + "/keys/b-key")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", getResp.StatusCode)
	}
}

func TestBootstrap_PullsTombstoneFromSource(t *testing.T) {
	existSrv, existHandler := newMigrationTestNode(t, "existing", 2, 1, 1)
	existAddr := serverAddress(existSrv)

	_, joinHandler := newMigrationTestNode(t, "joining", 2, 1, 1)

	for _, h := range []*Handler{existHandler, joinHandler} {
		h.ring.AddNode("existing", existAddr)
		h.ring.AddNode("joining", "127.0.0.1:0")
	}

	var tombKey string
	for _, vr := range joinHandler.ring.GetPrimaryVnodeRanges("joining") {
		for _, c := range []string{"del-alpha", "del-beta", "del-gamma", "del-delta",
			"del-epsilon", "del-zeta", "del-eta", "del-theta", "del-iota", "del-kappa"} {
			if vr.Contains(merkle.HashKey(c)) {
				tombKey = c
				break
			}
		}
		if tombKey != "" {
			break
		}
	}
	if tombKey == "" {
		t.Skip("no test key found in joining node's primary ranges")
	}

	existHandler.store.Delete(tombKey, store.VectorClockVersion{Clocks: map[string]uint64{"existing": 1}})
	mustBootstrap(t, joinHandler)

	entry, ok, _ := joinHandler.store.Get(tombKey)
	if !ok {
		t.Fatal("Bootstrap should have pulled tombstone from existing into joining")
	}
	if len(entry.Siblings) != 1 || !entry.Siblings[0].Deleted {
		t.Errorf("expected tombstone on joining, got %+v", entry.Siblings)
	}
}

func TestBootstrap_PullError(t *testing.T) {
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadAddr := strings.TrimPrefix(deadSrv.URL, "http://")
	deadSrv.Close()

	h := newTestHandler(t, withSelf("joining"), withQuorum(2, 1, 1), withoutRingWiring())
	h.ring.AddNode("existing", deadAddr)
	h.ring.AddNode("joining", "127.0.0.1:0")

	shortBootstrapRetry(t)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := h.Bootstrap(ctx); err == nil {
		t.Fatal("Bootstrap must report failure when a source stays unreachable until ctx ends")
	}
}

func mustBootstrap(t *testing.T, h *Handler) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Bootstrap(ctx); err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
}

// shortBootstrapRetry makes failed-range retries fast for the test.
func shortBootstrapRetry(t *testing.T) {
	t.Helper()
	oldMin, oldMax := bootstrapRetryMin, bootstrapRetryMax
	bootstrapRetryMin, bootstrapRetryMax = time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { bootstrapRetryMin, bootstrapRetryMax = oldMin, oldMax })
}

// keyInPrimaryRange returns a key that falls in one of id's primary ranges.
func keyInPrimaryRange(t *testing.T, r *ring.Ring, id string) string {
	t.Helper()
	ranges := r.GetPrimaryVnodeRanges(id)
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("join-%d", i)
		for _, vr := range ranges {
			if vr.Contains(merkle.HashKey(k)) {
				return k
			}
		}
	}
	t.Fatalf("no key found in %s's primary ranges", id)
	return ""
}

// failFirst serves 503 with a well-formed empty JSON body for the first n
// bucket-keys requests, then passes through to next. The JSON body makes the
// failure visible only through the status code.
func failFirst(n int, next http.Handler) http.Handler {
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		fail := r.URL.Path == "/sync/bucket-keys" && n > 0
		if fail {
			n--
		}
		mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"keys":[]}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// TestBootstrap_PullsHandedOverRange covers #162: a joiner must pull each
// primary range from the node that held it before the join, retrying a
// source that fails (even with a JSON error body) instead of leaving
// bootstrapping with the range empty. At RF=1 the live replica set of the
// range is the joiner alone, so the old owner must come from the ring
// without the joiner.
func TestBootstrap_PullsHandedOverRange(t *testing.T) {
	cases := []struct {
		name     string
		rf       int
		failures int
	}{
		{"rf=1", 1, 0},
		{"rf=2 transient 503", 2, 3},
		{"rf=1 transient 503", 1, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shortBootstrapRetry(t)
			_, existHandler := newMigrationTestNode(t, "existing", tc.rf, 1, 1)
			src := httptest.NewServer(failFirst(tc.failures, newMux(existHandler)))
			t.Cleanup(src.Close)
			_, joinHandler := newMigrationTestNode(t, "joining", tc.rf, 1, 1)
			for _, h := range []*Handler{existHandler, joinHandler} {
				h.ring.AddNode("existing", serverAddress(src))
				h.ring.AddNode("joining", "127.0.0.1:0")
			}
			key := keyInPrimaryRange(t, joinHandler.ring, "joining")
			existHandler.store.Put(key, "handed-over", store.VectorClockVersion{Clocks: map[string]uint64{"existing": 1}})

			mustBootstrap(t, joinHandler)

			entry, ok, _ := joinHandler.store.Get(key)
			if !ok || len(entry.Siblings) != 1 || entry.Siblings[0].Value != "handed-over" {
				t.Fatalf("joiner must hold %q after Bootstrap, got ok=%v %+v", key, ok, entry)
			}
		})
	}
}

// TestBootstrap_PullsNonPrimaryReplicaRanges covers #184: at RF>1 a joiner
// also slots into ranges where it is a non-primary replica, and the peer it
// pushes out of each such range evicts its copy once the joiner leaves
// bootstrapping. Bootstrap must pull those ranges too, or the key is left
// with RF-1 copies and reads through the joiner miss it.
func TestBootstrap_PullsNonPrimaryReplicaRanges(t *testing.T) {
	const rf = 2
	ids := []string{"a", "b", "c", "joining"}
	handlers := make(map[string]*Handler, len(ids))
	addrs := make(map[string]string, len(ids))
	for _, id := range ids {
		srv, h := newMigrationTestNode(t, id, rf, 1, 1)
		handlers[id], addrs[id] = h, serverAddress(srv)
	}
	for _, h := range handlers {
		for _, id := range ids {
			h.ring.AddNode(id, addrs[id])
		}
	}
	joiner := handlers["joining"]
	key := keyWithNonPrimaryReplica(t, joiner.ring, "joining", rf)
	for _, n := range joiner.ring.Without("joining").GetReplicationNodes(key, rf) {
		handlers[n.ID].store.Put(key, "replicated", store.VectorClockVersion{Clocks: map[string]uint64{n.ID: 1}})
	}

	mustBootstrap(t, joiner)
	for _, h := range handlers {
		h.CleanupStaleKeys()
	}

	var holders []string
	for _, id := range ids {
		if _, ok, _ := handlers[id].store.Get(key); ok {
			holders = append(holders, id)
		}
	}
	if len(holders) != rf || !slices.Contains(holders, "joining") {
		t.Fatalf("%s held by %v after join and cleanup, want %d copies including the joiner", key, holders, rf)
	}
}

// keyWithNonPrimaryReplica returns a key whose replica set on r includes id
// but not as primary.
func keyWithNonPrimaryReplica(t *testing.T, r *ring.Ring, id string, rf int) string {
	t.Helper()
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("replica-%d", i)
		nodes := r.GetReplicationNodes(k, rf)
		if nodes[0].ID != id && nodeInList(nodes, id) {
			return k
		}
	}
	t.Fatalf("no key has %s as a non-primary replica", id)
	return ""
}

// TestMigFetch_NonOKStatus checks that the bootstrap fetches treat a non-200
// reply as an error even when its body is valid JSON.
func TestMigFetch_NonOKStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"keys":[],"entries":{}}`))
	}))
	t.Cleanup(srv.Close)
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	addr := serverAddress(srv)
	if _, err := h.migFetchBucketKeys(addr, "", 1, 0); err == nil {
		t.Error("migFetchBucketKeys must fail on 404")
	}
	if _, err := h.migFetchSyncKeys(addr, "", []string{"k"}); err == nil {
		t.Error("migFetchSyncKeys must fail on 404")
	}
}

func TestMigFetchBucketKeys_HTTPError(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()

	_, err := h.migFetchBucketKeys(addr, "", 1, 0)
	if err == nil {
		t.Error("expected error from migFetchBucketKeys when server is unreachable")
	}
}

func TestMigFetchBucketKeys_InvalidJSON(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-json"))
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	_, err := h.migFetchBucketKeys(addr, "", 1, 0)
	if err == nil {
		t.Error("expected error from migFetchBucketKeys on invalid JSON response")
	}
}

func TestMigFetchSyncKeys_HTTPError(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()

	_, err := h.migFetchSyncKeys(addr, "", []string{"k"})
	if err == nil {
		t.Error("expected error from migFetchSyncKeys when server is unreachable")
	}
}

func TestMigFetchSyncKeys_InvalidJSON(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("not-json"))
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	_, err := h.migFetchSyncKeys(addr, "", []string{"k"})
	if err == nil {
		t.Error("expected error from migFetchSyncKeys on invalid JSON response")
	}
}

func TestMigPushSyncEntries_NonOKStatus(t *testing.T) {
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer badSrv.Close()

	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	addr := strings.TrimPrefix(badSrv.URL, "http://")
	err := h.migPushSyncEntries(addr, "", map[string][]SyncSibling{
		"k": {{Value: "v", Clocks: map[string]uint64{"n1": 1}}},
	})
	if err == nil {
		t.Error("expected error when server returns non-204")
	}
}

func TestMigPushSyncEntries_HTTPError(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()

	err := h.migPushSyncEntries(addr, "", map[string][]SyncSibling{
		"k": {{Value: "v", Clocks: map[string]uint64{"n1": 1}}},
	})
	if err == nil {
		t.Error("expected error from migPushSyncEntries when server is unreachable")
	}
}

func TestPullVnodeRange_FetchKeysError(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	addr := strings.TrimPrefix(srv.URL, "http://")
	srv.Close()

	err := h.pullVnodeRange(addr, "", 1)
	if err == nil {
		t.Error("expected error from pullVnodeRange when bucket-keys fetch fails")
	}
}

func TestPullVnodeRange_FetchEntriesError(t *testing.T) {
	_, h := newMigrationTestNode(t, "node1", 1, 1, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sync/bucket-keys" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"keys":["some-key"]}`))
		} else {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("not-json"))
		}
	}))
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	err := h.pullVnodeRange(addr, "", 1)
	if err == nil {
		t.Error("expected error from pullVnodeRange when sync/keys fetch fails")
	}
}

func TestPushKeysToSuccessors_NonAliveMemberInRing(t *testing.T) {
	h := newTestHandler(t, withSelf("node1"), withQuorum(2, 1, 1), withoutRingWiring())
	r, ml, s := h.ring, h.memberList, h.store

	r.AddNode("node1", "127.0.0.1:0")
	r.AddNode("node2", "127.0.0.2:0")
	ml.Add("node2", "127.0.0.2:0")
	ml.MarkDead("node2")

	s.Put("some-key", "v", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	h.PushKeysToSuccessors() // must not push to dead node
}

func TestPushKeysToSuccessors_PushFails(t *testing.T) {
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "server error", http.StatusInternalServerError)
	}))
	defer failSrv.Close()
	failAddr := strings.TrimPrefix(failSrv.URL, "http://")

	h := newTestHandler(t, withSelf("node1"), withQuorum(2, 1, 1), withoutRingWiring())
	r, ml, s := h.ring, h.memberList, h.store

	r.AddNode("node1", "127.0.0.1:0")
	r.AddNode("node2", failAddr)
	ml.Add("node2", failAddr)

	s.Put("some-key", "v", store.VectorClockVersion{Clocks: map[string]uint64{"node1": 1}})

	h.PushKeysToSuccessors() // push fails, must log and not panic
}

// A tombstone handed off on a graceful leave keeps its original GC clock,
// like one sent by anti-entropy. Restamped with the heir's local time, it
// would outlive the copies on the other replicas by however old it was.
func TestPushKeysToSuccessors_KeepsTombstoneAge(t *testing.T) {
	lc := newLeaveCluster(t, 1)
	key, heir := lc.heirKey(t, 1)
	old := time.Now().Add(-12 * time.Hour).Round(0)
	if err := lc.leaving.store.DeleteWithAge(key, store.VectorClockVersion{Clocks: map[string]uint64{"a": 1}}, old); err != nil {
		t.Fatal(err)
	}

	lc.leaving.PushKeysToSuccessors()

	got, ok, err := lc.peers[heir].store.TombstoneAge(key)
	if err != nil || !ok {
		t.Fatalf("heir %s has no tombstone for %q: ok=%v err=%v", heir, key, ok, err)
	}
	if !got.Equal(old) {
		t.Errorf("heir tombstone age = %v, want the original %v", got, old)
	}
}

// newSlowDCNode is a handler in dc behind a server that adds a WAN round
// trip to every request: slower than the 10ms same-DC budget, well inside
// the 2s cross-DC one.
func newSlowDCNode(t *testing.T, id, dc string) (*Handler, *httptest.Server) {
	t.Helper()
	h := newTestHandler(t, withSelf(id), withVnodes(1), withGossipAddr(""), withoutRingWiring(),
		withConfig(func(c *HandlerConfig) {
			c.SelfDC, c.ReplicationFactor = dc, 1
			c.ReplicaTimeout, c.CrossDCReplicaTimeout = 10*time.Millisecond, 2*time.Second
		}))
	mux := newMux(h)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		time.Sleep(40 * time.Millisecond)
		mux.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)
	return h, srv
}

// Migration to or from a node in another DC must use the cross-DC replica
// budget. Bootstrap retries a failed range until it succeeds, so a WAN source
// that cannot answer within the same-DC timeout kept the joiner
// bootstrapping forever, and a leave push to a WAN heir always failed.
func TestMigration_CrossDCPeerUsesWANTimeout(t *testing.T) {
	shortBootstrapRetry(t)
	remote, remoteSrv := newSlowDCNode(t, "remote", "dc2")
	local, localSrv := newSlowDCNode(t, "local", "dc1")
	for _, h := range []*Handler{remote, local} {
		h.ring.AddZonedNodeDC("remote", serverAddress(remoteSrv), "dc2", "", 1)
		h.ring.AddZonedNodeDC("local", serverAddress(localSrv), "dc1", "", 1)
	}
	local.memberList.Add("remote", serverAddress(remoteSrv))

	t.Run("bootstrap pull", func(t *testing.T) {
		key := keyInPrimaryRange(t, local.ring, "local")
		_ = remote.store.Put(key, "v", store.VectorClockVersion{Clocks: map[string]uint64{"remote": 1}})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := local.Bootstrap(ctx); err != nil {
			t.Fatalf("Bootstrap from a cross-DC source: %v", err)
		}
		if _, ok, _ := local.store.Get(key); !ok {
			t.Fatalf("joiner did not pull %q from the cross-DC source", key)
		}
	})
	t.Run("leave push", func(t *testing.T) {
		_ = local.store.Put("pushed", "v", store.VectorClockVersion{Clocks: map[string]uint64{"local": 1}})
		local.PushKeysToSuccessors()
		if _, ok, _ := remote.store.Get("pushed"); !ok {
			t.Fatal("leave push did not reach the cross-DC heir")
		}
	})
}
