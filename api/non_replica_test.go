package api

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/store"
)

// switchablePeer is a replica served over HTTP that a test can take down:
// while down is set every request fails with 500.
type switchablePeer struct {
	h    *Handler
	down atomic.Bool
}

// startSwitchablePeer serves a test node named id behind a down switch and
// returns it with its address.
func startSwitchablePeer(t *testing.T, id string) (*switchablePeer, string) {
	t.Helper()
	p := &switchablePeer{h: newTestHandler(t, withSelf(id))}
	mux := newMux(p.h)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.down.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return p, serverAddress(srv)
}

// nonReplicaCluster is a coordinator "self" on a four-node ring (self, p1,
// p2, p3) at RF=3, and a key whose three replicas are the peers: self
// coordinates it without being one of its replicas.
type nonReplicaCluster struct {
	coord *Handler
	key   string
	peers map[string]*switchablePeer
}

func newNonReplicaCluster(t *testing.T, w, r int) nonReplicaCluster {
	t.Helper()
	c := nonReplicaCluster{
		coord: newTestHandler(t, withQuorum(3, w, r), withoutRingWiring()),
		peers: map[string]*switchablePeer{},
	}
	c.coord.ring.AddNode("self", "127.0.0.1:0")
	for _, id := range []string{"p1", "p2", "p3"} {
		p, addr := startSwitchablePeer(t, id)
		c.peers[id] = p
		c.coord.ring.AddNode(id, addr)
		c.coord.memberList.Add(id, addr)
	}
	c.key = keyNotOwnedBy(t, c.coord, "self")
	return c
}

// keyNotOwnedBy finds a key whose replica set on h's ring excludes id.
func keyNotOwnedBy(t *testing.T, h *Handler, id string) string {
	t.Helper()
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("nr-%d", i)
		if !containsNode(h.ring.GetReplicationNodes(k, h.replicationFactor), id) {
			return k
		}
	}
	t.Fatalf("no key outside %s's replica set", id)
	return ""
}

// put is a blind client PUT of value through the coordinator.
func (c nonReplicaCluster) put(t *testing.T, value string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/keys/"+c.key, bytes.NewBufferString(`{"value":"`+value+`"}`))
	w := httptest.NewRecorder()
	c.coord.PutKey(w, req)
	return w.Code
}

// values returns the sibling values replica id holds for the key.
func (c nonReplicaCluster) values(t *testing.T, id string) []string {
	t.Helper()
	entry, ok, err := c.peers[id].h.store.Get(c.key)
	if err != nil {
		t.Fatalf("get on %s: %v", id, err)
	}
	if !ok {
		return nil
	}
	out := make([]string, 0, len(entry.Siblings))
	for _, sib := range entry.Siblings {
		out = append(out, sib.Value)
	}
	return out
}

// TestNonReplicaCoordinator_SelfDoesNotCountTowardW covers #201: a
// coordinator outside the key's replica set holds no replica, so its own
// write cannot be one of the W acks. With two of three replicas failing, one
// replica ack is below W=2 and the write must fail.
func TestNonReplicaCoordinator_SelfDoesNotCountTowardW(t *testing.T) {
	c := newNonReplicaCluster(t, 2, 2)
	c.peers["p2"].down.Store(true)
	c.peers["p3"].down.Store(true)

	if code := c.put(t, "v1"); code != http.StatusServiceUnavailable {
		t.Fatalf("write with one replica ack and W=2: got %d, want 503", code)
	}
}

// TestNonReplicaCoordinator_LocalQuorumNeedsALocalReplica covers the
// local_quorum half of #201: the clamp max(countable, 1) must not let a
// coordinator outside the replica set satisfy a LOCAL_ level by itself.
func TestNonReplicaCoordinator_LocalQuorumNeedsALocalReplica(t *testing.T) {
	h := newTestHandler(t, withQuorum(2, 2, 2), withoutRingWiring(), withConfig(func(c *HandlerConfig) {
		c.SelfDC = "us-east"
	}))
	h.ring.SetDCReplication(map[string]int{"us-east": 1, "eu-west": 1})
	local, remote := deadReplica(t), okReplica(t)
	h.ring.AddZonedNodeDC("self", "127.0.0.1:0", "us-east", "rack1", 1.0)
	h.ring.AddZonedNodeDC("east-2", hostOf(local), "us-east", "rack2", 1.0)
	h.ring.AddZonedNodeDC("west-1", hostOf(remote), "eu-west", "rack1", 1.0)
	key := keyNotOwnedBy(t, h, "self")

	req := httptest.NewRequest(http.MethodPut, "/keys/"+key+"?consistency=local_quorum", bytes.NewBufferString(`{"value":"v"}`))
	w := httptest.NewRecorder()
	h.PutKey(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("local_quorum with the only local replica down: got %d, want 503", w.Code)
	}
}

// TestNonReplicaCoordinator_BlindWriteAfterEvictionWins covers #200: a blind
// overwrite through a coordinator outside the replica set must dominate the
// value it wrote before, even when it holds no local copy (never kept one, or
// evicted it after a ring change). Re-minting the first write's clock would
// make every replica drop the second value as a duplicate.
func TestNonReplicaCoordinator_BlindWriteAfterEvictionWins(t *testing.T) {
	c := newNonReplicaCluster(t, 3, 2)

	if code := c.put(t, "v1"); code != http.StatusNoContent {
		t.Fatalf("first put: %d", code)
	}
	if err := c.coord.store.Evict(c.key); err != nil {
		t.Fatalf("evict: %v", err)
	}
	if code := c.put(t, "v2"); code != http.StatusNoContent {
		t.Fatalf("second put: %d", code)
	}

	for id := range c.peers {
		if got := c.values(t, id); len(got) != 1 || got[0] != "v2" {
			t.Errorf("replica %s holds %v, want [v2]", id, got)
		}
	}
}

// TestNextClockCounter_MonotonicAboveFloorAndWallTime checks the counter a
// non-owner coordinator mints from: each value is above the last, at or
// above the floor, at or above wall time in microseconds, and exact in a
// float64.
func TestNextClockCounter_MonotonicAboveFloorAndWallTime(t *testing.T) {
	h := newTestHandler(t)
	start := uint64(time.Now().UnixMicro())
	a := h.nextClockCounter(0)
	b := h.nextClockCounter(0)
	if a < start || b <= a {
		t.Fatalf("counter not monotonic from wall time: start=%d a=%d b=%d", start, a, b)
	}
	floor := b + 1_000_000
	if c := h.nextClockCounter(floor); c != floor {
		t.Errorf("floor above the counter: got %d, want %d", c, floor)
	}
	if d := h.nextClockCounter(0); d <= floor || d >= 1<<53 {
		t.Errorf("after a floor: got %d, want > %d and < 2^53", d, floor)
	}
}

// TestNonReplicaCoordinator_KeepsNoLocalCopy covers #202: a coordinator
// outside the replica set must not keep a copy. Deletes go to replicas only,
// so such a copy outlives the tombstone's GC and comes back in a scan.
func TestNonReplicaCoordinator_KeepsNoLocalCopy(t *testing.T) {
	// W=3 so the put returns only after every replica applied it. With W=2
	// the third sub-write could land after the evictions below.
	c := newNonReplicaCluster(t, 3, 2)
	if code := c.put(t, "v1"); code != http.StatusNoContent {
		t.Fatalf("put: %d", code)
	}
	if _, ok, _ := c.coord.store.Get(c.key); ok {
		t.Error("coordinator outside the replica set kept a local copy")
	}

	// The key is deleted and its tombstone collected on every replica.
	for id, p := range c.peers {
		if err := p.h.store.Evict(c.key); err != nil {
			t.Fatalf("evict on %s: %v", id, err)
		}
	}

	rec, resp := doScan(t, c.coord, "prefix=nr-", false)
	if rec.Code != http.StatusOK {
		t.Fatalf("scan: %d %s", rec.Code, rec.Body.String())
	}
	for _, it := range resp.Items {
		if it.Key == c.key {
			t.Errorf("deleted key %s resurrected in scan: %+v", c.key, it)
		}
	}
}

// TestPushKeysToSuccessors_SkipsKeysThisNodeDoesNotOwn is the #202 backstop:
// a leaving node pushes only keys it replicates on the current ring. A stale
// copy of a key it does not own must not travel to the key's replicas, where
// it would come back after its tombstone is collected.
func TestPushKeysToSuccessors_SkipsKeysThisNodeDoesNotOwn(t *testing.T) {
	c := newNonReplicaCluster(t, 2, 2)
	if err := c.coord.store.Put(c.key, "stale", store.VectorClockVersion{Clocks: map[string]uint64{"self": 1}}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	c.coord.PushKeysToSuccessors()

	for id := range c.peers {
		if got := c.values(t, id); len(got) != 0 {
			t.Errorf("leave push sent non-owned key to %s: %v", id, got)
		}
	}
}
