package api

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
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
		if !nodeInList(h.ring.GetReplicationNodes(k, h.replicationFactor), id) {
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
