//go:build sim

package sim

import (
	"net/http"
	"testing"
	"time"
)

// These scenarios run CAS with more nodes than replicas (N=5, RF=3). With
// N == RF every ring walk returns the whole cluster, so a replica set that
// shifts when failure detection drops a member cannot be seen. With N > RF
// the walk moves on to a node that never voted on the key, and a paxos
// majority drawn from that shifted set need not intersect the old one.

// seatCluster starts a five-node, RF 3 cluster and resolves key's replica
// set, returning the replicas and the two nodes outside it.
func seatCluster(t *testing.T, seed int64, key string) (c *simCluster, replicas, others []*simNode) {
	t.Helper()
	c = newSimCluster(t, simConfig{nodes: 5, replicationFactor: 3}, seed)
	t.Cleanup(c.net.healAll)
	replicas = c.replicaSet(key)
	if len(replicas) != 3 {
		t.Fatalf("%s: replica set has %d nodes, want 3", key, len(replicas))
	}
	for _, n := range c.snapshot() {
		if !containsNode(replicas, n) {
			others = append(others, n)
		}
	}
	return c, replicas, others
}

func containsNode(nodes []*simNode, n *simNode) bool {
	for _, m := range nodes {
		if m.id == n.id {
			return true
		}
	}
	return false
}

func nodeIDs(nodes []*simNode) []string {
	ids := make([]string, len(nodes))
	for i, n := range nodes {
		ids[i] = n.id
	}
	return ids
}

// waitRingsDrop waits until every observer's ring has dropped every node in
// gone, so the test acts only after failure detection has moved the ring.
func waitRingsDrop(t *testing.T, c *simCluster, observers, gone []*simNode, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ringsDropped(observers, gone) {
		if time.Now().After(deadline) {
			c.dumpRings()
			t.Fatalf("rings of %v did not drop %v within %v", nodeIDs(observers), nodeIDs(gone), timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func ringsDropped(observers, gone []*simNode) bool {
	for _, o := range observers {
		ids := make(map[string]bool)
		for _, rn := range o.ring.GetNodes() {
			ids[rn.ID] = true
		}
		for _, g := range gone {
			if ids[g.id] {
				return false
			}
		}
	}
	return true
}

// TestSimCASPartition_NoForkWhenNExceedsRF is issue #199's first scenario.
// The key's replicas are split 2|1 by a 2|3 partition. Once each side has
// declared the other dead, the minority side's ring walks to the two
// non-replicas and (before the fix) found a full three-node "replica set" on
// its own side. A create-if-absent CAS then committed on both sides. Only the
// side holding two of the key's three seats may commit.
func TestSimCASPartition_NoForkWhenNExceedsRF(t *testing.T) {
	const key = "cas-split"
	c, replicas, others := seatCluster(t, 1991, key)
	majority := replicas[:2]
	minority := append([]*simNode{replicas[2]}, others...)
	c.net.partition(nodeIDs(majority), nodeIDs(minority))
	waitRingsDrop(t, c, majority, minority, 10*time.Second)
	waitRingsDrop(t, c, minority, majority, 10*time.Second)

	// Act: both sides try to create the key. The minority side coordinates
	// from a non-replica, whose shifted ring holds only minority nodes.
	codeMinority, errMinority := c.put(others[0], key, "minority", nil, true)
	codeMajority, errMajority := c.put(majority[0], key, "majority", nil, true)

	// Assert
	if errMajority != nil || codeMajority != http.StatusNoContent {
		t.Errorf("majority side CAS got %d (err %v), want 204: it holds 2 of 3 seats", codeMajority, errMajority)
	}
	if errMinority == nil && codeMinority == http.StatusNoContent {
		t.Errorf("minority side CAS got 204: create-if-absent committed on both sides of the partition")
	}
}

// TestSimCASReplicaDeath_NoLostUpdate is issue #199's second scenario. A CAS
// value commits on replicas {A, C} while B is cut off, so B never sees it.
// Then C crashes and is declared dead, and the key's ring set becomes
// {A, B, S} for a substitute S. A coordinator that cannot reach A (before the
// fix) prepared on {B, S}, found no trace of the committed value, and let a
// second create-if-absent commit over it. C's seat must stay in the set, so
// that coordinator sees only one live voter and fails closed.
func TestSimCASReplicaDeath_NoLostUpdate(t *testing.T) {
	const key = "cas-death"
	c, replicas, _ := seatCluster(t, 1992, key)
	a, b, dead := replicas[0], replicas[1], replicas[2]
	sub := substituteFor(t, c, key, dead, replicas)

	// Arrange: cut B off from A and C in both directions (so neither the
	// commit, hints, nor anti-entropy reach it) and A off from S (so A cannot
	// hand the value to S once S takes C's place in the ring).
	c.net.partition([]string{b.id}, []string{a.id, dead.id})
	c.net.partition([]string{a.id}, []string{sub.id})
	if code, err := c.put(a, key, "first", nil, true); err != nil || code != http.StatusNoContent {
		t.Fatalf("first CAS got %d (err %v), want 204 on {A, C}", code, err)
	}
	c.crash(dead)
	waitRingsDrop(t, c, c.running(), []*simNode{dead}, 10*time.Second)

	// Act: a second create-if-absent from S, which can reach only B and itself.
	code, err := c.put(sub, key, "second", nil, true)

	// Assert: the key already exists, so the second create must not commit.
	if err == nil && code == http.StatusNoContent {
		t.Fatalf("second create-if-absent got 204: it overwrote a committed CAS value")
	}
	c.net.healAll()
	waitSerialValue(t, c, a, key, "first", 5*time.Second)
}

// substituteFor resolves the node that takes dead's place in key's replica
// set once dead leaves the ring.
func substituteFor(t *testing.T, c *simCluster, key string, dead *simNode, replicas []*simNode) *simNode {
	t.Helper()
	for _, rn := range c.node(0).ring.Without(dead.id).GetReplicationNodes(key, 3) {
		for _, n := range c.snapshot() {
			if n.id == rn.ID && !containsNode(replicas, n) {
				return n
			}
		}
	}
	t.Fatalf("%s: no substitute for %s", key, dead.id)
	return nil
}

// waitSerialValue waits until a serial read of key through n returns want.
func waitSerialValue(t *testing.T, c *simCluster, n *simNode, key, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last nodeResponse
	var lastCode int
	for time.Now().Before(deadline) {
		nr, _, code, err := c.getSerial(n, key)
		if err == nil && code == http.StatusOK && len(nr.Siblings) <= 1 && serialValue(nr) == want {
			return
		}
		last, lastCode = nr, code
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("serial read of %s never returned %q; last %d %+v", key, want, lastCode, last)
}

func serialValue(nr nodeResponse) string {
	if len(nr.Siblings) == 1 {
		return nr.Siblings[0].Value
	}
	return nr.Value
}
