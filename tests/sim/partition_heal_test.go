//go:build sim

package sim

import (
	"fmt"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
)

// TestSimLongPartitionHealsWithoutRemesh splits the cluster in two for
// longer than the dead timeout, so each side holds every node on the other
// side dead, then heals the network and does nothing else. Issue #227: a
// node gossiped only to peers it held alive or leaving, so once both sides
// had buried each other, neither sent the other a datagram again and the
// cluster stayed split until a restart or a POST /nodes. The harness's
// mesh() is that POST /nodes, so this test must not call it after the heal.
//
// After the heal every node must see every node alive again, and every
// node's ring must match its member list.
func TestSimLongPartitionHealsWithoutRemesh(t *testing.T) {
	for _, seed := range seeds(t, 227) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := newSimCluster(t, simConfig{nodes: 4}, seed)
			nodes := c.snapshot()
			waitHeardByGossip(t, nodes, 5*time.Second)
			sideA, sideB := nodes[:2], nodes[2:]
			c.net.partition(ids(sideA), ids(sideB))
			waitSidesSeeEachOtherDead(t, sideA, sideB, 10*time.Second)
			c.net.healAll()
			waitRingsMatchMembers(t, c, 10*time.Second)
		})
	}
}

func ids(nodes []*simNode) []string {
	out := make([]string, len(nodes))
	for i, n := range nodes {
		out[i] = n.id
	}
	return out
}

// waitHeardByGossip waits until every node holds every other node at a
// heartbeat above zero, so the entries the partition ages out came from the
// nodes' own gossip and not from the harness's POST /nodes stubs.
func waitHeardByGossip(t *testing.T, nodes []*simNode, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !allHeard(nodes) {
		if time.Now().After(deadline) {
			t.Fatalf("nodes did not hear each other by gossip within %v", timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func allHeard(nodes []*simNode) bool {
	for _, o := range nodes {
		for _, tgt := range nodes {
			if m, ok := o.ml.Get(tgt.id); !ok || m.Heartbeat == 0 {
				return false
			}
		}
	}
	return true
}

// waitSidesSeeEachOtherDead waits until every node on each side holds every
// node on the other side dead: the partition has outlasted the dead timeout.
func waitSidesSeeEachOtherDead(t *testing.T, sideA, sideB []*simNode, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !allDead(sideA, sideB) || !allDead(sideB, sideA) {
		if time.Now().After(deadline) {
			t.Fatalf("partition sides did not declare each other dead within %v", timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// allDead reports whether every observer holds every target dead.
func allDead(observers, targets []*simNode) bool {
	for _, o := range observers {
		for _, tgt := range targets {
			m, ok := o.ml.Get(tgt.id)
			if !ok || m.Status != gossip.MemberDead {
				return false
			}
		}
	}
	return true
}
