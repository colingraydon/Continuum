//go:build sim

package sim

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
)

// TestSimFlappingNode_RingsMatchMemberLists flaps one node in its peers'
// member lists: while its heartbeats keep arriving by gossip, each peer keeps
// declaring it suspect and then dead, as a stale checker does for a node on
// a lossy link. That is the window of issue #211: a dead verdict whose
// callback runs after the alive callback of the heartbeat that overtook it.
// The old code removed the node from that peer's ring for good, since later
// heartbeats are alive-to-alive and fire nothing. The window is a few
// instructions wide, so this run rarely hits it on the old code; the
// deterministic reproduction is TestMembershipCallbacksConvergeOnLatestState
// in internal/gossip. This test checks the fix in the full node wiring: the
// serialized delivery must not deadlock against the ring's health filter,
// and the rings must still converge under a storm of verdicts.
//
// After the flapping stops, every node's ring must match its own member list
// (every member that is not dead is on the ring, every dead one is off), and
// every node must be alive everywhere. The harness does not re-mesh here:
// POST /nodes re-adds members to the ring and would hide a lost one.
//
// The verdicts come from the test rather than from cutting the link, and
// one peer stays steady. A peer stops gossiping to a member it holds suspect
// or dead, so if every peer kept the node suspect, the node would hear
// nobody, suspect them all in turn and stop gossiping too. Neither side
// would then talk to the other again, which is a separate liveness question
// from the one this test asks. The steady peer keeps the node hearing the
// flapping peers' heartbeats second hand.
func TestSimFlappingNode_RingsMatchMemberLists(t *testing.T) {
	for _, seed := range seeds(t, 211) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			c := newSimCluster(t, simConfig{nodes: 4}, seed)
			flapper := c.node(3)
			var wg sync.WaitGroup
			for i, peer := range c.snapshot()[:2] {
				rng := rand.New(rand.NewSource(seed*10 + int64(i)))
				wg.Add(1)
				go func() {
					defer wg.Done()
					flapIn(peer, flapper.id, rng, 1500*time.Millisecond)
				}()
			}
			wg.Wait()
			waitRingsMatchMembers(t, c, 10*time.Second)
		})
	}
}

// flapIn has peer declare id suspect and then dead, over and over, for the
// given time. The pauses stay under a gossip round, so most verdicts land
// between two heartbeats from id and race the merge of the next one.
func flapIn(peer *simNode, id string, rng *rand.Rand, d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); {
		peer.ml.MarkSuspect(id)
		time.Sleep(time.Duration(rng.Int63n(int64(gossipInterval / 2))))
		peer.ml.MarkDead(id)
		time.Sleep(time.Duration(rng.Int63n(int64(gossipInterval))))
	}
}

// waitRingsMatchMembers waits until every running node sees every running
// node alive and its ring holds exactly the members it does not hold dead.
func waitRingsMatchMembers(t *testing.T, c *simCluster, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		problems := ringMemberMismatches(c)
		if len(problems) == 0 {
			return
		}
		if time.Now().After(deadline) {
			c.dumpRings()
			t.Fatalf("rings do not match member lists after %v:\n%s", timeout, strings.Join(problems, "\n"))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ringMemberMismatches lists, per node, the members whose ring presence
// disagrees with their status, and any running node not seen alive.
func ringMemberMismatches(c *simCluster) []string {
	var out []string
	running := c.running()
	for _, n := range running {
		onRing := make(map[string]bool)
		for _, rn := range n.ring.GetNodes() {
			onRing[rn.ID] = true
		}
		status := make(map[string]gossip.MemberStatus)
		for _, m := range n.ml.GetAll() {
			status[m.ID] = m.Status
			if want := m.Status != gossip.MemberDead; onRing[m.ID] != want {
				out = append(out, fmt.Sprintf("%s: member %s is %s but on ring = %v", n.id, m.ID, m.Status, onRing[m.ID]))
			}
		}
		for _, other := range running {
			if s, ok := status[other.id]; !ok || s != gossip.MemberAlive {
				out = append(out, fmt.Sprintf("%s: sees %s as %v (known %v), want alive", n.id, other.id, s, ok))
			}
		}
	}
	sort.Strings(out)
	return out
}
