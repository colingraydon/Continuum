//go:build fault

package fault

import (
	"sync"
	"testing"
	"time"
)

// linCheckTimeout bounds the porcupine search. Generous because proving a
// churn history linearizable explores many interleavings of unknown-outcome
// ops, and the suite may be sharing the machine with the cluster processes.
const linCheckTimeout = 180 * time.Second

// Scenario 11: concurrent CAS writers on a healthy cluster. Conditional
// writes serialize through each key's primary replica, so a history of
// racing read-then-CAS clients must be linearizable per key: for every
// generation of a value, exactly one of the writers racing from it wins and
// the rest get 412. This is the formal upgrade of "CAS gives lock-like
// semantics" from a claim to a checked property.
func TestFault_LinearizableCASHealthy(t *testing.T) {
	c := newCluster(t, clusterConfig{})
	w := newCASWorkload(c, 4, 3, nil)
	w.run()

	time.Sleep(10 * time.Second)

	acked, conflict, unknown := w.halt()
	t.Logf("cas workload: %d acked, %d conflict, %d unknown", acked, conflict, unknown)
	if acked == 0 {
		t.Fatal("workload never acknowledged a CAS write; harness is broken")
	}
	verifyLinearizable(t, w, linCheckTimeout)
}

// Scenario 12: concurrent CAS writers while a node is killed and later
// restarted as if down past the GC window. While a replica is down the remaining two of three still form a
// majority, so CAS stays available, and the full history — across the kill,
// the downtime-gate wipe, and the repair — must linearize per key.
//
// This scenario has earned its keep twice. Under the primary-serialized
// design it reproduced finding #7 (churn moved the primary role without
// moving the state). After paxos closed that, it surfaced finding #10: the
// restart tripped the downtime gate, so the node rejoined with an
// empty store while still voting in CAS quorums — and with commits acked at
// majority, a committed value could be down to one store copy, letting a
// serial-read majority of {wiped node, the replica the commit never
// reached} honestly merge to stale state. Wiped nodes now rejoin as
// bootstrapping (out of read sets and paxos quorums) until they have pulled
// their replica ranges back, so this asserts linearizability again.
func TestFault_LinearizableCASAcrossPrimaryFailover(t *testing.T) {
	c := newCluster(t, clusterConfig{})
	w := newCASWorkload(c, 4, 3, nil)
	w.run()

	time.Sleep(3 * time.Second)
	victim := c.nodes[1]
	t.Logf("killing %s under CAS load", victim.id)
	c.kill(victim)

	time.Sleep(6 * time.Second) // long enough for suspect -> dead -> new primary

	t.Logf("restarting %s past the GC window", victim.id)
	c.outlastGCWindow(victim)
	c.restart(victim)
	time.Sleep(4 * time.Second) // old primary reclaims its ranges

	acked, conflict, unknown := w.halt()
	t.Logf("cas workload: %d acked, %d conflict, %d unknown", acked, conflict, unknown)
	if acked == 0 {
		t.Fatal("workload never acknowledged a CAS write; harness is broken")
	}
	verifyLinearizable(t, w, linCheckTimeout)
}

// Scenario 13: concurrent CAS writers across an asymmetric partition. The
// isolated node still believes it is primary for its ranges (its outbound
// traffic flows, so it never suspects itself), but coordinators cannot reach
// it: forwarded CAS requests fail closed with 503 until the survivors'
// member lists mark it dead and the ring walk moves on. After heal, the
// rejoining node must not serve CAS from its stale state in a way that loses
// an acknowledged write. Like scenario 12 this reproduced finding #7 before
// paxos-backed CAS; it asserts linearizability now — the isolated node
// cannot assemble a majority, so its rounds fail closed instead of forking.
func TestFault_LinearizableCASAcrossPartition(t *testing.T) {
	c := newCluster(t, clusterConfig{})
	w := newCASWorkload(c, 4, 3, nil)
	w.run()

	time.Sleep(3 * time.Second)
	victim := c.nodes[2]
	t.Logf("isolating %s under CAS load", victim.id)
	c.isolate(victim)

	time.Sleep(6 * time.Second)

	t.Logf("healing %s", victim.id)
	c.heal(victim)
	time.Sleep(4 * time.Second)

	acked, conflict, unknown := w.halt()
	t.Logf("cas workload: %d acked, %d conflict, %d unknown", acked, conflict, unknown)
	if acked == 0 {
		t.Fatal("workload never acknowledged a CAS write; harness is broken")
	}
	verifyLinearizable(t, w, linCheckTimeout)
}

// targetSet is a CAS workload's coordinator list, swapped between phases.
type targetSet struct {
	mu    sync.Mutex
	nodes []*node
}

func (s *targetSet) set(nodes ...*node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodes = nodes
}

func (s *targetSet) get() []*node {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*node(nil), s.nodes...)
}

// Scenario 14: CAS with more nodes than replicas (N=5, RF=3) across a
// replica death (issue #199). With N == RF every ring walk is the whole
// cluster, so the scenarios above cannot see a replica set that shifts when
// failure detection drops a member. Here it does:
//
//  1. B pauses while A coordinates every write, so the newest commits live
//     only on A and C (B's hints sit on A).
//  2. C is killed and A paused; B resumes. Once B, D and E declare A and C
//     dead, their placement ring for the key is {B, D, E}. Before the fix,
//     paxos voted on that set: B's stale state won the prepare, clients read
//     a value older than an acknowledged write, and the CAS register lost
//     updates. With stable seats the voters stay {A, B, C}, so B alone fails
//     closed.
//  3. A resumes and C restarts; the full history must linearize.
func TestFault_LinearizableCASAcrossReplicaDeathNExceedsRF(t *testing.T) {
	c := newCluster(t, clusterConfig{nodes: 5})
	targets := &targetSet{}
	targets.set(c.nodes...)
	w := newCASWorkload(c, 2, 1, targets.get)
	replicas := c.replicaSet(w.keys[0])
	if len(replicas) != 3 {
		t.Fatalf("replica set of %s has %d nodes, want 3", w.keys[0], len(replicas))
	}
	a, b, dead := replicas[0], replicas[1], replicas[2]
	others := nonReplicas(c, replicas)
	w.run()
	time.Sleep(3 * time.Second)

	t.Logf("pausing %s; only %s coordinates", b.id, a.id)
	targets.set(a)
	c.pause(b)
	time.Sleep(2 * time.Second)

	// Clients idle while failure detection runs (and below, while the
	// cluster re-forms): every op in those windows would be an
	// unknown-outcome 503, and unknowns are what make the linearizability
	// search expensive.
	t.Logf("killing %s, pausing %s, resuming %s", dead.id, a.id, b.id)
	targets.set()
	c.kill(dead)
	c.pause(a)
	c.resume(b)
	survivors := append([]*node{b}, others...)
	for _, observer := range survivors {
		c.waitRingDrops(t, observer, 45*time.Second, dead.id, a.id)
	}
	targets.set(survivors...)
	time.Sleep(3 * time.Second)

	t.Logf("resuming %s, restarting %s", a.id, dead.id)
	targets.set()
	c.resume(a)
	c.restart(dead)
	targets.set(c.nodes...)
	time.Sleep(3 * time.Second)

	acked, conflict, unknown := w.halt()
	t.Logf("cas workload: %d acked, %d conflict, %d unknown", acked, conflict, unknown)
	if acked == 0 {
		t.Fatal("workload never acknowledged a CAS write; harness is broken")
	}
	verifyLinearizable(t, w, linCheckTimeout)
}

// waitRingDrops waits until observer's ring holds none of ids: failure
// detection has declared them dead. (GET /nodes lists ring members only, so a
// dead member disappears rather than showing status "dead".)
func (c *cluster) waitRingDrops(t *testing.T, observer *node, timeout time.Duration, ids ...string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !ringLacks(c.ringIDs(observer), ids) {
		if time.Now().After(deadline) {
			t.Fatalf("%s's ring still holds some of %v after %v: %v", observer.id, ids, timeout, c.ringIDs(observer))
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// ringLacks reports whether ring (nil when unreadable) holds none of ids.
func ringLacks(ring map[string]bool, ids []string) bool {
	if ring == nil {
		return false
	}
	for _, id := range ids {
		if ring[id] {
			return false
		}
	}
	return true
}

// nonReplicas returns the cluster's nodes outside replicas.
func nonReplicas(c *cluster, replicas []*node) []*node {
	in := make(map[string]bool, len(replicas))
	for _, r := range replicas {
		in[r.id] = true
	}
	var out []*node
	for _, n := range c.nodes {
		if !in[n.id] {
			out = append(out, n)
		}
	}
	return out
}
