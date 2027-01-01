package gossip

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// recordConn is a Conn that records every datagram it is asked to send.
type recordConn struct {
	mu   sync.Mutex
	sent map[string][]*GossipMessage
	err  error
}

func newRecordConn() *recordConn { return &recordConn{sent: make(map[string][]*GossipMessage)} }

func (c *recordConn) Start()                          {}
func (c *recordConn) Stop()                           {}
func (c *recordConn) Incoming() <-chan *GossipMessage { return nil }
func (c *recordConn) Send(addr string, msg *GossipMessage) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent[addr] = append(c.sent[addr], msg)
	return c.err
}

func (c *recordConn) to(addr string) []*GossipMessage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sent[addr]
}

// newProbeGossiper returns a gossiper over a recording conn whose member
// list holds one member per status, each with its own gossip address.
func newProbeGossiper(t *testing.T) (*Gossiper, *recordConn) {
	t.Helper()
	ml := newTestMemberList()
	for _, id := range []string{"alive", "suspect", "dead", "leaving"} {
		ml.AddWithGossip(id, id+":80", id+":81")
	}
	ml.MarkSuspect("suspect")
	ml.MarkDead("dead")
	ml.mu.Lock()
	ml.members["leaving"].Status = MemberLeaving
	ml.mu.Unlock()
	conn := newRecordConn()
	return NewGossiper("self", "81", ml, conn), conn
}

// TestProbeTargetPicksOnlySuspectOrDead checks that probes go only to the
// members selectPeers leaves out, and reach both kinds over a few rounds.
func TestProbeTargetPicksOnlySuspectOrDead(t *testing.T) {
	g, _ := newProbeGossiper(t)
	seen := make(map[string]bool)
	for i := 0; i < 200; i++ {
		m := g.probeTarget()
		if m == nil {
			t.Fatal("probeTarget returned nil with a suspect and a dead member")
		}
		seen[m.ID] = true
	}
	if len(seen) != 2 || !seen["suspect"] || !seen["dead"] {
		t.Fatalf("probed %v, want exactly suspect and dead", seen)
	}
}

// TestProbeTargetSkipsMembersPastWindow checks that a member not updated
// within the probe window is no longer probed, so a node that is gone for
// good stops costing a datagram a round.
func TestProbeTargetSkipsMembersPastWindow(t *testing.T) {
	g, _ := newProbeGossiper(t)
	g.probeWindow = time.Minute
	backdate(g.memberList, "suspect", 2*time.Minute)
	backdate(g.memberList, "dead", 2*time.Minute)
	if m := g.probeTarget(); m != nil {
		t.Fatalf("probeTarget = %s, want nil past the window", m.ID)
	}
	backdate(g.memberList, "dead", 30*time.Second)
	if m := g.probeTarget(); m == nil || m.ID != "dead" {
		t.Fatalf("probeTarget = %v, want dead inside the window", m)
	}
}

// TestGossipRoundProbesOneBuriedMember is issue #227 at unit scale: a node
// that holds every peer suspect or dead must still send one probe a round,
// with WantReply set so a live receiver answers at once.
func TestGossipRoundProbesOneBuriedMember(t *testing.T) {
	ml := newTestMemberList()
	ml.AddWithGossip("a", "a:80", "a:81")
	ml.AddWithGossip("b", "b:80", "b:81")
	ml.MarkDead("a")
	ml.MarkSuspect("b")
	conn := newRecordConn()
	g := NewGossiper("self", "81", ml, conn)

	g.gossipRound()

	probes := append(conn.to("a:81"), conn.to("b:81")...)
	if len(probes) != 1 {
		t.Fatalf("sent %d probes, want exactly 1", len(probes))
	}
	if !probes[0].WantReply || probes[0].From != "self" {
		t.Fatalf("probe = %+v, want WantReply from self", probes[0])
	}
}

// TestGossipRoundProbeCarriesFreshSelf checks that the probe carries the
// heartbeat this round just bumped, which is what lets the receiver accept
// our entry over its dead one.
func TestGossipRoundProbeCarriesFreshSelf(t *testing.T) {
	ml := newTestMemberList()
	ml.AddWithGossip("a", "a:80", "a:81")
	ml.MarkDead("a")
	conn := newRecordConn()
	conn.err = errors.New("unreachable")
	g := NewGossiper("self", "81", ml, conn)

	g.gossipRound()
	g.gossipRound()

	probes := conn.to("a:81")
	if len(probes) != 2 {
		t.Fatalf("sent %d probes, want 2 (send errors must not stop probing)", len(probes))
	}
	for _, m := range probes[1].Members {
		if m.ID == "self" && m.Heartbeat != 2 {
			t.Fatalf("self heartbeat in probe = %d, want 2", m.Heartbeat)
		}
	}
}

// TestGossipRoundNoProbeWithoutBuriedMembers checks that a healthy cluster
// pays nothing: no suspect or dead member, no probe.
func TestGossipRoundNoProbeWithoutBuriedMembers(t *testing.T) {
	ml := newTestMemberList()
	ml.AddWithGossip("a", "a:80", "a:81")
	conn := newRecordConn()
	g := NewGossiper("self", "81", ml, conn)

	g.gossipRound()

	for _, msg := range conn.to("a:81") {
		if msg.WantReply {
			t.Fatal("round sent a probe with no suspect or dead member")
		}
	}
}

// TestProbeOfDepartedNodeIsHarmless probes a node that left gracefully and
// is still shutting down. It must keep its own dead entry, not refute, and
// its reply must leave the prober holding it dead.
func TestProbeOfDepartedNodeIsHarmless(t *testing.T) {
	prober := NewMemberList("p", "p:80", nil)
	leaver := NewMemberList("l", "l:80", nil)
	prober.AddWithGossip("l", "l:80", "l:81")
	leaver.AddWithGossip("p", "p:80", "p:81")
	leaver.Leave()
	prober.Merge(leaver.GetAll()) // the dead notice arrives
	conn := newRecordConn()
	g := NewGossiper("l", "81", leaver, conn)

	// Add a stale alive entry for the leaver too: the worst an echo from an
	// older view can carry.
	stale := &Member{ID: "l", Address: "l:80", Status: MemberAlive}
	g.handleMessage(&GossipMessage{Type: MessagePushPull, From: "p", WantReply: true,
		Members: append(prober.GetAll(), stale)})

	if self, _ := leaver.Get("l"); self.Status != MemberDead {
		t.Fatalf("departed node status = %s after a probe, want dead", self.Status)
	}
	replies := conn.to("p:81")
	if len(replies) != 1 {
		t.Fatalf("sent %d replies, want 1", len(replies))
	}
	prober.Merge(replies[0].Members)
	if m, _ := prober.Get("l"); m.Status != MemberDead {
		t.Fatalf("prober holds departed node %s after the reply, want dead", m.Status)
	}
}
