package gossip

import (
	"fmt"
	"net"
	"testing"
	"time"
)

// getMember is a small test helper to fetch a member by id or fail.
func getMember(t *testing.T, ml *MemberList, id string) *Member {
	t.Helper()
	m, ok := ml.Get(id)
	if !ok {
		t.Fatalf("expected member %q to exist", id)
	}
	return m
}

// TestMergeHigherIncarnationWinsDespiteLowerHeartbeat is the crash-rejoin case:
// a node comes back with a fresh (higher) incarnation but its heartbeat reset
// to near zero. Incarnation must dominate so peers accept the fresh state
// immediately instead of waiting for the heartbeat to out-count the stale one.
func TestMergeHigherIncarnationWinsDespiteLowerHeartbeat(t *testing.T) {
	ml := newTestMemberList()
	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 5, Heartbeat: 500, Status: MemberAlive},
	})

	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 6, Heartbeat: 1, Status: MemberAlive},
	})

	m := getMember(t, ml, "node1")
	if m.Incarnation != 6 || m.Heartbeat != 1 {
		t.Errorf("expected higher incarnation to win: got inc=%d hb=%d, want inc=6 hb=1", m.Incarnation, m.Heartbeat)
	}
}

// TestMergeLowerIncarnationRejectedDespiteHigherHeartbeat guards the inverse:
// a stale view at an older incarnation must not overwrite a newer one even if
// its heartbeat is far ahead.
func TestMergeLowerIncarnationRejectedDespiteHigherHeartbeat(t *testing.T) {
	ml := newTestMemberList()
	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 5, Heartbeat: 1, Status: MemberAlive},
	})

	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 4, Heartbeat: 999, Status: MemberDead},
	})

	m := getMember(t, ml, "node1")
	if m.Incarnation != 5 || m.Status != MemberAlive {
		t.Errorf("expected stale lower-incarnation view to be rejected: got inc=%d status=%s", m.Incarnation, m.Status)
	}
}

// TestMergeSameIncarnationHigherHeartbeatWins confirms heartbeat still breaks
// ties within an incarnation, preserving the pre-existing liveness signal.
func TestMergeSameIncarnationHigherHeartbeatWins(t *testing.T) {
	ml := newTestMemberList()
	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 3, Heartbeat: 5, Status: MemberAlive},
	})

	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 3, Heartbeat: 10, Status: MemberAlive},
	})

	if m := getMember(t, ml, "node1"); m.Heartbeat != 10 {
		t.Errorf("expected heartbeat 10 to win at equal incarnation, got %d", m.Heartbeat)
	}
}

// TestRefuteSelfBumpsPastStaleIncarnation covers the core rejoin mechanism:
// peers remember a higher incarnation (and have buried us), so we must advance
// past it and stay alive.
func TestRefuteSelfBumpsPastStaleIncarnation(t *testing.T) {
	ml := newTestMemberList() // self starts at incarnation 0
	ml.Merge([]*Member{
		{ID: "self", Address: "10.0.0.1", Incarnation: 5, Heartbeat: 500, Status: MemberDead},
	})

	self := getMember(t, ml, "self")
	if self.Incarnation != 6 {
		t.Errorf("expected self to refute to incarnation 6, got %d", self.Incarnation)
	}
	if self.Status != MemberAlive {
		t.Errorf("expected self to remain alive after refutation, got %s", self.Status)
	}
}

// TestRefuteSelfRefutesSuspectAtSameIncarnation: a peer suspecting us at our
// current incarnation must be overridden by bumping one past it.
func TestRefuteSelfRefutesSuspectAtSameIncarnation(t *testing.T) {
	ml := newTestMemberList()
	ml.self.Incarnation = 3

	ml.Merge([]*Member{
		{ID: "self", Address: "10.0.0.1", Incarnation: 3, Heartbeat: 9, Status: MemberSuspect},
	})

	if ml.self.Incarnation != 4 {
		t.Errorf("expected self to refute suspect claim to incarnation 4, got %d", ml.self.Incarnation)
	}
}

// TestRefuteSelfNoopOnAliveEcho: peers routinely echo our own alive state back
// at our current incarnation, at or below our own heartbeat, since only we
// advance it. That must not bump the incarnation, or it would grow without
// bound every round.
func TestRefuteSelfNoopOnAliveEcho(t *testing.T) {
	for _, hb := range []uint64{0, 98, 99} {
		ml := newTestMemberList()
		ml.self.Incarnation = 3
		ml.self.Heartbeat = 99

		ml.Merge([]*Member{
			{ID: "self", Address: "10.0.0.1", Incarnation: 3, Heartbeat: hb, Status: MemberAlive},
		})

		if ml.self.Incarnation != 3 {
			t.Errorf("echo at hb %d: expected no bump, got incarnation %d", hb, ml.self.Incarnation)
		}
		if ml.self.Heartbeat != 99 {
			t.Errorf("echo at hb %d: expected heartbeat untouched by refutation, got %d", hb, ml.self.Heartbeat)
		}
	}
}

// TestRefuteSelfAliveEntryAheadOfSelf: an alive entry at our incarnation
// with a heartbeat past our own can only come from an earlier run of this
// node, restarted without a persisted incarnation. Peers prefer it to our
// fresh, lower heartbeat, so we must refute it (issue #212).
func TestRefuteSelfAliveEntryAheadOfSelf(t *testing.T) {
	ml := newTestMemberList()
	ml.self.Heartbeat = 2

	ml.Merge([]*Member{
		{ID: "self", Address: "10.0.0.1", Incarnation: 0, Heartbeat: 100, Status: MemberAlive},
	})

	if ml.self.Incarnation != 1 {
		t.Errorf("expected refutation to incarnation 1, got %d", ml.self.Incarnation)
	}
	if ml.self.Status != MemberAlive {
		t.Errorf("expected self alive, got %s", ml.self.Status)
	}
}

// TestMemoryOnlyRestartWithinStaleThreshold is the memory-only restart from
// issue #212. Peer b holds node a at (inc 0, hb 100, alive). a restarts with
// no DATA_DIR, so it is back at (inc 0, hb 0), and comes back before b
// suspects it. a's fresh gossip loses to b's entry, so b would time a out and
// keep it dead until a's heartbeat passed 100. Receiving b's view must make a
// refute, and a's next gossip must then win at b, even after b buried it.
func TestMemoryOnlyRestartWithinStaleThreshold(t *testing.T) {
	b := NewMemberList("b", "10.0.0.2", nil)
	b.Merge([]*Member{{ID: "a", Address: "10.0.0.1", Incarnation: 0, Heartbeat: 100, Status: MemberAlive}})

	a := NewMemberList("a", "10.0.0.1", nil) // the restart
	for range 3 {
		a.IncrementHeartbeat()
	}
	b.Merge(a.GetAll())
	if m := getMember(t, b, "a"); m.Heartbeat != 100 {
		t.Fatalf("precondition: b took the restarted entry (hb %d) without a refutation", m.Heartbeat)
	}

	a.Merge(b.GetAll())
	b.MarkSuspect("a")
	b.MarkDead("a")
	b.Merge(a.GetAll())

	m := getMember(t, b, "a")
	if m.Status != MemberAlive || m.Incarnation != 1 {
		t.Errorf("b's view of restarted a = (%s, inc %d, hb %d), want (alive, inc 1)",
			m.Status, m.Incarnation, m.Heartbeat)
	}
}

// TestHandleMessageRepliesToBootstrap verifies the receiver answers a
// WantReply message by pushing its member list back to the sender's advertised
// gossip address, and that the reply itself does not ask for a reply (no loop).
func TestHandleMessageRepliesToBootstrap(t *testing.T) {
	// The "rejoining" node's transport — this is where the reply must land.
	rejoiner := newTestTransport(t)
	rejoiner.Start()
	rejoinerAddr := fmt.Sprintf("127.0.0.1:%d", rejoiner.conn.LocalAddr().(*net.UDPAddr).Port)

	// The seed node A, holding the rejoiner as dead so it would not otherwise
	// gossip to it.
	mlA := NewMemberList("A", "127.0.0.1:8080", nil)
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()
	gA := NewGossiper("A", "0", mlA, senderTransport)
	mlA.AddWithGossip("B", "127.0.0.1:9090", rejoinerAddr)
	mlA.MarkDead("B")

	bootstrap := &GossipMessage{
		Type:      MessagePushPull,
		From:      "B",
		WantReply: true,
		Members: []*Member{
			{ID: "B", Address: "127.0.0.1:9090", GossipAddr: rejoinerAddr, Incarnation: 0, Heartbeat: 0, Status: MemberAlive},
		},
	}

	gA.handleMessage(bootstrap)

	select {
	case reply := <-rejoiner.Incoming():
		if reply.From != "A" {
			t.Errorf("expected reply from A, got %s", reply.From)
		}
		if reply.WantReply {
			t.Error("reply must not set WantReply, or it would loop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout: bootstrap did not receive a reply")
	}
}

// TestHandleMessageNoReplyWithoutWantReply confirms ordinary gossip does not
// trigger a reply, so steady-state traffic is unchanged.
func TestHandleMessageNoReplyWithoutWantReply(t *testing.T) {
	rejoiner := newTestTransport(t)
	rejoiner.Start()
	rejoinerAddr := fmt.Sprintf("127.0.0.1:%d", rejoiner.conn.LocalAddr().(*net.UDPAddr).Port)

	mlA := NewMemberList("A", "127.0.0.1:8080", nil)
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()
	gA := NewGossiper("A", "0", mlA, senderTransport)

	msg := &GossipMessage{
		Type: MessagePushPull,
		From: "B",
		Members: []*Member{
			{ID: "B", Address: "127.0.0.1:9090", GossipAddr: rejoinerAddr, Heartbeat: 1, Status: MemberAlive},
		},
	}

	gA.handleMessage(msg)

	select {
	case <-rejoiner.Incoming():
		t.Error("expected no reply for a message without WantReply")
	case <-time.After(200 * time.Millisecond):
		// expected
	}
}

// TestSetSelfIncarnation restores a persisted epoch onto self.
func TestSetSelfIncarnation(t *testing.T) {
	ml := newTestMemberList()
	ml.SetSelfIncarnation(42)
	if got := ml.self.Incarnation; got != 42 {
		t.Errorf("expected self incarnation 42, got %d", got)
	}
}

// TestMergeFiresIncarnationSinkOnRefute confirms a refutation-driven advance is
// handed to the persistence sink (with the new value) so it can be durably
// recorded before the node gossips it onward.
func TestMergeFiresIncarnationSinkOnRefute(t *testing.T) {
	ml := newTestMemberList()
	var persisted []uint64
	ml.SetIncarnationSink(func(v uint64) { persisted = append(persisted, v) })

	ml.Merge([]*Member{
		{ID: "self", Address: "10.0.0.1", Incarnation: 5, Heartbeat: 500, Status: MemberDead},
	})

	if len(persisted) != 1 || persisted[0] != 6 {
		t.Errorf("expected sink called once with 6, got %v", persisted)
	}
}

// TestMergeNoSinkWithoutAdvance: an ordinary merge that does not move self's
// incarnation must not trigger a persist.
func TestMergeNoSinkWithoutAdvance(t *testing.T) {
	ml := newTestMemberList()
	called := 0
	ml.SetIncarnationSink(func(uint64) { called++ })

	ml.Merge([]*Member{
		{ID: "node1", Address: "10.0.0.2", Incarnation: 3, Heartbeat: 1, Status: MemberAlive},
	})
	// An alive echo of self at the current incarnation and heartbeat is
	// also a no-op.
	ml.Merge([]*Member{
		{ID: "self", Address: "10.0.0.1", Incarnation: 0, Heartbeat: 0, Status: MemberAlive},
	})

	if called != 0 {
		t.Errorf("expected sink not called, got %d", called)
	}
}

// TestSenderGossipAddrUnknownSender returns empty when we can resolve no
// address for the sender, so replyTo becomes a no-op instead of sending blind.
func TestSenderGossipAddrUnknownSender(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	addr := g.senderGossipAddr(&GossipMessage{From: "ghost", Members: nil})
	if addr != "" {
		t.Errorf("expected empty address for unknown sender, got %q", addr)
	}
}

// TestSenderGossipAddrFallsBackToMemberList: when the message carries no
// self-entry, the reply address is resolved from what we already recorded for
// the sender.
func TestSenderGossipAddrFallsBackToMemberList(t *testing.T) {
	ml := newTestMemberList()
	ml.AddWithGossip("B", "10.0.0.2", "10.0.0.2:9999")
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	addr := g.senderGossipAddr(&GossipMessage{From: "B", Members: nil})
	if addr != "10.0.0.2:9999" {
		t.Errorf("expected fallback to recorded gossip addr, got %q", addr)
	}
}

// TestReplyToUnresolvableSenderIsNoop exercises the empty-address guard: an
// unresolvable sender yields no send and must not panic.
func TestReplyToUnresolvableSenderIsNoop(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	g.replyTo(&GossipMessage{From: "ghost", Members: nil})
}

// TestReplyToLogsOnSendFailure exercises the Send-error branch: the sender
// advertises an unusable gossip address, so the reply fails and is logged
// rather than crashing.
func TestReplyToLogsOnSendFailure(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	g.replyTo(&GossipMessage{
		From: "B",
		Members: []*Member{
			{ID: "B", Address: "10.0.0.2", GossipAddr: "invalid-address"},
		},
	})
}
