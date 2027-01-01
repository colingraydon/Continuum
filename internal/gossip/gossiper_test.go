package gossip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"
)

func newTestGossiper(selfID string, ml *MemberList) (*Gossiper, *Transport, error) {
	t, err := NewTransport("0")
	if err != nil {
		return nil, nil, err
	}
	g := NewGossiper(selfID, "0", ml, t)
	return g, t, nil
}

func TestNewGossiper(t *testing.T) {
	// Arrange
	ml := newTestMemberList()

	// Act
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Assert
	if g == nil {
		t.Fatal("expected gossiper to not be nil")
	}
}

func TestSetTiming(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Defaults until overridden.
	if g.interval != gossipInterval || g.stale != staleThreshold {
		t.Fatalf("defaults: interval=%v stale=%v", g.interval, g.stale)
	}

	g.SetTiming(25*time.Millisecond, 250*time.Millisecond)
	if g.interval != 25*time.Millisecond || g.stale != 250*time.Millisecond {
		t.Fatalf("after SetTiming: interval=%v stale=%v", g.interval, g.stale)
	}

	// Non-positive values leave each field untouched.
	g.SetTiming(0, -1)
	if g.interval != 25*time.Millisecond || g.stale != 250*time.Millisecond {
		t.Fatalf("non-positive values must not overwrite: interval=%v stale=%v", g.interval, g.stale)
	}
}

func TestSelectPeersEmpty(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	peers := g.selectPeers()

	// Assert
	if len(peers) != 0 {
		t.Errorf("expected 0 peers, got %d", len(peers))
	}
}

func TestSelectPeersExcludesSelf(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	ml.Add("node1", "10.0.0.2")
	ml.Add("node2", "10.0.0.3")
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	peers := g.selectPeers()

	// Assert
	for _, p := range peers {
		if p.ID == "self" {
			t.Error("expected self to be excluded from peers")
		}
	}
}

func TestSelectPeersCappedAtFanout(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	for i := 0; i < 10; i++ {
		ml.Add(fmt.Sprintf("node%d", i), fmt.Sprintf("10.0.0.%d", i))
	}
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	peers := g.selectPeers()

	// Assert
	if len(peers) > fanout {
		t.Errorf("expected at most %d peers, got %d", fanout, len(peers))
	}
}

func TestSelectPeersExcludesDead(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	ml.Add("node1", "10.0.0.2")
	ml.MarkDead("node1")
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	peers := g.selectPeers()

	// Assert
	if len(peers) != 0 {
		t.Errorf("expected 0 peers after dead node, got %d", len(peers))
	}
}

func TestHandleMessageMergesMembers(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	msg := &GossipMessage{
		Type: MessagePushPull,
		From: "node1",
		Members: []*Member{
			{ID: "node1", Address: "10.0.0.2", Heartbeat: 1, UpdatedAt: time.Now(), Status: MemberAlive},
		},
	}

	// Act
	g.handleMessage(msg)

	// Assert
	if ml.Size() != 2 {
		t.Errorf("expected 2 members after merge, got %d", ml.Size())
	}
}

// backdate ages a member's UpdatedAt past the stale threshold. Getters return
// snapshot copies, so tests must reach the internal struct under the lock.
func backdate(ml *MemberList, id string, by time.Duration) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	if m, ok := ml.members[id]; ok {
		m.UpdatedAt = time.Now().Add(-by)
	}
}

func TestCheckStaleMarksSuspect(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	ml.Add("node1", "10.0.0.2")

	backdate(ml, "node1", 10*time.Second)

	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.checkStale()

	// Assert
	for _, m := range ml.GetAll() {
		if m.ID == "node1" {
			if m.Status != MemberSuspect {
				t.Errorf("expected suspect, got %s", m.Status)
			}
			return
		}
	}
}

func TestCheckStaleMarksDead(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	ml.Add("node1", "10.0.0.2")
	ml.MarkSuspect("node1")

	backdate(ml, "node1", 10*time.Second)

	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.checkStale()

	// Assert
	for _, m := range ml.GetAll() {
		if m.ID == "node1" {
			if m.Status != MemberDead {
				t.Errorf("expected dead, got %s", m.Status)
			}
			return
		}
	}
}

func TestCheckStaleSkipsSelf(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	backdate(ml, "self", 10*time.Second)

	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.checkStale()

	// Assert - self should still be alive
	for _, m := range ml.GetAll() {
		if m.ID == "self" {
			if m.Status != MemberAlive {
				t.Errorf("expected self to stay alive, got %s", m.Status)
			}
			return
		}
	}
}

func TestCheckStaleSkipsDead(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	ml.Add("node1", "10.0.0.2")
	ml.MarkDead("node1")

	callCount := 0
	ml.onChange = func(m *Member, s MemberStatus) {
		callCount++
	}

	backdate(ml, "node1", 10*time.Second)

	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.checkStale()

	// Assert - no additional status change for already dead node
	if callCount != 0 {
		t.Errorf("expected no callbacks for dead node, got %d", callCount)
	}
}

func TestStartAndStop(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	ctx, cancel := context.WithCancel(context.Background())

	// Act + Assert - should not panic
	g.Start(ctx)
	cancel()
	g.Stop()
}

func TestNotifyDeadMarksSelfDead(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.NotifyDead()

	// Assert
	m, ok := ml.Get("self")
	if !ok {
		t.Fatal("self not found in member list")
	}
	if m.Status != MemberDead {
		t.Errorf("expected self to be dead, got %s", m.Status)
	}
}

func TestNotifyDeadBroadcastsToAllAlivePeers(t *testing.T) {
	// Arrange: receiver transport on a known port; gossiper configured with that
	// port so all peer sends are directed there.
	receiver := newTestTransport(t)
	receiver.Start()
	port := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)

	ml := newTestMemberList()
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()

	// Use receiver port as gossipPort so messages land on the receiver.
	g := NewGossiper("self", port, ml, senderTransport)

	// Add more peers than fanout (3) to verify all are notified, not just fanout.
	for i := 0; i < 5; i++ {
		ml.Add(fmt.Sprintf("node%d", i), "127.0.0.1:8080")
	}

	// Act
	g.NotifyDead()

	// Assert: expect one message per alive peer (5), not capped at fanout (3).
	received := 0
	deadline := time.After(2 * time.Second)
	for received < 5 {
		select {
		case msg := <-receiver.Incoming():
			if msg.From != "self" {
				t.Errorf("expected message from self, got %s", msg.From)
			}
			received++
		case <-deadline:
			t.Errorf("timeout: got %d/5 messages", received)
			return
		}
	}
}

func TestNotifyDeadSkipsDeadPeers(t *testing.T) {
	// Arrange
	receiver := newTestTransport(t)
	receiver.Start()
	port := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)

	ml := newTestMemberList()
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()

	g := NewGossiper("self", port, ml, senderTransport)

	ml.Add("node1", "127.0.0.1:8080")
	ml.MarkDead("node1")

	// Act
	g.NotifyDead()

	// Assert: no message should arrive since the only peer is dead.
	select {
	case <-receiver.Incoming():
		t.Error("expected no broadcast to dead peer")
	case <-time.After(200 * time.Millisecond):
		// expected
	}
}

func TestNotifyDeadWithNoPeers(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act + Assert: should not panic
	g.NotifyDead()
}

func TestGossipRoundIncrementsHeartbeat(t *testing.T) {
	// Arrange
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	// Act
	g.gossipRound()

	// Assert
	for _, m := range ml.GetAll() {
		if m.ID == "self" {
			if m.Heartbeat != 1 {
				t.Errorf("expected heartbeat 1, got %d", m.Heartbeat)
			}
			return
		}
	}
}
func TestGossipRound_WithPeers(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.Start()
	port := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)

	ml := newTestMemberList()
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()

	g := NewGossiper("self", port, ml, senderTransport)
	ml.Add("node1", "127.0.0.1:8080")

	g.gossipRound()

	select {
	case msg := <-receiver.Incoming():
		if msg.From != "self" {
			t.Errorf("expected from=self, got %s", msg.From)
		}
		if msg.Type != MessagePushPull {
			t.Errorf("expected PushPull, got %d", msg.Type)
		}
	case <-time.After(2 * time.Second):
		t.Error("timeout: no gossip message received")
	}
}

func TestBootstrap_NoSeeds(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	g.Bootstrap(nil)
	g.Bootstrap([]string{})
}

func TestBootstrap_SendsToSeeds(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.Start()
	port := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)

	ml := newTestMemberList()
	senderTransport, err := NewTransport("0")
	if err != nil {
		t.Fatalf("failed to create transport: %v", err)
	}
	defer senderTransport.Stop()

	g := NewGossiper("self", port, ml, senderTransport)
	g.Bootstrap([]string{"127.0.0.1:9999"})

	select {
	case msg := <-receiver.Incoming():
		if msg.From != "self" {
			t.Errorf("expected from=self, got %s", msg.From)
		}
	case <-time.After(2 * time.Second):
		t.Error("timeout: no bootstrap message received")
	}
}

// TestBootstrap_SeedResolver covers #183: a seed may receive gossip on a
// different port from the joiner's own, so Bootstrap must send to the address
// the resolver reports, and fall back to the joiner's port only when the
// lookup fails.
func TestBootstrap_SeedResolver(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.Start()
	receiverPort := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)
	receiverAddr := "127.0.0.1:" + receiverPort
	cases := []struct {
		name     string
		ownPort  string
		resolver SeedResolver
	}{
		{"resolved address on another port", "1", func(string) (string, error) { return receiverAddr, nil }},
		{"lookup fails, falls back to own port", receiverPort, func(string) (string, error) { return "", errors.New("unreachable") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sender := newTestTransport(t)
			g := NewGossiper("self", tc.ownPort, newTestMemberList(), sender)
			g.SetSeedResolver(tc.resolver)
			g.Bootstrap([]string{"127.0.0.1:9999"})
			select {
			case msg := <-receiver.Incoming():
				if msg.From != "self" || !msg.WantReply {
					t.Errorf("got from=%s wantReply=%v, want a bootstrap from self", msg.From, msg.WantReply)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timeout: the seed's gossip address got no bootstrap datagram")
			}
		})
	}
}

func TestBootstrap_LogsOnSendFailure(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()

	g.Bootstrap([]string{"invalid-host:notaport"})
}

func TestGossipHost_NoPort(t *testing.T) {
	got := gossipHost("10.0.0.1")
	if got != "10.0.0.1" {
		t.Errorf("expected 10.0.0.1, got %s", got)
	}
}

func TestGossipHost_WithPort(t *testing.T) {
	got := gossipHost("10.0.0.1:8080")
	if got != "10.0.0.1" {
		t.Errorf("expected 10.0.0.1, got %s", got)
	}
}

// Gossip is unauthenticated UDP, so a datagram's members are whatever its
// sender wrote. A JSON null member used to reach Merge as a nil pointer and
// panic the receive goroutine, crashing the node from a single packet. A
// member with no ID would be added to the ring under the empty ID. Both must
// be dropped while the rest of the datagram still merges.
func TestHandleMessageDropsInvalidMembers(t *testing.T) {
	ml := NewMemberList("self", "127.0.0.1:8080", func(*Member, MemberStatus) {})
	g := &Gossiper{memberList: ml}
	var msg GossipMessage
	if err := json.Unmarshal([]byte(`{"type":0,"from":"n1","members":[null,{"ID":""},{"ID":"n1","Address":"10.0.0.1:8080","Heartbeat":1,"Status":0}]}`), &msg); err != nil {
		t.Fatal(err)
	}

	g.handleMessage(&msg)

	if _, ok := ml.Get("n1"); !ok {
		t.Fatal("valid member in the same datagram was not merged")
	}
	if _, ok := ml.Get(""); ok {
		t.Fatal("member with an empty ID was merged")
	}
}

// TestNotifyDeadSupersedesPeerView is the graceful-shutdown case: every gossip
// round bumps the heartbeat before sending, so peers already hold the node's
// current (incarnation, heartbeat). The dead notice must outrank that entry or
// peers drop it and keep routing to the departed node until the stale ladder
// buries it. Once departed, the node must not refute its own dead entry when
// a peer echoes it back.
func TestNotifyDeadSupersedesPeerView(t *testing.T) {
	a := NewMemberList("a", "10.0.0.1", nil)
	b := NewMemberList("b", "10.0.0.2", nil)
	g, transport, err := newTestGossiper("a", a)
	if err != nil {
		t.Fatalf("failed to create gossiper: %v", err)
	}
	defer transport.Stop()
	a.IncrementHeartbeat()
	b.Merge(a.GetAll())

	g.NotifyDead()
	b.Merge(a.GetAll())

	if m := getMember(t, b, "a"); m.Status != MemberDead {
		t.Fatalf("peer view of departed node: got %s, want dead", m.Status)
	}
	before := getMember(t, a, "a")
	a.Merge(b.GetAll())
	self := getMember(t, a, "a")
	if self.Status != MemberDead || self.Incarnation != before.Incarnation {
		t.Errorf("departed node refuted its own dead entry: status=%s inc=%d, want dead inc=%d",
			self.Status, self.Incarnation, before.Incarnation)
	}
}

// A member's Status comes off the wire as a bare integer. Only alive,
// suspect, dead and leaving are gossiped; bootstrapped is a callback-only
// signal and anything past leaving is not a status at all. A first sighting
// carrying one of those used to fire onChange with it (bootstrapped ran
// stale-key cleanup) and left an entry the stale checker never ages out.
// Such members must be dropped while the rest of the datagram still merges.
func TestHandleMessageDropsInvalidStatus(t *testing.T) {
	var fired []MemberStatus
	ml := NewMemberList("self", "127.0.0.1:8080", func(_ *Member, s MemberStatus) {
		fired = append(fired, s)
	})
	g := &Gossiper{memberList: ml}
	msg := &GossipMessage{Type: MessagePushPull, From: "n1", Members: []*Member{
		{ID: "boot", Address: "10.0.0.2:8080", Status: MemberBootstrapped},
		{ID: "huge", Address: "10.0.0.3:8080", Status: MemberLeaving + 1},
		{ID: "neg", Address: "10.0.0.4:8080", Status: -1},
		{ID: "n1", Address: "10.0.0.1:8080", Status: MemberAlive},
		{ID: "lv", Address: "10.0.0.5:8080", Status: MemberLeaving},
	}}

	g.handleMessage(msg)

	for _, id := range []string{"boot", "huge", "neg"} {
		if _, ok := ml.Get(id); ok {
			t.Errorf("member %q with an invalid status was merged", id)
		}
	}
	for _, id := range []string{"n1", "lv"} {
		if _, ok := ml.Get(id); !ok {
			t.Errorf("valid member %q in the same datagram was not merged", id)
		}
	}
	for _, s := range fired {
		if s == MemberBootstrapped {
			t.Error("a wire entry fired the callback-only bootstrapped signal")
		}
	}
}

// checkStale decides from a snapshot. A merge that lands between the
// snapshot and the mark refreshes the member, and the mark must then not
// apply: the old code marked a node that had just heartbeated, removed it
// from the ring and hinted its writes until the next round (issue #215).
func TestMarkStaleSkipsMemberUpdatedSinceSnapshot(t *testing.T) {
	for _, status := range []MemberStatus{MemberAlive, MemberSuspect, MemberLeaving} {
		t.Run(status.String(), func(t *testing.T) {
			var fired []MemberStatus
			ml := NewMemberList("self", "10.0.0.1", func(_ *Member, s MemberStatus) {
				fired = append(fired, s)
			})
			ml.Merge([]*Member{{ID: "n1", Address: "10.0.0.2", Heartbeat: 1, Status: status}})
			backdate(ml, "n1", 10*time.Second)
			seen := getMember(t, ml, "n1")

			fresh := MemberAlive
			if status == MemberLeaving {
				fresh = MemberLeaving
			}
			ml.Merge([]*Member{{ID: "n1", Address: "10.0.0.2", Heartbeat: 2, Status: fresh}})
			fired = nil

			ml.markStale(seen)

			if m := getMember(t, ml, "n1"); m.Status != fresh {
				t.Errorf("status after a stale mark on an outdated snapshot = %s, want %s", m.Status, fresh)
			}
			if len(fired) != 0 {
				t.Errorf("callbacks fired for a refreshed member: %v", fired)
			}
		})
	}
}

// The guard must not stop the ladder itself: a member unchanged since the
// snapshot still moves one step.
func TestMarkStaleAppliesToUnchangedMember(t *testing.T) {
	for _, tc := range []struct{ from, to MemberStatus }{
		{MemberAlive, MemberSuspect},
		{MemberSuspect, MemberDead},
		{MemberLeaving, MemberDead},
		{MemberDead, MemberDead},
	} {
		ml := newTestMemberList()
		ml.Merge([]*Member{{ID: "n1", Address: "10.0.0.2", Heartbeat: 1, Status: tc.from}})

		ml.markStale(getMember(t, ml, "n1"))

		if m := getMember(t, ml, "n1"); m.Status != tc.to {
			t.Errorf("markStale from %s = %s, want %s", tc.from, m.Status, tc.to)
		}
	}
}
