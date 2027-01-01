package gossip

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

func TestMemberLeavingString(t *testing.T) {
	if got := MemberLeaving.String(); got != "leaving" {
		t.Fatalf("MemberLeaving.String() = %q, want leaving", got)
	}
}

// Merge precedence at one (incarnation, heartbeat): leaving beats alive and
// suspect, dead beats leaving, and nothing else changes. A higher version
// always wins, whatever the status.
func TestMergeLeavingPrecedence(t *testing.T) {
	cases := []struct {
		name         string
		held, in     MemberStatus
		inInc, inHB  uint64
		want         MemberStatus
		wantReplaced bool
	}{
		{"leaving beats alive", MemberAlive, MemberLeaving, 2, 10, MemberLeaving, true},
		{"leaving beats suspect", MemberSuspect, MemberLeaving, 2, 10, MemberLeaving, true},
		{"dead beats leaving", MemberLeaving, MemberDead, 2, 10, MemberDead, true},
		{"alive does not undo leaving", MemberLeaving, MemberAlive, 2, 10, MemberLeaving, false},
		{"suspect does not undo leaving", MemberLeaving, MemberSuspect, 2, 10, MemberLeaving, false},
		{"leaving does not undo dead", MemberDead, MemberLeaving, 2, 10, MemberDead, false},
		{"leaving ignored at same version", MemberLeaving, MemberLeaving, 2, 10, MemberLeaving, false},
		{"dead still does not spread over alive", MemberAlive, MemberDead, 2, 10, MemberAlive, false},
		{"older leaving loses", MemberAlive, MemberLeaving, 2, 9, MemberAlive, false},
		{"newer alive beats leaving", MemberLeaving, MemberAlive, 2, 11, MemberAlive, true},
		{"new incarnation beats leaving", MemberLeaving, MemberAlive, 3, 0, MemberAlive, true},
		{"new incarnation beats dead", MemberDead, MemberLeaving, 3, 0, MemberLeaving, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ml := newTestMemberList()
			ml.Merge([]*Member{{ID: "n1", Address: "a", Incarnation: 2, Heartbeat: 10, Status: tc.held}})
			ml.Merge([]*Member{{ID: "n1", Address: "b", Incarnation: tc.inInc, Heartbeat: tc.inHB, Status: tc.in}})
			m := getMember(t, ml, "n1")
			if m.Status != tc.want {
				t.Errorf("status = %s, want %s", m.Status, tc.want)
			}
			if replaced := m.Address == "b"; replaced != tc.wantReplaced {
				t.Errorf("entry replaced = %v, want %v", replaced, tc.wantReplaced)
			}
		})
	}
}

// recordChanges returns an onChange callback and a way to read what it saw.
func recordChanges() (func(*Member, MemberStatus), func() []string) {
	var mu sync.Mutex
	var seen []string
	return func(m *Member, s MemberStatus) {
			mu.Lock()
			seen = append(seen, m.ID+"="+s.String())
			mu.Unlock()
		}, func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), seen...)
		}
}

func TestBeginLeaveMarksSelfLeavingAndBumpsHeartbeat(t *testing.T) {
	onChange, seen := recordChanges()
	ml := NewMemberList("self", "127.0.0.1:1", onChange)
	before := getMember(t, ml, "self")

	if !ml.BeginLeave() {
		t.Fatal("BeginLeave on an alive node reported false")
	}
	m := getMember(t, ml, "self")
	if m.Status != MemberLeaving {
		t.Errorf("status = %s, want leaving", m.Status)
	}
	if m.Heartbeat != before.Heartbeat+1 || m.Incarnation != before.Incarnation {
		t.Errorf("version = (%d, %d), want (%d, %d)", m.Incarnation, m.Heartbeat, before.Incarnation, before.Heartbeat+1)
	}
	if got := seen(); len(got) != 1 || got[0] != "self=leaving" {
		t.Errorf("callbacks = %v, want [self=leaving]", got)
	}
	if ml.BeginLeave() {
		t.Error("a second BeginLeave reported true")
	}
	ml.Leave()
	if ml.BeginLeave() {
		t.Error("BeginLeave after Leave reported true")
	}
	if m := getMember(t, ml, "self"); m.Status != MemberDead {
		t.Errorf("status after Leave then BeginLeave = %s, want dead", m.Status)
	}
}

// A leaving node must not refute: an echo of its older alive entry, or a
// suspect or dead verdict at its incarnation, would otherwise bump the
// incarnation and make it alive again.
func TestBeginLeaveStopsRefutation(t *testing.T) {
	for _, status := range []MemberStatus{MemberAlive, MemberSuspect, MemberDead} {
		t.Run(status.String(), func(t *testing.T) {
			ml := NewMemberList("self", "127.0.0.1:1", nil)
			ml.SetSelfIncarnation(4)
			ml.BeginLeave()
			ml.Merge([]*Member{{ID: "self", Incarnation: 4, Heartbeat: 99, Status: status}})
			ml.Merge([]*Member{{ID: "self", Incarnation: 7, Heartbeat: 1, Status: status}})
			m := getMember(t, ml, "self")
			if m.Status != MemberLeaving || m.Incarnation != 4 {
				t.Errorf("self = (%s, inc %d), want (leaving, inc 4)", m.Status, m.Incarnation)
			}
		})
	}
}

// A restarted node that finds peers still holding its leaving entry refutes
// it like any other non-alive verdict.
func TestRestartRefutesLeavingEntry(t *testing.T) {
	ml := NewMemberList("self", "127.0.0.1:1", nil)
	ml.SetSelfIncarnation(4)
	ml.Merge([]*Member{{ID: "self", Incarnation: 4, Heartbeat: 30, Status: MemberLeaving}})
	if m := getMember(t, ml, "self"); m.Incarnation != 5 || m.Status != MemberAlive {
		t.Errorf("self = (%s, inc %d), want (alive, inc 5)", m.Status, m.Incarnation)
	}
}

func TestAddWithGossipKeepsLeavingMember(t *testing.T) {
	ml := newTestMemberList()
	ml.Merge([]*Member{{ID: "n1", Address: "a", Incarnation: 2, Heartbeat: 5, Status: MemberLeaving}})
	ml.AddWithGossip("n1", "b", "b:1")
	m := getMember(t, ml, "n1")
	if m.Status != MemberLeaving || m.Incarnation != 2 || m.Address != "a" {
		t.Errorf("re-registered leaving member = (%s, inc %d, %s), want unchanged", m.Status, m.Incarnation, m.Address)
	}
}

func TestGetReachableIncludesLeaving(t *testing.T) {
	ml := newTestMemberList()
	ml.Merge([]*Member{
		{ID: "alive", Status: MemberAlive},
		{ID: "leaving", Status: MemberLeaving},
		{ID: "suspect", Status: MemberSuspect},
		{ID: "dead", Status: MemberDead},
	})
	got := map[string]bool{}
	for _, m := range ml.GetReachable() {
		got[m.ID] = true
	}
	for _, id := range []string{"alive", "leaving"} {
		if !got[id] {
			t.Errorf("GetReachable is missing %s", id)
		}
	}
	for _, id := range []string{"suspect", "dead"} {
		if got[id] {
			t.Errorf("GetReachable includes %s", id)
		}
	}
	for _, m := range ml.GetAlive() {
		if m.ID == "leaving" {
			t.Error("GetAlive includes a leaving member")
		}
	}
}

func TestMarkLeavingDead(t *testing.T) {
	onChange, seen := recordChanges()
	ml := NewMemberList("self", "127.0.0.1:1", onChange)
	ml.Merge([]*Member{{ID: "leaving", Status: MemberLeaving}, {ID: "alive", Status: MemberAlive}})

	ml.MarkLeavingDead("leaving")
	ml.MarkLeavingDead("alive")
	ml.MarkLeavingDead("missing")

	if m := getMember(t, ml, "leaving"); m.Status != MemberDead {
		t.Errorf("leaving member status = %s, want dead", m.Status)
	}
	if m := getMember(t, ml, "alive"); m.Status != MemberAlive {
		t.Errorf("alive member status = %s, want alive (not leaving, so untouched)", m.Status)
	}
	if got := seen(); got[len(got)-1] != "leaving=dead" {
		t.Errorf("last callback = %v, want leaving=dead", got)
	}
}

// A leaving member that goes quiet is dead at once: it announced it was
// going, so there is nothing to suspect.
func TestCheckStaleMarksQuietLeavingMemberDead(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Stop()
	ml.Merge([]*Member{{ID: "n1", Status: MemberLeaving}, {ID: "n2", Status: MemberLeaving}})
	backdate(ml, "n1", 2*staleThreshold)

	g.checkStale()

	if m := getMember(t, ml, "n1"); m.Status != MemberDead {
		t.Errorf("quiet leaving member = %s, want dead", m.Status)
	}
	if m := getMember(t, ml, "n2"); m.Status != MemberLeaving {
		t.Errorf("fresh leaving member = %s, want leaving", m.Status)
	}
}

func TestSelectPeersIncludesLeaving(t *testing.T) {
	ml := newTestMemberList()
	g, transport, err := newTestGossiper("self", ml)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Stop()
	ml.Merge([]*Member{{ID: "leaving", Status: MemberLeaving}, {ID: "dead", Status: MemberDead}})

	peers := g.selectPeers()
	if len(peers) != 1 || peers[0].ID != "leaving" {
		t.Errorf("selectPeers = %v, want only the leaving member", peers)
	}
}

// NotifyLeaving sends the leaving entry to every peer, not just a fanout,
// and the entry supersedes what peers hold.
func TestNotifyLeavingBroadcastsToEveryPeer(t *testing.T) {
	receiver := newTestTransport(t)
	receiver.Start()
	port := fmt.Sprintf("%d", receiver.conn.LocalAddr().(*net.UDPAddr).Port)
	sender, err := NewTransport("0")
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Stop()
	ml := NewMemberList("self", "127.0.0.1:1", nil)
	g := NewGossiper("self", port, ml, sender)
	for i := 0; i < 5; i++ {
		ml.Add(fmt.Sprintf("node%d", i), "127.0.0.1:8080")
	}
	ml.Merge([]*Member{{ID: "other-leaving", Address: "127.0.0.1:8080", Status: MemberLeaving}})
	peerView := NewMemberList("peer", "127.0.0.1:2", nil)
	peerView.Merge(ml.GetAll())

	if sent := g.NotifyLeaving(); sent != 6 {
		t.Errorf("NotifyLeaving sent to %d peers, want 6", sent)
	}
	deadline := time.After(2 * time.Second)
	for received := 0; received < 6; received++ {
		select {
		case msg := <-receiver.Incoming():
			peerView.Merge(msg.Members)
		case <-deadline:
			t.Fatalf("got %d/6 leaving notices", received)
		}
	}
	if m := getMember(t, peerView, "self"); m.Status != MemberLeaving {
		t.Errorf("peer view of self = %s, want leaving", m.Status)
	}
	if sent := g.NotifyDead(); sent != 6 {
		t.Errorf("NotifyDead sent to %d peers, want 6", sent)
	}
}
