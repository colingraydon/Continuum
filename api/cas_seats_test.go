package api

import (
	"fmt"
	"testing"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
)

// seatIDs returns the IDs of nodes, in order.
func seatIDs(nodes []*ring.Node) []string {
	ids := make([]string, len(nodes))
	for i, n := range nodes {
		ids[i] = n.ID
	}
	return ids
}

// fiveMemberHandler builds a handler with CAS seats and five alive members
// n1..n5 on top of self, RF 3.
func fiveMemberHandler(t *testing.T) *Handler {
	t.Helper()
	h := newTestHandler(t, withCASSeats())
	for i := 1; i <= 5; i++ {
		h.memberList.Add(fmt.Sprintf("n%d", i), fmt.Sprintf("127.0.0.1:%d", i))
	}
	return h
}

// A dead replica keeps its CAS seat: the voters for a key are the same set
// before and after failure detection drops it from the placement ring, so a
// majority drawn after the death still intersects one drawn before it.
func TestCASReplicas_DeadMemberKeepsSeat(t *testing.T) {
	// Arrange
	h := fiveMemberHandler(t)
	const key = "seat-key"
	before, majority, ok := h.casReplicas(key)
	if !ok || len(before) != 3 || majority != 2 {
		t.Fatalf("casReplicas = %v, %d, %v; want 3 voters, majority 2", seatIDs(before), majority, ok)
	}
	victim := before[0].ID

	// Act
	h.memberList.MarkDead(victim)

	// Assert
	after, majority, _ := h.casReplicas(key)
	if fmt.Sprint(seatIDs(after)) != fmt.Sprint(seatIDs(before)) {
		t.Errorf("voters moved after %s died: %v -> %v", victim, seatIDs(before), seatIDs(after))
	}
	if majority != 2 {
		t.Errorf("majority = %d after a death, want 2", majority)
	}
	for _, n := range h.ring.GetReplicationNodes(key, 3) {
		if n.ID == victim {
			t.Fatalf("placement ring still holds dead %s; the test no longer shows the split", victim)
		}
	}
}

// A member first learned already dead still takes its seat, so a node that
// joins after a death resolves the same voters as the nodes that saw it live.
func TestTrackCASSeat_SeatsMembersInAnyState(t *testing.T) {
	seats := ring.NewRing(10)
	for _, st := range []gossip.MemberStatus{gossip.MemberAlive, gossip.MemberSuspect, gossip.MemberDead} {
		TrackCASSeat(seats, &gossip.Member{ID: st.String(), Address: "a"}, st)
	}
	TrackCASSeat(seats, &gossip.Member{ID: "ready", Address: "a"}, gossip.MemberBootstrapped)

	if got := seats.NodeCount(); got != 3 {
		t.Errorf("seat count = %d, want 3 (alive, suspect and dead seated; bootstrap signal ignored)", got)
	}
}

// Bootstrapping members keep their seat but do not vote, and the majority
// still counts them.
func TestCASReplicas_BootstrappingSeatDoesNotVote(t *testing.T) {
	h := fiveMemberHandler(t)
	const key = "seat-key"
	seats, _, _ := h.casReplicas(key)
	h.memberList.SetBootstrapping(seats[0].ID, true)

	voters, majority, ok := h.casReplicas(key)
	if !ok || len(voters) != 2 || majority != 2 {
		t.Errorf("casReplicas = %v, %d, %v; want 2 voters, majority 2", seatIDs(voters), majority, ok)
	}
}
