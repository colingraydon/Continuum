package stats

import (
	"testing"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
)

func newTestAggregator() *Aggregator {
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	return NewAggregator(r, ml)
}

func TestNewAggregator(t *testing.T) {
	// Arrange + Act
	a := newTestAggregator()

	// Assert
	if a == nil {
		t.Fatal("expected aggregator to not be nil")
	}
}

func TestGetStatsEmptyRing(t *testing.T) {
	// Arrange
	a := newTestAggregator()

	// Act
	stats := a.GetStats()

	// Assert
	if stats.TotalNodes != 0 {
		t.Errorf("expected 0 nodes, got %d", stats.TotalNodes)
	}
	if stats.HealthyNodes != 1 { // this node itself
		t.Errorf("expected 1 healthy node (self), got %d", stats.HealthyNodes)
	}
	if stats.SuspectNodes != 0 {
		t.Errorf("expected 0 suspect nodes, got %d", stats.SuspectNodes)
	}
	if stats.DeadNodes != 0 {
		t.Errorf("expected 0 dead nodes, got %d", stats.DeadNodes)
	}
}

func TestGetStatsHealthyNodes(t *testing.T) {
	// Arrange
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	a := NewAggregator(r, ml)
	r.AddNode("node1", "10.0.0.1")
	r.AddNode("node2", "10.0.0.2")
	ml.Add("node1", "10.0.0.1")
	ml.Add("node2", "10.0.0.2")

	// Act
	stats := a.GetStats()

	// Assert
	if stats.HealthyNodes != 3 { // node1, node2 and self
		t.Errorf("expected 3 healthy nodes, got %d", stats.HealthyNodes)
	}
	if stats.SuspectNodes != 0 {
		t.Errorf("expected 0 suspect nodes, got %d", stats.SuspectNodes)
	}
	if stats.DeadNodes != 0 {
		t.Errorf("expected 0 dead nodes, got %d", stats.DeadNodes)
	}
}

func TestGetStatsSuspectNodes(t *testing.T) {
	// Arrange
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	a := NewAggregator(r, ml)
	r.AddNode("node1", "10.0.0.1")
	ml.Add("node1", "10.0.0.1")
	ml.MarkSuspect("node1")

	// Act
	stats := a.GetStats()

	// Assert
	if stats.SuspectNodes != 1 {
		t.Errorf("expected 1 suspect node, got %d", stats.SuspectNodes)
	}
}

func TestGetStatsDeadNodes(t *testing.T) {
	// Arrange
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	a := NewAggregator(r, ml)
	r.AddNode("node1", "10.0.0.1")
	ml.Add("node1", "10.0.0.1")
	ml.MarkDead("node1")

	// Act
	stats := a.GetStats()

	// Assert
	if stats.DeadNodes != 1 {
		t.Errorf("expected 1 dead node, got %d", stats.DeadNodes)
	}
}

func TestGetStatsTotalNodes(t *testing.T) {
	// Arrange
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	a := NewAggregator(r, ml)
	r.AddNode("node1", "10.0.0.1")
	r.AddNode("node2", "10.0.0.2")
	r.AddNode("node3", "10.0.0.3")
	ml.Add("node1", "10.0.0.1")
	ml.Add("node2", "10.0.0.2")
	ml.Add("node3", "10.0.0.3")

	// Act
	stats := a.GetStats()

	// Assert
	if stats.TotalNodes != 3 {
		t.Errorf("expected 3 total nodes, got %d", stats.TotalNodes)
	}
}

func TestGetStats_NodeNotInMemberList(t *testing.T) {
	// A node present in the ring but absent from the member list is counted dead.
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", nil)
	a := NewAggregator(r, ml)

	r.AddNode("ghost", "10.0.0.1") // not added to ml

	stats := a.GetStats()
	if stats.DeadNodes != 1 {
		t.Errorf("expected 1 dead node for ring-only member, got %d", stats.DeadNodes)
	}
}

// newWiredAggregator builds an aggregator whose member list drops dead
// members from the ring, as cmd/continuum's member callback does, with self
// on the ring like a running node.
func newWiredAggregator() (*Aggregator, *ring.Ring, *gossip.MemberList) {
	r := ring.NewRing(10)
	ml := gossip.NewMemberList("self", "localhost", func(m *gossip.Member, s gossip.MemberStatus) {
		if s == gossip.MemberDead {
			r.RemoveNode(m.ID)
		}
	})
	r.AddNode("self", "localhost")
	return NewAggregator(r, ml), r, ml
}

// A dead member leaves the ring, so counting only ring nodes never saw it
// (#213). The count must come from the member list.
func TestGetStats_DeadMemberRemovedFromRing(t *testing.T) {
	a, r, ml := newWiredAggregator()
	r.AddNode("node1", "10.0.0.1")
	ml.Add("node1", "10.0.0.1")
	ml.MarkSuspect("node1")
	ml.MarkDead("node1")

	stats := a.GetStats()
	if stats.DeadNodes != 1 || stats.HealthyNodes != 1 || stats.SuspectNodes != 0 {
		t.Errorf("healthy/suspect/dead = %d/%d/%d, want 1/0/1",
			stats.HealthyNodes, stats.SuspectNodes, stats.DeadNodes)
	}
}

// A member that is alive per gossip but not yet on the ring still counts as
// healthy, and a ring node counted from the member list is not counted twice.
func TestGetStats_CountsEachMemberOnce(t *testing.T) {
	a, r, ml := newWiredAggregator()
	r.AddNode("node1", "10.0.0.1")
	ml.Add("node1", "10.0.0.1")
	ml.Add("node2", "10.0.0.2") // not on the ring yet

	stats := a.GetStats()
	if stats.HealthyNodes != 3 || stats.DeadNodes != 0 {
		t.Errorf("healthy/dead = %d/%d, want 3/0", stats.HealthyNodes, stats.DeadNodes)
	}
}

func TestGetStatsLeavingNodes(t *testing.T) {
	a, r, ml := newWiredAggregator()
	r.AddNode("node1", "10.0.0.1")
	ml.Merge([]*gossip.Member{{ID: "node1", Address: "10.0.0.1", Status: gossip.MemberLeaving}})

	stats := a.GetStats()

	if stats.LeavingNodes != 1 || stats.HealthyNodes != 1 {
		t.Errorf("leaving=%d healthy=%d, want 1 leaving and 1 healthy (self)", stats.LeavingNodes, stats.HealthyNodes)
	}
}
