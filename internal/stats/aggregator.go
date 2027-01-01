package stats

import (
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
)

type Aggregator struct {
	ring       *ring.Ring
	memberList *gossip.MemberList
}

func NewAggregator(r *ring.Ring, ml *gossip.MemberList) *Aggregator {
	return &Aggregator{ring: r, memberList: ml}
}

// GetStats returns the ring's stats with member counts by gossip status.
// The counts come from the member list, this node included, because the
// member callback takes a dead node off the ring: counting ring nodes alone
// would never see one. A ring node the member list does not know counts as
// dead.
func (a *Aggregator) GetStats() ring.RingStats {
	stats := a.ring.GetStats()
	known := make(map[string]bool)
	for _, m := range a.memberList.GetAll() {
		known[m.ID] = true
		switch m.Status {
		case gossip.MemberAlive:
			stats.HealthyNodes++
		case gossip.MemberSuspect:
			stats.SuspectNodes++
		case gossip.MemberLeaving:
			stats.LeavingNodes++
		case gossip.MemberDead:
			stats.DeadNodes++
		}
	}
	for _, n := range a.ring.GetNodes() {
		if !known[n.ID] {
			stats.DeadNodes++
		}
	}
	return stats
}
