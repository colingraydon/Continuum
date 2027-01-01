package gossip

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeRing stands in for the placement ring that main.go's callback keeps:
// alive adds or refreshes a member, dead removes it, and every other status
// leaves it as it is.
type fakeRing struct {
	mu     sync.Mutex
	weight map[string]float64
}

func (r *fakeRing) apply(m *Member, status MemberStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch status {
	case MemberAlive:
		r.weight[m.ID] = m.Weight
	case MemberDead:
		delete(r.weight, m.ID)
	}
}

func (r *fakeRing) get(id string) (float64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	w, ok := r.weight[id]
	return w, ok
}

// orderScenario holds the callback of one membership event until a second,
// newer event has been applied to the member list, then releases it. That is
// the interleaving from issue #211: the first event's callback runs last.
type orderScenario struct {
	name    string
	start   []*Member                        // merged before the race begins
	holdIf  func(*Member, MemberStatus) bool // picks the callback to hold
	first   func(*MemberList)                // fires the held callback
	second  func(*MemberList)                // the newer event
	applied func(*Member) bool               // true once second is in the list
	weight  float64                          // the ring weight that must win
}

func runOrderScenario(t *testing.T, sc orderScenario) {
	t.Helper()
	ring := &fakeRing{weight: map[string]float64{}}
	entered := make(chan struct{})
	release := make(chan struct{})
	var held atomic.Bool
	ml := NewMemberList("self", "self:80", func(m *Member, s MemberStatus) {
		if sc.holdIf(m, s) && held.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		ring.apply(m, s)
	})
	ml.Merge(sc.start)

	firstDone := make(chan struct{})
	go func() { defer close(firstDone); sc.first(ml) }()
	waitOrFail(t, entered, "the held callback never ran")

	secondDone := make(chan struct{})
	go func() { defer close(secondDone); sc.second(ml) }()
	deadline := time.Now().Add(5 * time.Second)
	for m, _ := ml.Get("x"); !sc.applied(m); m, _ = ml.Get("x") {
		if time.Now().After(deadline) {
			t.Fatal("the second event never reached the member list")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	waitOrFail(t, firstDone, "the held event did not finish")
	waitOrFail(t, secondDone, "the second event did not finish")

	m, _ := ml.Get("x")
	w, onRing := ring.get("x")
	if m.Status != MemberAlive || !onRing || w != sc.weight {
		t.Errorf("list says (%s, weight %v); ring has x=%v weight %v; want x on the ring at weight %v",
			m.Status, m.Weight, onRing, w, sc.weight)
	}
}

func waitOrFail(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

// Issue #211: callbacks run after ml.mu is released, so an older event's
// callback can run after a newer one's. A dead callback that lands after the
// alive callback of the node's fresh heartbeat removed the node from the
// ring for good, since later alive-to-alive heartbeats fire nothing. Two
// alive events with different weights could land in the wrong order the same
// way. The ring must end up matching the member list.
func TestMembershipCallbacksConvergeOnLatestState(t *testing.T) {
	alive := func(hb uint64, w float64) []*Member {
		return []*Member{{ID: "x", Address: "x:80", Heartbeat: hb, Status: MemberAlive, Weight: w}}
	}
	for _, sc := range []orderScenario{
		{
			name:    "dead callback after alive",
			start:   alive(1, 1),
			holdIf:  func(_ *Member, s MemberStatus) bool { return s == MemberDead },
			first:   func(ml *MemberList) { ml.MarkDead("x") },
			second:  func(ml *MemberList) { ml.Merge(alive(2, 1)) },
			applied: func(m *Member) bool { return m.Status == MemberAlive },
			weight:  1,
		},
		{
			name:    "older weight after newer",
			start:   alive(1, 1),
			holdIf:  func(m *Member, s MemberStatus) bool { return s == MemberAlive && m.Weight == 2 },
			first:   func(ml *MemberList) { ml.Merge(alive(2, 2)) },
			second:  func(ml *MemberList) { ml.Merge(alive(3, 3)) },
			applied: func(m *Member) bool { return m.Weight == 3 },
			weight:  3,
		},
	} {
		t.Run(sc.name, func(t *testing.T) { runOrderScenario(t, sc) })
	}
}
