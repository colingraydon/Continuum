package gossip

import (
	"sync"
	"time"
)

type MemberStatus int

const (
	MemberAlive MemberStatus = iota
	MemberSuspect
	MemberDead
	// MemberBootstrapped is a callback-only signal fired when a member
	// transitions from Bootstrapping=true to Bootstrapping=false. It is never
	// stored in Member.Status; callers use it to trigger local cleanup.
	MemberBootstrapped
	// MemberLeaving marks a node that announced a graceful shutdown (see
	// MemberList.BeginLeave). It stays on the ring and still answers replica
	// reads, but coordinators send writes to the next healthy node instead.
	// Only the node itself sets it; it ends with the node's dead notice, or
	// with a dead verdict when the node goes quiet. It is declared last so
	// the wire value of every older status stays the same.
	MemberLeaving
)

func (s MemberStatus) String() string {
	switch s {
	case MemberAlive:
		return "alive"
	case MemberSuspect:
		return "suspect"
	case MemberDead:
		return "dead"
	case MemberBootstrapped:
		return "bootstrapped"
	case MemberLeaving:
		return "leaving"
	default:
		return "unknown"
	}
}

type Member struct {
	ID      string
	Address string
	// GossipAddr is the UDP address this member receives gossip on. Empty for
	// members that predate the field or were registered without one; senders
	// fall back to the member's host on their own gossip port (the legacy
	// same-port-everywhere assumption, which holds in the Docker setup).
	GossipAddr string
	// Incarnation is the node's epoch, advanced only by the node itself — on a
	// restart via refutation, or to refute a suspect/dead claim (see
	// refuteSelf). It is the primary precedence key in Merge; Heartbeat only
	// breaks ties within the same incarnation. This is what lets a
	// crash-restarted node, whose heartbeat resets to zero, reclaim its
	// identity without waiting to out-count its pre-crash heartbeat.
	Incarnation   uint64
	Heartbeat     uint64
	UpdatedAt     time.Time
	Status        MemberStatus
	Bootstrapping bool
	Weight        float64 // relative capacity; 0 is treated as 1.0 by the ring
	// DC is the data center this member lives in — the failure domain enclosing
	// Zone. It is propagated and surfaced but carries no placement meaning yet
	// (multi-DC placement lands in a later PR). Older nodes drop the field from
	// gossip, leaving it empty; the field rides the wire automatically because
	// Member is JSON-encoded by field name with no tags.
	DC string
	// Zone is the failure domain (rack, availability zone) this member lives
	// in, nested within DC; replica placement spreads each key's replicas
	// across zones. Empty means unzoned. Older nodes drop the field from
	// gossip, so a mixed cluster degrades to per-node placement rather than
	// failing.
	Zone string
}

type MemberList struct {
	mu       sync.RWMutex
	members  map[string]*Member
	self     *Member
	onChange func(member *Member, status MemberStatus)
	// persistIncarnation, if set, is called (outside mu) whenever this node
	// advances its own incarnation, so the new epoch can be durably recorded
	// before it is gossiped onward. See SetIncarnationSink.
	persistIncarnation func(uint64)
	// leaving is set by BeginLeave or Leave once this node has announced its
	// own departure. From then on refuteSelf stays quiet, so a peer echoing a
	// stale alive entry, or the dead entry, back does not make the departing
	// node reassert itself.
	leaving bool
	// obs receives status transitions and refutations; see SetObserver.
	obs Observer
	// fireMu serializes callback delivery; see fire. It is never taken
	// with mu held.
	fireMu sync.Mutex
}

func NewMemberList(selfID, selfAddress string, onChange func(member *Member, status MemberStatus)) *MemberList {
	self := &Member{
		ID:        selfID,
		Address:   selfAddress,
		Heartbeat: 0,
		UpdatedAt: time.Now(),
		Status:    MemberAlive,
		Weight:    1.0,
	}
	ml := &MemberList{
		members:  make(map[string]*Member),
		self:     self,
		onChange: onChange,
		obs:      nopObserver{},
	}
	ml.members[selfID] = self
	return ml
}

// SetSelfGossipAddr sets the UDP address this node advertises for gossip and
// increments its heartbeat so the change propagates to peers. Without it,
// peers assume this node listens on the same gossip port they do.
func (ml *MemberList) SetSelfGossipAddr(addr string) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.GossipAddr = addr
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
}

// SetSelfWeight sets this node's capacity weight and increments its heartbeat so
// the change propagates to peers on the next gossip round. A weight of 2.0 causes
// other nodes to assign this node twice as many vnodes on their local rings.
func (ml *MemberList) SetSelfWeight(weight float64) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.Weight = weight
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
}

// SetSelfZone sets this node's failure-domain zone and increments its
// heartbeat so the change propagates to peers on the next gossip round. Other
// nodes use the zone to spread replica sets across failure domains on their
// local rings.
func (ml *MemberList) SetSelfZone(zone string) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.Zone = zone
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
}

// SetSelfDC sets this node's data center and increments its heartbeat so the
// change propagates to peers on the next gossip round. The DC is surfaced to
// peers now; it gains placement and quorum meaning in a later PR.
func (ml *MemberList) SetSelfDC(dc string) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.DC = dc
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
}

func (ml *MemberList) IncrementHeartbeat() {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
}

// SetSelfIncarnation sets this node's incarnation (epoch). Used at startup to
// restore a persisted incarnation so a crash-restarted node's gossip
// immediately supersedes the stale entry peers remember, rather than depending
// on receiving an inbound refutation trigger. Advancing the incarnation is by
// itself enough for peers to accept the update; no heartbeat bump is needed.
func (ml *MemberList) SetSelfIncarnation(v uint64) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.self.Incarnation = v
	ml.self.UpdatedAt = time.Now()
}

// SetIncarnationSink registers a callback invoked, outside the member lock,
// whenever this node advances its own incarnation via refutation — so the new
// epoch can be persisted before it is gossiped onward. Persisting outside the
// lock keeps a slow fsync off the gossip path; the small window where the
// advance is in memory but not yet on disk falls back to refutation, since a
// value that was never gossiped cannot have been remembered by any peer.
func (ml *MemberList) SetIncarnationSink(fn func(uint64)) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.persistIncarnation = fn
}

// memberEvent is one onChange call deferred until ml.mu is released.
type memberEvent struct {
	m      *Member
	status MemberStatus
}

// memberEvents returns the callbacks that replacing prev with m implies,
// without invoking any of them. prev is a snapshot of the entry being
// replaced, nil for a first sighting. Beyond status transitions, a metadata
// change (dc, zone, weight, address) on a member that stays alive re-fires
// Alive: the ring only learns about members through this callback, so a member
// first registered without metadata (a mesh stub via POST /nodes, or an entry
// from a peer that has not yet heard the member's own gossip) would otherwise
// keep its empty dc/zone and default weight on the ring forever.
//
// Callers must fire these *after* releasing ml.mu. The ring's change handler
// takes the ring lock, and the ring's health filter takes ml.mu from inside
// ring methods that already hold the ring lock — so calling out while holding
// ml.mu closes an ml.mu -> ring.mu -> ml.mu cycle and deadlocks the node.
//
// The event carries a copy: mutators write member structs in place under
// ml.mu, so handing a live pointer to a callback running outside the lock
// would race with every later status change.
func memberEvents(m, prev *Member) []memberEvent {
	cp := *m
	if prev == nil || prev.Status != m.Status {
		return []memberEvent{{&cp, cp.Status}}
	}
	var out []memberEvent
	if m.Status == MemberAlive &&
		(prev.DC != m.DC || prev.Zone != m.Zone || prev.Weight != m.Weight || prev.Address != m.Address) {
		out = append(out, memberEvent{&cp, MemberAlive})
	}
	if prev.Bootstrapping && !m.Bootstrapping {
		out = append(out, memberEvent{&cp, MemberBootstrapped})
	}
	return out
}

// fire delivers deferred callbacks. Must be called with ml.mu released.
//
// Delivery is level-triggered and serialized (issue #211). Mutators release
// ml.mu before they fire, so two events for one member can reach fire in
// either order: a dead verdict's callback could run after the alive callback
// of the heartbeat that overtook it, and the ring would drop a live node for
// good, since later alive-to-alive heartbeats fire nothing. So fire does not
// hand out the state the event was raised with. It takes fireMu, reads the
// member's current entry, and passes that entry and its status. Every
// mutation is followed by a fire that starts after it, and fires run one at
// a time, so the last callback for a member always carries its latest state:
// whatever order the callbacks ran in, the ring ends where the list is.
//
// A callback can therefore see a status again (a dead event that finds the
// member alive is delivered as alive), so it must apply the state it is
// given, not count transitions. MemberBootstrapped is a one-off signal that
// the list does not store, and passes through as raised. A callback must not
// call a member-list mutator on its own goroutine: the mutator's fire would
// wait on fireMu, which the callback holds. Reads are fine.
func (ml *MemberList) fire(onChange func(*Member, MemberStatus), events []memberEvent) {
	if onChange == nil || len(events) == 0 {
		return
	}
	ml.fireMu.Lock()
	defer ml.fireMu.Unlock()
	for _, e := range events {
		onChange(ml.current(e))
	}
}

// current returns the member and status fire delivers for e: the member's
// entry as it is now, or e itself for the bootstrapped signal.
func (ml *MemberList) current(e memberEvent) (*Member, MemberStatus) {
	if e.status == MemberBootstrapped {
		return e.m, e.status
	}
	m, ok := ml.Get(e.m.ID)
	if !ok {
		return e.m, e.status
	}
	return m, m.Status
}

// supersedes reports whether the incoming view of a member should replace the
// one we currently hold. Incarnation dominates; heartbeat only breaks ties
// within the same incarnation. Heartbeat advances once per gossip round and
// signals liveness, but it resets to zero on restart, so it cannot be the
// primary key — otherwise a rejoined node's fresh state would lose to the stale
// entry peers remember until it counted all the way back up.
//
// At the same (incarnation, heartbeat), status decides only when the leaving
// state is involved: leaving beats alive and suspect, and dead beats leaving.
// A node announces leaving with a heartbeat bump, so this tie-break does not
// carry the announcement itself. It settles the case where two peers hold
// the same version with different local verdicts: a node that is leaving
// never goes back to alive at the same version, and a dead verdict on a
// leaving node (it went quiet mid-leave) spreads instead of being undone.
// Alive, suspect and dead keep their old rule: a local suspect or dead
// verdict at the same version does not spread.
func supersedes(incoming, existing *Member) bool {
	if incoming.Incarnation != existing.Incarnation {
		return incoming.Incarnation > existing.Incarnation
	}
	if incoming.Heartbeat != existing.Heartbeat {
		return incoming.Heartbeat > existing.Heartbeat
	}
	return leaveRank(incoming.Status, existing.Status)
}

// leaveRank is the same-version tie-break of supersedes: whether incoming
// should replace existing when exactly one of them, or the pair
// leaving/dead, involves the leaving state.
func leaveRank(incoming, existing MemberStatus) bool {
	switch {
	case incoming == MemberLeaving:
		return existing == MemberAlive || existing == MemberSuspect
	case existing == MemberLeaving:
		return incoming == MemberDead
	default:
		return false
	}
}

// refuteSelf reacts to gossip that carries this node's own state. After a
// crash-restart the node's incarnation is back at zero while peers still hold
// its pre-crash (higher) incarnation, and peers may be spreading a suspect or
// dead claim about it. In either case the node advances its incarnation just
// past the stale value and keeps asserting Alive, so its next gossip round
// supersedes the stale entry within a round or two instead of waiting to
// out-count a pre-crash heartbeat. An alive entry at the node's own
// incarnation but with a higher heartbeat is stale in the same way: only the
// node advances its heartbeat, so that entry comes from an earlier run that
// restarted without a persisted incarnation, and peers prefer it to the fresh
// one (issue #212). If self was marked non-alive locally (a MarkDead naming
// this node), refuting also sets it back to alive and returns the Alive event
// for the caller to fire after unlocking. A node that has called BeginLeave
// or Leave does not refute. Must be called with ml.mu held.
func (ml *MemberList) refuteSelf(incoming *Member) []memberEvent {
	if ml.leaving {
		return nil
	}
	switch {
	case incoming.Incarnation > ml.self.Incarnation:
		ml.self.Incarnation = incoming.Incarnation + 1
	case incoming.Incarnation == ml.self.Incarnation &&
		(incoming.Status != MemberAlive || incoming.Heartbeat > ml.self.Heartbeat):
		ml.self.Incarnation++
	default:
		return nil
	}
	ml.self.UpdatedAt = time.Now()
	if ml.self.Status == MemberAlive {
		return nil
	}
	ml.self.Status = MemberAlive
	cp := *ml.self
	return []memberEvent{{&cp, MemberAlive}}
}

func (ml *MemberList) Merge(incoming []*Member) {
	ml.mu.Lock()

	var events []memberEvent
	beforeInc := ml.self.Incarnation
	for _, m := range incoming {
		if m == nil || m.ID == "" {
			continue // see validMembers: callers hand Merge decoded network input
		}
		if m.ID == ml.self.ID {
			events = append(events, ml.refuteSelf(m)...)
			continue
		}
		existing, ok := ml.members[m.ID]
		if !ok || supersedes(m, existing) {
			var prev *Member
			if ok {
				cp := *existing
				prev = &cp
			}
			// Stamp with the local clock: the wire value is the sender's wall
			// time, and the stale checker compares against our own clock.
			m.UpdatedAt = time.Now()
			ml.members[m.ID] = m
			events = append(events, memberEvents(m, prev)...)
		}
	}
	afterInc := ml.self.Incarnation
	sink := ml.persistIncarnation
	onChange := ml.onChange
	obs := ml.obs
	ml.mu.Unlock()

	ml.fire(onChange, events)
	if afterInc != beforeInc {
		obs.Refuted()
	}

	// Persist a refutation-driven advance before it propagates. Done outside
	// the lock so the fsync does not stall concurrent membership reads.
	if sink != nil && afterInc != beforeInc {
		sink(afterInc)
	}
}

// SetBootstrapping updates the Bootstrapping flag for id and increments its
// heartbeat so the change propagates via gossip. When transitioning to false,
// the onChange callback is fired with MemberBootstrapped so callers can trigger
// cleanup (e.g. evicting keys that migrated to the newly-ready node).
func (ml *MemberList) SetBootstrapping(id string, v bool) {
	ml.mu.Lock()
	m, ok := ml.members[id]
	if !ok || m.Bootstrapping == v {
		ml.mu.Unlock()
		return
	}
	wasBootstrapping := m.Bootstrapping
	m.Bootstrapping = v
	m.Heartbeat++
	m.UpdatedAt = time.Now()
	cp := *m
	onChange := ml.onChange
	ml.mu.Unlock()
	if !v && wasBootstrapping {
		ml.fire(onChange, []memberEvent{{&cp, MemberBootstrapped}})
	}
}

// GetAll returns a snapshot copy of every member. Copies, not the internal
// structs: mutators write members in place under ml.mu, so a caller reading a
// shared pointer outside the lock (the gossip round marshaling the list, the
// stale checker, the ring health filter) would race with every status change.
func (ml *MemberList) GetAll() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		cp := *m
		members = append(members, &cp)
	}
	return members
}

// GetReachable returns a snapshot copy of every alive or leaving member: the
// members gossip should still talk to. A leaving node keeps gossiping until
// its dead notice, and it must keep hearing from its peers, or its own
// failure detector would bury them while it pushes its keys.
func (ml *MemberList) GetReachable() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0, len(ml.members))
	for _, m := range ml.members {
		if m.Status == MemberAlive || m.Status == MemberLeaving {
			cp := *m
			members = append(members, &cp)
		}
	}
	return members
}

// GetAlive returns a snapshot copy of every alive member. See GetAll for why
// copies.
func (ml *MemberList) GetAlive() []*Member {
	ml.mu.RLock()
	defer ml.mu.RUnlock()

	members := make([]*Member, 0)
	for _, m := range ml.members {
		if m.Status == MemberAlive {
			cp := *m
			members = append(members, &cp)
		}
	}
	return members
}

// MarkSuspect marks an alive member suspect.
func (ml *MemberList) MarkSuspect(id string) { ml.markSuspect(id, nil) }

// MarkDead marks a member dead, whatever its status.
func (ml *MemberList) MarkDead(id string) { ml.markDead(id, nil) }

// markStale moves the member in seen, a snapshot the stale checker took, one
// step down the failure ladder: alive to suspect, suspect to dead, leaving to
// dead. The step applies only if the member is unchanged since the snapshot.
// A merge that lands between the snapshot and the mark has just heard from
// the member, and marking it anyway would take it off the ring and hint its
// writes until the next round (issue #215).
func (ml *MemberList) markStale(seen *Member) {
	switch seen.Status {
	case MemberAlive:
		ml.markSuspect(seen.ID, seen)
	case MemberSuspect:
		ml.markDead(seen.ID, seen)
	case MemberLeaving:
		ml.markLeavingDead(seen.ID, seen)
	}
}

// changedSince reports whether m moved on from the snapshot seen: a new
// version, a new status, or a fresh local timestamp from a merge. A nil seen
// is an unconditional mark and never counts as changed. Called with ml.mu
// held.
func changedSince(m, seen *Member) bool {
	if seen == nil {
		return false
	}
	return m.Status != seen.Status || m.Incarnation != seen.Incarnation ||
		m.Heartbeat != seen.Heartbeat || !m.UpdatedAt.Equal(seen.UpdatedAt)
}

func (ml *MemberList) markSuspect(id string, seen *Member) {
	ml.mu.Lock()
	m, ok := ml.members[id]
	if !ok || m.Status != MemberAlive || changedSince(m, seen) {
		ml.mu.Unlock()
		return
	}
	m.Status = MemberSuspect
	cp := *m
	onChange := ml.onChange
	obs := ml.obs
	ml.mu.Unlock()

	obs.MemberSuspected()
	ml.fire(onChange, []memberEvent{{&cp, MemberSuspect}})
}

func (ml *MemberList) markDead(id string, seen *Member) {
	ml.mu.Lock()
	m, ok := ml.members[id]
	if !ok || m.Status == MemberDead || changedSince(m, seen) {
		ml.mu.Unlock()
		return
	}
	wasSuspect := m.Status == MemberSuspect
	m.Status = MemberDead
	cp := *m
	onChange := ml.onChange
	obs := ml.obs
	ml.mu.Unlock()

	if wasSuspect {
		obs.SuspectDeclaredDead()
	}
	ml.fire(onChange, []memberEvent{{&cp, MemberDead}})
}

// BeginLeave marks this node leaving, the first step of a graceful shutdown.
// Like Leave it bumps the heartbeat, so the entry supersedes the one peers
// hold, and it stops refutation, so no echo of an older alive entry makes the
// node take the announcement back. It reports whether the node was alive;
// leaving a node that is already leaving or dead is a no-op.
func (ml *MemberList) BeginLeave() bool {
	ml.mu.Lock()
	if ml.self.Status != MemberAlive {
		ml.mu.Unlock()
		return false
	}
	ml.leaving = true
	ml.self.Status = MemberLeaving
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
	cp := *ml.self
	onChange := ml.onChange
	ml.mu.Unlock()

	ml.fire(onChange, []memberEvent{{&cp, MemberLeaving}})
	return true
}

// MarkLeavingDead marks a leaving member dead when it has gone quiet. A node
// that announced its departure and then stops gossiping has finished or
// crashed; either way it is not coming back under this incarnation, so it
// skips the suspect step. A member that is not leaving is left alone.
func (ml *MemberList) MarkLeavingDead(id string) { ml.markLeavingDead(id, nil) }

func (ml *MemberList) markLeavingDead(id string, seen *Member) {
	ml.mu.Lock()
	m, ok := ml.members[id]
	if !ok || m.Status != MemberLeaving || changedSince(m, seen) {
		ml.mu.Unlock()
		return
	}
	m.Status = MemberDead
	cp := *m
	onChange := ml.onChange
	ml.mu.Unlock()

	ml.fire(onChange, []memberEvent{{&cp, MemberDead}})
}

// Leave marks this node dead as part of a graceful shutdown. It bumps the
// heartbeat along with the status: each gossip round bumps the heartbeat
// before sending, so peers already hold the current (incarnation, heartbeat),
// and a dead entry at the same pair would not supersede it. It also stops
// refutation, so the node does not argue with its own dead notice.
func (ml *MemberList) Leave() {
	ml.mu.Lock()
	ml.leaving = true
	ml.self.Status = MemberDead
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
	cp := *ml.self
	onChange := ml.onChange
	ml.mu.Unlock()

	ml.fire(onChange, []memberEvent{{&cp, MemberDead}})
}

func (ml *MemberList) Add(id, address string) {
	ml.AddWithGossip(id, address, "")
}

// AddWithGossip registers a member along with the UDP address it receives
// gossip on. An empty gossipAddr leaves senders on the legacy assumption that
// the member shares their gossip port.
//
// Re-registering a member we already hold sets its incarnation to one past
// the current value instead of zero. Incarnation decides precedence in Merge,
// so a zero entry would lose to the stale state it replaces (peers that think
// the node is dead at incarnation N would evict it again on the next round).
// One past is enough to win without racing the node's own refutation, since
// only the node itself advances its incarnation further.
//
// Registering this node's own ID updates ml.self in place; see addSelf.
func (ml *MemberList) AddWithGossip(id, address, gossipAddr string) {
	ml.mu.Lock()
	if id == ml.self.ID {
		ml.addSelf(address, gossipAddr)
		return
	}
	incarnation := uint64(0)
	if existing, ok := ml.members[id]; ok {
		// A leaving member is on its way out, and only the node itself can
		// take that back (by restarting on a new incarnation). Registering
		// it again must not route writes back to it.
		if existing.Status == MemberLeaving {
			ml.mu.Unlock()
			return
		}
		incarnation = existing.Incarnation
		// Only outrank the entry when it currently contradicts "alive";
		// re-registering an already-alive member must stay a no-op as far as
		// precedence goes, or repeated calls would inflate the epoch and
		// outrank the node's own future state.
		if existing.Status != MemberAlive {
			incarnation++
		}
	}
	m := &Member{
		ID:          id,
		Address:     address,
		GossipAddr:  gossipAddr,
		Incarnation: incarnation,
		Heartbeat:   0,
		UpdatedAt:   time.Now(),
		Status:      MemberAlive,
	}
	ml.members[id] = m
	cp := *m
	onChange := ml.onChange
	ml.mu.Unlock()

	ml.fire(onChange, []memberEvent{{&cp, MemberAlive}})
}

// addSelf is AddWithGossip for this node's own ID. The self entry must stay
// the struct ml.self points at: heartbeats and refutation advance ml.self, so
// a replacement stub would be gossiped frozen at heartbeat zero and peers
// would bury the node. It updates the addresses in place, bumps the heartbeat
// so the change propagates, and fires Alive so the ring learns the address.
// Status, incarnation and the rest are left to the node's own gossip. Called
// with ml.mu held; releases it.
func (ml *MemberList) addSelf(address, gossipAddr string) {
	ml.self.Address = address
	if gossipAddr != "" {
		ml.self.GossipAddr = gossipAddr
	}
	ml.self.Heartbeat++
	ml.self.UpdatedAt = time.Now()
	cp := *ml.self
	onChange := ml.onChange
	ml.mu.Unlock()

	ml.fire(onChange, []memberEvent{{&cp, MemberAlive}})
}

// Get returns a snapshot copy of the member with the given id. See GetAll
// for why a copy.
func (ml *MemberList) Get(id string) (*Member, bool) {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	m, ok := ml.members[id]
	if !ok {
		return nil, false
	}
	cp := *m
	return &cp, true
}

func (ml *MemberList) Size() int {
	ml.mu.RLock()
	defer ml.mu.RUnlock()
	return len(ml.members)
}
