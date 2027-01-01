package gossip

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"net"
	"time"
)

const (
	fanout         = 3
	gossipInterval = 1 * time.Second
	staleThreshold = 5 * time.Second
	// deadProbeWindow is how long after it last took a new version of a
	// suspect or dead member's entry a node keeps probing that member (see
	// probeTarget). It matches the 24h tombstone GC window: a node that
	// comes back after that has its data discarded by the downtime gate
	// and rejoins through its seeds anyway, so probing it further buys
	// nothing, and a node that is gone for good stops costing a datagram a
	// round.
	deadProbeWindow = 24 * time.Hour
)

type Gossiper struct {
	memberList *MemberList
	transport  Conn
	selfID     string
	gossipPort string
	interval   time.Duration
	stale      time.Duration
	// seedResolver looks up a seed's gossip address; see SetSeedResolver.
	seedResolver SeedResolver
	// probeWindow bounds which suspect and dead members a round probes;
	// see probeTarget. deadProbeWindow unless a test shortens it.
	probeWindow time.Duration
}

// SeedResolver maps a SEED_NODES entry, which is an HTTP address, to the UDP
// address that seed receives gossip on.
type SeedResolver func(seed string) (gossipAddr string, err error)

func NewGossiper(selfID, gossipPort string, ml *MemberList, t Conn) *Gossiper {
	return &Gossiper{
		memberList:  ml,
		transport:   t,
		selfID:      selfID,
		gossipPort:  gossipPort,
		interval:    gossipInterval,
		stale:       staleThreshold,
		probeWindow: deadProbeWindow,
	}
}

// SetTiming overrides the gossip round interval and the staleness threshold
// that drives the alive -> suspect -> dead ladder. Non-positive values keep
// the defaults. Call before Start; the simulation harness uses this to
// compress failure-detection convergence from seconds to milliseconds.
func (g *Gossiper) SetTiming(interval, stale time.Duration) {
	if interval > 0 {
		g.interval = interval
	}
	if stale > 0 {
		g.stale = stale
	}
}

func (g *Gossiper) Start(ctx context.Context) {
	g.transport.Start()
	go g.gossipLoop(ctx)
	go g.receiveLoop(ctx)
	go g.staleLoop(ctx)
}

func (g *Gossiper) Stop() {
	g.transport.Stop()
}

func (g *Gossiper) gossipLoop(ctx context.Context) {
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			g.gossipRound()
		case <-ctx.Done():
			return
		}
	}
}

func (g *Gossiper) gossipRound() {
	g.memberList.IncrementHeartbeat()

	peers := g.selectPeers()
	probe := g.probeTarget()
	if len(peers) == 0 && probe == nil {
		return
	}

	members := g.memberList.GetAll()
	msg := &GossipMessage{
		Type:    MessagePushPull,
		From:    g.selfID,
		Members: members,
	}

	for _, peer := range peers {
		if err := g.transport.Send(g.peerGossipAddr(peer), msg); err != nil {
			slog.Warn("gossip: send to peer failed", "peer", peer.ID, "err", err)
		}
	}
	if probe != nil {
		g.sendProbe(probe, members)
	}
}

// probeTarget picks one random suspect or dead member to probe this round,
// or nil when there is none. Without probes a partition that outlasts the
// suspect timeout never heals (issue #227): each side holds the other
// suspect and then dead, selectPeers leaves those members out, and neither
// side sends the other a datagram again. One probe a round is enough to
// break that: the receiver merges our fresh entry and starts gossiping to
// us, and the reply brings its fresh entry back. This is the
// gossip-to-the-dead of SWIM and Serf.
//
// A member is probed only within probeWindow of the last time this node
// took a new version of its entry, so a node that is gone for good is not
// probed forever. A node that left gracefully is probed like any other
// dead member, and that is harmless: once it has exited the datagram goes
// nowhere, and while it is still shutting down it has stopped refuting
// (MemberList.Leave), so it keeps its own dead entry and cannot come back.
func (g *Gossiper) probeTarget() *Member {
	var candidates []*Member
	for _, m := range g.memberList.GetAll() {
		if m.ID == g.selfID || (m.Status != MemberSuspect && m.Status != MemberDead) {
			continue
		}
		if time.Since(m.UpdatedAt) <= g.probeWindow {
			candidates = append(candidates, m)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	return candidates[rand.Intn(len(candidates))]
}

// sendProbe pushes our member list to m with WantReply set, so a live m
// answers with its own list right away instead of waiting until it picks
// us in a later round.
func (g *Gossiper) sendProbe(m *Member, members []*Member) {
	msg := &GossipMessage{
		Type:      MessagePushPull,
		From:      g.selfID,
		WantReply: true,
		Members:   members,
	}
	if err := g.transport.Send(g.peerGossipAddr(m), msg); err != nil {
		slog.Debug("gossip: probe to unreachable member failed", "peer", m.ID, "status", m.Status, "err", err)
	}
}

// peerGossipAddr returns the UDP address a gossip datagram for m should be
// sent to: the member's advertised gossip address when known, otherwise the
// member's host on this node's own gossip port (the legacy assumption that
// every node shares one gossip port).
func (g *Gossiper) peerGossipAddr(m *Member) string {
	if m.GossipAddr != "" {
		return m.GossipAddr
	}
	return fmt.Sprintf("%s:%s", gossipHost(m.Address), g.gossipPort)
}

func (g *Gossiper) receiveLoop(ctx context.Context) {
	for {
		select {
		case msg := <-g.transport.Incoming():
			g.handleMessage(msg)
		case <-ctx.Done():
			return
		}
	}
}

func (g *Gossiper) handleMessage(msg *GossipMessage) {
	switch msg.Type {
	case MessagePushPull:
		msg.Members = validMembers(msg.Members)
		g.memberList.Merge(msg.Members)
		if msg.WantReply {
			g.replyTo(msg)
		}
	}
}

// validMembers drops the entries a datagram must not carry: a JSON null,
// which decodes to a nil pointer that Merge would dereference, a member with
// no ID, which would join the ring under the empty ID, and a member whose
// status is not one gossip carries (see wireStatus). Without a gossip key the
// datagram holds whatever its sender wrote.
func validMembers(members []*Member) []*Member {
	out := members[:0]
	for _, m := range members {
		if m != nil && m.ID != "" && wireStatus(m.Status) {
			out = append(out, m)
		}
	}
	return out
}

// wireStatus reports whether s is a status a member entry may carry on the
// wire: alive, suspect, dead or leaving. MemberBootstrapped is a local
// callback signal and is never stored, so an entry claiming it would fire
// stale-key cleanup and then sit in the list with a status the stale checker
// never ages out. Any other value is not a status at all.
func wireStatus(s MemberStatus) bool {
	switch s {
	case MemberAlive, MemberSuspect, MemberDead, MemberLeaving:
		return true
	default:
		return false
	}
}

// replyTo answers a WantReply message (a bootstrap) by pushing our full member
// list back to the sender. The reply itself carries WantReply=false, so it
// never triggers a reply of its own — a bootstrap is at most two datagrams per
// seed. The sender needs this because peers that marked it dead have stopped
// gossiping to it; the reply is how it relearns the cluster and sees the stale
// entry it must refute.
func (g *Gossiper) replyTo(msg *GossipMessage) {
	addr := g.senderGossipAddr(msg)
	if addr == "" {
		return
	}
	reply := &GossipMessage{
		Type:    MessagePushPull,
		From:    g.selfID,
		Members: g.memberList.GetAll(),
	}
	if err := g.transport.Send(addr, reply); err != nil {
		slog.Warn("gossip: reply to bootstrap failed", "from", msg.From, "err", err)
	}
}

// senderGossipAddr resolves the UDP address to reply to. The sender knows its
// own gossip address best, so prefer its self-entry in the message; fall back
// to whatever we have recorded for it, and give up if we know neither.
func (g *Gossiper) senderGossipAddr(msg *GossipMessage) string {
	for _, m := range msg.Members {
		if m.ID == msg.From {
			return g.peerGossipAddr(m)
		}
	}
	if m, ok := g.memberList.Get(msg.From); ok {
		return g.peerGossipAddr(m)
	}
	return ""
}

func (g *Gossiper) staleLoop(ctx context.Context) {
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			g.checkStale()
		case <-ctx.Done():
			return
		}
	}
}

// checkStale moves every member not heard from within the stale threshold
// one step down the failure ladder. It decides from a snapshot, and
// markStale re-checks each member under the lock, so a member a merge
// refreshed in the meantime is left alone.
func (g *Gossiper) checkStale() {
	members := g.memberList.GetAll()
	for _, m := range members {
		if m.ID == g.selfID {
			continue
		}
		if m.Status == MemberDead || time.Since(m.UpdatedAt) <= g.stale {
			continue
		}
		g.memberList.markStale(m)
	}
}

// selectPeers picks up to fanout alive or leaving peers. Leaving peers stay
// in: they keep gossiping until their dead notice and must keep hearing the
// cluster meanwhile.
func (g *Gossiper) selectPeers() []*Member {
	alive := g.memberList.GetReachable()
	peers := make([]*Member, 0)
	for _, m := range alive {
		if m.ID != g.selfID {
			peers = append(peers, m)
		}
	}

	// shuffle and take up to fanout
	rand.Shuffle(len(peers), func(i, j int) {
		peers[i], peers[j] = peers[j], peers[i]
	})

	if len(peers) > fanout {
		return peers[:fanout]
	}
	return peers
}

// NotifyLeaving marks self leaving and broadcasts the new state to every
// alive or leaving peer at once, instead of waiting for the next rounds.
// Called at the start of a graceful shutdown, so coordinators route writes
// around this node before it stops taking them. See MemberList.BeginLeave.
// It returns the number of peers the notice was sent to.
func (g *Gossiper) NotifyLeaving() int {
	g.memberList.BeginLeave()
	return g.broadcast("shutdown: leaving notice to peer failed")
}

// NotifyDead marks self as dead in the member list and broadcasts the updated
// state to all currently alive or leaving peers. Called during graceful
// shutdown so peers stop routing traffic to this node immediately rather than
// waiting for the stale threshold. See MemberList.Leave for why the notice
// supersedes the entry peers already hold.
// It returns the number of peers the notice was sent to.
func (g *Gossiper) NotifyDead() int {
	g.memberList.Leave()
	return g.broadcast("shutdown: notify peer failed")
}

// broadcast sends this node's member list to every alive or leaving peer and
// returns how many peers it sent to.
func (g *Gossiper) broadcast(failMsg string) int {
	peers := g.memberList.GetReachable()
	members := g.memberList.GetAll()
	msg := &GossipMessage{
		Type:    MessagePushPull,
		From:    g.selfID,
		Members: members,
	}

	sent := 0
	for _, peer := range peers {
		if peer.ID == g.selfID {
			continue
		}
		sent++
		if err := g.transport.Send(g.peerGossipAddr(peer), msg); err != nil {
			slog.Warn(failMsg, "peer", peer.ID, "err", err)
		}
	}
	return sent
}

// SetSeedResolver installs the lookup Bootstrap uses to find each seed's
// gossip address. Without one, or when it fails, Bootstrap falls back to the
// seed's host on this node's own gossip port. Call it before Bootstrap runs
// on another goroutine.
func (g *Gossiper) SetSeedResolver(r SeedResolver) {
	g.seedResolver = r
}

// Bootstrap pushes this node's member list to each seed with WantReply set,
// so the seed answers with the cluster's member list.
func (g *Gossiper) Bootstrap(seedNodes []string) {
	members := g.memberList.GetAll()
	msg := &GossipMessage{
		Type:      MessagePushPull,
		From:      g.selfID,
		WantReply: true,
		Members:   members,
	}

	for _, addr := range seedNodes {
		gossipAddr := g.seedGossipAddr(addr)
		if err := g.transport.Send(gossipAddr, msg); err != nil {
			slog.Warn("gossip: bootstrap from seed failed", "seed", addr, "err", err)
		}
	}
}

// seedGossipAddr is the UDP address to send a bootstrap datagram for the
// seed at HTTP address seed: what the resolver reports, else the seed's host
// on this node's own gossip port. The fallback only works when every node
// shares one GOSSIP_PORT, so the resolver matters wherever ports differ.
func (g *Gossiper) seedGossipAddr(seed string) string {
	if g.seedResolver != nil {
		addr, err := g.seedResolver(seed)
		if err == nil {
			return addr
		}
		slog.Warn("gossip: seed gossip address lookup failed; trying own port", "seed", seed, "port", g.gossipPort, "err", err)
	}
	return fmt.Sprintf("%s:%s", gossipHost(seed), g.gossipPort)
}

// gossipHost extracts the hostname from an address that may or may not include a port.
func gossipHost(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	return host
}
