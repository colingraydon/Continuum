package api

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// testNode is what newTestHandler builds a Handler from. The zero options give
// node "self" on a 10-vnode ring, gossip address "localhost", membership
// changes wired into the ring, a fresh store, no hint store, and RF=3, W=1,
// R=1 with a 1s replica timeout.
type testNode struct {
	vnodes     int
	ring       *ring.Ring
	gossipAddr string
	wiring     func(r *ring.Ring) func(*gossip.Member, gossip.MemberStatus)
	store      *store.Store
	hints      *hintstore.HintStore
	// casSeats gives the handler a CAS seat ring; every membership event
	// also reaches it through TrackCASSeat, as in main.go.
	casSeats bool
	cfg      HandlerConfig
}

type testOpt func(*testNode)

// withSelf names the node, in the config and in its member list.
func withSelf(id string) testOpt { return func(n *testNode) { n.cfg.SelfID = id } }

// withVnodes sets the vnode count of the ring newTestHandler creates.
func withVnodes(v int) testOpt { return func(n *testNode) { n.vnodes = v } }

// withRing uses r instead of a new ring.
func withRing(r *ring.Ring) testOpt { return func(n *testNode) { n.ring = r } }

// withGossipAddr sets the address the member list gives the node itself.
func withGossipAddr(addr string) testOpt { return func(n *testNode) { n.gossipAddr = addr } }

// withQuorum sets the replication factor and the write and read quorums.
func withQuorum(rf, w, r int) testOpt {
	return func(n *testNode) {
		n.cfg.ReplicationFactor, n.cfg.WriteQuorum, n.cfg.ReadQuorum = rf, w, r
	}
}

// withConfig edits the HandlerConfig after the other defaults are set.
func withConfig(edit func(*HandlerConfig)) testOpt { return func(n *testNode) { edit(&n.cfg) } }

// withStore uses s instead of a new store.
func withStore(s *store.Store) testOpt { return func(n *testNode) { n.store = s } }

// withHints gives the handler a hint store.
func withHints(hs *hintstore.HintStore) testOpt { return func(n *testNode) { n.hints = hs } }

// withCASSeats gives the handler a CAS seat ring kept current by
// TrackCASSeat, as main.go wires it.
func withCASSeats() testOpt {
	return func(n *testNode) { n.casSeats = true }
}

// withoutRingWiring builds the member list with no change callback, so
// membership changes never reach the ring.
func withoutRingWiring() testOpt { return func(n *testNode) { n.wiring = nil } }

// withAliveOnlyWiring adds alive members to the ring but never removes dead ones.
func withAliveOnlyWiring() testOpt {
	return func(n *testNode) { n.wiring = aliveOnlyWiring }
}

// ringWiring adds alive members to r and removes dead ones, as main.go does.
func ringWiring(r *ring.Ring) func(*gossip.Member, gossip.MemberStatus) {
	return func(m *gossip.Member, status gossip.MemberStatus) {
		switch status {
		case gossip.MemberAlive:
			r.AddNode(m.ID, m.Address)
		case gossip.MemberDead:
			r.RemoveNode(m.ID)
		}
	}
}

func aliveOnlyWiring(r *ring.Ring) func(*gossip.Member, gossip.MemberStatus) {
	return func(m *gossip.Member, status gossip.MemberStatus) {
		if status == gossip.MemberAlive {
			r.AddNode(m.ID, m.Address)
		}
	}
}

// withSeatTracking runs TrackCASSeat on seats before next (which may be nil).
func withSeatTracking(seats *ring.Ring, next func(*gossip.Member, gossip.MemberStatus)) func(*gossip.Member, gossip.MemberStatus) {
	return func(m *gossip.Member, status gossip.MemberStatus) {
		TrackCASSeat(seats, m, status)
		if next != nil {
			next(m, status)
		}
	}
}

// newTestHandler builds a Handler from the defaults on testNode, changed by
// opts. Tests reach the ring, member list and store through h.ring,
// h.memberList and h.store.
func newTestHandler(t *testing.T, opts ...testOpt) *Handler {
	t.Helper()
	n := testNode{
		vnodes:     10,
		gossipAddr: "localhost",
		wiring:     ringWiring,
		cfg: HandlerConfig{
			SelfID: "self", ReplicationFactor: 3, WriteQuorum: 1, ReadQuorum: 1,
			ReplicaTimeout: time.Second,
		},
	}
	for _, opt := range opts {
		opt(&n)
	}
	if n.ring == nil {
		n.ring = ring.NewRing(n.vnodes)
	}
	if n.store == nil {
		n.store = store.New()
	}
	var onChange func(*gossip.Member, gossip.MemberStatus)
	if n.wiring != nil {
		onChange = n.wiring(n.ring)
	}
	if n.casSeats {
		n.cfg.CASRing = ring.NewRing(n.vnodes)
		onChange = withSeatTracking(n.cfg.CASRing, onChange)
	}
	ml := gossip.NewMemberList(n.cfg.SelfID, n.gossipAddr, onChange)
	return NewHandler(n.ring, ml, n.store, n.cfg, n.hints)
}

// startTestServer serves h's routes on a new httptest server that is closed
// when the test ends.
func startTestServer(t *testing.T, h *Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(newMux(h))
	t.Cleanup(srv.Close)
	return srv
}

// startTestNode is newTestHandler plus startTestServer.
func startTestNode(t *testing.T, opts ...testOpt) (*httptest.Server, *Handler) {
	t.Helper()
	h := newTestHandler(t, opts...)
	return startTestServer(t, h), h
}
