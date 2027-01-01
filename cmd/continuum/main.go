package main

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net/http"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
	"github.com/colingraydon/continuum/internal/tlsconf"
)

// HTTP server timeouts. Without them a client that opens a connection and
// sends headers or a body slowly holds a goroutine and a socket open
// indefinitely. ReadTimeout and WriteTimeout bound a whole request, so they
// sit well above the slowest legitimate one: a sync push near
// MAX_INTERNAL_BODY_BYTES, or a coordinator waiting out its replica timeouts.
const (
	httpReadHeaderTimeout = 10 * time.Second
	httpReadTimeout       = 2 * time.Minute
	httpWriteTimeout      = 2 * time.Minute
	httpIdleTimeout       = 2 * time.Minute
)

// newHTTPServer builds the node's server. A non-nil tlsCfg makes it serve
// HTTPS; see serve.
func newHTTPServer(addr string, h http.Handler, tlsCfg *tls.Config) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
	}
}

// serve runs srv until it is shut down, over TLS when srv has a TLS config.
// The certificate is already in that config, so no file names are passed.
func serve(srv *http.Server) error {
	if srv.TLSConfig != nil {
		return srv.ListenAndServeTLS("", "")
	}
	return srv.ListenAndServe()
}

// loadNodeTLS builds the server and client TLS configurations from files.
// Both are nil when TLS is not configured.
func loadNodeTLS(files tlsconf.Files) (server, client *tls.Config, err error) {
	if !files.Enabled() {
		return nil, nil, nil
	}
	if server, err = files.Server(); err != nil {
		return nil, nil, err
	}
	if client, err = files.Client(); err != nil {
		return nil, nil, err
	}
	return server, client, nil
}

// makeMemberChangeCallback returns the gossip onChange handler. r is the
// placement ring, which drops dead members; seats is the CAS seat ring, which
// keeps them (see api.TrackCASSeat). hptr is an atomic pointer so the callback
// can reference the Handler before it exists — the pointer is populated after
// NewHandler returns. The member list calls it one event at a time with the
// member's current state, not the state the event was raised with (see
// gossip.MemberList.fire), so it applies what it is given: alive adds or
// refreshes, dead removes, and a late event cannot undo a newer one.
func makeMemberChangeCallback(r, seats *ring.Ring, hptr *atomic.Pointer[api.Handler]) func(*gossip.Member, gossip.MemberStatus) {
	return func(m *gossip.Member, status gossip.MemberStatus) {
		slog.Info("member status changed", "member", m.ID, "status", status)
		api.TrackCASSeat(seats, m, status)
		switch status {
		case gossip.MemberAlive:
			r.AddZonedNodeDC(m.ID, m.Address, m.DC, m.Zone, m.Weight)
			if h := hptr.Load(); h != nil {
				go h.DeliverHints(m.ID, m.Address)
			}
		case gossip.MemberLeaving:
			// Stays on the ring: the ring's health filter moves writes off
			// it, and reads still ask it until it is dead.
		case gossip.MemberDead:
			r.RemoveNode(m.ID)
			slog.Info("removed dead member from ring", "member", m.ID)
		case gossip.MemberBootstrapped:
			if h := hptr.Load(); h != nil {
				go h.CleanupStaleKeys()
			}
		}
	}
}

// applySelfMetadata stamps this node's own membership entry with the capacity
// and failure-domain metadata from config before gossip starts, so peers learn
// it on the first exchange. Empty zone/DC labels are skipped so an unlabeled
// node does not gossip a spurious metadata change.
func applySelfMetadata(ml *gossip.MemberList, cfg config) {
	ml.SetSelfWeight(cfg.selfWeight)
	if cfg.selfZone != "" {
		ml.SetSelfZone(cfg.selfZone)
	}
	if cfg.selfDC != "" {
		ml.SetSelfDC(cfg.selfDC)
	}
	ml.SetSelfGossipAddr(cfg.gossipAdvertise)
}

// restorePersistedIncarnation loads this node's last gossip incarnation from
// DATA_DIR, advances past it, persists the new value, and installs it on the
// member list — so a crash-restarted node's first gossip already supersedes any
// stale entry peers remember instead of waiting to refute. A refutation-driven
// advance at runtime is persisted through the same store via the sink. A
// persist failure is fatal: continuing would risk reusing an epoch and losing
// to a stale entry, defeating the point of persistence.
func restorePersistedIncarnation(dataDir string, ml *gossip.MemberList) {
	incStore := newIncarnationStore(dataDir)
	next := incStore.load() + 1
	if err := incStore.store(next); err != nil {
		fatal("gossip: persist incarnation failed", "err", err)
	}
	ml.SetSelfIncarnation(next)
	ml.SetIncarnationSink(func(v uint64) {
		if err := incStore.store(v); err != nil {
			slog.Error("gossip: persist incarnation failed", "incarnation", v, "err", err)
		}
	})
	slog.Info("gossip: restored incarnation", "incarnation", next)
}

// openHintStore returns a crash-durable hint store backed by DATA_DIR/hints
// when persistence is enabled, or a memory-only store otherwise. A failure to
// open the persistent log is fatal: silently falling back to memory would
// reintroduce the durability gap persistence is meant to close.
func openHintStore(dataDir string, capPerNode int, ttl time.Duration) *hintstore.HintStore {
	if dataDir == "" {
		return hintstore.New(capPerNode, ttl)
	}
	hs, err := hintstore.NewPersistent(filepath.Join(dataDir, "hints"), capPerNode, ttl)
	if err != nil {
		fatal("hintstore: open failed", "err", err)
	}
	return hs
}

func runHintExpiry(ctx context.Context, hs *hintstore.HintStore) {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			hs.ExpireOld()
		case <-ctx.Done():
			return
		}
	}
}

// runHintDelivery periodically sweeps buffered hints and delivers them to any
// currently-alive target. The gossip alive-transition callback already delivers
// on a dead→alive edge; this sweep is the backstop for targets that never
// present that edge — most importantly an asymmetric partition, where the
// isolated node keeps gossiping (so it looks alive) while inbound writes are
// dropped, so its hints would otherwise wait on anti-entropy. Undelivered hints
// are re-buffered, so a sweep against a still-unreachable target is a no-op
// beyond the failed delivery attempts. Interval is HINT_DELIVERY_INTERVAL_MS.
func runHintDelivery(ctx context.Context, h *api.Handler, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			h.DeliverPendingHints()
			// Same cadence, different failure: nodes whose hints were dropped
			// entirely have nothing left to deliver and need a repair pass.
			h.RunPendingResyncs()
		case <-ctx.Done():
			return
		}
	}
}

// compactionInterval is how often the store is checked for a size-tiered
// compaction opportunity.
const compactionInterval = 30 * time.Second

// wipedRejoinGrace bounds how long a node that discarded its data waits for
// peers to repair from before concluding it is standalone.
const wipedRejoinGrace = 10 * time.Second

// waitForPeers polls until the member list knows at least one other node,
// the grace period expires, or shutdown begins. Returns whether peers exist.
func waitForPeers(ctx context.Context, ml *gossip.MemberList, grace time.Duration) bool {
	deadline := time.Now().Add(grace)
	for {
		if ml.Size() > 1 {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return false
		}
	}
}

// runCompaction periodically compacts the store's SSTables, cascading within a
// tick until no run qualifies. It uses the anti-entropy GC window (gcTTL) so
// the bottom-level drop of aged tombstones matches GCTombstones. Returns on ctx
// cancellation; main waits for it before finalizing so no merge is in flight
// when the tables are closed.
func runCompaction(ctx context.Context, s *store.Store, gcTTL time.Duration) {
	ticker := time.NewTicker(compactionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			compactFully(ctx, s, gcTTL)
		}
	}
}

// compactFully cascades compaction within one tick until no run qualifies,
// bailing out promptly on ctx cancellation so a backlog of merges cannot
// stall shutdown past the drain window.
func compactFully(ctx context.Context, s *store.Store, gcTTL time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		merged, err := s.Compact(gcTTL)
		if err != nil {
			slog.Error("store: compaction failed", "err", err)
			return
		}
		if !merged {
			return
		}
	}
}

func main() {
	cfg := loadConfig()
	n := &node{cfg: cfg, merklePath: merkleSnapshotPath(cfg.dataDir), metrics: mustNewMetrics()}

	// Recover persisted state before anything else touches the store. The
	// downtime gate may discard local data and force a fresh bootstrap; the
	// seed-node bootstrap path below handles that case naturally.
	n.store, n.persist = mustRecoverStore(cfg, n.metrics)
	r := newRing(cfg)
	n.hints = openHintStore(cfg.dataDir, cfg.hintCapPerNode, cfg.hintTTL)
	if err := n.metrics.RegisterHints(n.hints.Pending, n.hints.Lost); err != nil {
		fatal("metrics: register hints failed", "err", err)
	}

	var hptr atomic.Pointer[api.Handler]
	n.seats = newRing(cfg)
	n.members = newMemberList(cfg, r, n.seats, &hptr, n.metrics)
	n.gossiper = gossip.NewGossiper(cfg.selfID, cfg.gossipPort, n.members, openGossipTransport(cfg, n.metrics))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	gossipCtx, stopGossip := context.WithCancel(context.Background())
	defer stopGossip()
	n.stopGossip = stopGossip
	n.gossiper.Start(gossipCtx)
	discarded := n.persist != nil && n.persist.discardedData
	bootstrapping := n.beginBootstrap(discarded)

	// add self to the placement ring and take this node's CAS seats
	r.AddZonedNodeDC(cfg.selfID, cfg.selfAddress, cfg.selfDC, cfg.selfZone, cfg.selfWeight)
	n.seats.AddZonedNodeDC(cfg.selfID, cfg.selfAddress, cfg.selfDC, cfg.selfZone, cfg.selfWeight)
	httpPort := advertisedPort(cfg.selfAddress)

	serverTLS, clientTLS, err := loadNodeTLS(cfg.tls)
	if err != nil {
		fatal("tls: load failed", "err", err)
	}
	n.antiEntropy = startAntiEntropy(ctx, cfg, r, n.store, clientTLS, n.merklePath, n.metrics)
	n.startHandler(r, clientTLS)
	hptr.Store(n.handler)
	// Bootstrap resends from startRepair look up each seed's gossip address
	// over HTTP; the first datagram, sent above, uses the shared-port guess.
	n.gossiper.SetSeedResolver(n.handler.SeedGossipAddr)

	go runHintExpiry(ctx, n.hints)
	go runHintDelivery(ctx, n.handler, cfg.hintDeliveryInterval)
	n.compactionDone = startCompaction(ctx, n.persist, n.store, n.cfg.gcTTL)
	if !bootstrapping {
		// Recovered data is valid now. A bootstrapping node starts the
		// heartbeat from startRepair once it has pulled its ranges back.
		startAliveHeartbeat(ctx, n.persist)
	}
	n.server = startHTTPServer(cfg, httpPort, n.handler, serverTLS)
	n.startRepair(ctx, discarded)

	<-ctx.Done()
	stop()
	n.shutdown()
}
