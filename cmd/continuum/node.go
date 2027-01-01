package main

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/metrics"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/stats"
	"github.com/colingraydon/continuum/internal/store"
)

// node holds the components main starts, so shutdown can stop them in order.
type node struct {
	cfg     config
	store   *store.Store
	persist *persistence
	hints   *hintstore.HintStore
	members *gossip.MemberList
	// seats is the CAS seat ring: every member ever seen, dead ones
	// included, so paxos voters stay put when the placement ring drops a
	// member. See api.TrackCASSeat.
	seats          *ring.Ring
	gossiper       *gossip.Gossiper
	antiEntropy    *antientropy.Manager
	handler        *api.Handler
	acceptor       *paxos.Acceptor
	server         *http.Server
	compactionDone chan struct{}
	// stopGossip ends the gossip loops. They run on their own context, not
	// the signal one, so the node keeps gossiping its leaving state, and
	// hearing its peers, through the first steps of shutdown.
	stopGossip context.CancelFunc
	merklePath string
	// metrics is the node's metrics registry (served on GET /metrics) and the handler's Observer.
	metrics *metrics.Metrics
}

// mustNewMetrics builds the node's metrics registry. A failure is fatal.
func mustNewMetrics() *metrics.Metrics {
	m, err := metrics.New()
	if err != nil {
		fatal("metrics: create registry failed", "err", err)
	}
	return m
}

// memoryOnlyWarning is logged at startup when DATA_DIR is empty. Running
// without persistence is allowed (tests, demos), but it must never be a
// silent default: a restart loses this node's data, and the cluster can only
// rebuild it from other replicas.
const memoryOnlyWarning = "WARNING: DATA_DIR is not set, so this node is memory-only. " +
	"Every write it holds is lost when the process exits, and a restart rebuilds its data from peers. " +
	"Set DATA_DIR for durable storage; GET /health reports persistent=false while this lasts."

// warnIfMemoryOnly logs memoryOnlyWarning when dataDir is empty.
func warnIfMemoryOnly(dataDir string) {
	if dataDir == "" {
		slog.Warn(memoryOnlyWarning)
	}
}

// mustRecoverStore recovers the store from DATA_DIR (or opens a memory-only
// one), reports its WAL, flushes and compactions to m, and registers its
// block-cache and table-count metrics. A recovery failure is fatal.
func mustRecoverStore(cfg config, m *metrics.Metrics) (*store.Store, *persistence) {
	warnIfMemoryOnly(cfg.dataDir)
	s, persist, err := recoverStore(cfg.dataDir, cfg.selfID, cfg.gcTTL, cfg.memtableMaxBytes, cfg.blockCacheBytes)
	if err != nil {
		fatal("persist: recover failed", "err", err)
	}
	if persist != nil {
		persist.w.SetObserver(m)
	}
	s.SetObserver(m)
	if err := m.RegisterBlockCache(s.BlockCacheStats); err != nil {
		fatal("metrics: register block cache failed", "err", err)
	}
	if err := m.RegisterTables(s.TableCount); err != nil {
		fatal("metrics: register tables failed", "err", err)
	}
	return s, persist
}

// newRing builds the hash ring. Per-DC targets are installed before any node
// joins, so the very first placement already reflects them.
func newRing(cfg config) *ring.Ring {
	r := ring.NewRing(cfg.replicas)
	if len(cfg.dcReplication) > 0 {
		r.SetDCReplication(cfg.dcReplication)
		slog.Info("multi-DC placement", "dc_replication", cfg.dcReplication, "total_rf", cfg.replicationFactor)
	}
	return r
}

// newMemberList builds the member list, restores the persisted incarnation,
// and makes the ring skip members gossip does not consider alive.
func newMemberList(cfg config, r, seats *ring.Ring, hptr *atomic.Pointer[api.Handler], obs gossip.Observer) *gossip.MemberList {
	ml := gossip.NewMemberList(cfg.selfID, cfg.selfAddress, makeMemberChangeCallback(r, seats, hptr))
	ml.SetObserver(obs)
	applySelfMetadata(ml, cfg)
	if cfg.dataDir != "" {
		restorePersistedIncarnation(cfg.dataDir, ml)
	}
	r.SetHealthFilter(aliveFilter(ml))
	return ml
}

// aliveFilter is the ring's health filter: only alive members take writes
// and count as healthy replicas. Suspect, leaving and dead members are
// skipped, and the ring substitutes the next healthy node. Reads add leaving
// owners back themselves (see api.Handler.leavingOwners).
func aliveFilter(ml *gossip.MemberList) func(id string) bool {
	return func(id string) bool {
		m, ok := ml.Get(id)
		return ok && m.Status == gossip.MemberAlive
	}
}

// openGossipTransport binds the gossip UDP port, installs the HMAC keys, and
// reports datagrams to obs.
func openGossipTransport(cfg config, obs gossip.Observer) *gossip.Transport {
	transport, err := gossip.NewTransport(cfg.gossipPort)
	if err != nil {
		fatal("gossip: create transport failed", "err", err)
	}
	transport.SetKeys(cfg.gossipKeys)
	transport.SetObserver(obs)
	return transport
}

// beginBootstrap marks self as bootstrapping before the gossip exchange so
// peers exclude us from read replica sets (and paxos quorums) until data
// migration is complete. Two triggers: a configured seed join, and a
// downtime-gate discard — a wiped rejoiner still holds its paxos promises but
// its store can no longer vouch for the keys it replicates (finding #10).
// It reports whether the node is bootstrapping.
func (n *node) beginBootstrap(discarded bool) bool {
	bootstrapping := len(n.cfg.seedNodes) > 0 || discarded
	if bootstrapping {
		n.members.SetBootstrapping(n.cfg.selfID, true)
	}
	if len(n.cfg.seedNodes) > 0 {
		slog.Info("bootstrapping from seed nodes", "seeds", n.cfg.seedNodes)
		n.gossiper.Bootstrap(n.cfg.seedNodes)
	}
	return bootstrapping
}

// aliveInterval is how often a running node refreshes last_alive in meta.
// The downtime gate measures from the last refresh, so it can overstate
// downtime by up to this much. That errs toward discarding, the safe side.
const aliveInterval = time.Minute

// startAliveHeartbeat records the node as alive now, then every aliveInterval
// until ctx ends. Call it only once local data is valid (see markAlive). The
// first write is synchronous, so the node is on record before it serves.
func startAliveHeartbeat(ctx context.Context, p *persistence) {
	if p == nil {
		return
	}
	touch := func() {
		if err := p.markAlive(); err != nil {
			slog.Error("persist: alive heartbeat failed", "err", err)
		}
	}
	touch()
	go func() {
		ticker := time.NewTicker(aliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				touch()
			}
		}
	}()
}

// advertisedPort returns the port of SELF_ADDRESS. An invalid address is fatal.
func advertisedPort(selfAddress string) string {
	_, port, err := net.SplitHostPort(selfAddress)
	if err != nil {
		fatal("config: invalid SELF_ADDRESS", "self_address", selfAddress, "err", err)
	}
	return port
}

// merkleSnapshotPath returns where the Merkle trees are snapshotted. With
// persistence enabled, a clean restart restores the trees from the shutdown
// snapshot instead of rescanning every table; a crash (WAL tail replayed past
// the snapshot) or missing snapshot rebuilds as before. Startup deletes the
// file after reading it, so a crash always rebuilds. Memory-only mode has no
// snapshot.
func merkleSnapshotPath(dataDir string) string {
	if dataDir == "" {
		return ""
	}
	return filepath.Join(dataDir, "merkle.json")
}

// startAntiEntropy builds the anti-entropy manager, hooks it to store
// updates and evictions, and starts its sync loop.
func startAntiEntropy(ctx context.Context, cfg config, r *ring.Ring, s *store.Store, clientTLS *tls.Config, merklePath string, obs antientropy.Observer) *antientropy.Manager {
	ae := antientropy.NewWithSnapshot(r, s, cfg.selfID, cfg.replicationFactor, cfg.replicaTimeout, merklePath)
	if clientTLS != nil {
		ae.SetTLS(clientTLS)
	}
	ae.SetSyncInterval(cfg.syncInterval)
	ae.SetSelfDC(cfg.selfDC)
	ae.SetCrossDCSyncEvery(cfg.crossDCSyncEvery)
	ae.SetAPITokens(cfg.apiTokens)
	ae.SetGCTTL(cfg.gcTTL)
	ae.SetObserver(obs)
	s.SetOnUpdate(ae.Update)
	s.SetOnEvict(ae.RemoveFromTrees)
	ae.Start(ctx)
	return ae
}

// startHandler builds the API handler and wires it to anti-entropy, the hint
// store, and the paxos acceptor.
func (n *node) startHandler(r *ring.Ring, clientTLS *tls.Config) {
	cfg := n.cfg
	h := api.NewHandler(r, n.members, n.store, api.HandlerConfig{
		SelfID:                cfg.selfID,
		SelfDC:                cfg.selfDC,
		ReplicationFactor:     cfg.replicationFactor,
		WriteQuorum:           cfg.writeQuorum,
		ReadQuorum:            cfg.readQuorum,
		DefaultConsistency:    cfg.defaultConsistency,
		ReplicaTimeout:        cfg.replicaTimeout,
		CrossDCReplicaTimeout: cfg.crossDCReplicaTimeout,
		MaxBodyBytes:          cfg.maxBodyBytes,
		MaxInternalBodyBytes:  cfg.maxInternalBodyBytes,
		TLS:                   clientTLS,
		RequirePeerCert:       cfg.tls.RequirePeer,
		APITokens:             cfg.apiTokens,
		Observer:              n.metrics,
		MetricsHandler:        n.metrics.Handler(),
		CASRing:               n.seats,
	}, n.hints)
	// Ring and membership gauges are read at scrape time, so they stay
	// current whether or not anyone calls GET /stats.
	if err := n.metrics.RegisterCluster(stats.NewAggregator(r, n.members).GetStats); err != nil {
		fatal("metrics: register cluster failed", "err", err)
	}
	// Serve anti-entropy sync state from the manager's incrementally-maintained
	// Merkle trees instead of rescanning the store on every sync request.
	h.SetSyncTreeProvider(n.antiEntropy)
	// Dropped hints mean writes that will not reach a replica by the hint path.
	// Escalate them to a targeted anti-entropy pass rather than leaving the
	// background cycle to rediscover the divergence on its own schedule.
	h.SetResyncTrigger(n.antiEntropy)
	if n.hints != nil {
		n.hints.SetLossHandler(h.OnHintLoss)
	}
	n.acceptor = openAcceptor(cfg.dataDir)
	n.acceptor.SetObserver(n.metrics)
	h.SetPaxosAcceptor(n.acceptor)
	n.handler = h
}

// openAcceptor returns the paxos acceptor. With persistence enabled, paxos
// promises for conditional writes must survive a crash: an acceptor that
// forgets a promise can let two majorities accept conflicting values.
// Memory-only mode keeps an in-memory acceptor, matching the store's
// durability.
func openAcceptor(dataDir string) *paxos.Acceptor {
	if dataDir == "" {
		return paxos.NewAcceptor()
	}
	a, err := paxos.OpenAcceptor(filepath.Join(dataDir, "paxos"))
	if err != nil {
		fatal("paxos: open acceptor log failed", "err", err)
	}
	return a
}

// startCompaction runs background compaction when persistence is enabled
// (otherwise there are no tables). The returned channel closes when it stops;
// shutdown waits on it before finalizing so no merge is mid-flight when the
// tables are closed. It returns nil in memory-only mode.
func startCompaction(ctx context.Context, persist *persistence, s *store.Store, gcTTL time.Duration) chan struct{} {
	if persist == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runCompaction(ctx, s, gcTTL)
	}()
	return done
}

// startHTTPServer starts serving the API in the background.
// HTTP_BIND_PORT lets the listener bind a different port from the one in the
// advertised SELF_ADDRESS (e.g. behind NAT, port mapping, or a fault-injection
// proxy). Defaults to the advertised port.
func startHTTPServer(cfg config, httpPort string, h *api.Handler, serverTLS *tls.Config) *http.Server {
	bindPort := cfg.httpBindPort
	if bindPort == "" {
		bindPort = httpPort
	}
	srv := newHTTPServer(":"+bindPort, api.BuildMux(h), serverTLS)
	go func() {
		slog.Info("starting server", "http_port", bindPort, "gossip_port", cfg.gossipPort, "node", cfg.selfID)
		if err := serve(srv); err != nil && err != http.ErrServerClosed {
			fatal("server error", "err", err)
		}
	}()
	return srv
}

// startRepair repairs, then exits bootstrapping. Both a joiner and a wiped
// rejoiner pull every range they replicate: peers evict what they no longer
// replicate once the joiner leaves bootstrapping (#184), and a wiped
// rejoiner previously vouched for all of it and must not vote in quorums
// with absent state. The wiped path may have no seeds configured (the fault
// harness re-registers members instead), so it waits for membership before
// pulling; a node that stays alone past the grace period has no one to
// repair from and serves standalone. Either way, local data is valid once
// bootstrapping ends, so the alive heartbeat starts then.
//
// A joiner also waits for a peer before pulling: with only itself on the
// ring every range's source list is empty, and it would leave bootstrapping
// holding nothing. While it waits it resends the bootstrap datagram, since
// the first one (sent by beginBootstrap) may be lost or answered late. If a
// pull fails, Bootstrap retries until it succeeds or shutdown begins; on
// shutdown the node stays bootstrapping, so peers never evict ranges it did
// not receive.
func (n *node) startRepair(ctx context.Context, discarded bool) {
	switch {
	case discarded:
		go n.repair(ctx, wipedRejoinGrace, "after data discard", n.handler.BootstrapReplicaRanges)
	case len(n.cfg.seedNodes) > 0:
		go n.repair(ctx, seedJoinGrace, "from seeds", n.handler.Bootstrap)
	}
}

// seedJoinGrace bounds how long a seeded joiner waits for any peer to answer
// before concluding it is the first node and serving standalone.
const seedJoinGrace = 30 * time.Second

// seedRetryInterval is how often a node waiting for peers resends its
// bootstrap datagram to the seeds.
const seedRetryInterval = time.Second

// repair waits up to grace for a peer, runs pull, then exits bootstrapping
// and starts the alive heartbeat. It returns early, still bootstrapping, if
// ctx ends before pull completes.
func (n *node) repair(ctx context.Context, grace time.Duration, what string, pull func(context.Context) error) {
	resend := func() {
		if len(n.cfg.seedNodes) > 0 {
			n.gossiper.Bootstrap(n.cfg.seedNodes)
		}
	}
	switch {
	case awaitPeers(ctx, n.members, grace, seedRetryInterval, resend):
		if err := pull(ctx); err != nil {
			slog.Warn("migration: repair did not finish; staying bootstrapping", "repair", what, "err", err)
			return
		}
	case ctx.Err() != nil:
		return
	default:
		slog.Warn("migration: no peers; serving standalone", "grace", grace, "repair", what)
	}
	n.members.SetBootstrapping(n.cfg.selfID, false)
	startAliveHeartbeat(ctx, n.persist)
}

// awaitPeers waits up to grace for the member list to learn another node,
// calling resend every interval while it waits. It reports whether a peer
// arrived; it returns false early when ctx ends.
func awaitPeers(ctx context.Context, ml *gossip.MemberList, grace, interval time.Duration, resend func()) bool {
	deadline := time.Now().Add(grace)
	for {
		if waitForPeers(ctx, ml, min(interval, time.Until(deadline))) {
			return true
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return false
		}
		resend()
	}
}

// awaitNotice waits leaveNoticeWait after a membership notice reached
// peers, so they act on it before the next shutdown step. A node with no
// peers has no one to wait for.
func (n *node) awaitNotice(peers int) {
	if peers > 0 {
		time.Sleep(n.cfg.leaveNoticeWait)
	}
}

// shutdown hands data off, drains requests, and closes durable state, in the
// order each step depends on. The leave protocol (#191) comes first:
//
//  1. Announce leaving and wait leaveNoticeWait. Peers route new writes to
//     the next healthy node, and keep reading from this one. The node still
//     serves everything meanwhile, so requests that picked it before the
//     notice landed succeed.
//  2. Drain: refuse client requests, replica sub-writes, sync pushes and
//     membership changes (503), and wait for those in flight. Replica reads,
//     anti-entropy reads, paxos and status routes stay open.
//  3. Push every key to the nodes that replicate it once this node is gone.
//  4. Announce dead and wait leaveNoticeWait, so peers stop reading from the
//     node before its listener closes.
//  5. Close the listener and drain what is left.
func (n *node) shutdown() {
	slog.Info("shutdown: announcing leave", "wait", n.cfg.leaveNoticeWait)
	n.awaitNotice(n.gossiper.NotifyLeaving())

	// Stop taking writes. Every write this node acknowledged is then in the
	// store before the key push, and every hint an in-flight request buffers
	// is in the hint store before the flush and close below.
	slog.Info("shutdown: draining in-flight writes")
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer drainCancel()
	if err := n.handler.DrainForLeave(drainCtx); err != nil {
		slog.Error("shutdown: drain failed", "err", err)
	}
	// A write that met quorum has returned, but its slower replicas may not
	// have answered yet. Wait for the hints for the ones that fail.
	n.handler.WaitForHintWrites()

	slog.Info("shutdown: pushing keys to successors")
	n.handler.PushKeysToSuccessors()

	slog.Info("shutdown: notifying peers", "wait", n.cfg.leaveNoticeWait)
	n.awaitNotice(n.gossiper.NotifyDead())
	// Freeze this node's view of the cluster: peers stop gossiping to a dead
	// node, and its failure detector would otherwise bury them one by one
	// while the hint flush below still needs them alive.
	if n.stopGossip != nil {
		n.stopGossip()
	}

	slog.Info("shutdown: closing the listener")
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer closeCancel()
	if err := n.server.Shutdown(closeCtx); err != nil {
		slog.Error("shutdown: listener drain failed", "err", err)
	}

	slog.Info("shutdown: flushing pending hints to alive nodes")
	n.handler.DeliverPendingHints()

	// Persist remove records from the flush and compact the hint log before
	// exit. No request can store a hint any more.
	if err := n.hints.Close(); err != nil {
		slog.Error("shutdown: hintstore close failed", "err", err)
	}

	if n.compactionDone != nil {
		slog.Info("shutdown: waiting for in-flight compaction")
		<-n.compactionDone
	}

	slog.Info("shutdown: finalizing persistence")
	if err := n.persist.finalize(); err != nil {
		slog.Error("shutdown: finalize failed", "err", err)
	}

	// Requests are drained, so no paxos phase can be in flight.
	if err := n.acceptor.Close(); err != nil {
		slog.Error("shutdown: paxos acceptor close failed", "err", err)
	}

	// Snapshot the Merkle trees so the next clean start skips the full store
	// scan. Requests are drained, so the trees and the store's LastSeq are
	// final. Best-effort: a failure just means the next start rebuilds.
	if n.merklePath != "" {
		if err := n.antiEntropy.SaveSnapshot(n.merklePath); err != nil {
			slog.Error("shutdown: merkle snapshot failed", "err", err)
		}
	}

	n.gossiper.Stop()
	slog.Info("shutdown: complete")
}
