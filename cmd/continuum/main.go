package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
	"github.com/colingraydon/continuum/internal/tlsconf"
)

type config struct {
	replicas          int
	replicationFactor int
	// dcReplication holds per-DC replica targets from REPLICATION_FACTOR_BY_DC.
	// Nil means single-DC placement driven by replicationFactor alone; when set,
	// replicationFactor is the sum of its values.
	dcReplication map[string]int
	writeQuorum   int
	readQuorum    int
	// defaultConsistency is the level for key requests that name none; empty
	// keeps writeQuorum/readQuorum. See resolveDefaultConsistency.
	defaultConsistency   string
	selfID               string
	selfAddress          string
	httpBindPort         string
	gossipPort           string
	gossipAdvertise      string
	seedNodes            []string
	replicaTimeout       time.Duration
	syncInterval         time.Duration
	hintDeliveryInterval time.Duration
	// crossDCReplicaTimeout bounds a replica hop across the WAN; a
	// cross-continent round trip does not fit the same-DC budget.
	crossDCReplicaTimeout time.Duration
	// crossDCSyncEvery paces cross-DC anti-entropy: remote replicas are synced
	// every nth round.
	crossDCSyncEvery     int
	selfWeight           float64
	selfZone             string
	selfDC               string
	dataDir              string
	memtableMaxBytes     int64
	blockCacheBytes      int64
	maxBodyBytes         int64
	maxInternalBodyBytes int64
	// apiTokens gate the HTTP API (API_TOKEN); nil leaves it open.
	apiTokens apitoken.Tokens
	// gcTTL is the tombstone GC window, also used by compaction and the
	// downtime gate. It must match on every node.
	gcTTL time.Duration
	// hintTTL and hintCapPerNode bound the hint store; see
	// validateSafetyWindows for why hintTTL < gcTTL.
	hintTTL        time.Duration
	hintCapPerNode int
	// tls names the node's certificate files; all empty keeps plaintext.
	tls tlsconf.Files
	// gossipKeys authenticate gossip datagrams; nil leaves them unsigned.
	gossipKeys [][]byte
}

func getEnvInt(key string, dflt int) int {
	if val := os.Getenv(key); val != "" {
		if parsed, err := strconv.Atoi(val); err == nil {
			return parsed
		}
	}
	return dflt
}

func getEnvPositiveInt(key string, dflt int) int {
	if val := os.Getenv(key); val != "" {
		if parsed, err := strconv.Atoi(val); err == nil && parsed > 0 {
			return parsed
		}
	}
	return dflt
}

func getEnvFloat64(key string, dflt float64) float64 {
	if val := os.Getenv(key); val != "" {
		if parsed, err := strconv.ParseFloat(val, 64); err == nil && parsed > 0 {
			return parsed
		}
	}
	return dflt
}

func getEnvDurationMs(key string, dflt time.Duration) time.Duration {
	if val := os.Getenv(key); val != "" {
		if parsed, err := strconv.Atoi(val); err == nil && parsed > 0 {
			return time.Duration(parsed) * time.Millisecond
		}
	}
	return dflt
}

func getEnvString(key, dflt string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return dflt
}

// parseDCReplication parses REPLICATION_FACTOR_BY_DC ("us-east:3,eu-west:2")
// into per-DC replica targets. An empty value returns nil, leaving the cluster
// on the single cluster-wide REPLICATION_FACTOR.
func parseDCReplication(raw string) (map[string]int, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	factors := make(map[string]int)
	for _, pair := range strings.Split(raw, ",") {
		name, count, ok := strings.Cut(pair, ":")
		if !ok {
			return nil, fmt.Errorf("%q is not in dc:count form", strings.TrimSpace(pair))
		}
		dc := strings.TrimSpace(name)
		if dc == "" {
			return nil, fmt.Errorf("empty data center name in %q", strings.TrimSpace(pair))
		}
		n, err := strconv.Atoi(strings.TrimSpace(count))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("replica count for %q must be a positive integer, got %q", dc, strings.TrimSpace(count))
		}
		if _, dup := factors[dc]; dup {
			return nil, fmt.Errorf("data center %q listed twice", dc)
		}
		factors[dc] = n
	}
	return factors, nil
}

// validateDCReplication rejects a table that leaves this node holding no
// replicas at all. A DC absent from the table gets zero replicas by design, so
// a node whose own DC is missing would silently store nothing — a
// misconfiguration rather than a deployment shape worth supporting.
func validateDCReplication(factors map[string]int, selfDC string) error {
	if len(factors) == 0 {
		return nil
	}
	if selfDC == "" {
		return fmt.Errorf("REPLICATION_FACTOR_BY_DC is set but SELF_DC is empty: this node would hold no replicas")
	}
	if _, ok := factors[selfDC]; !ok {
		return fmt.Errorf("SELF_DC %q is not listed in REPLICATION_FACTOR_BY_DC: this node would hold no replicas", selfDC)
	}
	return nil
}

// totalReplicationFactor is the cluster-wide replica count implied by the
// per-DC table, which quorum sizing and anti-entropy's replica-range lookups
// are derived from.
func totalReplicationFactor(factors map[string]int) int {
	total := 0
	for _, n := range factors {
		total += n
	}
	return total
}

// resolveDefaultConsistency picks the consistency level that key requests
// without ?consistency= use. level is DEFAULT_CONSISTENCY, and
// explicitQuorums reports whether WRITE_QUORUM or READ_QUORUM is set.
//
// A multi-DC node with nothing set defaults to local_quorum: the cluster-wide
// majority of the summed RF needs acks from more than one DC, so every default
// request would wait on the WAN and fail while one DC is down. Explicit
// WRITE_QUORUM/READ_QUORUM keep their numeric meaning, so a deployment that
// chose them is unchanged. Setting both kinds is ambiguous and refused.
// Empty means the numeric quorums apply.
func resolveDefaultConsistency(level string, multiDC, explicitQuorums bool) (string, error) {
	if level == "" {
		if multiDC && !explicitQuorums {
			return api.MultiDCDefaultConsistency, nil
		}
		return "", nil
	}
	if explicitQuorums {
		return "", fmt.Errorf("DEFAULT_CONSISTENCY=%s conflicts with WRITE_QUORUM/READ_QUORUM: set one or the other", level)
	}
	if err := api.ValidateDefaultConsistency(level, multiDC); err != nil {
		return "", fmt.Errorf("DEFAULT_CONSISTENCY: %w", err)
	}
	return level, nil
}

func loadConfig() config {
	selfDC := getEnvString("SELF_DC", "")

	dcReplication, err := parseDCReplication(getEnvString("REPLICATION_FACTOR_BY_DC", ""))
	if err != nil {
		log.Fatalf("REPLICATION_FACTOR_BY_DC: %v", err)
	}
	if err := validateDCReplication(dcReplication, selfDC); err != nil {
		log.Fatal(err)
	}
	tlsFiles := tlsconf.Files{
		Cert:        getEnvString("TLS_CERT_FILE", ""),
		Key:         getEnvString("TLS_KEY_FILE", ""),
		CA:          getEnvString("TLS_CA_FILE", ""),
		RequirePeer: requirePeerCert(getEnvString("TLS_REQUIRE_PEER_CERT", "")),
	}
	if err := tlsFiles.Validate(); err != nil {
		log.Fatal(err)
	}
	gossipKeys, err := gossip.ParseKeys(getEnvString("GOSSIP_KEY", ""))
	if err != nil {
		log.Fatalf("GOSSIP_KEY: %v", err)
	}
	apiTokens, err := apitoken.Parse(getEnvString("API_TOKEN", ""))
	if err != nil {
		log.Fatalf("API_TOKEN: %v", err)
	}
	if len(apiTokens) > 0 && tlsFiles.Cert == "" {
		log.Print("WARNING: API_TOKEN is set without TLS, so the token crosses the network in plaintext")
	}

	// Per-DC targets replace the cluster-wide factor rather than sitting beside
	// it, so quorum math keeps working off a single total.
	replicationFactor := getEnvInt("REPLICATION_FACTOR", 3)
	if len(dcReplication) > 0 {
		replicationFactor = totalReplicationFactor(dcReplication)
	}
	defaultQuorum := replicationFactor/2 + 1
	writeQuorum := getEnvPositiveInt("WRITE_QUORUM", defaultQuorum)
	readQuorum := getEnvPositiveInt("READ_QUORUM", defaultQuorum)

	if writeQuorum > replicationFactor {
		log.Fatalf("WRITE_QUORUM (%d) exceeds REPLICATION_FACTOR (%d): writes will always fail", writeQuorum, replicationFactor)
	}
	if readQuorum > replicationFactor {
		log.Fatalf("READ_QUORUM (%d) exceeds REPLICATION_FACTOR (%d): reads will always fail", readQuorum, replicationFactor)
	}
	explicitQuorums := getEnvPositiveInt("WRITE_QUORUM", 0) > 0 || getEnvPositiveInt("READ_QUORUM", 0) > 0
	defaultConsistency, err := resolveDefaultConsistency(getEnvString("DEFAULT_CONSISTENCY", ""), len(dcReplication) > 0, explicitQuorums)
	if err != nil {
		log.Fatal(err)
	}
	if defaultConsistency != "" {
		log.Printf("key requests without ?consistency= use %s", defaultConsistency)
	}

	gcTTL := getEnvDurationMs("TOMBSTONE_GC_TTL_MS", antientropy.GCTTL)
	hintTTL := getEnvDurationMs("HINT_TTL_MS", defaultHintTTL)
	if err := validateSafetyWindows(gcTTL, hintTTL); err != nil {
		log.Fatal(err)
	}

	selfAddress := getEnvString("SELF_ADDRESS", "localhost:8080")
	var seedNodes []string
	if val := os.Getenv("SEED_NODES"); val != "" {
		seedNodes = strings.Split(val, ",")
	}

	gossipPort := getEnvString("GOSSIP_PORT", "8081")

	return config{
		replicas:             getEnvInt("REPLICAS", 150),
		replicationFactor:    replicationFactor,
		dcReplication:        dcReplication,
		writeQuorum:          writeQuorum,
		readQuorum:           readQuorum,
		defaultConsistency:   defaultConsistency,
		selfID:               getEnvString("SELF_ID", selfAddress),
		selfAddress:          selfAddress,
		httpBindPort:         getEnvString("HTTP_BIND_PORT", ""),
		gossipPort:           gossipPort,
		gossipAdvertise:      getEnvString("GOSSIP_ADVERTISE_ADDR", net.JoinHostPort(advertiseHost(selfAddress), gossipPort)),
		seedNodes:            seedNodes,
		replicaTimeout:       getEnvDurationMs("REPLICA_TIMEOUT_MS", 500*time.Millisecond),
		syncInterval:         getEnvDurationMs("SYNC_INTERVAL_MS", 30*time.Second),
		hintDeliveryInterval: getEnvDurationMs("HINT_DELIVERY_INTERVAL_MS", 30*time.Second),
		// Four times the same-DC budget: enough for a cross-continent round
		// trip, still short enough that a genuinely dead remote replica is
		// hinted rather than holding the fan-out goroutine open.
		crossDCReplicaTimeout: getEnvDurationMs("CROSS_DC_REPLICA_TIMEOUT_MS", 2*time.Second),
		crossDCSyncEvery:      getEnvPositiveInt("CROSS_DC_SYNC_EVERY", 4),
		selfWeight:            getEnvFloat64("SELF_WEIGHT", 1.0),
		selfZone:              getEnvString("SELF_ZONE", ""),
		selfDC:                selfDC,
		dataDir:               getEnvString("DATA_DIR", ""),
		memtableMaxBytes:      int64(getEnvPositiveInt("MEMTABLE_MAX_BYTES", 16<<20)),
		blockCacheBytes:       int64(getEnvInt("BLOCK_CACHE_BYTES", 16<<20)), // <= 0 disables the cache
		maxBodyBytes:          int64(getEnvPositiveInt("MAX_BODY_BYTES", int(api.DefaultMaxBodyBytes))),
		maxInternalBodyBytes:  int64(getEnvPositiveInt("MAX_INTERNAL_BODY_BYTES", int(api.DefaultMaxInternalBodyBytes))),
		tls:                   tlsFiles,
		gossipKeys:            gossipKeys,
		apiTokens:             apiTokens,
		gcTTL:                 gcTTL,
		hintTTL:               hintTTL,
		hintCapPerNode:        getEnvPositiveInt("HINT_CAP_PER_NODE", defaultHintCapPerNode),
	}
}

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

// requirePeerCert parses TLS_REQUIRE_PEER_CERT. Empty and "false" leave it
// off and "true" turns it on. Anything else is fatal, so a typo cannot leave
// a cluster open while its operator believes it is locked down.
func requirePeerCert(v string) bool {
	switch v {
	case "", "false":
		return false
	case "true":
		return true
	}
	log.Fatalf("TLS_REQUIRE_PEER_CERT: want true or false, got %q", v)
	return false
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

// advertiseHost extracts the host part of SELF_ADDRESS for building the
// default gossip advertise address; an address without a port is used as-is.
func advertiseHost(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return address
	}
	return host
}

// makeMemberChangeCallback returns the gossip onChange handler. hptr is an
// atomic pointer so the callback can reference the Handler before it exists —
// the pointer is populated after NewHandler returns.
func makeMemberChangeCallback(r *ring.Ring, hptr *atomic.Pointer[api.Handler]) func(*gossip.Member, gossip.MemberStatus) {
	return func(m *gossip.Member, status gossip.MemberStatus) {
		log.Printf("member %s status changed to %s", m.ID, status)
		switch status {
		case gossip.MemberAlive:
			r.AddZonedNodeDC(m.ID, m.Address, m.DC, m.Zone, m.Weight)
			if h := hptr.Load(); h != nil {
				go h.DeliverHints(m.ID, m.Address)
			}
		case gossip.MemberDead:
			r.RemoveNode(m.ID)
			log.Printf("removed dead member %s from ring", m.ID)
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
		log.Fatalf("gossip: persist incarnation: %v", err)
	}
	ml.SetSelfIncarnation(next)
	ml.SetIncarnationSink(func(v uint64) {
		if err := incStore.store(v); err != nil {
			log.Printf("gossip: persist incarnation %d: %v", v, err)
		}
	})
	log.Printf("gossip: restored incarnation %d", next)
}

// Defaults for the safety windows. defaultHintCapPerNode bounds buffered
// hints per target node; defaultHintTTL bounds how long an undelivered hint is
// retained before anti-entropy takes over. The tombstone GC window defaults
// to antientropy.GCTTL. HINT_CAP_PER_NODE, HINT_TTL_MS and
// TOMBSTONE_GC_TTL_MS override them; see validateSafetyWindows.
const (
	defaultHintCapPerNode = 10_000
	defaultHintTTL        = time.Hour
)

// minGCTTL is the smallest tombstone GC window accepted. The downtime gate
// fires gateMargin (GC window / 24) early, and that margin must stay well
// above the 1-minute alive heartbeat, or a node that crashed between two
// heartbeats could come back inside the window while peers have already
// purged its tombstones. One hour gives a 2.5-minute margin.
const minGCTTL = time.Hour

// validateSafetyWindows rejects window settings that could resurrect deleted
// data. A hint holds a write made before it was buffered. If it can outlive
// the GC window, it can reach a replica after that replica purged a newer
// tombstone for the same key, and the old value comes back. So the hint TTL
// must be shorter than the GC window.
func validateSafetyWindows(gcTTL, hintTTL time.Duration) error {
	if gcTTL < minGCTTL {
		return fmt.Errorf("TOMBSTONE_GC_TTL_MS (%v) is below the %v minimum", gcTTL, minGCTTL)
	}
	if hintTTL >= gcTTL {
		return fmt.Errorf("HINT_TTL_MS (%v) must be shorter than TOMBSTONE_GC_TTL_MS (%v): "+
			"a hint delivered after its key's tombstone was purged would bring the deleted value back", hintTTL, gcTTL)
	}
	return nil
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
		log.Fatalf("hintstore: open failed: %v", err)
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
			log.Printf("store: compaction failed: %v", err)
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
		log.Fatalf("metrics: hints: %v", err)
	}

	var hptr atomic.Pointer[api.Handler]
	n.members = newMemberList(cfg, r, &hptr)
	n.gossiper = gossip.NewGossiper(cfg.selfID, cfg.gossipPort, n.members, openGossipTransport(cfg))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	n.gossiper.Start(ctx)
	discarded := n.persist != nil && n.persist.discardedData
	bootstrapping := n.beginBootstrap(discarded)

	// add self to ring
	r.AddZonedNodeDC(cfg.selfID, cfg.selfAddress, cfg.selfDC, cfg.selfZone, cfg.selfWeight)
	httpPort := advertisedPort(cfg.selfAddress)

	serverTLS, clientTLS, err := loadNodeTLS(cfg.tls)
	if err != nil {
		log.Fatalf("tls: %v", err)
	}
	n.antiEntropy = startAntiEntropy(ctx, cfg, r, n.store, clientTLS, n.merklePath, n.metrics)
	n.startHandler(r, clientTLS)
	hptr.Store(n.handler)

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
