package main

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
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
	// leaveNoticeWait (LEAVE_NOTICE_WAIT_MS) is how long a graceful shutdown
	// waits after each membership notice (leaving, then dead) before the next
	// step, so peers act on the notice first. See node.shutdown.
	leaveNoticeWait time.Duration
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
	// logFormat (LOG_FORMAT) and logLevel (LOG_LEVEL) shape the node's logs.
	logFormat string
	logLevel  slog.Level
}

// envParser reads numeric settings from the environment. An unset or empty
// variable takes its default. A set value that does not parse or is out of
// range is recorded as an error, so startup fails instead of silently running
// on the default.
type envParser struct {
	errs []error
}

func (e *envParser) invalid(key, val, want string) {
	e.errs = append(e.errs, fmt.Errorf("%s=%q: want %s", key, val, want))
}

// err returns every invalid value seen so far, or nil.
func (e *envParser) err() error {
	return errors.Join(e.errs...)
}

// int reads any integer. BLOCK_CACHE_BYTES uses it, where <= 0 means off.
func (e *envParser) int(key string, dflt int) int {
	val := os.Getenv(key)
	if val == "" {
		return dflt
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		e.invalid(key, val, "an integer")
		return dflt
	}
	return n
}

func (e *envParser) positiveInt(key string, dflt int) int {
	val := os.Getenv(key)
	if val == "" {
		return dflt
	}
	n, err := strconv.Atoi(val)
	if err != nil || n <= 0 {
		e.invalid(key, val, "a positive integer")
		return dflt
	}
	return n
}

func (e *envParser) positiveFloat(key string, dflt float64) float64 {
	val := os.Getenv(key)
	if val == "" {
		return dflt
	}
	f, err := strconv.ParseFloat(val, 64)
	if err != nil || !(f > 0) || math.IsInf(f, 1) {
		e.invalid(key, val, "a positive number")
		return dflt
	}
	return f
}

// maxDurationMs is the largest millisecond count a time.Duration can hold.
const maxDurationMs = math.MaxInt64 / int64(time.Millisecond)

func (e *envParser) durationMs(key string, dflt time.Duration) time.Duration {
	val := os.Getenv(key)
	if val == "" {
		return dflt
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil || n <= 0 || n > maxDurationMs {
		e.invalid(key, val, "a positive number of milliseconds")
		return dflt
	}
	return time.Duration(n) * time.Millisecond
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

// loadConfig reads the node's configuration from the environment and
// installs the configured default logger. Any invalid setting is fatal.
func loadConfig() config {
	cfg, err := parseConfig()
	if err != nil {
		fatal("config: invalid configuration", "err", err)
	}
	slog.SetDefault(slog.New(newLogHandler(os.Stderr, cfg.logFormat, cfg.logLevel)))
	if len(cfg.apiTokens) > 0 && cfg.tls.Cert == "" {
		slog.Warn("WARNING: API_TOKEN is set without TLS, so the token crosses the network in plaintext")
	}
	if cfg.defaultConsistency != "" {
		slog.Info("key requests without ?consistency= use the default consistency", "consistency", cfg.defaultConsistency)
	}
	return cfg
}

// defaultLeaveNoticeWait is two gossip rounds. The notices are sent straight
// to every peer, so one round trip is usually enough; the second round
// covers a lost datagram, since every peer's next round repeats the notice
// to its own fanout.
const defaultLeaveNoticeWait = 2 * time.Second

// parseConfig reads the node's configuration from the environment and
// returns an error for any setting that is invalid.
func parseConfig() (config, error) {
	e := &envParser{}
	selfAddress := getEnvString("SELF_ADDRESS", "localhost:8080")
	seedNodes := parseSeedNodes(os.Getenv("SEED_NODES"))
	gossipPort := getEnvString("GOSSIP_PORT", "8081")
	replicaTimeout := e.durationMs("REPLICA_TIMEOUT_MS", 500*time.Millisecond)

	cfg := config{
		replicas:              e.positiveInt("REPLICAS", 150),
		selfID:                getEnvString("SELF_ID", selfAddress),
		selfAddress:           selfAddress,
		httpBindPort:          getEnvString("HTTP_BIND_PORT", ""),
		gossipPort:            gossipPort,
		gossipAdvertise:       getEnvString("GOSSIP_ADVERTISE_ADDR", net.JoinHostPort(advertiseHost(selfAddress), gossipPort)),
		seedNodes:             seedNodes,
		replicaTimeout:        replicaTimeout,
		syncInterval:          e.durationMs("SYNC_INTERVAL_MS", 30*time.Second),
		hintDeliveryInterval:  e.durationMs("HINT_DELIVERY_INTERVAL_MS", 30*time.Second),
		leaveNoticeWait:       e.durationMs("LEAVE_NOTICE_WAIT_MS", defaultLeaveNoticeWait),
		crossDCReplicaTimeout: e.durationMs("CROSS_DC_REPLICA_TIMEOUT_MS", defaultCrossDCReplicaTimeout(replicaTimeout)),
		crossDCSyncEvery:      e.positiveInt("CROSS_DC_SYNC_EVERY", 4),
		selfWeight:            e.positiveFloat("SELF_WEIGHT", 1.0),
		selfZone:              getEnvString("SELF_ZONE", ""),
		selfDC:                getEnvString("SELF_DC", ""),
		dataDir:               getEnvString("DATA_DIR", ""),
		memtableMaxBytes:      int64(e.positiveInt("MEMTABLE_MAX_BYTES", 16<<20)),
		blockCacheBytes:       int64(e.int("BLOCK_CACHE_BYTES", 16<<20)), // <= 0 disables the cache
		maxBodyBytes:          int64(e.positiveInt("MAX_BODY_BYTES", int(api.DefaultMaxBodyBytes))),
		maxInternalBodyBytes:  int64(e.positiveInt("MAX_INTERNAL_BODY_BYTES", int(api.DefaultMaxInternalBodyBytes))),
		gcTTL:                 e.durationMs("TOMBSTONE_GC_TTL_MS", antientropy.GCTTL),
		hintTTL:               e.durationMs("HINT_TTL_MS", defaultHintTTL),
		hintCapPerNode:        e.positiveInt("HINT_CAP_PER_NODE", defaultHintCapPerNode),
	}
	if err := cfg.loadReplication(e); err != nil {
		return config{}, err
	}
	if err := cfg.loadSecurity(); err != nil {
		return config{}, err
	}
	if err := cfg.loadLogging(); err != nil {
		return config{}, err
	}
	if err := validateSafetyWindows(cfg.gcTTL, cfg.hintTTL); err != nil {
		return config{}, err
	}
	if err := validateGCCoversSync(cfg); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// parseSeedNodes splits SEED_NODES on commas, trims each entry and drops
// empty ones, so "n1:8080, n2:8080" names two seeds and not " n2:8080",
// which gossip would fail to resolve. No entries returns nil.
func parseSeedNodes(raw string) []string {
	var seeds []string
	for _, s := range strings.Split(raw, ",") {
		if s = strings.TrimSpace(s); s != "" {
			seeds = append(seeds, s)
		}
	}
	return seeds
}

// loadReplication fills the replica targets, quorums and default
// consistency. It runs after the other numeric settings are read, so all
// invalid values are reported together before any quorum check.
func (c *config) loadReplication(e *envParser) error {
	dcReplication, err := parseDCReplication(getEnvString("REPLICATION_FACTOR_BY_DC", ""))
	if err != nil {
		return fmt.Errorf("REPLICATION_FACTOR_BY_DC: %w", err)
	}
	if err := validateDCReplication(dcReplication, c.selfDC); err != nil {
		return err
	}
	// Per-DC targets replace the cluster-wide factor rather than sitting beside
	// it, so quorum math keeps working off a single total.
	replicationFactor := e.positiveInt("REPLICATION_FACTOR", 3)
	if len(dcReplication) > 0 {
		replicationFactor = totalReplicationFactor(dcReplication)
	}
	defaultQuorum := replicationFactor/2 + 1
	writeQuorum := e.positiveInt("WRITE_QUORUM", defaultQuorum)
	readQuorum := e.positiveInt("READ_QUORUM", defaultQuorum)
	if err := e.err(); err != nil {
		return err
	}

	if writeQuorum > replicationFactor {
		return fmt.Errorf("WRITE_QUORUM (%d) exceeds REPLICATION_FACTOR (%d): writes will always fail", writeQuorum, replicationFactor)
	}
	if readQuorum > replicationFactor {
		return fmt.Errorf("READ_QUORUM (%d) exceeds REPLICATION_FACTOR (%d): reads will always fail", readQuorum, replicationFactor)
	}
	explicitQuorums := os.Getenv("WRITE_QUORUM") != "" || os.Getenv("READ_QUORUM") != ""
	defaultConsistency, err := resolveDefaultConsistency(getEnvString("DEFAULT_CONSISTENCY", ""), len(dcReplication) > 0, explicitQuorums)
	if err != nil {
		return err
	}
	c.replicationFactor = replicationFactor
	c.dcReplication = dcReplication
	c.writeQuorum = writeQuorum
	c.readQuorum = readQuorum
	c.defaultConsistency = defaultConsistency
	return nil
}

// loadLogging fills the log format and level.
func (c *config) loadLogging() error {
	var err error
	if c.logFormat, err = parseLogFormat(getEnvString("LOG_FORMAT", "")); err != nil {
		return err
	}
	c.logLevel, err = parseLogLevel(getEnvString("LOG_LEVEL", ""))
	return err
}

// loadSecurity fills the TLS files, gossip keys and API tokens.
func (c *config) loadSecurity() error {
	requirePeer, err := requirePeerCert(getEnvString("TLS_REQUIRE_PEER_CERT", ""))
	if err != nil {
		return err
	}
	c.tls = tlsconf.Files{
		Cert:        getEnvString("TLS_CERT_FILE", ""),
		Key:         getEnvString("TLS_KEY_FILE", ""),
		CA:          getEnvString("TLS_CA_FILE", ""),
		RequirePeer: requirePeer,
	}
	if err := c.tls.Validate(); err != nil {
		return err
	}
	if c.gossipKeys, err = gossip.ParseKeys(getEnvString("GOSSIP_KEY", "")); err != nil {
		return fmt.Errorf("GOSSIP_KEY: %w", err)
	}
	if c.apiTokens, err = apitoken.Parse(getEnvString("API_TOKEN", "")); err != nil {
		return fmt.Errorf("API_TOKEN: %w", err)
	}
	return nil
}

// minCrossDCReplicaTimeout is the floor of the default cross-DC replica
// budget: enough for a cross-continent round trip, still short enough that a
// dead remote replica is hinted rather than holding the fan-out goroutine open.
const minCrossDCReplicaTimeout = 2 * time.Second

// defaultCrossDCReplicaTimeout is the cross-DC replica budget used when
// CROSS_DC_REPLICA_TIMEOUT_MS is unset: REPLICA_TIMEOUT_MS, but never below
// minCrossDCReplicaTimeout. A WAN hop must never get less time than a
// same-DC one, or a raised REPLICA_TIMEOUT_MS would hint healthy remote
// replicas.
func defaultCrossDCReplicaTimeout(replicaTimeout time.Duration) time.Duration {
	return max(replicaTimeout, minCrossDCReplicaTimeout)
}

// requirePeerCert parses TLS_REQUIRE_PEER_CERT. Empty and "false" leave it
// off and "true" turns it on. Anything else is an error, so a typo cannot
// leave a cluster open while its operator believes it is locked down.
func requirePeerCert(v string) (bool, error) {
	switch v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	}
	return false, fmt.Errorf("TLS_REQUIRE_PEER_CERT: want true or false, got %q", v)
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

// minGCPasses is how many full anti-entropy passes the tombstone GC window
// must cover. One pass is not enough: a replica that missed a delete is
// repaired on its range's turn in the pass, and a failed sync waits for the
// next one. Four leaves room for failures and still accepts the defaults
// across DCs (four 5-hour passes in the 24-hour window).
const minGCPasses = 4

// validateGCCoversSync rejects a tombstone GC window shorter than
// minGCPasses full anti-entropy passes. Anti-entropy syncs one primary vnode
// per SYNC_INTERVAL_MS, and this node is primary for about REPLICAS ×
// SELF_WEIGHT vnodes. With SELF_DC set, a replica in another DC is synced
// only every CROSS_DC_SYNC_EVERY rounds, so its pass is that much longer. If
// the window is shorter, peers can purge a tombstone before the replica that
// missed the delete is synced, and the deleted value comes back.
func validateGCCoversSync(c config) error {
	weight := min(c.selfWeight, ring.MaxWeight)
	if !(weight > 0) {
		weight = 1
	}
	vnodes := max(math.Round(float64(c.replicas)*weight), 1)
	pass := vnodes * float64(c.syncInterval)
	if c.selfDC != "" {
		pass *= float64(c.crossDCSyncEvery)
	}
	need := pass * minGCPasses
	if float64(c.gcTTL) >= need {
		return nil
	}
	want := "longer than any duration"
	if need < float64(math.MaxInt64) {
		want = "at least " + time.Duration(need).String()
	}
	return fmt.Errorf("TOMBSTONE_GC_TTL_MS (%v) must cover %d full anti-entropy passes (%s; one pass is %.0f vnodes × SYNC_INTERVAL_MS %v%s): "+
		"a replica that missed a delete might not be synced before peers purge the tombstone",
		c.gcTTL, minGCPasses, want, vnodes, c.syncInterval, crossDCNote(c))
}

// crossDCNote names the cross-DC factor in validateGCCoversSync's error.
func crossDCNote(c config) string {
	if c.selfDC == "" {
		return ""
	}
	return fmt.Sprintf(" × CROSS_DC_SYNC_EVERY %d", c.crossDCSyncEvery)
}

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
