package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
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
	replicaTimeout := getEnvDurationMs("REPLICA_TIMEOUT_MS", 500*time.Millisecond)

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
		replicaTimeout:       replicaTimeout,
		syncInterval:         getEnvDurationMs("SYNC_INTERVAL_MS", 30*time.Second),
		hintDeliveryInterval: getEnvDurationMs("HINT_DELIVERY_INTERVAL_MS", 30*time.Second),
		crossDCReplicaTimeout: getEnvDurationMs("CROSS_DC_REPLICA_TIMEOUT_MS", defaultCrossDCReplicaTimeout(replicaTimeout)),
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
