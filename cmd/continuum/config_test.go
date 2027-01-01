package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/antientropy"
	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
)

func TestLoadConfig_SelfDC(t *testing.T) {
	t.Setenv("SELF_DC", "us-west")

	cfg := loadConfig()

	if cfg.selfDC != "us-west" {
		t.Errorf("expected selfDC=us-west, got %q", cfg.selfDC)
	}
}

func TestLoadConfig_Defaults(t *testing.T) {
	// Clear all env vars that loadConfig reads by setting them via t.Setenv
	// with empty strings, then relying on the unset-after-test cleanup.
	for _, key := range []string{
		"REPLICAS", "REPLICATION_FACTOR", "WRITE_QUORUM", "READ_QUORUM",
		"SELF_ADDRESS", "SELF_ID", "GOSSIP_PORT", "SEED_NODES",
		"REPLICA_TIMEOUT_MS", "SELF_WEIGHT", "MAX_BODY_BYTES", "MAX_INTERNAL_BODY_BYTES",
	} {
		t.Setenv(key, "")
	}

	cfg := loadConfig()

	if cfg.replicas != 150 {
		t.Errorf("expected replicas=150, got %d", cfg.replicas)
	}
	if cfg.replicationFactor != 3 {
		t.Errorf("expected replicationFactor=3, got %d", cfg.replicationFactor)
	}
	if cfg.writeQuorum != 2 {
		t.Errorf("expected writeQuorum=2, got %d", cfg.writeQuorum)
	}
	if cfg.readQuorum != 2 {
		t.Errorf("expected readQuorum=2, got %d", cfg.readQuorum)
	}
	if cfg.selfAddress != "localhost:8080" {
		t.Errorf("expected selfAddress=localhost:8080, got %s", cfg.selfAddress)
	}
	if cfg.selfID != "localhost:8080" {
		t.Errorf("expected selfID=localhost:8080, got %s", cfg.selfID)
	}
	if cfg.gossipPort != "8081" {
		t.Errorf("expected gossipPort=8081, got %s", cfg.gossipPort)
	}
	if len(cfg.seedNodes) != 0 {
		t.Errorf("expected no seed nodes, got %v", cfg.seedNodes)
	}
	if cfg.replicaTimeout != 500*time.Millisecond {
		t.Errorf("expected replicaTimeout=500ms, got %v", cfg.replicaTimeout)
	}
	if cfg.selfWeight != 1.0 {
		t.Errorf("expected selfWeight=1.0, got %f", cfg.selfWeight)
	}
	if cfg.maxBodyBytes != api.DefaultMaxBodyBytes || cfg.maxInternalBodyBytes != api.DefaultMaxInternalBodyBytes {
		t.Errorf("expected body limits %d/%d, got %d/%d", api.DefaultMaxBodyBytes,
			api.DefaultMaxInternalBodyBytes, cfg.maxBodyBytes, cfg.maxInternalBodyBytes)
	}
}

func TestLoadConfig_EnvOverrides(t *testing.T) {
	t.Setenv("REPLICAS", "50")
	t.Setenv("REPLICATION_FACTOR", "1")
	t.Setenv("WRITE_QUORUM", "1")
	t.Setenv("READ_QUORUM", "1")
	t.Setenv("SELF_ADDRESS", "10.0.0.1:9090")
	t.Setenv("SELF_ID", "my-node")
	t.Setenv("GOSSIP_PORT", "9091")
	t.Setenv("SEED_NODES", "10.0.0.2:9090,10.0.0.3:9090")
	t.Setenv("REPLICA_TIMEOUT_MS", "250")
	t.Setenv("SELF_WEIGHT", "2.5")

	cfg := loadConfig()

	if cfg.replicas != 50 {
		t.Errorf("expected replicas=50, got %d", cfg.replicas)
	}
	if cfg.replicationFactor != 1 {
		t.Errorf("expected replicationFactor=1, got %d", cfg.replicationFactor)
	}
	if cfg.writeQuorum != 1 {
		t.Errorf("expected writeQuorum=1, got %d", cfg.writeQuorum)
	}
	if cfg.readQuorum != 1 {
		t.Errorf("expected readQuorum=1, got %d", cfg.readQuorum)
	}
	if cfg.selfAddress != "10.0.0.1:9090" {
		t.Errorf("expected selfAddress=10.0.0.1:9090, got %s", cfg.selfAddress)
	}
	if cfg.selfID != "my-node" {
		t.Errorf("expected selfID=my-node, got %s", cfg.selfID)
	}
	if cfg.gossipPort != "9091" {
		t.Errorf("expected gossipPort=9091, got %s", cfg.gossipPort)
	}
	if len(cfg.seedNodes) != 2 {
		t.Errorf("expected 2 seed nodes, got %v", cfg.seedNodes)
	}
	if cfg.replicaTimeout != 250*time.Millisecond {
		t.Errorf("expected replicaTimeout=250ms, got %v", cfg.replicaTimeout)
	}
	if cfg.selfWeight != 2.5 {
		t.Errorf("expected selfWeight=2.5, got %f", cfg.selfWeight)
	}
}

// A set numeric value that does not parse or is out of range fails startup
// rather than quietly running on the default.
func TestParseConfig_RejectsInvalidNumbers(t *testing.T) {
	cases := []struct{ key, val string }{
		{"REPLICAS", "notanumber"},
		{"REPLICAS", "0"},
		{"REPLICAS", "-5"},
		{"REPLICATION_FACTOR", "three"},
		{"REPLICATION_FACTOR", "0"},
		{"WRITE_QUORUM", "0"},
		{"WRITE_QUORUM", "abc"},
		{"READ_QUORUM", "-1"},
		{"REPLICA_TIMEOUT_MS", "notanumber"},
		{"REPLICA_TIMEOUT_MS", "0"},
		{"SYNC_INTERVAL_MS", "99999999999999999"},
		{"CROSS_DC_SYNC_EVERY", "0"},
		{"SELF_WEIGHT", "notanumber"},
		{"SELF_WEIGHT", "-1"},
		{"SELF_WEIGHT", "NaN"},
		{"SELF_WEIGHT", "Inf"},
		{"MEMTABLE_MAX_BYTES", "16MiB"},
		{"BLOCK_CACHE_BYTES", "lots"},
		{"MAX_BODY_BYTES", "0"},
		{"HINT_CAP_PER_NODE", "-1"},
		{"TOMBSTONE_GC_TTL_MS", "1d"},
		{"TLS_REQUIRE_PEER_CERT", "yes"},
	}
	for _, tc := range cases {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			_, err := parseConfig()
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("parseConfig() with %s=%q: err = %v, want an error naming %s", tc.key, tc.val, err, tc.key)
			}
		})
	}
}

// SEED_NODES tolerates spaces after commas and stray empty entries, so
// "n1:8080, n2:8080" bootstraps from both seeds.
func TestLoadConfig_SeedNodesTrimmed(t *testing.T) {
	cases := map[string][]string{
		"":                            nil,
		" , ":                         nil,
		"n1:8080, n2:8080":            {"n1:8080", "n2:8080"},
		" n1:8080 ,,\tn2:8080 , ":     {"n1:8080", "n2:8080"},
		"10.0.0.2:9090,10.0.0.3:9090": {"10.0.0.2:9090", "10.0.0.3:9090"},
	}
	for raw, want := range cases {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("SEED_NODES", raw)
			if got := loadConfig().seedNodes; !slices.Equal(got, want) {
				t.Errorf("seedNodes = %q, want %q", got, want)
			}
		})
	}
}

// BLOCK_CACHE_BYTES <= 0 is a valid setting: it turns the cache off.
func TestParseConfig_BlockCacheCanBeDisabled(t *testing.T) {
	t.Setenv("BLOCK_CACHE_BYTES", "0")
	cfg, err := parseConfig()
	if err != nil || cfg.blockCacheBytes != 0 {
		t.Fatalf("parseConfig() = %d, %v; want 0, nil", cfg.blockCacheBytes, err)
	}
}

func TestParseDCReplication_Valid(t *testing.T) {
	// Arrange + Act: surrounding whitespace is tolerated so a wrapped or
	// prettified env value still parses.
	got, err := parseDCReplication(" us-east:3 , eu-west:2 ")

	// Assert
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got["us-east"] != 3 || got["eu-west"] != 2 || len(got) != 2 {
		t.Errorf("parsed %v, want us-east:3 eu-west:2", got)
	}
}

func TestParseDCReplication_EmptyIsNil(t *testing.T) {
	// An unset (or blank) value leaves the cluster on the single cluster-wide
	// REPLICATION_FACTOR rather than installing an empty table.
	for _, raw := range []string{"", "   "} {
		got, err := parseDCReplication(raw)
		if err != nil {
			t.Fatalf("parseDCReplication(%q): unexpected error: %v", raw, err)
		}
		if got != nil {
			t.Errorf("parseDCReplication(%q) = %v, want nil", raw, got)
		}
	}
}

func TestParseDCReplication_Malformed(t *testing.T) {
	// Malformed input is an error rather than a silent skip: quietly dropping an
	// entry would under-replicate the DC the operator asked to protect.
	cases := map[string]string{
		"missing colon":    "us-east",
		"empty dc name":    ":3,eu-west:2",
		"non-numeric":      "us-east:three",
		"zero count":       "us-east:0",
		"negative count":   "us-east:-1",
		"duplicate dc":     "us-east:3,us-east:2",
		"trailing garbage": "us-east:3,",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := parseDCReplication(raw); err == nil {
				t.Errorf("parseDCReplication(%q) succeeded, want error", raw)
			}
		})
	}
}

func TestValidateDCReplication(t *testing.T) {
	factors := map[string]int{"us-east": 3, "eu-west": 3}

	// No table: SELF_DC is irrelevant, single-DC placement applies.
	if err := validateDCReplication(nil, ""); err != nil {
		t.Errorf("empty table should validate, got %v", err)
	}
	// Listed DC: fine.
	if err := validateDCReplication(factors, "us-east"); err != nil {
		t.Errorf("listed SELF_DC should validate, got %v", err)
	}
	// Unset SELF_DC with a table: this node would hold nothing.
	if err := validateDCReplication(factors, ""); err == nil {
		t.Error("empty SELF_DC with a table should fail validation")
	}
	// SELF_DC absent from the table: same problem, named explicitly.
	if err := validateDCReplication(factors, "ap-south"); err == nil {
		t.Error("unlisted SELF_DC should fail validation")
	}
}

func TestLoadConfig_DCReplicationDrivesReplicationFactor(t *testing.T) {
	// The per-DC table replaces REPLICATION_FACTOR rather than sitting beside
	// it, so quorum sizing keeps working off a single cluster-wide total.
	t.Setenv("SELF_DC", "us-east")
	t.Setenv("REPLICATION_FACTOR_BY_DC", "us-east:3,eu-west:3")
	t.Setenv("REPLICATION_FACTOR", "2") // overridden by the table
	t.Setenv("WRITE_QUORUM", "")
	t.Setenv("READ_QUORUM", "")
	t.Setenv("DEFAULT_CONSISTENCY", "")

	cfg := loadConfig()

	if cfg.replicationFactor != 6 {
		t.Errorf("replicationFactor = %d, want 6 (sum of the table)", cfg.replicationFactor)
	}
	if len(cfg.dcReplication) != 2 || cfg.dcReplication["us-east"] != 3 {
		t.Errorf("dcReplication = %v, want us-east:3 eu-west:3", cfg.dcReplication)
	}
	// Default quorum tracks the new total: floor(6/2)+1 = 4.
	if cfg.writeQuorum != 4 || cfg.readQuorum != 4 {
		t.Errorf("quorums = w%d/r%d, want 4/4 for RF 6", cfg.writeQuorum, cfg.readQuorum)
	}
	// With no explicit quorum, requests that name no level stay in this DC.
	if cfg.defaultConsistency != "local_quorum" {
		t.Errorf("defaultConsistency = %q, want local_quorum on a multi-DC node", cfg.defaultConsistency)
	}
}

func TestLoadConfig_NoDCReplicationLeavesFactorAlone(t *testing.T) {
	// Without the table nothing changes: dcReplication stays nil and
	// REPLICATION_FACTOR still drives placement.
	t.Setenv("REPLICATION_FACTOR_BY_DC", "")
	t.Setenv("REPLICATION_FACTOR", "3")
	t.Setenv("WRITE_QUORUM", "")
	t.Setenv("READ_QUORUM", "")
	t.Setenv("DEFAULT_CONSISTENCY", "")

	cfg := loadConfig()

	if cfg.dcReplication != nil {
		t.Errorf("dcReplication = %v, want nil", cfg.dcReplication)
	}
	if cfg.replicationFactor != 3 {
		t.Errorf("replicationFactor = %d, want 3", cfg.replicationFactor)
	}
	if cfg.defaultConsistency != "" {
		t.Errorf("defaultConsistency = %q, want empty (numeric quorums) on a single-DC node", cfg.defaultConsistency)
	}
}

func TestLoadConfig_ExplicitQuorumKeepsNumericDefaultOnMultiDC(t *testing.T) {
	// A multi-DC deployment that already chose WRITE_QUORUM/READ_QUORUM keeps
	// them: the local_quorum default applies only when nothing is set.
	t.Setenv("SELF_DC", "us-east")
	t.Setenv("REPLICATION_FACTOR_BY_DC", "us-east:3,eu-west:3")
	t.Setenv("WRITE_QUORUM", "4")
	t.Setenv("READ_QUORUM", "")
	t.Setenv("DEFAULT_CONSISTENCY", "")

	cfg := loadConfig()

	if cfg.defaultConsistency != "" || cfg.writeQuorum != 4 {
		t.Errorf("got defaultConsistency %q, writeQuorum %d; want empty and 4", cfg.defaultConsistency, cfg.writeQuorum)
	}
}

func TestResolveDefaultConsistency(t *testing.T) {
	cases := []struct {
		name            string
		level           string
		multiDC         bool
		explicitQuorums bool
		want            string
		wantErr         bool
	}{
		{"single-DC, nothing set", "", false, false, "", false},
		{"multi-DC, nothing set", "", true, false, "local_quorum", false},
		{"multi-DC, explicit quorums", "", true, true, "", false},
		{"multi-DC, opt back to quorum", "quorum", true, false, "quorum", false},
		{"single-DC, level set", "one", false, false, "one", false},
		{"level and quorums both set", "quorum", true, true, "", true},
		{"local level on single-DC", "local_quorum", false, false, "", true},
		{"serial is GET-only", "serial", true, false, "", true},
		{"unknown level", "bogus", false, false, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveDefaultConsistency(tc.level, tc.multiDC, tc.explicitQuorums)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Errorf("resolveDefaultConsistency(%q, %v, %v) = %q, %v; want %q, wantErr %v",
					tc.level, tc.multiDC, tc.explicitQuorums, got, err, tc.want, tc.wantErr)
			}
		})
	}
}

func TestRequirePeerCertParse(t *testing.T) {
	for v, want := range map[string]bool{"": false, "false": false, "true": true} {
		if got, err := requirePeerCert(v); err != nil || got != want {
			t.Errorf("requirePeerCert(%q) = %v, %v; want %v, nil", v, got, err, want)
		}
	}
}

func TestLoadConfig_GossipKey(t *testing.T) {
	t.Setenv("GOSSIP_KEY", strings.Repeat("k", gossip.MinKeyBytes)+","+strings.Repeat("o", gossip.MinKeyBytes))
	if keys := loadConfig().gossipKeys; len(keys) != 2 {
		t.Fatalf("GOSSIP_KEY with two keys parsed to %d", len(keys))
	}
	t.Setenv("GOSSIP_KEY", "")
	if keys := loadConfig().gossipKeys; keys != nil {
		t.Fatalf("empty GOSSIP_KEY parsed to %d keys, want none", len(keys))
	}
}

func TestLoadConfig_APIToken(t *testing.T) {
	tok := strings.Repeat("t", apitoken.MinBytes)
	t.Setenv("API_TOKEN", tok+","+strings.Repeat("u", apitoken.MinBytes))
	if toks := loadConfig().apiTokens; len(toks) != 2 || toks[0] != tok {
		t.Fatalf("API_TOKEN with two tokens parsed to %v", toks)
	}
	t.Setenv("API_TOKEN", "")
	if toks := loadConfig().apiTokens; toks != nil {
		t.Fatalf("empty API_TOKEN parsed to %v, want nil (auth off)", toks)
	}
}

func TestValidateSafetyWindows(t *testing.T) {
	cases := []struct {
		name           string
		gcTTL, hintTTL time.Duration
		wantErr        bool
	}{
		{"defaults", 24 * time.Hour, time.Hour, false},
		{"shortest window", time.Hour, 30 * time.Minute, false},
		{"window below minimum", 59 * time.Minute, time.Minute, true},
		{"hint TTL equals window", 2 * time.Hour, 2 * time.Hour, true},
		{"hint TTL outlives window", 2 * time.Hour, 3 * time.Hour, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSafetyWindows(tc.gcTTL, tc.hintTTL); (err != nil) != tc.wantErr {
				t.Errorf("validateSafetyWindows(%v, %v) = %v, wantErr %v", tc.gcTTL, tc.hintTTL, err, tc.wantErr)
			}
		})
	}
}

func TestLoadConfig_SafetyWindows(t *testing.T) {
	// Defaults: the anti-entropy GC window, a 1h hint TTL, 10,000 hints.
	t.Setenv("TOMBSTONE_GC_TTL_MS", "")
	t.Setenv("HINT_TTL_MS", "")
	t.Setenv("HINT_CAP_PER_NODE", "")
	cfg := loadConfig()
	if cfg.gcTTL != antientropy.GCTTL || cfg.hintTTL != time.Hour || cfg.hintCapPerNode != 10_000 {
		t.Errorf("defaults = gc %v, hint %v, cap %d; want %v, 1h, 10000", cfg.gcTTL, cfg.hintTTL, cfg.hintCapPerNode, antientropy.GCTTL)
	}

	// Overrides.
	t.Setenv("TOMBSTONE_GC_TTL_MS", "7200000") // 2h
	t.Setenv("HINT_TTL_MS", "600000")          // 10m
	t.Setenv("HINT_CAP_PER_NODE", "500")
	t.Setenv("SYNC_INTERVAL_MS", "10000") // a 25m pass, so 2h covers four
	cfg = loadConfig()
	if cfg.gcTTL != 2*time.Hour || cfg.hintTTL != 10*time.Minute || cfg.hintCapPerNode != 500 {
		t.Errorf("overrides = gc %v, hint %v, cap %d; want 2h, 10m, 500", cfg.gcTTL, cfg.hintTTL, cfg.hintCapPerNode)
	}
}

// An unset CROSS_DC_REPLICA_TIMEOUT_MS follows REPLICA_TIMEOUT_MS, so the WAN
// budget is never smaller than the same-DC one, and it never drops below 2s.
func TestLoadConfig_CrossDCReplicaTimeoutDefault(t *testing.T) {
	cases := []struct {
		replica, crossDC string
		want             time.Duration
	}{
		{"", "", 2 * time.Second},
		{"250", "", 2 * time.Second},
		{"2000", "", 2 * time.Second},
		{"5000", "", 5 * time.Second},
		{"5000", "3000", 3 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.replica+"/"+tc.crossDC, func(t *testing.T) {
			t.Setenv("REPLICA_TIMEOUT_MS", tc.replica)
			t.Setenv("CROSS_DC_REPLICA_TIMEOUT_MS", tc.crossDC)
			if got := loadConfig().crossDCReplicaTimeout; got != tc.want {
				t.Errorf("crossDCReplicaTimeout = %v, want %v", got, tc.want)
			}
		})
	}
}

// The GC window must cover several full anti-entropy passes, or a replica
// that missed a delete may not be synced before peers purge the tombstone
// (#214). A pass is this node's vnodes × SYNC_INTERVAL_MS, and
// × CROSS_DC_SYNC_EVERY once SELF_DC is set.
func TestValidateGCCoversSync(t *testing.T) {
	cases := []struct {
		name    string
		cfg     config
		wantErr bool
	}{
		{"defaults", syncCfg(24*time.Hour, 150, 1, 30*time.Second, "", 4), false},
		{"multi-DC defaults", syncCfg(24*time.Hour, 150, 1, 30*time.Second, "dc1", 4), false},
		{"1h window at defaults", syncCfg(time.Hour, 150, 1, 30*time.Second, "", 4), true},
		{"slow sync interval", syncCfg(24*time.Hour, 150, 1, 10*time.Minute, "", 4), true},
		{"heavy weight across DCs", syncCfg(24*time.Hour, 150, 2, 30*time.Second, "dc1", 4), true},
		{"fast sync allows a short window", syncCfg(time.Hour, 150, 1, time.Second, "", 4), false},
		{"unlabeled node ignores cross-DC pacing", syncCfg(6*time.Hour, 150, 1, 30*time.Second, "", 100), false},
		{"zero weight counts as one", syncCfg(24*time.Hour, 150, 0, 30*time.Second, "", 4), false},
		{"weight capped like the ring", syncCfg(24*time.Hour, 150, 1000, time.Second, "", 4), false},
		{"overflowing product", syncCfg(24*time.Hour, 1<<40, 16, time.Hour, "dc1", 1<<20), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateGCCoversSync(tc.cfg)
			if (err != nil) != tc.wantErr {
				t.Errorf("validateGCCoversSync = %v, wantErr %v", err, tc.wantErr)
			}
			if err != nil && !strings.Contains(err.Error(), "TOMBSTONE_GC_TTL_MS") {
				t.Errorf("error does not name TOMBSTONE_GC_TTL_MS: %v", err)
			}
		})
	}
}

func syncCfg(gcTTL time.Duration, replicas int, weight float64, interval time.Duration, dc string, every int) config {
	return config{gcTTL: gcTTL, replicas: replicas, selfWeight: weight, syncInterval: interval, selfDC: dc, crossDCSyncEvery: every}
}

// parseConfig applies the rule: a 2h window is too short for the default
// 30s interval and fails startup.
func TestParseConfig_GCWindowTooShortForSync(t *testing.T) {
	t.Setenv("TOMBSTONE_GC_TTL_MS", "7200000") // 2h; a default pass is 75m
	t.Setenv("HINT_TTL_MS", "600000")
	if _, err := parseConfig(); err == nil || !strings.Contains(err.Error(), "anti-entropy") {
		t.Errorf("parseConfig err = %v, want an anti-entropy pass error", err)
	}
}
