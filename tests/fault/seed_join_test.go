//go:build fault

package fault

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

// seedJoinTimeout bounds how long a seeded joiner may take to learn the
// cluster, pull its ranges and leave bootstrapping. It stays under the
// joiner's 30s standalone grace, so a joiner that gave up on its seed and
// served alone cannot pass by luck.
const seedJoinTimeout = 25 * time.Second

// seedJoinKeys is how many keys each scenario writes before the join. Enough
// that, with 8 vnodes per node, the joiner owns some of them at any RF.
const seedJoinKeys = 40

// Seed-join scenarios: a fourth node starts with only SEED_NODES, no harness
// re-registration, and must find the cluster through gossip, pull the ranges
// it takes over (api.Bootstrap), leave bootstrapping and serve every key it
// now replicates. Anti-entropy is effectively off, so the join is the only
// thing that can give the joiner its data. At RF=1 that also means the old
// owner must have handed the range over.
func TestFault_SeedJoin(t *testing.T) {
	cases := []struct {
		name string
		rf   int
		// seeds renders SEED_NODES from the seed's advertised HTTP address.
		seeds func(seed string) string
		// blockSeed, when set, blackholes the seed for this long after the
		// joiner starts, so its first bootstrap datagrams are lost.
		blockSeed time.Duration
		// skip names the open issues that make the case fail today.
		skip string
	}{
		{name: "RF3", rf: 3, seeds: plainSeed, skip: "#183, #184"},
		{name: "RF1_RangeHandedOver", rf: 1, seeds: plainSeed, skip: "#183"},
		{name: "SeedUnreachableAtStart", rf: 3, seeds: plainSeed, blockSeed: 5 * time.Second, skip: "#183, #184"},
		{name: "SpacesAndEmptyEntries", rf: 3, seeds: func(s string) string { return " " + s + ", ," }, skip: "#183, #184"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skipf("seed join is broken in the harness: see %s", tc.skip)
			}
			c := newCluster(t, clusterConfig{replicationFactor: tc.rf, syncIntervalMS: 600_000})
			seed := c.nodes[0]
			keys := writeSeedJoinKeys(t, c)

			joiner := c.addNode("SEED_NODES=" + tc.seeds(seed.advertisedAddr()))
			if tc.blockSeed > 0 {
				c.isolate(seed)
			}
			c.start(joiner)
			c.waitHealthy(joiner)
			if tc.blockSeed > 0 {
				time.Sleep(tc.blockSeed)
				t.Logf("healing seed %s after %v", seed.id, tc.blockSeed)
				c.heal(seed)
			}

			waitSeedJoined(t, c, joiner, seedJoinTimeout)
			verifyJoinerServesOwnedKeys(t, c, joiner, keys)
		})
	}
}

func plainSeed(seed string) string { return seed }

// writeSeedJoinKeys writes seedJoinKeys keys through the cluster and returns
// key to value.
func writeSeedJoinKeys(t *testing.T, c *cluster) map[string]string {
	t.Helper()
	keys := make(map[string]string, seedJoinKeys)
	for i := 0; i < seedJoinKeys; i++ {
		key, value := fmt.Sprintf("seed-join-k%02d", i), fmt.Sprintf("v%02d", i)
		mustPut(t, c, c.nodes[i%len(c.nodes)], key, value)
		keys[key] = value
	}
	return keys
}

// waitSeedJoined waits until joiner has left bootstrapping (a coordinator
// read through it no longer 503s) and every running node's ring holds every
// running node. It never re-registers members, unlike waitFullRing: the
// joiner must get there through SEED_NODES and gossip alone.
func waitSeedJoined(t *testing.T, c *cluster, joiner *node, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, code, err := c.get(joiner, "seed-join-probe")
		ready := err == nil && code != http.StatusServiceUnavailable
		if ready && ringsComplete(c) {
			return
		}
		if time.Now().After(deadline) {
			for _, n := range c.alive() {
				t.Logf("%s ring: %v", n.id, c.ringIDs(n))
			}
			t.Fatalf("%s did not join through SEED_NODES within %v (probe read code=%d err=%v)", joiner.id, timeout, code, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// ringsComplete reports whether every running node lists every running node.
func ringsComplete(c *cluster) bool {
	for _, a := range c.alive() {
		ids := c.ringIDs(a)
		for _, b := range c.alive() {
			if !ids[b.id] {
				return false
			}
		}
	}
	return true
}

// verifyJoinerServesOwnedKeys checks that the joiner's local store holds
// every key whose replica set now includes it, that it replicates at least
// one key (or the scenario proves nothing), and that every key reads back
// through the joiner as coordinator, at the default quorum and at
// consistency=one.
func verifyJoinerServesOwnedKeys(t *testing.T, c *cluster, joiner *node, keys map[string]string) {
	t.Helper()
	owned := 0
	for key, want := range keys {
		if !containsNode(c.replicaSet(key), joiner) {
			continue
		}
		owned++
		nr, code, err := c.directGet(joiner, key)
		if err != nil || code != http.StatusOK || nr.Value != want {
			t.Errorf("%s replicates %s but its store has code=%d value=%q err=%v, want %q", joiner.id, key, code, nr.Value, err, want)
		}
	}
	if owned == 0 {
		t.Fatalf("%s replicates none of the %d keys; the scenario checks nothing", joiner.id, len(keys))
	}
	t.Logf("%s replicates %d of %d keys", joiner.id, owned, len(keys))
	for key, want := range keys {
		// get appends the path verbatim, so the query rides on the key.
		for _, path := range []string{key, key + "?consistency=one"} {
			nr, code, err := c.get(joiner, path)
			if err != nil || code != http.StatusOK || nr.Value != want {
				t.Errorf("read %s via %s: code=%d value=%q err=%v, want %q", path, joiner.id, code, nr.Value, err, want)
			}
		}
	}
}

func containsNode(nodes []*node, n *node) bool {
	for _, m := range nodes {
		if m == n {
			return true
		}
	}
	return false
}
