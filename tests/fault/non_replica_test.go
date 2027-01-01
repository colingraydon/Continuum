//go:build fault

package fault

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"
)

// keyOutsideReplicaSet finds a key whose replica set excludes coord, and
// returns it with that replica set.
func (c *cluster) keyOutsideReplicaSet(coord *node, prefix string) (string, []*node) {
	c.t.Helper()
	for i := 0; i < 200; i++ {
		key := fmt.Sprintf("%s%d", prefix, i)
		replicas := c.replicaSet(key)
		if len(replicas) == 0 {
			continue
		}
		owned := false
		for _, r := range replicas {
			owned = owned || r.id == coord.id
		}
		if !owned {
			return key, replicas
		}
	}
	c.t.Fatalf("no key outside %s's replica set", coord.id)
	return "", nil
}

// scanKeys runs a coordinated prefix scan through n and returns the keys it
// lists.
func (c *cluster) scanKeys(n *node, prefix string) ([]string, error) {
	resp, err := c.client.Get(n.baseURL() + "/keys?prefix=" + url.QueryEscape(prefix))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("scan via %s: status %d", n.id, resp.StatusCode)
	}
	var body struct {
		Items []struct {
			Key string `json:"key"`
		} `json:"items"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(body.Items))
	for _, it := range body.Items {
		keys = append(keys, it.Key)
	}
	return keys, nil
}

// holdsCopy reports whether n's local store has any sibling for key.
func (c *cluster) holdsCopy(n *node, key string) bool {
	c.t.Helper()
	nr, code, err := c.directGet(n, key)
	if err != nil || code != http.StatusOK {
		c.t.Fatalf("direct get %s on %s: code=%d err=%v", key, n.id, code, err)
	}
	return nr.Value != "" || nr.Deleted || len(nr.Siblings) > 0
}

// Issue #201: a coordinator outside a key's replica set must not count its
// own write toward W. Four nodes at RF=3, W=2, R=2: with HTTP to two of the
// three replicas blackholed (gossip stays up, so the ring never substitutes
// them), only one replica can ack. Counting the coordinator as the second ack
// would return 204 for a value a single replica holds, and an R=2 read of the
// other two replicas would then miss it.
func TestFault_NonReplicaCoordinatorSelfAckQuorum(t *testing.T) {
	c := newCluster(t, clusterConfig{nodes: 4, syncIntervalMS: 600_000})
	coord := c.nodes[0]
	key, replicas := c.keyOutsideReplicaSet(coord, "selfack-")

	t.Logf("blackholing HTTP to %s and %s; %s coordinates %s", replicas[1].id, replicas[2].id, coord.id, key)
	replicas[1].httpProxy.Blackhole()
	replicas[2].httpProxy.Blackhole()
	code, err := c.put(coord, key, "one-copy", nil)
	replicas[1].httpProxy.Heal()
	replicas[2].httpProxy.Heal()
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if code == http.StatusNoContent {
		t.Errorf("write acknowledged with one replica ack at W=2")
	}
	if c.holdsCopy(coord, key) {
		t.Errorf("%s kept a copy of %s without being a replica", coord.id, key)
	}

	// Healthy again, the same write succeeds and lands on the replicas only.
	mustPut(t, c, coord, key, "three-copies")
	if c.holdsCopy(coord, key) {
		t.Errorf("%s kept a copy of %s after a healthy write", coord.id, key)
	}
}

// Issue #202: deletes go to a key's replicas only, so a copy kept by a
// coordinator outside the replica set never sees the tombstone. Once the
// tombstone is collected the stale copy surfaces in scans, and a graceful
// leave pushes it back to the replicas. The coordinator must hold no copy to
// begin with, and after a write, a delete and the coordinator's leave, no
// scan may list the key and no replica may hold its value.
func TestFault_NonReplicaCoordinatorDeleteStaysDeleted(t *testing.T) {
	c := newCluster(t, clusterConfig{nodes: 4, syncIntervalMS: 600_000})
	coord := c.nodes[0]
	const prefix = "resurrect-"
	key, replicas := c.keyOutsideReplicaSet(coord, prefix)

	mustPut(t, c, coord, key, "doomed")
	mustDelete(t, c, replicas[0], key)
	if c.holdsCopy(coord, key) {
		t.Errorf("%s kept a copy of %s that the delete never reaches", coord.id, key)
	}
	assertScanOmits(t, c, c.alive(), prefix, key)

	t.Logf("gracefully shutting down %s; its leave push must not revive %s", coord.id, key)
	c.shutdown(coord)
	for _, r := range replicas {
		if nr, _, err := c.directGet(r, key); err != nil || nr.Value != "" {
			t.Errorf("%s holds %q for deleted %s after the leave (err=%v)", r.id, nr.Value, key, err)
		}
	}
	assertScanOmits(t, c, c.alive(), prefix, key)
}

// assertScanOmits fails the test if a scan through any of nodes lists key. A
// scan needs every member it believes alive, so one that fails is retried
// until membership has caught up with a node that just left.
func assertScanOmits(t *testing.T, c *cluster, nodes []*node, prefix, key string) {
	t.Helper()
	for _, n := range nodes {
		var keys []string
		var err error
		deadline := time.Now().Add(30 * time.Second)
		for keys, err = c.scanKeys(n, prefix); err != nil && time.Now().Before(deadline); keys, err = c.scanKeys(n, prefix) {
			time.Sleep(250 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("scan via %s: %v", n.id, err)
			continue
		}
		if slices.Contains(keys, key) {
			t.Errorf("scan via %s lists deleted key %s", n.id, key)
		}
	}
}
