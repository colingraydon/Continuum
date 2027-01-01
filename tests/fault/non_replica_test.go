//go:build fault

package fault

import (
	"fmt"
	"net/http"
	"testing"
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

	// Healthy again, the same write succeeds.
	mustPut(t, c, coord, key, "three-copies")
}
