//go:build fault

package fault

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
	"time"
)

// Scenario: a partition that outlasts the dead timeout heals on its own
// (issue #227). Every node's inbound HTTP and gossip is blackholed at once,
// so every link is cut both ways and each node declares every other node
// dead. Then the network heals and the test only watches: no POST /nodes,
// no restart. A node used to gossip only to peers it held alive or leaving,
// so after both sides had buried each other nobody sent anybody a datagram
// again, and the cluster stayed split until an operator re-registered the
// nodes. The other scenarios re-mesh after a heal (waitFullRing), which hid
// this.
func TestFault_LongPartitionHealsWithoutRemesh(t *testing.T) {
	c := newCluster(t, clusterConfig{})

	t.Log("cutting every node off from every other")
	for _, n := range c.nodes {
		c.isolate(n)
	}
	for _, observer := range c.nodes {
		for _, n := range c.nodes {
			if n != observer {
				c.waitAllStatus(t, observer, n.id, "dead", 30*time.Second)
			}
		}
	}

	t.Log("healing the network; no re-mesh")
	for _, n := range c.nodes {
		c.heal(n)
	}
	c.waitFullRingNoRemesh(30 * time.Second)
	c.waitAllAlive(t, 30*time.Second)
}

// allStatuses returns every member n's gossip knows, on its ring or off it,
// with its status ("alive", "suspect", "dead", "leaving"). Dead members are
// off the ring, so plain GET /nodes would not list them.
func (c *cluster) allStatuses(n *node) map[string]string {
	resp, err := c.client.Get(n.baseURL() + "/nodes?all=true")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var nodes []nodeResponse
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		return nil
	}
	out := make(map[string]string, len(nodes))
	for _, nr := range nodes {
		out[nr.ID] = nr.Status
	}
	return out
}

// waitAllStatus polls until observer holds id at status, on its ring or off.
func (c *cluster) waitAllStatus(t *testing.T, observer *node, id, status string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for c.allStatuses(observer)[id] != status {
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached status %q on %s: %v", id, status, observer.id, c.allStatuses(observer))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// waitAllAlive polls until every running node holds every running node
// alive. It never re-registers anything.
func (c *cluster) waitAllAlive(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		problems := c.notAlive()
		if len(problems) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("members not alive after %v:\n%s", timeout, strings.Join(problems, "\n"))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// notAlive lists each (observer, member) pair of running nodes where the
// observer does not hold the member alive.
func (c *cluster) notAlive() []string {
	var out []string
	running := c.alive()
	for _, observer := range running {
		statuses := c.allStatuses(observer)
		for _, n := range running {
			if s := statuses[n.id]; s != "alive" {
				out = append(out, observer.id+" sees "+n.id+" as "+s)
			}
		}
	}
	sort.Strings(out)
	return out
}
