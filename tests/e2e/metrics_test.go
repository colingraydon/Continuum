//go:build e2e

package e2e

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestProcessMetricsReflectMembershipWithoutStats scrapes a real node's
// /metrics without ever calling GET /stats. The membership gauges used to be
// set only inside /stats, so a node nobody polled reported zero healthy
// nodes; they are now read at scrape time.
func TestProcessMetricsReflectMembershipWithoutStats(t *testing.T) {
	n := startNode(t)
	n.registerPeer(t, n) // the ring now holds one healthy node: self
	if code := n.put(t, "k", "v"); code != http.StatusNoContent {
		t.Fatalf("PUT: %d", code)
	}

	body := scrape(t, n)

	for _, want := range []string{
		"continuum_ring_healthy_nodes 1",
		"continuum_ring_node_count 1",
		`continuum_http_requests_total{method="PUT",path="/keys/",status="204"} 1`,
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics is missing %q", want)
		}
	}
}

// TestProcessMetricsReportPendingHints kills one replica of a two-node RF=2
// cluster and writes at W=1. The coordinator buffers a hint for the dead
// replica, and its /metrics must show it under that node's label.
func TestProcessMetricsReportPendingHints(t *testing.T) {
	env := []string{"REPLICATION_FACTOR=2", "WRITE_QUORUM=1", "READ_QUORUM=1", "REPLICA_TIMEOUT_MS=300"}
	n1, n2 := startNode(t, env...), startNode(t, env...)
	mesh(t, n1, n2)
	n2.kill(t)

	if code := n1.put(t, "hinted", "v"); code != http.StatusNoContent {
		t.Fatalf("W=1 PUT with the peer down: %d, want 204", code)
	}

	want := `continuum_hints_pending{node="` + n2.id + `"} 1`
	deadline := time.Now().Add(10 * time.Second)
	for {
		body := scrape(t, n1)
		if strings.Contains(body, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics never showed %q", want)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// scrape returns n's /metrics body.
func scrape(t *testing.T, n *testNode) string {
	t.Helper()
	resp, err := http.Get(n.baseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// TestProcessMetricsReportAntiEntropy runs a two-node RF=2 cluster on a fast
// sync interval and waits for the anti-entropy series on /metrics, which
// proves main wires the manager to the node's registry.
func TestProcessMetricsReportAntiEntropy(t *testing.T) {
	env := []string{"REPLICATION_FACTOR=2", "WRITE_QUORUM=2", "READ_QUORUM=1", "SYNC_INTERVAL_MS=200"}
	n1, n2 := startNode(t, env...), startNode(t, env...)
	mesh(t, n1, n2)

	want := `continuum_antientropy_vnode_syncs_total{result="in_sync"}`
	deadline := time.Now().Add(15 * time.Second)
	for !strings.Contains(scrape(t, n1), want) {
		if time.Now().After(deadline) {
			t.Fatalf("/metrics never showed %s", want)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
