//go:build e2e

package e2e

import (
	"io"
	"net/http"
	"strings"
	"testing"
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

	resp, err := http.Get(n.baseURL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		"continuum_ring_healthy_nodes 1",
		"continuum_ring_node_count 1",
		`continuum_http_requests_total{method="PUT",path="/keys/",status="204"} 1`,
		"go_goroutines",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics is missing %q", want)
		}
	}
}
