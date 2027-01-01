//go:build e2e

package e2e

import (
	"encoding/json"
	"io"
	"net"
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
		"continuum_ring_healthy_nodes 1\n",
		"continuum_ring_node_count 1\n",
		`continuum_http_requests_total{method="PUT",path="/keys/",status="204"} 1` + "\n",
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics is missing %q", strings.TrimSpace(want))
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

	want := `continuum_hints_pending{node="` + n2.id + `"} 1` + "\n"
	deadline := time.Now().Add(10 * time.Second)
	for {
		body := scrape(t, n1)
		if strings.Contains(body, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics never showed %q", strings.TrimSpace(want))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestProcessMetricsCountDeadMember kills one node of a two-node cluster and
// waits for the survivor to declare it dead. The dead node leaves the ring,
// and the counts used to come from the ring alone, so /health dead_nodes and
// continuum_ring_dead_nodes stayed 0 (#213).
func TestProcessMetricsCountDeadMember(t *testing.T) {
	n1, n2 := startNode(t), startNode(t)
	mesh(t, n1, n2)
	n2.kill(t)

	deadline := time.Now().Add(30 * time.Second)
	for !strings.Contains(scrape(t, n1), "continuum_ring_dead_nodes 1\n") {
		if time.Now().After(deadline) {
			t.Fatalf("/metrics never showed the killed node as dead:\n%s", scrape(t, n1))
		}
		time.Sleep(250 * time.Millisecond)
	}
	if got := healthDeadNodes(t, n1); got != 1 {
		t.Errorf("/health dead_nodes = %d, want 1", got)
	}
}

// healthDeadNodes returns the dead_nodes count from n's /health.
func healthDeadNodes(t *testing.T, n *testNode) int {
	t.Helper()
	resp, err := n.httpc().Get(n.baseURL + "/health")
	if err != nil {
		t.Fatalf("GET /health on %s: %v", n.id, err)
	}
	defer resp.Body.Close()
	var body struct {
		DeadNodes int `json:"dead_nodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	return body.DeadNodes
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

// TestProcessMetricsReportNodeInternals writes, plain and conditional, to a
// persistent node whose memtable flushes on every write, and checks that the
// storage engine's and paxos's series are on /metrics, which proves main
// wires the store, its WAL, the CAS coordinator and the acceptor to the
// node's registry.
func TestProcessMetricsReportNodeInternals(t *testing.T) {
	n := startNode(t, "DATA_DIR="+t.TempDir(), "MEMTABLE_MAX_BYTES=1")
	n.registerPeer(t, n)
	for _, k := range []string{"k1", "k2", "cas?cas=true"} {
		if code := n.put(t, k, "v"); code != http.StatusNoContent {
			t.Fatalf("PUT %s: %d", k, code)
		}
	}

	body := scrape(t, n)

	assertFamilies(t, body,
		"continuum_wal_appends_total",
		"continuum_wal_append_bytes_total",
		"continuum_wal_fsync_duration_seconds",
		"continuum_wal_group_commit_records",
		"continuum_wal_segment_rotations_total",
		"continuum_flush_duration_seconds",
		"continuum_flush_bytes_total",
		"continuum_compaction_duration_seconds",
		"continuum_compaction_tables_in_total",
		"continuum_compaction_tables_out_total",
		"continuum_compaction_tombstones_dropped_total",
		"continuum_store_tables",
		"continuum_paxos_cas_requests_total",
		"continuum_paxos_phase_duration_seconds",
		"continuum_paxos_inflight_rounds_finished_total",
		"continuum_paxos_acceptor_votes_total",
	)
	for _, zero := range []string{
		"continuum_wal_appends_total 0\n",
		"continuum_flush_duration_seconds_count 0\n",
		"continuum_store_tables 0\n",
	} {
		if strings.Contains(body, zero) {
			t.Errorf("/metrics shows %q after durable PUTs", strings.TrimSpace(zero))
		}
	}
	for _, want := range []string{
		`continuum_paxos_cas_requests_total{outcome="committed"} 1` + "\n",
		`continuum_paxos_phase_duration_seconds_count{phase="commit"} 1` + "\n",
		`continuum_paxos_acceptor_votes_total{phase="accept",result="granted"} 1` + "\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics is missing %q after one CAS write", strings.TrimSpace(want))
		}
	}
}

// assertFamilies fails t for each metric family missing from a scrape body.
func assertFamilies(t *testing.T, body string, names ...string) {
	t.Helper()
	for _, name := range names {
		if !strings.Contains(body, "# TYPE "+name+" ") {
			t.Errorf("/metrics is missing the %s family", name)
		}
	}
}

// TestProcessMetricsReportGossip meshes two nodes and sends one of them a
// datagram that is not a gossip message. Its /metrics must count gossip
// traffic both ways and the dropped datagram under reason="parse", which
// proves main wires the transport and the member list to the registry.
func TestProcessMetricsReportGossip(t *testing.T) {
	n1, n2 := startNode(t), startNode(t)
	mesh(t, n1, n2)
	junk, err := net.Dial("udp", "127.0.0.1:"+n1.gossipPort)
	if err != nil {
		t.Fatal(err)
	}
	defer junk.Close()

	var body string
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, _ = junk.Write([]byte("not a gossip message")) // UDP: resend until counted
		body = scrape(t, n1)
		if !zeroOrMissing(body, `continuum_gossip_datagrams_dropped_total{reason="parse"}`) &&
			!zeroOrMissing(body, "continuum_gossip_datagrams_sent_total") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/metrics never counted gossip traffic and a parse drop:\n%s", body)
		}
		time.Sleep(200 * time.Millisecond)
	}

	assertFamilies(t, body,
		"continuum_gossip_datagrams_sent_total",
		"continuum_gossip_datagrams_received_total",
		"continuum_gossip_datagrams_dropped_total",
		"continuum_gossip_suspicions_total",
		"continuum_gossip_suspect_to_dead_total",
		"continuum_gossip_refutations_total",
	)
	if zeroOrMissing(body, "continuum_gossip_datagrams_received_total") {
		t.Error("continuum_gossip_datagrams_received_total is 0 on a meshed node")
	}
}

// zeroOrMissing reports whether a sample series is absent from a scrape body
// or reads 0.
func zeroOrMissing(body, series string) bool {
	return !strings.Contains(body, series+" ") || strings.Contains(body, series+" 0\n")
}
