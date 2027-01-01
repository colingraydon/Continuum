//go:build e2e

package e2e

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/colingraydon/continuum/tests/harness"
)

var binaryPath string

func TestMain(m *testing.M) {
	os.Exit(harness.RunWithBinary(m, &binaryPath))
}

// nodeResponse mirrors the subset of api.NodeResponse used in assertions.
type nodeResponse struct {
	ID       string            `json:"id"`
	Value    string            `json:"value"`
	Siblings []siblingResponse `json:"siblings"`
}

type siblingResponse struct {
	Value  string            `json:"value"`
	Clocks map[string]uint64 `json:"clocks"`
}

type testNode struct {
	id      string
	addr    string
	baseURL string
	// gossipPort is the node's UDP gossip port; empty for a node built
	// without startNodeWith.
	gossipPort string
	cmd        *exec.Cmd
	// client talks to the node; nil means http.DefaultClient. TLS nodes get
	// one that trusts the test CA.
	client *http.Client
}

func (n *testNode) httpc() *http.Client {
	if n.client != nil {
		return n.client
	}
	return http.DefaultClient
}

// nodePorts reserves an HTTP (TCP) and a gossip (UDP) port for one node and
// releases them for the process to bind. Holding both until both are chosen
// keeps the kernel from handing the same number out twice.
func nodePorts(t *testing.T) (httpPort, gossipPort string) {
	t.Helper()
	ports := harness.New(t)
	httpPort, gossipPort = ports.TCP(), ports.UDP()
	ports.Release()
	return httpPort, gossipPort
}

// startNode starts a Continuum process with the provided extra env vars
// appended to the base config. Callers can override REPLICATION_FACTOR,
// WRITE_QUORUM, READ_QUORUM, etc. The node is stopped on test cleanup.
func startNode(t *testing.T, extraEnv ...string) *testNode {
	t.Helper()
	return startNodeWith(t, nil, extraEnv...)
}

// startNodeWith is startNode, plus TLS when pki is non-nil: the node serves
// HTTPS and dials its peers over it, with a certificate pki issues for
// 127.0.0.1, and the returned node's client trusts pki's CA.
func startNodeWith(t *testing.T, pki *harness.PKI, extraEnv ...string) *testNode {
	t.Helper()
	httpPort, gossipPort := nodePorts(t)
	id := "node-" + httpPort
	addr := "127.0.0.1:" + httpPort

	env := append(os.Environ(),
		"SELF_ID="+id,
		"SELF_ADDRESS="+addr,
		"GOSSIP_PORT="+gossipPort,
		"REPLICATION_FACTOR=1",
		"WRITE_QUORUM=1",
		"READ_QUORUM=1",
		"REPLICA_TIMEOUT_MS=2000",
		// Every test stops its nodes with SIGTERM, and a graceful leave
		// waits this long twice. Keep it short so the suite fits its
		// timeout; TestProcessGracefulLeaveStrictQuorum sets the default
		// back.
		"LEAVE_NOTICE_WAIT_MS=100",
	)
	scheme, client := "http", (*http.Client)(nil)
	if pki != nil {
		cert, key := pki.Issue(t, id, "127.0.0.1")
		env = append(env, "TLS_CERT_FILE="+cert, "TLS_KEY_FILE="+key, "TLS_CA_FILE="+pki.CAFile)
		scheme = "https"
		client = &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pki.Pool}}}
	}
	env = append(env, extraEnv...)

	cmd := exec.Command(binaryPath)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start node %s: %v", id, err)
	}

	n := &testNode{id: id, addr: addr, baseURL: scheme + "://" + addr, gossipPort: gossipPort, cmd: cmd, client: client}

	t.Cleanup(func() {
		cmd.Process.Signal(syscall.SIGTERM)
		cmd.Wait()
	})

	n.waitHealthy(t)
	return n
}

func (n *testNode) waitHealthy(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := n.httpc().Get(n.baseURL + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("node %s never became healthy", n.id)
}

func (n *testNode) registerPeer(t *testing.T, peer *testNode) {
	t.Helper()
	body := fmt.Sprintf(`{"id": %q, "address": %q}`, peer.id, peer.addr)
	resp, err := n.httpc().Post(n.baseURL+"/nodes", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("registerPeer %s -> %s: %v", n.id, peer.id, err)
	}
	resp.Body.Close()
}

func (n *testNode) put(t *testing.T, key, value string) int {
	t.Helper()
	body := fmt.Sprintf(`{"value": %q}`, value)
	req, err := http.NewRequest(http.MethodPut, n.baseURL+"/keys/"+key, strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to build PUT: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpc().Do(req)
	if err != nil {
		t.Fatalf("PUT /keys/%s on %s: %v", key, n.id, err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (n *testNode) get(t *testing.T, key string) (nodeResponse, int) {
	t.Helper()
	resp, err := n.httpc().Get(n.baseURL + "/keys/" + key)
	if err != nil {
		t.Fatalf("GET /keys/%s on %s: %v", key, n.id, err)
	}
	defer resp.Body.Close()
	var nr nodeResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
			t.Fatalf("decode GET response: %v", err)
		}
	}
	return nr, resp.StatusCode
}

// seedWrite writes directly to a node's local store via X-Proxied-From,
// bypassing coordinator fan-out. Used to set up divergent replica state.
func (n *testNode) seedWrite(t *testing.T, key, value, clocksJSON string) {
	t.Helper()
	body := fmt.Sprintf(`{"value": %q, "clocks": %s}`, value, clocksJSON)
	req, err := http.NewRequest(http.MethodPut, n.baseURL+"/keys/"+key, strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to build seedWrite: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Proxied-From", "test")
	resp, err := n.httpc().Do(req)
	if err != nil {
		t.Fatalf("seedWrite on %s: %v", n.id, err)
	}
	resp.Body.Close()
}

func (n *testNode) delete(t *testing.T, key string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodDelete, n.baseURL+"/keys/"+key, strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("failed to build DELETE: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpc().Do(req)
	if err != nil {
		t.Fatalf("DELETE /keys/%s on %s: %v", key, n.id, err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// kill sends SIGKILL to the node and waits for it to exit.
func (n *testNode) kill(t *testing.T) {
	t.Helper()
	if err := n.cmd.Process.Kill(); err != nil {
		t.Logf("kill %s: %v", n.id, err)
	}
	n.cmd.Wait()
}

// mesh registers every node with every other node in the slice.
func mesh(t *testing.T, nodes ...*testNode) {
	t.Helper()
	for _, n := range nodes {
		for _, peer := range nodes {
			if n != peer {
				n.registerPeer(t, peer)
			}
		}
	}
}

// TestProcessSingleNodeHealthy verifies the server starts and reports healthy.
func TestProcessSingleNodeHealthy(t *testing.T) {
	n := startNode(t)

	resp, err := http.Get(n.baseURL + "/health")
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

// TestProcessSingleNodeWriteRead verifies that a value written to a node
// can be read back from the same node.
func TestProcessSingleNodeWriteRead(t *testing.T) {
	n := startNode(t)
	n.registerPeer(t, n) // register self so the ring has a node to route to

	if code := n.put(t, "greeting", "hello"); code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", code)
	}

	nr, code := n.get(t, "greeting")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if nr.Value != "hello" {
		t.Errorf("expected 'hello', got %q", nr.Value)
	}
}

// TestProcessThreeNodeReplication verifies that a quorum write reaches all
// replicas so any node can serve the value immediately after the write.
func TestProcessThreeNodeReplication(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	wq := "WRITE_QUORUM=3" // all nodes ack before write returns
	rq := "READ_QUORUM=1"

	n1 := startNode(t, rf, wq, rq)
	n2 := startNode(t, rf, wq, rq)
	n3 := startNode(t, rf, wq, rq)
	mesh(t, n1, n2, n3)

	if code := n1.put(t, "fruit", "mango"); code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", code)
	}

	// WQ=3 guarantees all nodes ack'd before the write returned, so no sleep needed.
	for _, n := range []*testNode{n1, n2, n3} {
		nr, code := n.get(t, "fruit")
		if code != http.StatusOK {
			t.Errorf("node %s: expected 200, got %d", n.id, code)
			continue
		}
		if nr.Value != "mango" {
			t.Errorf("node %s: expected 'mango', got %q", n.id, nr.Value)
		}
	}
}

// TestProcessQuorumWriteFailure verifies that a write returns 503 when a
// required replica is unreachable and quorum cannot be met.
func TestProcessQuorumWriteFailure(t *testing.T) {
	n := startNode(t, "REPLICATION_FACTOR=2", "WRITE_QUORUM=2")
	n.registerPeer(t, n)
	// Register an unreachable second node to make the ring think RF=2 is possible.
	body := `{"id": "ghost", "address": "127.0.0.1:19999"}`
	resp, err := http.Post(n.baseURL+"/nodes", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("failed to register ghost node: %v", err)
	}
	resp.Body.Close()

	if code := n.put(t, "key", "value"); code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 when quorum unreachable, got %d", code)
	}
}

// TestProcessCrossNodeRead verifies that a read coordinator fans out to other
// replicas and returns a value it does not hold locally. n1 writes with WQ=1
// (value stored only on n1 before returning). n3 reads with RQ=3 (must collect
// responses from all replicas including n1) and merges to return the value.
func TestProcessCrossNodeRead(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	rq := "READ_QUORUM=3"

	n1 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	n2 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	n3 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	mesh(t, n1, n2, n3)

	// WQ=1 means the coordinator returns after writing to itself only.
	// n2 and n3 do not receive the value.
	if code := n1.put(t, "xkey", "cross-node"); code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", code)
	}

	// n3 reads with RQ=3: must collect all 3 responses. Only n1 has the value;
	// the merge picks it as the entry with the highest vector clock.
	nr, code := n3.get(t, "xkey")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if nr.Value != "cross-node" {
		t.Errorf("expected 'cross-node' via cross-node read, got %q", nr.Value)
	}
}

// TestProcessConflictSurfacing verifies that concurrent writes seeded directly
// onto different replicas are returned as siblings on a consistent read, and
// that a subsequent dominating write resolves the conflict.
func TestProcessConflictSurfacing(t *testing.T) {
	rf := "REPLICATION_FACTOR=2"
	rq := "READ_QUORUM=2"

	n1 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	n2 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	mesh(t, n1, n2)

	// Seed concurrent writes: neither clock happens-before the other.
	n1.seedWrite(t, "conflict", "alice", `{"n1": 1}`)
	n2.seedWrite(t, "conflict", "bob", `{"n2": 1}`)

	// RQ=2 forces the coordinator to read from both replicas.
	// Both carry different concurrent clocks, so siblings are surfaced.
	nr, code := n1.get(t, "conflict")
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d", code)
	}
	if len(nr.Siblings) != 2 {
		t.Fatalf("expected 2 siblings, got %d (value=%q)", len(nr.Siblings), nr.Value)
	}
	vals := map[string]bool{}
	for _, s := range nr.Siblings {
		vals[s.Value] = true
	}
	if !vals["alice"] || !vals["bob"] {
		t.Errorf("expected siblings alice and bob, got %v", vals)
	}

	// A write whose clock dominates both siblings resolves the conflict.
	n1.seedWrite(t, "conflict", "resolved", `{"n1": 1, "n2": 1}`)
	n2.seedWrite(t, "conflict", "resolved", `{"n1": 1, "n2": 1}`)

	nr2, code := n1.get(t, "conflict")
	if code != http.StatusOK {
		t.Fatalf("expected 200 after resolution, got %d", code)
	}
	if nr2.Value != "resolved" {
		t.Errorf("expected 'resolved', got %q (siblings=%v)", nr2.Value, nr2.Siblings)
	}
}

// TestProcessNodeFailureMidCluster verifies that the cluster continues to
// serve reads and writes after a node is killed, as long as quorum can still
// be met with the remaining nodes.
func TestProcessNodeFailureMidCluster(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	wq := "WRITE_QUORUM=2"
	rq := "READ_QUORUM=2"

	n1 := startNode(t, rf, wq, rq)
	n2 := startNode(t, rf, wq, rq)
	n3 := startNode(t, rf, wq, rq)
	mesh(t, n1, n2, n3)

	// Verify the cluster is healthy before the failure.
	if code := n1.put(t, "before", "pre-failure"); code != http.StatusNoContent {
		t.Fatalf("pre-failure write: expected 204, got %d", code)
	}

	// Kill n3 hard: no graceful broadcast, peers learn about the failure
	// only when they try to contact it and get connection refused.
	n3.kill(t)

	// Writes should still reach quorum across n1 and n2 (WQ=2 of RF=3).
	if code := n1.put(t, "after", "post-failure"); code != http.StatusNoContent {
		t.Errorf("post-failure write: expected 204, got %d", code)
	}

	// Reads should still reach quorum across n1 and n2 (RQ=2 of RF=3).
	nr, code := n2.get(t, "after")
	if code != http.StatusOK {
		t.Errorf("post-failure read: expected 200, got %d", code)
	}
	if nr.Value != "post-failure" {
		t.Errorf("expected 'post-failure', got %q", nr.Value)
	}
}

// TestProcessDeleteSingleNode verifies that a deleted key returns 404.
func TestProcessDeleteSingleNode(t *testing.T) {
	n := startNode(t)
	n.registerPeer(t, n)

	if code := n.put(t, "fruit", "apple"); code != http.StatusNoContent {
		t.Fatalf("put: expected 204, got %d", code)
	}
	if code := n.delete(t, "fruit"); code != http.StatusNoContent {
		t.Fatalf("delete: expected 204, got %d", code)
	}
	_, code := n.get(t, "fruit")
	if code != http.StatusNotFound {
		t.Errorf("expected 404 after delete, got %d", code)
	}
}

// TestProcessDeleteReplicatedAcrossCluster verifies that a quorum delete fans
// out to all replicas so any node returns 404 after the delete.
func TestProcessDeleteReplicatedAcrossCluster(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	wq := "WRITE_QUORUM=3"
	rq := "READ_QUORUM=1"

	n1 := startNode(t, rf, wq, rq)
	n2 := startNode(t, rf, wq, rq)
	n3 := startNode(t, rf, wq, rq)
	mesh(t, n1, n2, n3)

	if code := n1.put(t, "color", "red"); code != http.StatusNoContent {
		t.Fatalf("put: expected 204, got %d", code)
	}
	if code := n1.delete(t, "color"); code != http.StatusNoContent {
		t.Fatalf("delete: expected 204, got %d", code)
	}

	// WQ=3 guaranteed all nodes acked, so check each node directly.
	for _, n := range []*testNode{n1, n2, n3} {
		_, code := n.get(t, "color")
		if code != http.StatusNotFound {
			t.Errorf("node %s: expected 404, got %d", n.id, code)
		}
	}
}

// TestProcessDeleteTombstoneBeatsStaleWrite verifies that a consistent read
// (RQ=2) picks up the tombstone from one replica over a stale value on another.
func TestProcessDeleteTombstoneBeatsStaleWrite(t *testing.T) {
	rf := "REPLICATION_FACTOR=2"
	rq := "READ_QUORUM=2"

	n1 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	n2 := startNode(t, rf, "WRITE_QUORUM=1", rq)
	mesh(t, n1, n2)

	// Write to n1 only (WQ=1).
	if code := n1.put(t, "ghost", "haunted"); code != http.StatusNoContent {
		t.Fatalf("put: expected 204, got %d", code)
	}

	// Delete via n1 (WQ=1 again): tombstone lands on n1, n2 still has the value.
	if code := n1.delete(t, "ghost"); code != http.StatusNoContent {
		t.Fatalf("delete: expected 204, got %d", code)
	}

	// Consistent read (RQ=2) collects both: tombstone on n1 dominates value on n2.
	_, code := n2.get(t, "ghost")
	if code != http.StatusNotFound {
		t.Errorf("expected 404 (tombstone wins over stale value), got %d", code)
	}
}

// TestProcessHintedHandoffDelivery verifies the full hinted-handoff flow at the
// binary level: when a replica is unreachable during a quorum write a hint is
// buffered, and when the node is later registered via POST /nodes the hint is
// delivered and the recovered node holds the written value.
func TestProcessHintedHandoffDelivery(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	wq := "WRITE_QUORUM=2"
	rq := "READ_QUORUM=1"

	n1 := startNode(t, rf, wq, rq)
	n3 := startNode(t, rf, wq, rq)

	// Register n1 and n3 with each other.
	n1.registerPeer(t, n3)
	n3.registerPeer(t, n1)

	// Register an unreachable ghost node2 with both real nodes so the ring
	// believes RF=3 is achievable. Writes will fan-out to it but get connection
	// refused, causing a hint to be buffered on n1.
	const ghostID = "ghost-node2"
	const ghostAddr = "127.0.0.1:19998"
	for _, n := range []*testNode{n1, n3} {
		body := fmt.Sprintf(`{"id":%q,"address":%q}`, ghostID, ghostAddr)
		resp, err := http.Post(n.baseURL+"/nodes", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("register ghost on %s: %v", n.id, err)
		}
		resp.Body.Close()
	}

	// Write with WQ=2: n1+n3 satisfy quorum; ghost-node2 fails, hint buffered.
	if code := n1.put(t, "hint-key", "hinted"); code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", code)
	}

	// Give the async hint-buffering goroutine time to complete (fires when the
	// failed replica result arrives after quorum was already met).
	time.Sleep(200 * time.Millisecond)

	// Start the real node2 and register it with itself so it can serve reads.
	n2 := startNode(t, rf, wq, rq)
	n2.registerPeer(t, n2)

	// Register the recovered node2 with n1 under the ghost ID: this calls
	// ml.Add(ghostID, n2.addr) → onChange(MemberAlive) → go h.DeliverHints(ghostID, n2.addr).
	body := fmt.Sprintf(`{"id":%q,"address":%q}`, ghostID, n2.addr)
	resp, err := http.Post(n1.baseURL+"/nodes", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("register recovered n2 with n1: %v", err)
	}
	resp.Body.Close()

	// Poll n2 until the hinted value arrives (hint delivery is async).
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		nr, code := n2.get(t, "hint-key")
		if code == http.StatusOK && nr.Value == "hinted" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Error("hinted value was not delivered to recovered node2 within 3 seconds")
}

// TestProcessGracefulShutdown verifies that the server exits cleanly on
// SIGTERM and stops accepting connections after shutdown completes.
func TestProcessGracefulShutdown(t *testing.T) {
	httpPort, gossipPort := nodePorts(t)
	id := "shutdown-node"
	addr := "127.0.0.1:" + httpPort

	cmd := exec.Command(binaryPath)
	cmd.Env = append(os.Environ(),
		"SELF_ID="+id,
		"SELF_ADDRESS="+addr,
		"GOSSIP_PORT="+gossipPort,
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start node: %v", err)
	}

	n := &testNode{id: id, addr: addr, baseURL: "http://" + addr}
	n.waitHealthy(t)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("failed to send SIGTERM: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("expected clean exit after SIGTERM, got: %v", err)
		}
	case <-time.After(10 * time.Second):
		cmd.Process.Kill()
		t.Fatal("process did not exit within 10 seconds after SIGTERM")
	}

	// HTTP should no longer be available.
	resp, err := http.Get(n.baseURL + "/health")
	if err == nil {
		resp.Body.Close()
		t.Error("expected connection refused after shutdown, but got a response")
	}
}

// scanPage fetches one page of GET /keys?prefix= from n as coordinator.
func (n *testNode) scanPage(t *testing.T, prefix, after string, limit int) (keys []string, next string) {
	t.Helper()
	url := fmt.Sprintf("%s/keys?prefix=%s&after=%s&limit=%d", n.baseURL, prefix, after, limit)
	resp, err := n.httpc().Get(url)
	if err != nil {
		t.Fatalf("GET /keys scan on %s: %v", n.id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scan on %s: got %d", n.id, resp.StatusCode)
	}
	var body struct {
		Items []struct {
			Key string `json:"key"`
		} `json:"items"`
		Next string `json:"next"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode scan response: %v", err)
	}
	for _, it := range body.Items {
		keys = append(keys, it.Key)
	}
	return keys, body.Next
}

// scanAll pages through the prefix until the cursor is exhausted.
func (n *testNode) scanAll(t *testing.T, prefix string, limit int) []string {
	t.Helper()
	var all []string
	after := ""
	for {
		keys, next := n.scanPage(t, prefix, after, limit)
		all = append(all, keys...)
		if next == "" {
			return all
		}
		after = next
	}
}

// TestProcessPrefixScan drives the scatter-gather scan end to end: keys
// written through different coordinators, one deleted, then paginated
// GET /keys?prefix= from two different coordinators must agree on the sorted
// live key set.
func TestProcessPrefixScan(t *testing.T) {
	rf := "REPLICATION_FACTOR=3"
	wq := "WRITE_QUORUM=3" // all nodes ack, so scans see every key immediately
	rq := "READ_QUORUM=1"

	n1 := startNode(t, rf, wq, rq)
	n2 := startNode(t, rf, wq, rq)
	n3 := startNode(t, rf, wq, rq)
	mesh(t, n1, n2, n3)

	coordinators := []*testNode{n1, n2, n3}
	for i := 0; i < 6; i++ {
		key := fmt.Sprintf("scan-k%02d", i)
		if code := coordinators[i%3].put(t, key, "v"); code != http.StatusNoContent {
			t.Fatalf("put %s: got %d", key, code)
		}
	}
	if code := coordinators[0].put(t, "unrelated", "v"); code != http.StatusNoContent {
		t.Fatalf("put unrelated: got %d", code)
	}
	if code := n2.delete(t, "scan-k03"); code != http.StatusNoContent {
		t.Fatalf("delete scan-k03: got %d", code)
	}

	want := []string{"scan-k00", "scan-k01", "scan-k02", "scan-k04", "scan-k05"}
	for _, coordinator := range []*testNode{n1, n3} {
		got := coordinator.scanAll(t, "scan-", 2) // small pages exercise the cursor
		if len(got) != len(want) {
			t.Fatalf("scan via %s = %v, want %v", coordinator.id, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("scan via %s = %v, want %v", coordinator.id, got, want)
			}
		}
	}
}
