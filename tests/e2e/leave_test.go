//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// meshGossip registers every node with every other, gossip address
// included, so UDP gossip reaches each node's own port. Plain mesh leaves the
// gossip address out, and on one host every node then gossips to its own
// port.
func meshGossip(t *testing.T, nodes ...*testNode) {
	t.Helper()
	for _, n := range nodes {
		for _, peer := range nodes {
			if n == peer {
				continue
			}
			body := fmt.Sprintf(`{"id":%q,"address":%q,"gossip_address":"127.0.0.1:%s"}`, peer.id, peer.addr, peer.gossipPort)
			resp, err := n.httpc().Post(n.baseURL+"/nodes", "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatalf("register %s -> %s: %v", peer.id, n.id, err)
			}
			resp.Body.Close()
		}
	}
}

// memberStatus returns id's status in observer's GET /nodes?all=true, or ""
// when it is not listed or the request fails.
func (n *testNode) memberStatus(id string) string {
	resp, err := n.httpc().Get(n.baseURL + "/nodes?all=true")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var nodes []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		return ""
	}
	for _, nr := range nodes {
		if nr.ID == id {
			return nr.Status
		}
	}
	return ""
}

// statusTrail records each change in a polled status.
type statusTrail struct {
	mu    sync.Mutex
	trail []string
}

// watch polls probe until stop closes; "" means no answer and is skipped.
func (s *statusTrail) watch(probe func() string, stop <-chan struct{}, done *sync.WaitGroup) {
	defer done.Done()
	for {
		select {
		case <-stop:
			return
		default:
		}
		if st := probe(); st != "" {
			s.mu.Lock()
			if len(s.trail) == 0 || s.trail[len(s.trail)-1] != st {
				s.trail = append(s.trail, st)
			}
			s.mu.Unlock()
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *statusTrail) get() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.trail...)
}

// strictClient writes and reads back keys through one node until stop
// closes, with the cluster's default quorums (W=R=RF here), and records
// every failure.
func strictClient(n *testNode, prefix string, stop <-chan struct{}, done *sync.WaitGroup, fail func(string)) {
	defer done.Done()
	for i := 0; ; i++ {
		select {
		case <-stop:
			return
		default:
		}
		key, value := fmt.Sprintf("%s-%03d", prefix, i%50), fmt.Sprintf("v%d", i)
		if f := strictStep(n, key, value); f != "" {
			fail(f)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// strictStep writes value to key through n and reads it back, and returns
// what went wrong, or "". It does not fail the test itself: it runs off the
// test goroutine.
func strictStep(n *testNode, key, value string) string {
	req, err := http.NewRequest(http.MethodPut, n.baseURL+"/keys/"+key, strings.NewReader(fmt.Sprintf(`{"value":%q}`, value)))
	if err != nil {
		return err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.httpc().Do(req)
	if err != nil {
		return fmt.Sprintf("PUT %s via %s: %v", key, n.id, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Sprintf("PUT %s via %s: %d", key, n.id, resp.StatusCode)
	}
	resp, err = n.httpc().Get(n.baseURL + "/keys/" + key)
	if err != nil {
		return fmt.Sprintf("GET %s via %s: %v", key, n.id, err)
	}
	defer resp.Body.Close()
	var nr nodeResponse
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&nr) != nil || nr.Value != value || len(nr.Siblings) > 0 {
		return fmt.Sprintf("GET %s via %s: code=%d value=%q siblings=%d, want %q", key, n.id, resp.StatusCode, nr.Value, len(nr.Siblings), value)
	}
	return ""
}

// TestProcessGracefulLeaveStrictQuorum shuts one node of three down with
// SIGTERM while clients write and read at W=R=RF=3 through the other two.
// The leaving node must show as leaving, then dead, in its peers' GET /nodes,
// report "leaving" on its own GET /health, and no client request may fail
// (#191).
func TestProcessGracefulLeaveStrictQuorum(t *testing.T) {
	env := []string{"REPLICATION_FACTOR=3", "WRITE_QUORUM=3", "READ_QUORUM=3", "REPLICA_TIMEOUT_MS=1000", "LEAVE_NOTICE_WAIT_MS=2000"}
	n1, n2, n3 := startNode(t, env...), startNode(t, env...), startNode(t, env...)
	meshGossip(t, n1, n2, n3)
	for i := 0; i < 500; i++ {
		n3.seedWrite(t, fmt.Sprintf("seed-%03d", i), "seeded", `{"seeder":1}`)
	}

	var mu sync.Mutex
	var failures []string
	fail := func(f string) {
		mu.Lock()
		failures = append(failures, f)
		mu.Unlock()
	}
	stop := make(chan struct{})
	var clients, watchers sync.WaitGroup
	clients.Add(2)
	go strictClient(n1, "a", stop, &clients, fail)
	go strictClient(n2, "b", stop, &clients, fail)
	var trail, selfHealth statusTrail
	watchers.Add(2)
	go trail.watch(func() string { return n1.memberStatus(n3.id) }, stop, &watchers)
	go selfHealth.watch(func() string { return healthStatus(n3) }, stop, &watchers)
	time.Sleep(time.Second)

	if err := n3.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM %s: %v", n3.id, err)
	}
	if err := n3.cmd.Wait(); err != nil {
		t.Errorf("%s exit after SIGTERM: %v", n3.id, err)
	}
	time.Sleep(time.Second)
	close(stop)
	clients.Wait()
	watchers.Wait()

	if got := strings.Join(trail.get(), ","); got != "alive,leaving,dead" {
		t.Errorf("%s status on %s went %q, want alive,leaving,dead", n3.id, n1.id, got)
	}
	if got := strings.Join(selfHealth.get(), ","); !strings.HasPrefix(got, "ok,leaving") {
		t.Errorf("%s GET /health status went %q, want ok then leaving", n3.id, got)
	}
	for i, f := range failures {
		if i == 10 {
			t.Errorf("... and %d more", len(failures)-10)
			break
		}
		t.Error(f)
	}
	// The keys only n3 held were pushed before it left.
	if nr, code := n1.get(t, "seed-042"); code != http.StatusOK || nr.Value != "seeded" {
		t.Errorf("seed-042 after the leave: code=%d value=%q, want seeded", code, nr.Value)
	}
}

// healthStatus returns the status field of n's GET /health, or "" when the
// request fails.
func healthStatus(n *testNode) string {
	resp, err := n.httpc().Get(n.baseURL + "/health")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var body struct {
		Status string `json:"status"`
	}
	if json.NewDecoder(resp.Body).Decode(&body) != nil {
		return ""
	}
	return body.Status
}
