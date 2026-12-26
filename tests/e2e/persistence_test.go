//go:build e2e

package e2e

import (
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/colingraydon/continuum/tests/harness"
)

// startPersistentNode launches a node with a fixed SELF_ID and DATA_DIR.
// Unlike startNode, the caller controls the identity so a follow-up start
// can reuse the same data dir without tripping the identity check.
func startPersistentNode(t *testing.T, selfID, dataDir string) *testNode {
	t.Helper()
	httpPort, gossipPort := nodePorts(t)
	addr := "127.0.0.1:" + httpPort

	env := append(os.Environ(),
		"SELF_ID="+selfID,
		"SELF_ADDRESS="+addr,
		"GOSSIP_PORT="+gossipPort,
		"REPLICATION_FACTOR=1",
		"WRITE_QUORUM=1",
		"READ_QUORUM=1",
		"REPLICA_TIMEOUT_MS=2000",
		"DATA_DIR="+dataDir,
	)

	cmd := exec.Command(binaryPath)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start node %s: %v", selfID, err)
	}

	n := &testNode{id: selfID, addr: addr, baseURL: "http://" + addr, cmd: cmd}
	t.Cleanup(func() {
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	})
	n.waitHealthy(t)
	return n
}

// stopGracefully sends SIGTERM and waits for the process to exit so the
// node's shutdown path (PushKeysToSuccessors, DeliverPendingHints, drain, finalize)
// runs to completion.
func stopGracefully(t *testing.T, n *testNode) {
	t.Helper()
	if err := n.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM %s: %v", n.id, err)
	}
	if err := n.cmd.Wait(); err != nil {
		// Exit status from SIGTERM is non-zero on some platforms; only fail
		// if the process clearly crashed.
		if _, ok := err.(*exec.ExitError); !ok {
			t.Fatalf("wait %s: %v", n.id, err)
		}
	}
}

func TestPersistence_SingleNodeSurvivesRestart(t *testing.T) {
	dataDir := t.TempDir()
	selfID := "persist-node"

	n := startPersistentNode(t, selfID, dataDir)
	if code := n.put(t, "alpha", "one"); code != http.StatusNoContent {
		t.Fatalf("put alpha: status %d", code)
	}
	if code := n.put(t, "beta", "two"); code != http.StatusNoContent {
		t.Fatalf("put beta: status %d", code)
	}
	if code := n.put(t, "gamma", "three"); code != http.StatusNoContent {
		t.Fatalf("put gamma: status %d", code)
	}
	if code := n.delete(t, "beta"); code != http.StatusNoContent {
		t.Fatalf("delete beta: status %d", code)
	}

	stopGracefully(t, n)

	n2 := startPersistentNode(t, selfID, dataDir)
	if nr, code := n2.get(t, "alpha"); code != http.StatusOK || nr.Value != "one" {
		t.Fatalf("alpha after restart: code=%d value=%q", code, nr.Value)
	}
	if nr, code := n2.get(t, "gamma"); code != http.StatusOK || nr.Value != "three" {
		t.Fatalf("gamma after restart: code=%d value=%q", code, nr.Value)
	}
	// beta was tombstoned — GET should return 404.
	if _, code := n2.get(t, "beta"); code != http.StatusNotFound {
		t.Fatalf("beta after restart: code=%d, want 404", code)
	}
}

func TestPersistence_RecoversFromWALOnlyAfterCrash(t *testing.T) {
	// SIGKILL skips graceful shutdown, so only the WAL (fsynced on every
	// write) carries the state, and meta.json holds only the alive
	// heartbeat. This node has never shut down cleanly. The downtime gate
	// used to treat that as an unbounded outage and wipe the data; it now
	// measures from the heartbeat, so recovery rebuilds the store from the WAL.
	dataDir := t.TempDir()
	selfID := "crash-node"

	n := startPersistentNode(t, selfID, dataDir)
	if code := n.put(t, "k", "before-crash"); code != http.StatusNoContent {
		t.Fatalf("put: status %d", code)
	}
	waitAliveHeartbeat(t, dataDir)
	crash(t, n)

	n2 := startPersistentNode(t, selfID, dataDir)
	if nr, code := n2.get(t, "k"); code != http.StatusOK || nr.Value != "before-crash" {
		t.Fatalf("k after crash restart: code=%d value=%q, want 200 before-crash", code, nr.Value)
	}
}

// A node that ran longer than the GC window since its last clean shutdown and
// then crashed was only down for a moment. It must keep its data. Before the
// heartbeat, the gate measured from the clean shutdown and wiped it.
func TestPersistence_CrashLongAfterCleanShutdownKeepsData(t *testing.T) {
	dataDir := t.TempDir()
	selfID := "long-run-node"

	n := startPersistentNode(t, selfID, dataDir)
	if code := n.put(t, "k", "v1"); code != http.StatusNoContent {
		t.Fatalf("put: status %d", code)
	}
	stopGracefully(t, n)

	n2 := startPersistentNode(t, selfID, dataDir)
	if code := n2.put(t, "k2", "v2"); code != http.StatusNoContent {
		t.Fatalf("put k2: status %d", code)
	}
	crash(t, n2)

	// Make the clean shutdown 25h old, so the run that just crashed lasted
	// longer than the 24h GC window. Its heartbeat stays recent.
	backdate(t, dataDir, "last_clean_shutdown")

	n3 := startPersistentNode(t, selfID, dataDir)
	for key, want := range map[string]string{"k": "v1", "k2": "v2"} {
		if nr, code := n3.get(t, key); code != http.StatusOK || nr.Value != want {
			t.Fatalf("%s after crash restart: code=%d value=%q, want 200 %q", key, code, nr.Value, want)
		}
	}
}

// The gate still fails closed: a node that was really down longer than the
// GC window discards its data and re-bootstraps rather than risk resurrecting
// deleted keys.
func TestPersistence_LongOutageDiscardsData(t *testing.T) {
	dataDir := t.TempDir()
	selfID := "long-outage-node"

	n := startPersistentNode(t, selfID, dataDir)
	if code := n.put(t, "k", "before-outage"); code != http.StatusNoContent {
		t.Fatalf("put: status %d", code)
	}
	waitAliveHeartbeat(t, dataDir)
	crash(t, n)

	// The node was last alive 25h ago: past the 24h GC window.
	backdate(t, dataDir, "last_alive", "last_clean_shutdown")

	// The node rejoins as bootstrapping (its store can no longer vouch for
	// its replica ranges — finding #10) and, having no peers to repair from,
	// serves 503 until the standalone grace period expires. After that, GET
	// on a never-stored key returns 200 with an empty value (see
	// writeKeyResponse case 0), so we assert on the value rather than status.
	n2 := startPersistentNode(t, selfID, dataDir)
	deadline := time.Now().Add(20 * time.Second)
	for {
		nr, code := n2.get(t, "k")
		if code == http.StatusOK {
			if nr.Value != "" {
				t.Fatalf("node down past the GC window should re-bootstrap empty; got value=%q", nr.Value)
			}
			return
		}
		if code != http.StatusServiceUnavailable {
			t.Fatalf("unexpected status %d during bootstrapping window", code)
		}
		if time.Now().After(deadline) {
			t.Fatal("node never exited the standalone bootstrapping grace period")
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// crash SIGKILLs the node: no graceful shutdown and no finalize.
func crash(t *testing.T, n *testNode) {
	t.Helper()
	if err := n.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL %s: %v", n.id, err)
	}
	_ = n.cmd.Wait()
}

// waitAliveHeartbeat waits until meta.json records last_alive. The node
// writes it before serving, so this normally returns at once.
func waitAliveHeartbeat(t *testing.T, dataDir string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		m, ok, err := harness.ReadMeta(dataDir)
		if err != nil {
			t.Fatalf("read meta: %v", err)
		}
		if ok && m["last_alive"] != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("meta.json never recorded last_alive")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// backdate makes the named meta.json timestamps read as 25h old, past the
// 24h GC window, while the node is down.
func backdate(t *testing.T, dataDir string, fields ...string) {
	t.Helper()
	if err := harness.BackdateMeta(dataDir, 25*time.Hour, fields...); err != nil {
		t.Fatalf("backdate meta: %v", err)
	}
}

// TestPersistence_HealthReportsMode checks that /health tells a memory-only
// node apart from a persistent one, so the mode is visible to monitoring and
// not only in the startup log.
func TestPersistence_HealthReportsMode(t *testing.T) {
	for _, tc := range []struct {
		name string
		node *testNode
		want bool
	}{
		{"memory-only", startNode(t), false},
		{"persistent", startPersistentNode(t, "health-node", t.TempDir()), true},
	} {
		resp, err := http.Get(tc.node.baseURL + "/health")
		if err != nil {
			t.Fatalf("%s: health: %v", tc.name, err)
		}
		var body struct {
			Persistent *bool `json:"persistent"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil || body.Persistent == nil {
			t.Fatalf("%s: decode health (persistent=%v): %v", tc.name, body.Persistent, err)
		}
		if *body.Persistent != tc.want {
			t.Errorf("%s: persistent = %v, want %v", tc.name, *body.Persistent, tc.want)
		}
	}
}
