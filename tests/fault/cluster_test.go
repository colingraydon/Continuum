//go:build fault

package fault

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/colingraydon/continuum/tests/harness"
)

var binaryPath string

func TestMain(m *testing.M) {
	os.Exit(harness.RunWithBinary(m, &binaryPath))
}

// clusterConfig parameterizes a fault-injection cluster. Zero values take the
// defaults noted per field.
type clusterConfig struct {
	nodes             int // default 3
	replicationFactor int // default 3
	writeQuorum       int // default 2
	readQuorum        int // default 2
	replicaTimeoutMS  int // default 750
	syncIntervalMS    int // default 2000 (fast anti-entropy so tests converge quickly)
	hintDeliveryMS    int // default 1000 (fast hint-delivery sweep so tests observe it)
	memtableMaxBytes  int // default 8192 (tiny, to force flush/compaction churn under load)
	// dcs assigns a data center to each node by index (SELF_DC); nil leaves
	// every node unlabeled, the single-DC shape the other scenarios use.
	dcs []string
	// dcReplication becomes REPLICATION_FACTOR_BY_DC on every node. When set
	// it replaces replicationFactor with its sum, as main.go does.
	dcReplication map[string]int
	// unsetQuorums leaves WRITE_QUORUM and READ_QUORUM out of the node env,
	// so the process picks its own default (local_quorum on a multi-DC node)
	// instead of the numeric quorums above.
	unsetQuorums bool
}

// dcOf returns the configured data center for the node at index i.
func (c clusterConfig) dcOf(i int) string {
	if i < len(c.dcs) {
		return c.dcs[i]
	}
	return ""
}

// dcReplicationEnv renders dcReplication as the REPLICATION_FACTOR_BY_DC
// value, with DCs in a stable order so the env string is deterministic.
func (c clusterConfig) dcReplicationEnv() string {
	names := make([]string, 0, len(c.dcReplication))
	for dc := range c.dcReplication {
		names = append(names, dc)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, dc := range names {
		parts = append(parts, fmt.Sprintf("%s:%d", dc, c.dcReplication[dc]))
	}
	return strings.Join(parts, ",")
}

func (c clusterConfig) withDefaults() clusterConfig {
	if c.nodes == 0 {
		c.nodes = 3
	}
	if len(c.dcReplication) > 0 {
		total := 0
		for _, n := range c.dcReplication {
			total += n
		}
		c.replicationFactor = total
	}
	if c.replicationFactor == 0 {
		c.replicationFactor = 3
	}
	// Majority of the effective RF: 2 at the default RF 3, 4 for a 3+3 two-DC
	// table. Sizing it here keeps the cluster-wide quorum genuinely
	// cluster-wide, so taking a whole DC down can be seen to break it.
	if c.writeQuorum == 0 {
		c.writeQuorum = c.replicationFactor/2 + 1
	}
	if c.readQuorum == 0 {
		c.readQuorum = c.replicationFactor/2 + 1
	}
	if c.replicaTimeoutMS == 0 {
		c.replicaTimeoutMS = 750
	}
	if c.syncIntervalMS == 0 {
		c.syncIntervalMS = 2000
	}
	if c.hintDeliveryMS == 0 {
		c.hintDeliveryMS = 1000
	}
	if c.memtableMaxBytes == 0 {
		c.memtableMaxBytes = 8192
	}
	return c
}

// node is one Continuum process plus the proxies its peers reach it through
// and the persistent state that survives restarts (identity, ports, DATA_DIR).
type node struct {
	id         string
	dc         string // SELF_DC; "" in single-DC runs
	dataDir    string
	bindPort   string // real HTTP listener; harness talks to this directly
	gossipPort string // real UDP listener
	httpProxy  *tcpProxy
	udpProxy   *udpProxy
	extraEnv   []string // appended to the process env on every start

	mu      sync.Mutex
	cmd     *exec.Cmd
	running bool
	paused  bool
}

func (n *node) baseURL() string        { return "http://127.0.0.1:" + n.bindPort }
func (n *node) advertisedAddr() string { return n.httpProxy.Addr() }

func (n *node) isRunning() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.running && !n.paused
}

type cluster struct {
	t      *testing.T
	cfg    clusterConfig
	nodes  []*node
	client *http.Client
}

// newCluster starts cfg.nodes Continuum processes behind fault proxies,
// fully meshes their membership (with gossip addresses, so gossip keeps
// membership fresh from then on), and waits until every node sees the whole
// ring.
func newCluster(t *testing.T, cfg clusterConfig) *cluster {
	t.Helper()
	cfg = cfg.withDefaults()
	c := &cluster{t: t, cfg: cfg, client: &http.Client{Timeout: 3 * time.Second}}

	// Proxies are created while the reservations are held, so their own :0
	// binds cannot land on a port promised to a node.
	ports := harness.New(t)
	for i := 0; i < cfg.nodes; i++ {
		c.nodes = append(c.nodes, c.newNode(ports, i))
	}
	ports.Release()
	t.Cleanup(func() {
		for _, n := range c.nodes {
			c.killQuiet(n)
		}
	})
	for _, n := range c.nodes {
		c.start(n)
	}
	for _, n := range c.nodes {
		c.waitHealthy(n)
	}
	c.mesh()
	c.waitFullRing(30 * time.Second)
	return c
}

// newNode builds the node at index i, with ports from ports and its fault
// proxies, without starting it.
func (c *cluster) newNode(ports *harness.Reserver, i int) *node {
	bindPort := ports.TCP()
	gossipPort := ports.UDP()
	return &node{
		id:         fmt.Sprintf("node%d", i+1),
		dc:         c.cfg.dcOf(i),
		dataDir:    c.t.TempDir(),
		bindPort:   bindPort,
		gossipPort: gossipPort,
		httpProxy:  newTCPProxy(c.t, "127.0.0.1:"+bindPort),
		udpProxy:   newUDPProxy(c.t, "127.0.0.1:"+gossipPort),
	}
}

// addNode builds one more node with the next index and appends it to the
// cluster without starting it or meshing it, so a test can start it with
// extraEnv (SEED_NODES, say) and watch it join on its own.
func (c *cluster) addNode(extraEnv ...string) *node {
	c.t.Helper()
	ports := harness.New(c.t)
	n := c.newNode(ports, len(c.nodes))
	ports.Release()
	n.extraEnv = extraEnv
	c.nodes = append(c.nodes, n)
	return n
}

func (c *cluster) start(n *node) {
	c.t.Helper()
	env := append(os.Environ(),
		"SELF_ID="+n.id,
		"SELF_ADDRESS="+n.advertisedAddr(),
		"HTTP_BIND_PORT="+n.bindPort,
		"GOSSIP_PORT="+n.gossipPort,
		"GOSSIP_ADVERTISE_ADDR="+n.udpProxy.Addr(),
		"DATA_DIR="+n.dataDir,
		// Few vnodes: anti-entropy round-robins one primary vnode per round,
		// so a full keyspace pass takes vnodes x interval. 8 vnodes at a 2s
		// interval is a 16s pass; the default 150 would take 5 minutes even
		// at test cadence.
		"REPLICAS=8",
		fmt.Sprintf("REPLICATION_FACTOR=%d", c.cfg.replicationFactor),
		fmt.Sprintf("REPLICA_TIMEOUT_MS=%d", c.cfg.replicaTimeoutMS),
		fmt.Sprintf("SYNC_INTERVAL_MS=%d", c.cfg.syncIntervalMS),
		fmt.Sprintf("HINT_DELIVERY_INTERVAL_MS=%d", c.cfg.hintDeliveryMS),
		fmt.Sprintf("MEMTABLE_MAX_BYTES=%d", c.cfg.memtableMaxBytes),
	)
	if !c.cfg.unsetQuorums {
		env = append(env,
			fmt.Sprintf("WRITE_QUORUM=%d", c.cfg.writeQuorum),
			fmt.Sprintf("READ_QUORUM=%d", c.cfg.readQuorum),
		)
	}
	// Multi-DC runs label the node and install the per-DC replica table, the
	// same two variables an operator sets; single-DC runs leave both unset so
	// the process takes the cluster-wide path unchanged.
	if n.dc != "" {
		env = append(env, "SELF_DC="+n.dc)
	}
	if len(c.cfg.dcReplication) > 0 {
		env = append(env, "REPLICATION_FACTOR_BY_DC="+c.cfg.dcReplicationEnv())
	}
	env = append(env, n.extraEnv...)
	cmd := exec.Command(binaryPath)
	cmd.Env = env
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		c.t.Fatalf("start %s: %v", n.id, err)
	}
	n.mu.Lock()
	n.cmd = cmd
	n.running = true
	n.paused = false
	n.mu.Unlock()
}

func (c *cluster) waitHealthy(n *node) {
	c.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := c.client.Get(n.baseURL() + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.t.Fatalf("%s never became healthy", n.id)
}

// mesh registers every running node with every other, including gossip
// addresses so UDP gossip flows through the fault proxies afterwards.
func (c *cluster) mesh() {
	for _, a := range c.nodes {
		for _, b := range c.nodes {
			if a != b && a.isRunning() && b.isRunning() {
				c.register(a, b)
			}
		}
	}
}

// register tells a about b.
func (c *cluster) register(a, b *node) {
	body := fmt.Sprintf(`{"id":%q,"address":%q,"gossip_address":%q}`,
		b.id, b.advertisedAddr(), b.udpProxy.Addr())
	resp, err := c.client.Post(a.baseURL()+"/nodes", "application/json", strings.NewReader(body))
	if err != nil {
		c.t.Logf("register %s -> %s: %v", b.id, a.id, err)
		return
	}
	resp.Body.Close()
}

// ringIDs returns the node IDs currently in n's ring.
func (c *cluster) ringIDs(n *node) map[string]bool {
	resp, err := c.client.Get(n.baseURL() + "/nodes")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var nodes []nodeResponse
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		return nil
	}
	ids := make(map[string]bool, len(nodes))
	for _, nr := range nodes {
		ids[nr.ID] = true
	}
	return ids
}

// waitFullRing waits until every running node's ring contains every running
// node, re-registering missing members along the way. Re-registration matters
// after a restart: a rejoining node's heartbeat restarts at zero, so peers
// that remember its old (higher) heartbeat ignore its gossip until it catches
// up; a fresh POST /nodes resets the stored entry.
func (c *cluster) waitFullRing(timeout time.Duration) {
	c.t.Helper()
	c.waitRing(timeout, true)
}

// waitFullRingNoRemesh is waitFullRing without the re-registration: it only
// watches. A test that asks whether gossip repairs membership on its own
// uses it, since a POST /nodes would do the repair for it.
func (c *cluster) waitFullRingNoRemesh(timeout time.Duration) {
	c.t.Helper()
	c.waitRing(timeout, false)
}

func (c *cluster) waitRing(timeout time.Duration, remesh bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if c.fullRingOnce(remesh) {
			return
		}
		if time.Now().After(deadline) {
			for _, n := range c.nodes {
				if n.isRunning() {
					c.t.Logf("%s ring: %v", n.id, c.ringIDs(n))
				}
			}
			c.t.Fatalf("cluster did not converge to a full ring within %v", timeout)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// fullRingOnce reports whether every running node's ring holds every
// running node. With remesh it registers each missing member as it goes.
func (c *cluster) fullRingOnce(remesh bool) bool {
	ok := true
	for _, a := range c.alive() {
		if !c.ringHoldsAll(a, remesh) {
			ok = false
		}
	}
	return ok
}

// ringHoldsAll reports whether a's ring holds every running node. With
// remesh it registers each missing one with a.
func (c *cluster) ringHoldsAll(a *node, remesh bool) bool {
	ok := true
	ids := c.ringIDs(a)
	for _, b := range c.alive() {
		if ids[b.id] {
			continue
		}
		ok = false
		if remesh && a != b {
			c.register(a, b)
		}
	}
	return ok
}

// --- fault operations -------------------------------------------------------

// kill SIGKILLs the node: no graceful shutdown, no push-on-leave, no final
// meta.json. The node's alive heartbeat is on record, so a plain restart
// recovers its data from disk. Call outlastGCWindow before the restart to
// make it come back wiped instead.
func (c *cluster) kill(n *node) {
	c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running {
		return
	}
	_ = n.cmd.Process.Kill()
	_ = n.cmd.Wait()
	n.running = false
	n.paused = false
}

// outlastGCWindow backdates a stopped node's meta.json so it reads as last
// alive 25h ago, past the 24h tombstone GC window. The downtime gate then
// discards its data on restart and it rejoins as bootstrapping: the
// long-outage path, compressed into a test.
func (c *cluster) outlastGCWindow(n *node) {
	c.t.Helper()
	if err := harness.BackdateMeta(n.dataDir, 25*time.Hour, "last_alive", "last_clean_shutdown"); err != nil {
		c.t.Fatalf("backdate meta for %s: %v", n.id, err)
	}
}

func (c *cluster) killQuiet(n *node) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.running {
		return
	}
	if n.paused {
		_ = n.cmd.Process.Signal(syscall.SIGCONT)
	}
	_ = n.cmd.Process.Kill()
	_ = n.cmd.Wait()
	n.running = false
	n.paused = false
}

// shutdown SIGTERMs the node and waits for its graceful exit (push-on-leave,
// hint flush, WAL finalize, meta.json).
func (c *cluster) shutdown(n *node) {
	c.t.Helper()
	n.mu.Lock()
	cmd := n.cmd
	n.mu.Unlock()
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		c.t.Fatalf("SIGTERM %s: %v", n.id, err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(45 * time.Second):
		c.t.Fatalf("%s did not exit within 45s of SIGTERM", n.id)
	}
	n.mu.Lock()
	n.running = false
	n.mu.Unlock()
}

// pause SIGSTOPs the process: it stays alive but is completely unresponsive,
// simulating a hung node. Connections reach the kernel backlog and time out
// instead of being refused.
func (c *cluster) pause(n *node) {
	c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		c.t.Fatalf("SIGSTOP %s: %v", n.id, err)
	}
	n.paused = true
}

func (c *cluster) resume(n *node) {
	c.t.Helper()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		c.t.Fatalf("SIGCONT %s: %v", n.id, err)
	}
	n.paused = false
}

// restart brings a stopped node back with the same identity, ports, proxies,
// and DATA_DIR, then re-meshes membership until every node sees the full ring.
func (c *cluster) restart(n *node) {
	c.t.Helper()
	c.start(n)
	c.waitHealthy(n)
	c.waitFullRing(60 * time.Second)
}

// isolate blackholes all inbound traffic to n (HTTP and gossip). n's own
// outbound traffic still flows: this is an asymmetric partition.
func (c *cluster) isolate(n *node) {
	n.httpProxy.Blackhole()
	n.udpProxy.Blackhole()
}

func (c *cluster) heal(n *node) {
	n.httpProxy.Heal()
	n.udpProxy.Heal()
}

// --- client helpers ---------------------------------------------------------

// nodeResponse mirrors the subset of api.NodeResponse the harness asserts on.
type nodeResponse struct {
	ID       string            `json:"id"`
	Status   string            `json:"status"`
	Value    string            `json:"value"`
	Clocks   map[string]uint64 `json:"clocks"`
	Deleted  bool              `json:"deleted"`
	Siblings []siblingResponse `json:"siblings"`
}

type siblingResponse struct {
	Value   string            `json:"value"`
	Clocks  map[string]uint64 `json:"clocks"`
	Deleted bool              `json:"deleted"`
}

func (c *cluster) alive() []*node {
	var out []*node
	for _, n := range c.nodes {
		if n.isRunning() {
			out = append(out, n)
		}
	}
	return out
}

func (c *cluster) get(n *node, key string) (nodeResponse, int, error) {
	return c.getURL(n.baseURL() + "/keys/" + key)
}

// getURL GETs a key URL and decodes a 200 body.
func (c *cluster) getURL(u string) (nodeResponse, int, error) {
	resp, err := c.client.Get(u)
	if err != nil {
		return nodeResponse{}, 0, err
	}
	defer resp.Body.Close()
	var nr nodeResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
			return nodeResponse{}, resp.StatusCode, err
		}
	}
	return nr, resp.StatusCode, nil
}

func (c *cluster) put(n *node, key, value string, clocks map[string]uint64) (int, error) {
	payload := struct {
		Value  string            `json:"value"`
		Clocks map[string]uint64 `json:"clocks,omitempty"`
	}{Value: value, Clocks: clocks}
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPut, n.baseURL()+"/keys/"+key, strings.NewReader(string(body)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// getSerial reads key through n as coordinator at ?consistency=serial: a
// linearizable read served by the paxos prepare phase. The second return
// value is the merged clock from the X-Session-Clock response header — the
// context a client sends back to chain a CAS write off this read.
func (c *cluster) getSerial(n *node, key string) (nodeResponse, map[string]uint64, int, error) {
	resp, err := c.client.Get(n.baseURL() + "/keys/" + key + "?consistency=serial")
	if err != nil {
		return nodeResponse{}, nil, 0, err
	}
	defer resp.Body.Close()
	var sessionClock map[string]uint64
	if raw := resp.Header.Get("X-Session-Clock"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &sessionClock); err != nil {
			return nodeResponse{}, nil, resp.StatusCode, err
		}
	}
	var nr nodeResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
			return nodeResponse{}, nil, resp.StatusCode, err
		}
	}
	return nr, sessionClock, resp.StatusCode, nil
}

// casPut issues a conditional write (?cas=true) through n as coordinator.
// clocks is the precondition context; nil means "expect no current value".
func (c *cluster) casPut(n *node, key, value string, clocks map[string]uint64) (int, error) {
	payload := struct {
		Value  string            `json:"value"`
		Clocks map[string]uint64 `json:"clocks,omitempty"`
	}{Value: value, Clocks: clocks}
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequest(http.MethodPut, n.baseURL()+"/keys/"+key+"?cas=true", strings.NewReader(string(body)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// putConsistency is put with a per-request ?consistency= level.
func (c *cluster) putConsistency(n *node, key, value, consistency string) (int, error) {
	body, err := json.Marshal(struct {
		Value string `json:"value"`
	}{Value: value})
	if err != nil {
		return 0, err
	}
	url := n.baseURL() + "/keys/" + key + "?consistency=" + consistency
	req, err := http.NewRequest(http.MethodPut, url, strings.NewReader(string(body)))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// memberStatus returns id's gossip status ("alive", "suspect", "dead") as seen
// by n, or "" when n does not list it.
func (c *cluster) memberStatus(n *node, id string) string {
	resp, err := c.client.Get(n.baseURL() + "/nodes")
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var nodes []nodeResponse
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

// waitMemberStatus polls until observer sees id with the given gossip status,
// failing the test if it never happens within timeout.
func (c *cluster) waitMemberStatus(t *testing.T, observer *node, id, status string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for c.memberStatus(observer, id) != status {
		if time.Now().After(deadline) {
			t.Fatalf("%s never reached status %q on %s", id, status, observer.id)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

// mustPut writes through n as coordinator and fails the test on anything but 204.
func mustPut(t *testing.T, c *cluster, n *node, key, value string) {
	t.Helper()
	if code, err := c.put(n, key, value, nil); err != nil || code != http.StatusNoContent {
		t.Fatalf("put %s=%s via %s: code=%d err=%v", key, value, n.id, code, err)
	}
}

// mustDelete deletes through n as coordinator and fails the test on anything but 204.
func mustDelete(t *testing.T, c *cluster, n *node, key string) {
	t.Helper()
	if code, err := c.deleteKey(n, key); err != nil || code != http.StatusNoContent {
		t.Fatalf("delete %s via %s: code=%d err=%v", key, n.id, code, err)
	}
}

// putReplica writes directly to n's local store via X-Proxied-From, bypassing
// coordinator fan-out. Used to seed state onto a specific replica.
func (c *cluster) putReplica(n *node, key, value string, clocks map[string]uint64) {
	c.t.Helper()
	payload := struct {
		Value  string            `json:"value"`
		Clocks map[string]uint64 `json:"clocks"`
	}{Value: value, Clocks: clocks}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPut, n.baseURL()+"/keys/"+key, strings.NewReader(string(body)))
	if err != nil {
		c.t.Fatalf("build putReplica: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Proxied-From", "fault-harness")
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("putReplica %s on %s: %v", key, n.id, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		c.t.Fatalf("putReplica %s on %s: status %d", key, n.id, resp.StatusCode)
	}
}

func (c *cluster) deleteKey(n *node, key string) (int, error) {
	req, err := http.NewRequest(http.MethodDelete, n.baseURL()+"/keys/"+key, strings.NewReader("{}"))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

// directGet reads n's local entry for key without coordinator fan-out.
func (c *cluster) directGet(n *node, key string) (nodeResponse, int, error) {
	req, err := http.NewRequest(http.MethodGet, n.baseURL()+"/keys/"+key, nil)
	if err != nil {
		return nodeResponse{}, 0, err
	}
	req.Header.Set("X-Proxied-From", "fault-harness")
	resp, err := c.client.Do(req)
	if err != nil {
		return nodeResponse{}, 0, err
	}
	defer resp.Body.Close()
	var nr nodeResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
			return nodeResponse{}, resp.StatusCode, err
		}
	}
	return nr, resp.StatusCode, nil
}

// replicaSet asks an alive node which nodes own key.
func (c *cluster) replicaSet(key string) []*node {
	byID := make(map[string]*node, len(c.nodes))
	for _, n := range c.nodes {
		byID[n.id] = n
	}
	for _, n := range c.alive() {
		body := fmt.Sprintf(`{"key":%q,"factor":%d}`, key, c.cfg.replicationFactor)
		resp, err := c.client.Post(n.baseURL()+"/replicate", "application/json", strings.NewReader(body))
		if err != nil {
			continue
		}
		var rr struct {
			Nodes []nodeResponse `json:"nodes"`
		}
		err = json.NewDecoder(resp.Body).Decode(&rr)
		resp.Body.Close()
		if err != nil {
			continue
		}
		var out []*node
		for _, nr := range rr.Nodes {
			if rn, ok := byID[nr.ID]; ok {
				out = append(out, rn)
			}
		}
		return out
	}
	return nil
}
