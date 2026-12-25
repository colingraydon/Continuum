package api

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/stats"
	"github.com/colingraydon/continuum/internal/store"
)

const (
	contentTypeHeader    = "Content-Type"
	contentTypeJSON      = "application/json"
	keysPrefix           = "/keys/"
	headerXProxiedFrom   = "X-Proxied-From"
	headerXSessionClock  = "X-Session-Clock"
	errKeyRequired       = "key is required"
	errInvalidBody       = "invalid request body"
	errBodyTooLarge      = "request body too large"
	errFailedWrite       = "failed to write response"
	errNodeBootstrapping = "node is bootstrapping"
	errNoNodes           = "no nodes available"
	errLocalRead         = "local store read failed"
	// maxReplicationFactor bounds the client-supplied factor on /replicate
	// before it reaches the ring's slice allocation. The ring itself clamps
	// to the node count, but that bound is not a constant, so this is the
	// explicit ceiling for a value that arrives in a request body.
	maxReplicationFactor = 1024
)

// HandlerConfig holds the scalar settings for a Handler.
type HandlerConfig struct {
	SelfID string
	// SelfDC labels this node's data center; required for LOCAL_ consistency
	// levels. Empty leaves the node on cluster-wide quorums only.
	SelfDC            string
	ReplicationFactor int
	WriteQuorum       int
	ReadQuorum        int
	ReplicaTimeout    time.Duration
	// CrossDCReplicaTimeout bounds a replica hop that crosses the WAN. A
	// cross-continent round trip routinely exceeds the same-DC budget, so
	// reusing ReplicaTimeout for it turns healthy remote replicas into
	// timeouts: the write is hinted and retried later even though waiting a
	// little longer would have delivered it. Zero falls back to
	// ReplicaTimeout, which is the pre-multi-DC behavior.
	CrossDCReplicaTimeout time.Duration
	// Transport, when non-nil, replaces the default transport for all
	// outbound node-to-node HTTP (replica fan-out, CAS forwarding, hint
	// delivery, migration, scan scatter). The simulation harness injects an
	// in-memory network with seeded faults here; production leaves it nil.
	Transport http.RoundTripper
	// TLS, when non-nil, makes every node-to-node request HTTPS, verified with
	// this configuration. It must match the cluster: either every node serves
	// TLS or none does. Nil keeps plaintext HTTP. See internal/tlsconf.
	TLS *tls.Config
	// RequirePeerCert refuses the node-to-node routes (see isPeerRequest)
	// to callers that did not present a certificate the server verified.
	// The server's TLS config must request client certificates.
	RequirePeerCert bool
	// MaxBodyBytes caps the JSON body a client sends to the key endpoints, and
	// the node, gossip and replicate endpoints. It is also the effective cap
	// on a value's size. Zero means DefaultMaxBodyBytes.
	MaxBodyBytes int64
	// MaxInternalBodyBytes caps node-to-node bodies: replica sub-writes
	// (X-Proxied-From), the paxos phases, and the anti-entropy and migration
	// batches on /sync/keys and /sync/push. They wrap a client value in clocks
	// and ballots, or batch many entries, so they need more room than the
	// client limit, or a value accepted at the coordinator would be rejected
	// at every replica. Zero means DefaultMaxInternalBodyBytes.
	MaxInternalBodyBytes int64
}

// Default request body limits. A body over its limit is answered with 413
// before it is fully read, so one request cannot make a node buffer and
// decode an arbitrarily large payload.
const (
	DefaultMaxBodyBytes         int64 = 8 << 20
	DefaultMaxInternalBodyBytes int64 = 256 << 20
)

// SyncTreeProvider serves anti-entropy sync state for a vnode from a
// pre-maintained Merkle tree, letting the sync endpoints skip a full store
// scan. ok=false means no tree is held for the vnode; the handler then falls
// back to scanning. Implemented by *antientropy.Manager.
type SyncTreeProvider interface {
	SyncState(vnodeHash uint32) (root uint32, buckets []uint32, ok bool)
	BucketKeys(vnodeHash uint32, bucket int) (keys []string, ok bool)
}

type Handler struct {
	ring       *ring.Ring
	aggregator *stats.Aggregator
	memberList *gossip.MemberList
	store      *store.Store
	hintStore  *hintstore.HintStore
	syncTrees  SyncTreeProvider
	selfID     string
	// selfDC is this node's data center, the scope for LOCAL_ consistency
	// levels. Empty when unlabeled, which disqualifies those levels.
	selfDC            string
	replicationFactor int
	writeQuorum       int
	readQuorum        int
	startTime         time.Time
	replicaClient     *http.Client
	// crossDCClient carries replica hops to another DC, on a longer timeout
	// than replicaClient. Selected by clientForDC.
	crossDCClient *http.Client
	// resync escalates a node whose buffered hints were dropped to an
	// immediate anti-entropy pass. nil leaves anti-entropy's background cycle
	// as the only repair path.
	resync ResyncTrigger
	// pendingResync holds nodes that lost hints while unreachable, so the
	// escalation can be retried once they are alive again. Guarded by resyncMu.
	resyncMu      sync.Mutex
	pendingResync map[string]struct{}
	// casClient carries paxos phase requests (prepare/propose/commit).
	// Separate from replicaClient because a phase reply includes a
	// replica-local store read, so its round trip is bounded by the replica
	// timeout plus the peer's local work, not by one replica hop.
	casClient *http.Client
	// acceptor holds this node's replica-side paxos state for conditional
	// writes. Defaults to memory-only; main installs a persistent one
	// alongside a persistent store (see SetPaxosAcceptor).
	acceptor *paxos.Acceptor
	// ballotCounter is the high-water mark of paxos ballots minted or
	// observed by this node's coordinator side.
	ballotCounter atomic.Uint64

	// scheme is "https" when node-to-node requests use TLS, else "http".
	scheme string
	// requirePeerCert gates the node-to-node routes; see requirePeer.
	requirePeerCert bool

	// maxBodyBytes and maxInternalBodyBytes cap request bodies; see
	// HandlerConfig.
	maxBodyBytes         int64
	maxInternalBodyBytes int64
}

func NewHandler(r *ring.Ring, ml *gossip.MemberList, s *store.Store, cfg HandlerConfig, hs *hintstore.HintStore) *Handler {
	transport := nodeTransport(cfg)
	return &Handler{
		ring:                 r,
		aggregator:           stats.NewAggregator(r, ml),
		memberList:           ml,
		store:                s,
		hintStore:            hs,
		selfID:               cfg.SelfID,
		selfDC:               cfg.SelfDC,
		replicationFactor:    cfg.ReplicationFactor,
		writeQuorum:          cfg.WriteQuorum,
		readQuorum:           cfg.ReadQuorum,
		startTime:            time.Now(),
		replicaClient:        &http.Client{Timeout: cfg.ReplicaTimeout, Transport: transport},
		crossDCClient:        &http.Client{Timeout: crossDCTimeout(cfg), Transport: transport},
		casClient:            &http.Client{Timeout: 2 * cfg.ReplicaTimeout, Transport: transport},
		acceptor:             paxos.NewAcceptor(),
		scheme:               NodeScheme(cfg.TLS),
		requirePeerCert:      cfg.RequirePeerCert,
		maxBodyBytes:         orDefault(cfg.MaxBodyBytes, DefaultMaxBodyBytes),
		maxInternalBodyBytes: orDefault(cfg.MaxInternalBodyBytes, DefaultMaxInternalBodyBytes),
	}
}

func orDefault(n, dflt int64) int64 {
	if n > 0 {
		return n
	}
	return dflt
}

// keyBodyLimit picks the body limit for a key write. A replica sub-write
// carries the client's value plus clocks, so it gets the internal limit.
func (h *Handler) keyBodyLimit(req *http.Request) int64 {
	if req.Header.Get(headerXProxiedFrom) != "" {
		return h.maxInternalBodyBytes
	}
	return h.maxBodyBytes
}

// decodeBody decodes req's JSON body into v, reading at most limit bytes. On
// failure it writes the response itself, 413 for a body over the limit and
// 400 for anything else, and returns false.
func decodeBody(w http.ResponseWriter, req *http.Request, limit int64, v any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, req.Body, limit)).Decode(v)
	if err == nil {
		return true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		http.Error(w, errBodyTooLarge, http.StatusRequestEntityTooLarge)
		return false
	}
	http.Error(w, errInvalidBody, http.StatusBadRequest)
	return false
}

// NodeScheme is the URL scheme for node-to-node requests: https when the node
// dials its peers with TLS, http otherwise.
func NodeScheme(tlsCfg *tls.Config) string {
	if tlsCfg != nil {
		return "https"
	}
	return "http"
}

// nodeTransport is the RoundTripper every node-to-node client shares. An
// injected transport (the simulation's in-memory network) wins; otherwise a
// TLS configuration gets its own clone of the default transport.
func nodeTransport(cfg HandlerConfig) http.RoundTripper {
	if cfg.Transport != nil || cfg.TLS == nil {
		return cfg.Transport
	}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = cfg.TLS
	return t
}

// nodeURL is the URL of path on the peer at address.
func (h *Handler) nodeURL(address, path string) string {
	return h.scheme + "://" + address + path
}

// crossDCTimeout resolves the WAN replica budget, defaulting to the same-DC one
// so an unconfigured node behaves exactly as it did before.
func crossDCTimeout(cfg HandlerConfig) time.Duration {
	if cfg.CrossDCReplicaTimeout > 0 {
		return cfg.CrossDCReplicaTimeout
	}
	return cfg.ReplicaTimeout
}

// ResyncTrigger drives an immediate anti-entropy pass with one node.
// Implemented by *antientropy.Manager.
type ResyncTrigger interface {
	ResyncWithNode(nodeID, address string)
}

// SetResyncTrigger installs the escalation path used when a node's buffered
// hints are dropped undelivered. Wired in main after the anti-entropy manager
// exists; unset (e.g. in tests) leaves the background cycle as the only repair.
func (h *Handler) SetResyncTrigger(t ResyncTrigger) {
	h.resync = t
}

// clientForDC picks the replica client whose timeout matches the hop: the WAN
// budget for a peer in another DC, the same-DC budget otherwise. An unlabeled
// node or peer counts as local (see antientropy.isRemoteDC for the same rule).
func (h *Handler) clientForDC(nodeDC string) *http.Client {
	if h.selfDC != "" && nodeDC != "" && h.selfDC != nodeDC {
		return h.crossDCClient
	}
	return h.replicaClient
}

// SetSyncTreeProvider installs the provider used to serve anti-entropy sync
// state without a store scan. Wired in main after the anti-entropy manager is
// built; when unset (e.g. in tests) the sync endpoints fall back to scanning.
func (h *Handler) SetSyncTreeProvider(p SyncTreeProvider) {
	h.syncTrees = p
}

// Per-request consistency levels accepted by the ?consistency= query param on
// GET/PUT/DELETE /keys/{key}. Each maps to a quorum size against the
// replication factor; an absent param keeps the process-configured default.
const (
	consistencyParam  = "consistency"
	consistencyOne    = "one"
	consistencyQuorum = "quorum"
	consistencyAll    = "all"
	// consistencyLocalOne and consistencyLocalQuorum count acks only among
	// replicas in the coordinator's own data center, so a request never blocks
	// on a slow or unreachable remote DC. Both require a per-DC replica table
	// (REPLICATION_FACTOR_BY_DC) and a labeled coordinator (SELF_DC).
	consistencyLocalOne    = "local_one"
	consistencyLocalQuorum = "local_quorum"
	// consistencySerial is accepted on GET only: a linearizable read served
	// by the paxos prepare phase (see serialRead). Writes wanting serial
	// semantics use ?cas=true.
	consistencySerial = "serial"
)

// errNoLocalDC explains why a LOCAL_ level cannot be served by this node. Both
// conditions are configuration, not transient state, so this is a 400 rather
// than a 503: retrying against the same node can never succeed.
const errNoLocalDC = "local consistency levels require SELF_DC and a REPLICATION_FACTOR_BY_DC entry for this node's data center"

// errNoLocalReplicas is returned when a LOCAL_ level is well-configured but
// this key has no replica in the coordinator's DC. Unlike errNoLocalDC this is
// transient — membership may bring a local replica back — so it is a 503.
const errNoLocalReplicas = "no replicas for this key in the local data center"

// quorumSpec is one request's acknowledgement requirement: how many replica
// acks are needed, and whether replicas outside the coordinator's data center
// may contribute them.
//
// localOnly narrows only the *counting*, never the fan-out. Remote replicas
// still receive every write and read; their responses simply do not satisfy
// the quorum. That is what makes a LOCAL_ level fast — the coordinator returns
// as soon as its own DC has answered, while the remote requests finish in the
// background — without weakening what actually gets replicated.
type quorumSpec struct {
	size      int
	localOnly bool
}

// requestedQuorum resolves the quorum for one request: the ?consistency= level
// mapped against the replication factor (one=1, quorum=RF/2+1, all=RF), or
// dflt when the param is absent. LOCAL_ levels size against the coordinator's
// own DC target instead of the cluster-wide RF. An unrecognized or unusable
// level is an error; callers must reject the request with 400 before touching
// the store. "all" means all current replicas — like the configured W/R it is
// later clamped to the available replica set, so it tracks membership rather
// than acting as a hard durability floor.
func (h *Handler) requestedQuorum(req *http.Request, dflt int) (quorumSpec, error) {
	switch level := req.URL.Query().Get(consistencyParam); level {
	case "":
		return quorumSpec{size: dflt}, nil
	case consistencyOne:
		return quorumSpec{size: 1}, nil
	case consistencyQuorum:
		return quorumSpec{size: h.replicationFactor/2 + 1}, nil
	case consistencyAll:
		return quorumSpec{size: h.replicationFactor}, nil
	case consistencyLocalOne:
		if h.localReplicationFactor() == 0 {
			return quorumSpec{}, errors.New(errNoLocalDC)
		}
		return quorumSpec{size: 1, localOnly: true}, nil
	case consistencyLocalQuorum:
		localRF := h.localReplicationFactor()
		if localRF == 0 {
			return quorumSpec{}, errors.New(errNoLocalDC)
		}
		return quorumSpec{size: localRF/2 + 1, localOnly: true}, nil
	default:
		return quorumSpec{}, fmt.Errorf(
			"unknown consistency level %q (want one, quorum, all, local_one, or local_quorum; serial is GET-only)", level)
	}
}

// localReplicationFactor is the configured replica target for this node's own
// data center, or 0 when the node is unlabeled or its DC carries no target.
// Sizing LOCAL_QUORUM from the configured target rather than from the replicas
// currently reachable keeps the required ack count stable while nodes come and
// go, exactly as the cluster-wide levels size against RF.
func (h *Handler) localReplicationFactor() int {
	if h.selfDC == "" {
		return 0
	}
	return h.ring.DCReplicationFactor(h.selfDC)
}

// ackCounter returns the predicate deciding which replicas' acks satisfy spec.
// Cluster-wide levels accept every replica; LOCAL_ levels accept only those
// sharing the coordinator's DC.
func (h *Handler) ackCounter(spec quorumSpec, nodes []*ring.Node) func(nodeID string) bool {
	if !spec.localOnly {
		return func(string) bool { return true }
	}
	local := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		if n.DC == h.selfDC {
			local[n.ID] = true
		}
	}
	return func(id string) bool { return local[id] }
}

// countable reports how many of nodes may contribute an ack toward spec. It
// bounds the quorum the same way len(nodes) does for a cluster-wide level, so
// a LOCAL_ level is clamped to the local replicas that actually exist rather
// than to the whole set.
func (h *Handler) countable(spec quorumSpec, nodes []*ring.Node) int {
	if !spec.localOnly {
		return len(nodes)
	}
	n := 0
	for _, node := range nodes {
		if node.DC == h.selfDC {
			n++
		}
	}
	return n
}

// casParam enables compare-and-set semantics on PUT/DELETE /keys/{key}:
// the write runs a paxos round among the key's replicas and is applied only
// if its clock dominates every committed sibling a majority can prove,
// rejected with 412 instead of creating a sibling otherwise.
const casParam = "cas"

// requestedCAS reports whether the ?cas= query param asks for a conditional
// write. Only "true", "false", or absence are accepted; anything else is an
// error so a typo cannot silently downgrade to a normal sloppy write.
func requestedCAS(req *http.Request) (bool, error) {
	switch v := req.URL.Query().Get(casParam); v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("invalid cas param %q (want true or false)", v)
	}
}

// parseSessionClock decodes the client's session vector clock from the
// X-Session-Clock request header. An absent header means no session guarantee
// was requested and returns a nil map.
func parseSessionClock(req *http.Request) (map[string]uint64, error) {
	raw := req.Header.Get(headerXSessionClock)
	if raw == "" {
		return nil, nil
	}
	var clocks map[string]uint64
	if err := json.Unmarshal([]byte(raw), &clocks); err != nil {
		return nil, fmt.Errorf("invalid %s header (want a JSON clocks object): %v", headerXSessionClock, err)
	}
	return clocks, nil
}

// setSessionClockHeader attaches a clock to the response so the client can
// carry it into later session reads and CAS writes for the same key.
func setSessionClockHeader(w http.ResponseWriter, clocks map[string]uint64) {
	// Marshal cannot fail on a map[string]uint64.
	b, _ := json.Marshal(clocks)
	w.Header().Set(headerXSessionClock, string(b))
}

// survivorsMaxClock folds all surviving sibling clocks into their
// componentwise maximum: the most advanced state this read observed.
func survivorsMaxClock(survivors []SiblingResponse) map[string]uint64 {
	m := make(map[string]uint64)
	for _, s := range survivors {
		for node, c := range s.Clocks {
			if m[node] < c {
				m[node] = c
			}
		}
	}
	return m
}

// clockCovered reports whether observed dominates-or-equals session
// componentwise, i.e. the read result reflects every write the session has
// seen.
func clockCovered(session, observed map[string]uint64) bool {
	for node, c := range session {
		if observed[node] < c {
			return false
		}
	}
	return true
}

// replicaResult carries the outcome of a single replica fan-out attempt.
type replicaResult struct {
	nodeID string
	err    error
}

// nodeIDs extracts the IDs of a node slice.
func nodeIDs(nodes []*ring.Node) []string {
	ids := make([]string, len(nodes))
	for i, n := range nodes {
		ids[i] = n.ID
	}
	return ids
}

func cloneClocks(clocks map[string]uint64) map[string]uint64 {
	c := make(map[string]uint64, len(clocks))
	for k, v := range clocks {
		c[k] = v
	}
	return c
}

// bufferHints stores hints for replicas that failed to ack a write. It handles
// two cases:
//   - All results collected (remaining==0): hints are stored synchronously.
//   - In-flight goroutines remain (remaining>0): a background goroutine drains
//     the channel and stores hints for any failures, then adds the pre-quorum
//     failures too. The caller can return 204 immediately without waiting.
func (h *Handler) bufferHints(template hintstore.Hint, preQuorumFailed []string, remaining int, ch <-chan replicaResult) {
	storeFn := func(nodeIDs []string) {
		for _, id := range nodeIDs {
			hint := template
			hint.Clocks = cloneClocks(template.Clocks)
			hint.At = time.Now()
			h.hintStore.Store(id, hint)
		}
	}
	if remaining > 0 {
		captured := make([]string, len(preQuorumFailed))
		copy(captured, preQuorumFailed)
		go func() {
			for range remaining {
				if r := <-ch; r.err != nil {
					captured = append(captured, r.nodeID)
				}
			}
			storeFn(captured)
		}()
	} else {
		storeFn(preQuorumFailed)
	}
}

// DeliverHints drains all buffered hints for nodeID and replays them to
// address as replica sub-writes. A hint that fails to deliver is re-buffered
// (its original timestamp is preserved, so its TTL keeps counting from the
// original write) to be retried by the next delivery sweep; anti-entropy is
// the backstop for any hint that ages out before its target is reachable.
// This makes DeliverHints safe to call periodically against a target that is
// still unreachable — e.g. an asymmetric partition where the node looks alive
// to gossip but cannot receive inbound writes.
func (h *Handler) DeliverHints(nodeID, address string) {
	if h.hintStore == nil {
		return
	}
	hints := h.hintStore.Drain(nodeID)
	if len(hints) == 0 {
		return
	}
	log.Printf("hinted handoff: delivering %d hints to %s", len(hints), nodeID)
	var requeued int
	dc := h.ring.NodeDC(nodeID)
	for _, hint := range hints {
		var err error
		if hint.Deleted {
			err = h.replicateDeleteToSync(address, dc, hint.Key, hint.Clocks)
		} else {
			err = h.replicateToSync(address, dc, hint.Key, hint.Value, hint.Clocks)
		}
		if err != nil {
			log.Printf("hinted handoff: failed to deliver hint for %s to %s: %v", hint.Key, nodeID, err)
			h.hintStore.Store(nodeID, hint)
			requeued++
		}
	}
	if requeued > 0 {
		log.Printf("hinted handoff: re-buffered %d undelivered hints for %s", requeued, nodeID)
	}
}

// DeliverPendingHints delivers all buffered hints to any currently-alive node.
// It drives both the periodic delivery sweep — the backstop for targets that
// never transition dead→alive, such as an asymmetric partition — and the
// graceful-shutdown flush so buffered hints are not stranded when the
// coordinator exits. Hints for nodes that are not alive, or that fail to
// deliver, remain buffered (see DeliverHints).
func (h *Handler) DeliverPendingHints() {
	if h.hintStore == nil {
		return
	}
	for _, nodeID := range h.hintStore.PendingNodes() {
		m, ok := h.memberList.Get(nodeID)
		if !ok || m.Status != gossip.MemberAlive {
			continue
		}
		h.DeliverHints(nodeID, m.Address)
	}
}

// OnHintLoss escalates dropped hints to a bulk anti-entropy pass. It is the
// handler the hint store calls when buffered hints for a node are discarded
// undelivered — the per-node cap overflowing, or hints aging past their TTL.
//
// Both are expected under a prolonged outage: a dark DC accumulates hints at
// write rate against a fixed cap, and beyond it the oldest writes are dropped.
// Anti-entropy is the documented backstop, but on its own it only repairs those
// keys when the round-robin cycle happens upon their vnodes, which for a remote
// DC is now the slow cadence times the vnode count. Escalating turns "we will
// notice eventually" into a bounded repair pass that starts as soon as the
// target is reachable.
//
// The pass is deferred until the node is actually alive: running it against a
// still-dark DC would burn a full vnode sweep on connection timeouts.
func (h *Handler) OnHintLoss(nodeID string, dropped int) {
	log.Printf("hinted handoff: dropped %d undelivered hints for %s; scheduling anti-entropy resync", dropped, nodeID)
	if h.resync == nil {
		return
	}
	m, ok := h.memberList.Get(nodeID)
	if !ok || m.Status != gossip.MemberAlive {
		// Not reachable now — which is the common case, since hints pile up
		// precisely because the target is down. Remember it; RunPendingResyncs
		// escalates once gossip says it is back.
		h.resyncMu.Lock()
		if h.pendingResync == nil {
			h.pendingResync = make(map[string]struct{})
		}
		h.pendingResync[nodeID] = struct{}{}
		h.resyncMu.Unlock()
		return
	}
	go h.resync.ResyncWithNode(nodeID, m.Address)
}

// RunPendingResyncs escalates any node that lost hints while unreachable and is
// now alive. Driven by the periodic hint-delivery sweep, so a DC that comes
// back gets its bulk repair without waiting for the anti-entropy cycle to reach
// those vnodes on its own. Deliberately not part of DeliverPendingHints, which
// also runs at shutdown — starting a full vnode sweep there would delay exit.
func (h *Handler) RunPendingResyncs() {
	if h.resync == nil {
		return
	}
	h.resyncMu.Lock()
	pending := make([]string, 0, len(h.pendingResync))
	for id := range h.pendingResync {
		pending = append(pending, id)
	}
	h.resyncMu.Unlock()

	for _, nodeID := range pending {
		m, ok := h.memberList.Get(nodeID)
		if !ok || m.Status != gossip.MemberAlive {
			continue
		}
		// Clear before running: a loss recorded during the pass re-marks the
		// node, so a concurrent drop cannot be swallowed by this clear.
		h.resyncMu.Lock()
		delete(h.pendingResync, nodeID)
		h.resyncMu.Unlock()
		h.resync.ResyncWithNode(nodeID, m.Address)
	}
}

type AddNodeRequest struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	// GossipAddress is the UDP address the node receives gossip on. Optional;
	// when empty, peers assume the node shares their gossip port.
	GossipAddress string `json:"gossip_address,omitempty"`
}

// SiblingResponse is a single causally-distinct value returned when concurrent
// writes exist for a key. Clients should resolve the conflict and write back
// a new value with a clock that dominates all siblings. Deleted=true means
// this sibling is a tombstone (concurrent write/delete conflict).
type SiblingResponse struct {
	Value   string            `json:"value,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"`
	Deleted bool              `json:"deleted,omitempty"`
}

type NodeResponse struct {
	ID       string            `json:"id"`
	Address  string            `json:"address"`
	Status   string            `json:"status"`
	Value    string            `json:"value,omitempty"`
	Siblings []SiblingResponse `json:"siblings,omitempty"`
	Clocks   map[string]uint64 `json:"clocks,omitempty"`
	Deleted  bool              `json:"deleted,omitempty"`
}

type PutKeyRequest struct {
	Value  string            `json:"value"`
	Clocks map[string]uint64 `json:"clocks,omitempty"`
}

type ReplicateRequest struct {
	Key    string `json:"key"`
	Factor int    `json:"factor"`
}

type ReplicateResponse struct {
	Key   string         `json:"key"`
	Nodes []NodeResponse `json:"nodes"`
}

type GossipRequest struct {
	Members []*gossip.Member `json:"members"`
}

func (h *Handler) nodeStatus(id string) string {
	m, ok := h.memberList.Get(id)
	if !ok {
		return "unknown"
	}
	return m.Status.String()
}

// entryToResponse converts a store entry to a NodeResponse, surfacing siblings
// when concurrent writes exist.
func entryToResponse(id, status string, entry store.Entry) NodeResponse {
	r := NodeResponse{ID: id, Status: status}
	switch len(entry.Siblings) {
	case 1:
		sib := entry.Siblings[0]
		r.Clocks = sib.Version.Clocks
		if sib.Deleted {
			r.Deleted = true
		} else {
			r.Value = sib.Value
		}
	default:
		for _, sib := range entry.Siblings {
			r.Siblings = append(r.Siblings, SiblingResponse{
				Value:   sib.Value,
				Clocks:  sib.Version.Clocks,
				Deleted: sib.Deleted,
			})
		}
	}
	return r
}

// mergeCandidate is an intermediate type used during sibling merging.
type mergeCandidate struct {
	value   string
	clocks  map[string]uint64
	deleted bool
}

func collectCandidates(responses []NodeResponse) []mergeCandidate {
	var all []mergeCandidate
	for _, r := range responses {
		if len(r.Siblings) > 0 {
			for _, s := range r.Siblings {
				all = append(all, mergeCandidate{s.Value, s.Clocks, s.Deleted})
			}
		} else if r.Value != "" || r.Deleted {
			all = append(all, mergeCandidate{r.Value, r.Clocks, r.Deleted})
		}
	}
	return all
}

func isCandidateDominated(i int, cv store.VectorClockVersion, all []mergeCandidate) bool {
	for j, other := range all {
		if i == j {
			continue
		}
		if cv.HappensBefore(store.VectorClockVersion{Clocks: other.clocks}) {
			return true
		}
	}
	return false
}

func isCandidateDuplicate(cv store.VectorClockVersion, survivors []mergeCandidate) bool {
	for _, s := range survivors {
		if cv.Equal(store.VectorClockVersion{Clocks: s.clocks}) {
			return true
		}
	}
	return false
}

// mergeResponses merges sibling sets from multiple replica responses into the
// canonical set of surviving siblings. Entries dominated by a higher-clock
// sibling are dropped; genuinely concurrent entries are preserved. The caller
// interprets a single Deleted survivor as a tombstone (404) and multiple
// survivors as a conflict (siblings). Nil means no replica held the key.
func mergeResponses(responses []NodeResponse) []SiblingResponse {
	all := collectCandidates(responses)
	if len(all) == 0 {
		return nil
	}

	var survivors []mergeCandidate
	for i, c := range all {
		cv := store.VectorClockVersion{Clocks: c.clocks}
		if isCandidateDominated(i, cv, all) {
			continue
		}
		if !isCandidateDuplicate(cv, survivors) {
			survivors = append(survivors, c)
		}
	}

	out := make([]SiblingResponse, len(survivors))
	for i, s := range survivors {
		out[i] = SiblingResponse{Value: s.value, Clocks: s.clocks, Deleted: s.deleted}
	}
	return out
}

// staleReplicas returns a nodeID→address map for every response that is
// missing at least one surviving sibling. A replica is stale if its sibling
// set is a proper subset of the survivors (matched by equal clocks).
func staleReplicas(responses []NodeResponse, survivors []SiblingResponse, addrByID map[string]string) map[string]string {
	stale := make(map[string]string)
	for _, r := range responses {
		if !responseHasAllSurvivors(r, survivors) {
			if addr, ok := addrByID[r.ID]; ok {
				stale[r.ID] = addr
			}
		}
	}
	return stale
}

func responseHasAllSurvivors(r NodeResponse, survivors []SiblingResponse) bool {
	for _, s := range survivors {
		sv := store.VectorClockVersion{Clocks: s.Clocks}
		found := false
		if len(r.Siblings) > 0 {
			for _, rs := range r.Siblings {
				if sv.Equal(store.VectorClockVersion{Clocks: rs.Clocks}) {
					found = true
					break
				}
			}
		} else {
			found = sv.Equal(store.VectorClockVersion{Clocks: r.Clocks})
		}
		if !found {
			return false
		}
	}
	return true
}

func (h *Handler) repairSurvivor(key, nodeID, addr string, s SiblingResponse) {
	v := store.VectorClockVersion{Clocks: s.Clocks}
	if nodeID == h.selfID {
		var err error
		if s.Deleted {
			err = h.store.Delete(key, v)
		} else {
			err = h.store.Put(key, s.Value, v)
		}
		if err != nil {
			log.Printf("read repair: local store %s for key %s: %v", nodeID, key, err)
		}
		return
	}
	var err error
	dc := h.ring.NodeDC(nodeID)
	if s.Deleted {
		err = h.replicateDeleteToSync(addr, dc, key, s.Clocks)
	} else {
		err = h.replicateToSync(addr, dc, key, s.Value, s.Clocks)
	}
	if err != nil {
		log.Printf("read repair: failed to repair %s for key %s: %v", nodeID, key, err)
	}
}

// repairReplicas pushes all surviving siblings to each stale replica. For the
// coordinator itself the write goes directly to the local store; for remote
// nodes it uses the existing replica HTTP path. Failures are logged; anti-
// entropy covers any keys that could not be repaired.
func (h *Handler) repairReplicas(key string, survivors []SiblingResponse, stale map[string]string) {
	for nodeID, addr := range stale {
		for _, s := range survivors {
			h.repairSurvivor(key, nodeID, addr, s)
		}
	}
}

func (h *Handler) AddNode(w http.ResponseWriter, req *http.Request) {
	var body AddNodeRequest
	if !decodeBody(w, req, h.maxBodyBytes, &body) {
		return
	}
	if body.ID == "" || body.Address == "" {
		http.Error(w, "id and address are required", http.StatusBadRequest)
		return
	}
	h.memberList.AddWithGossip(body.ID, body.Address, body.GossipAddress)
	w.WriteHeader(http.StatusCreated)
	node := NodeResponse{ID: body.ID, Address: body.Address, Status: "alive"}
	if err := json.NewEncoder(w).Encode(node); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

func (h *Handler) RemoveNode(w http.ResponseWriter, req *http.Request) {
	id := strings.TrimPrefix(req.URL.Path, "/nodes/")
	if id == "" {
		http.Error(w, "node id is required", http.StatusBadRequest)
		return
	}
	h.memberList.MarkDead(id)
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) GetNodes(w http.ResponseWriter, req *http.Request) {
	nodes := h.ring.GetNodes()
	resp := make([]NodeResponse, 0, len(nodes))
	for _, n := range nodes {
		resp = append(resp, NodeResponse{
			ID:      n.ID,
			Address: n.Address,
			Status:  h.nodeStatus(n.ID),
		})
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// handleReplicaRead serves a sub-read from a coordinator, returning the local
// entry (including any siblings) for clock merging on the coordinator side.
func (h *Handler) handleReplicaRead(w http.ResponseWriter, key string) {
	resp := NodeResponse{ID: h.selfID, Status: h.nodeStatus(h.selfID)}
	entry, ok, err := h.store.Get(key)
	if err != nil {
		log.Printf("replica read %s: %v", key, err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	if ok {
		resp = entryToResponse(h.selfID, h.nodeStatus(h.selfID), entry)
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// filterReadNodes returns nodes that are not currently bootstrapping. Bootstrapping
// nodes are excluded because they don't yet hold complete data.
func (h *Handler) filterReadNodes(nodes []*ring.Node) []*ring.Node {
	out := make([]*ring.Node, 0, len(nodes))
	for _, n := range nodes {
		if m, ok := h.memberList.Get(n.ID); !ok || !m.Bootstrapping {
			out = append(out, n)
		}
	}
	return out
}

type readResult struct {
	// nodeID is the replica this read was dispatched to. Quorum accounting
	// keys off this rather than resp.ID: the response body carries whatever
	// identity the peer reports about itself, which is not something the
	// coordinator's own DC scoping should depend on.
	nodeID string
	resp   NodeResponse
	err    error
}

// readNode reads key from one node: the local store when it is self, otherwise
// the replica over HTTP. An error counts as a failed replica; quorum can still
// be met from the remaining nodes.
func (h *Handler) readNode(node *ring.Node, key string) readResult {
	if node.ID != h.selfID {
		r, err := h.readFromReplica(node.Address, key)
		return readResult{nodeID: node.ID, resp: r, err: err}
	}
	entry, ok, err := h.store.Get(key)
	if err != nil {
		return readResult{nodeID: node.ID, err: err}
	}
	r := NodeResponse{ID: h.selfID, Status: h.nodeStatus(h.selfID)}
	if ok {
		r = entryToResponse(h.selfID, h.nodeStatus(h.selfID), entry)
	}
	return readResult{nodeID: node.ID, resp: r}
}

// quorumReadFanOut fans out reads to every node in readNodes, collects results
// until spec is satisfied, and returns the responses plus whether it was.
//
// Under a LOCAL_ level only same-DC replies count toward the quorum, but every
// reply that arrives before the break is still returned: a remote sibling the
// local DC has not seen yet belongs in the merge even though it cannot satisfy
// the quorum.
func (h *Handler) quorumReadFanOut(readNodes []*ring.Node, key string, spec quorumSpec) ([]NodeResponse, bool) {
	counts := h.ackCounter(spec, readNodes)
	results := make(chan readResult, len(readNodes))
	for _, n := range readNodes {
		go func(node *ring.Node) { results <- h.readNode(node, key) }(n)
	}
	var responses []NodeResponse
	counted := 0
	for i := 0; i < len(readNodes); i++ {
		r := <-results
		if r.err == nil {
			responses = append(responses, r.resp)
			if counts(r.nodeID) {
				counted++
			}
		}
		if counted >= spec.size {
			break
		}
	}
	return responses, counted >= spec.size
}

// readAllFanOut reads key from every read node and waits for all replies,
// tolerating individual failures. Used to escalate a session read past the
// initial quorum when the quorum result does not cover the session clock.
func (h *Handler) readAllFanOut(readNodes []*ring.Node, key string) []NodeResponse {
	results := make(chan readResult, len(readNodes))
	for _, n := range readNodes {
		go func(node *ring.Node) { results <- h.readNode(node, key) }(n)
	}
	var responses []NodeResponse
	for range readNodes {
		if r := <-results; r.err == nil {
			responses = append(responses, r.resp)
		}
	}
	return responses
}

// writeKeyResponse encodes the final coordinator GET response using the merged
// survivors. A single deleted survivor becomes a 404; multiple survivors are
// returned as a sibling conflict.
func (h *Handler) writeKeyResponse(w http.ResponseWriter, primary *ring.Node, survivors []SiblingResponse) {
	resp := NodeResponse{
		ID:      primary.ID,
		Address: primary.Address,
		Status:  h.nodeStatus(primary.ID),
	}
	// Return the observed clock so the client can advance its session clock;
	// set before any status is written so it also rides the tombstone 404.
	if len(survivors) > 0 {
		setSessionClockHeader(w, survivorsMaxClock(survivors))
	}
	switch len(survivors) {
	case 0:
		// No replica held this key; return node info with no value.
	case 1:
		if survivors[0].Deleted {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		resp.Value = survivors[0].Value
	default:
		resp.Siblings = survivors
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

func (h *Handler) GetNode(w http.ResponseWriter, req *http.Request) {
	key := strings.TrimPrefix(req.URL.Path, keysPrefix)
	if key == "" {
		http.Error(w, errKeyRequired, http.StatusBadRequest)
		return
	}

	if req.Header.Get(headerXProxiedFrom) != "" {
		h.handleReplicaRead(w, key)
		return
	}

	if m, ok := h.memberList.Get(h.selfID); ok && m.Bootstrapping {
		http.Error(w, errNodeBootstrapping, http.StatusServiceUnavailable)
		return
	}

	// Serial reads take the paxos path: a majority prepare that finishes any
	// in-flight round, giving linearizability instead of quorum freshness.
	if req.URL.Query().Get(consistencyParam) == consistencySerial {
		h.serialRead(w, key)
		return
	}

	readQuorum, err := h.requestedQuorum(req, h.readQuorum)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	session, err := parseSessionClock(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Consistent read: fan out to the replica set, merge sibling sets, and
	// return the canonical result - either a single value or a siblings list.
	// Reads use the same healthy walk as writes so a fallback node that took a
	// sloppy write is included in the read set.
	nodes, _ := h.ring.GetHealthyReplicationNodes(key, h.replicationFactor)
	if len(nodes) == 0 {
		http.Error(w, errNoNodes, http.StatusServiceUnavailable)
		return
	}
	RecordKeyLookup()

	readNodes := h.filterReadNodes(nodes)
	if len(readNodes) == 0 {
		http.Error(w, errNoNodes, http.StatusServiceUnavailable)
		return
	}

	// Clamp to the replicas that may actually answer: the whole read set for a
	// cluster-wide level, only the local-DC members for a LOCAL_ one. A local
	// level with no local replica for this key is unsatisfiable, not merely
	// short, so it fails rather than silently widening to the remote DC.
	available := h.countable(readQuorum, readNodes)
	if available == 0 {
		http.Error(w, errNoLocalReplicas, http.StatusServiceUnavailable)
		return
	}
	readQuorum.size = min(readQuorum.size, available)

	responses, ok := h.quorumReadFanOut(readNodes, key, readQuorum)
	if !ok {
		http.Error(w, "read quorum not met", http.StatusServiceUnavailable)
		return
	}

	survivors := mergeResponses(responses)

	responses, survivors, satisfied := h.enforceSessionClock(session, readNodes, key, responses, survivors)
	if !satisfied {
		http.Error(w, "session clock not satisfiable", http.StatusServiceUnavailable)
		return
	}

	addrByID := make(map[string]string, len(readNodes))
	for _, n := range readNodes {
		addrByID[n.ID] = n.Address
	}
	if stale := staleReplicas(responses, survivors, addrByID); len(stale) > 0 {
		go h.repairReplicas(key, survivors, stale)
	}

	h.writeKeyResponse(w, nodes[0], survivors)
}

// enforceSessionClock applies the session guarantee to a completed quorum
// read. If the merged survivors do not cover the client's session clock, the
// quorum read hit only replicas that have not yet seen the session's writes
// (the sloppy-quorum visibility window): escalate once to every read node and
// re-merge. satisfied=false means even the full replica set cannot produce a
// covering result and the read must fail rather than silently violating
// read-your-writes. An empty session clock is always satisfied.
func (h *Handler) enforceSessionClock(session map[string]uint64, readNodes []*ring.Node, key string, responses []NodeResponse, survivors []SiblingResponse) ([]NodeResponse, []SiblingResponse, bool) {
	if len(session) == 0 || clockCovered(session, survivorsMaxClock(survivors)) {
		return responses, survivors, true
	}
	if len(responses) < len(readNodes) {
		if all := h.readAllFanOut(readNodes, key); len(all) > 0 {
			responses = all
			survivors = mergeResponses(responses)
		}
	}
	return responses, survivors, clockCovered(session, survivorsMaxClock(survivors))
}

// quorumFanOut fans out a write operation to all non-self replica nodes,
// collects results until quorum is met, and returns the ack count (including
// self's pre-counted ack), in-flight count, failed node IDs, and the result
// channel so the caller can drain remaining results for hint buffering.
func (h *Handler) quorumFanOut(nodes []*ring.Node, spec quorumSpec, op func(*ring.Node) replicaResult) (acks, remaining int, failed []string, ch <-chan replicaResult) {
	counts := h.ackCounter(spec, nodes)
	// Self's local write always counts: the coordinator is in its own DC, so
	// it satisfies a LOCAL_ level as readily as a cluster-wide one.
	acks = 1
	inner := make(chan replicaResult, len(nodes))
	pending := 0
	for _, n := range nodes {
		if n.ID == h.selfID {
			continue
		}
		pending++
		go func(n *ring.Node) { inner <- op(n) }(n)
	}
	// If quorum is already satisfied by self's ack (e.g. W=1), don't wait at
	// all: the fan-out still happens, and the caller's hint-buffering goroutine
	// drains the channel for failures.
	// A remote-DC reply under a LOCAL_ level is collected but not counted, so
	// the loop keeps waiting on local replicas rather than stopping early on
	// acks that cannot satisfy the quorum.
	collected := 0
	for collected < pending && acks < spec.size {
		r := <-inner
		collected++
		switch {
		case r.err != nil:
			failed = append(failed, r.nodeID)
		case counts(r.nodeID):
			acks++
		}
	}
	return acks, pending - collected, failed, inner
}

func (h *Handler) PutKey(w http.ResponseWriter, req *http.Request) {
	key := strings.TrimPrefix(req.URL.Path, keysPrefix)
	if key == "" {
		http.Error(w, errKeyRequired, http.StatusBadRequest)
		return
	}
	var body PutKeyRequest
	if !decodeBody(w, req, h.keyBodyLimit(req), &body) {
		return
	}
	if body.Value == "" {
		http.Error(w, "value is required", http.StatusBadRequest)
		return
	}

	incoming := store.VectorClockVersion{Clocks: body.Clocks}
	if incoming.Clocks == nil {
		incoming.Clocks = make(map[string]uint64)
	}

	// Replica write: store as-is without fan-out or quorum tracking.
	if req.Header.Get(headerXProxiedFrom) != "" {
		if err := h.store.Put(key, body.Value, incoming); err != nil {
			http.Error(w, "store write failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	h.coordinateWrite(w, req, key, incoming, keyWrite{
		value:  body.Value,
		errMsg: "store write failed",
	})
}

// keyWrite describes one client mutation flowing through the coordinator
// write path: a value write, or a tombstone when deleted is set. errMsg is
// the status text for local store failures.
type keyWrite struct {
	value   string
	deleted bool
	errMsg  string
}

// coordinateWrite is the shared coordinator write path behind PutKey and
// DeleteKey (everything after the replica passthrough): quorum and CAS
// resolution, primary routing for CAS, clock bootstrapping, the local store
// mutation, sloppy quorum fan-out with hint buffering, and the session clock
// response.
func (h *Handler) coordinateWrite(w http.ResponseWriter, req *http.Request, key string, incoming store.VectorClockVersion, wr keyWrite) {
	if m, ok := h.memberList.Get(h.selfID); ok && m.Bootstrapping {
		http.Error(w, errNodeBootstrapping, http.StatusServiceUnavailable)
		return
	}

	// Resolve the write quorum and CAS mode before touching the store so an
	// invalid consistency level or cas param rejects the request without side
	// effects.
	writeQuorum, err := h.requestedQuorum(req, h.writeQuorum)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	useCAS, err := requestedCAS(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// CAS mutations run a paxos round among the key's replicas: writers
	// racing through any coordinators serialize on ballot order and majority
	// intersection instead of forking into siblings. The clocks field is the
	// client's precondition there — an absent one means "expect no current
	// value" — so no bootstrap applies.
	if useCAS {
		h.paxosCAS(w, key, incoming, wr)
		return
	}

	// Bootstrap clock from the current local entry if the client didn't
	// provide one, so a blind overwrite dominates the existing value rather
	// than equaling it (an equal clock would be dropped as an idempotent
	// write). When the client did provide one, still raise this
	// coordinator's own counter to its local high-water mark first: a
	// client retrying from a stale base through the same coordinator would
	// otherwise mint the exact version of the earlier attempt for a
	// different value — replicas holding the first write drop the second as
	// idempotent while the rest apply it, a divergence anti-entropy can
	// never repair. Raising only the self component keeps sibling
	// semantics: writes racing through different coordinators still
	// surface as siblings.
	if len(incoming.Clocks) == 0 {
		incoming.Clocks = h.bootstrapClock(key)
	} else {
		h.raiseSelfCounter(key, incoming.Clocks)
	}

	// Primary write: increment self's counter and apply locally.
	version := incoming.Increment(h.selfID)
	if err := h.applyLocalWrite(key, wr, version); err != nil {
		http.Error(w, wr.errMsg, http.StatusServiceUnavailable)
		return
	}

	// Sloppy quorum: fan out to the first RF *healthy* nodes on the ring and
	// wait for W acks. Unhealthy replicas are skipped in favor of the next
	// healthy nodes (so the write stays available while any W healthy nodes
	// exist) and each skipped intended owner gets a hint for later replay. The
	// fan-out happens even when self's ack already satisfies quorum (W=1) so
	// replicas still receive the write without waiting on anti-entropy.
	nodes, skipped := h.ring.GetHealthyReplicationNodes(key, h.replicationFactor)
	// Clamp to the replicas whose acks can count — the local-DC subset under a
	// LOCAL_ level. Self is always one of them, so a local level stays
	// satisfiable by the coordinator alone even when every local peer is down.
	writeQuorum.size = min(writeQuorum.size, max(h.countable(writeQuorum, nodes), 1))
	acks, remaining, failed, resultCh := h.quorumFanOut(nodes, writeQuorum, func(n *ring.Node) replicaResult {
		return replicaResult{n.ID, h.replicateWriteToSync(n.Address, n.DC, key, wr, version.Clocks)}
	})

	if h.hintStore != nil {
		h.bufferHints(
			hintstore.Hint{Key: key, Value: wr.value, Deleted: wr.deleted, Clocks: version.Clocks},
			append(failed, nodeIDs(skipped)...), remaining, resultCh,
		)
	}

	if acks < writeQuorum.size {
		http.Error(w, "write quorum not met", http.StatusServiceUnavailable)
		return
	}
	// Return the write's clock so the client can chain CAS writes and demand
	// read-your-writes on later session reads.
	setSessionClockHeader(w, version.Clocks)
	w.WriteHeader(http.StatusNoContent)
}

// applyLocalWrite applies wr to the local store at version v.
func (h *Handler) applyLocalWrite(key string, wr keyWrite, v store.VectorClockVersion) error {
	if wr.deleted {
		return h.store.Delete(key, v)
	}
	return h.store.Put(key, wr.value, v)
}

type DeleteKeyRequest struct {
	Clocks map[string]uint64 `json:"clocks,omitempty"`
}

// raiseSelfCounter lifts clocks' component for this coordinator to the
// highest value any local sibling of key carries, so the subsequent
// increment can never reissue a version this coordinator already minted.
func (h *Handler) raiseSelfCounter(key string, clocks map[string]uint64) {
	entry, ok, err := h.store.Get(key)
	if err != nil || !ok {
		return
	}
	for _, sib := range entry.Siblings {
		if c := sib.Version.Clocks[h.selfID]; clocks[h.selfID] < c {
			clocks[h.selfID] = c
		}
	}
}

// bootstrapClock returns a vector clock that takes the max of all sibling clocks
// for key. Used to seed delete tombstones so they causally dominate the current value.
func (h *Handler) bootstrapClock(key string) map[string]uint64 {
	clocks := make(map[string]uint64)
	entry, ok, err := h.store.Get(key)
	if err != nil {
		log.Printf("bootstrap clock %s: %v", key, err)
		return clocks
	}
	if ok {
		for _, sib := range entry.Siblings {
			for nodeID, c := range sib.Version.Clocks {
				if clocks[nodeID] < c {
					clocks[nodeID] = c
				}
			}
		}
	}
	return clocks
}

func (h *Handler) DeleteKey(w http.ResponseWriter, req *http.Request) {
	key := strings.TrimPrefix(req.URL.Path, keysPrefix)
	if key == "" {
		http.Error(w, errKeyRequired, http.StatusBadRequest)
		return
	}
	var body DeleteKeyRequest
	if !decodeBody(w, req, h.keyBodyLimit(req), &body) {
		return
	}

	incoming := store.VectorClockVersion{Clocks: body.Clocks}
	if incoming.Clocks == nil {
		incoming.Clocks = make(map[string]uint64)
	}

	// Replica delete: store tombstone as-is without fan-out.
	if req.Header.Get(headerXProxiedFrom) != "" {
		if err := h.store.Delete(key, incoming); err != nil {
			http.Error(w, "store delete failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	h.coordinateWrite(w, req, key, incoming, keyWrite{
		deleted: true,
		errMsg:  "store delete failed",
	})
}

// replicateWriteToSync sends a replica sub-write (a value write, or a
// tombstone when wr.deleted is set) to addr and returns an error if the
// request fails or the replica responds with a non-204 status. dc is the
// target's data center, which selects the timeout budget for the hop; "" means
// unknown and takes the same-DC budget.
func (h *Handler) replicateWriteToSync(address, dc, key string, wr keyWrite, clocks map[string]uint64) error {
	method, payload := http.MethodPut, any(PutKeyRequest{Value: wr.value, Clocks: clocks})
	if wr.deleted {
		method, payload = http.MethodDelete, any(DeleteKeyRequest{Clocks: clocks})
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, h.replicaKeyURL(address, key), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(contentTypeHeader, contentTypeJSON)
	req.Header.Set(headerXProxiedFrom, h.selfID)
	resp, err := h.clientForDC(dc).Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("replica returned %d", resp.StatusCode)
	}
	return nil
}

// replicateToSync sends a replica value write to addr: see replicateWriteToSync.
func (h *Handler) replicateToSync(address, dc, key, value string, clocks map[string]uint64) error {
	return h.replicateWriteToSync(address, dc, key, keyWrite{value: value}, clocks)
}

// replicateDeleteToSync sends a replica tombstone to addr: see replicateWriteToSync.
func (h *Handler) replicateDeleteToSync(address, dc, key string, clocks map[string]uint64) error {
	return h.replicateWriteToSync(address, dc, key, keyWrite{deleted: true}, clocks)
}

// replicaKeyURL is the /keys/ URL for key on the node at address. The key is
// the decoded path the client sent, so it must be escaped again on the way
// out: concatenated raw, a "?" or "#" in it ends the path early and the
// replica stores the write under a truncated key (an ack that counts toward
// quorum for the wrong key), and a "%" fails to parse at all. "/" is left
// as-is, which the replica's TrimPrefix reads back unchanged.
func (h *Handler) replicaKeyURL(address, key string) string {
	u := url.URL{Scheme: h.scheme, Host: address, Path: keysPrefix + key}
	return u.String()
}

// readFromReplica fetches the local entry for key from a replica node. The
// response includes the vector clock so the coordinator can merge versions.
func (h *Handler) readFromReplica(address, key string) (NodeResponse, error) {
	req, err := http.NewRequest(http.MethodGet, h.replicaKeyURL(address, key), nil)
	if err != nil {
		return NodeResponse{}, err
	}
	req.Header.Set(headerXProxiedFrom, h.selfID)
	resp, err := h.replicaClient.Do(req)
	if err != nil {
		return NodeResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var nr NodeResponse
	if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
		return NodeResponse{}, err
	}
	return nr, nil
}

func (h *Handler) GetStats(w http.ResponseWriter, req *http.Request) {
	s := h.aggregator.GetStats()
	RecordVariance(s.Variance)
	RecordHealthStats(s.HealthyNodes, s.SuspectNodes, s.DeadNodes)
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(s); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

func (h *Handler) GetReplicationNodes(w http.ResponseWriter, req *http.Request) {
	var body ReplicateRequest
	if !decodeBody(w, req, h.maxBodyBytes, &body) {
		return
	}
	if body.Key == "" {
		http.Error(w, errKeyRequired, http.StatusBadRequest)
		return
	}
	if body.Factor < 1 {
		http.Error(w, "factor must be at least 1", http.StatusBadRequest)
		return
	}
	if body.Factor > maxReplicationFactor {
		http.Error(w, "factor exceeds maximum allowed value", http.StatusBadRequest)
		return
	}
	nodes := h.ring.GetReplicationNodes(body.Key, body.Factor)
	if len(nodes) == 0 {
		http.Error(w, errNoNodes, http.StatusServiceUnavailable)
		return
	}
	resp := ReplicateResponse{
		Key:   body.Key,
		Nodes: make([]NodeResponse, 0, len(nodes)),
	}
	for _, n := range nodes {
		resp.Nodes = append(resp.Nodes, NodeResponse{ID: n.ID, Address: n.Address, Status: h.nodeStatus(n.ID)})
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

func (h *Handler) Health(w http.ResponseWriter, req *http.Request) {
	s := h.aggregator.GetStats()
	resp := map[string]any{
		"status":        "ok",
		"total_nodes":   s.TotalNodes,
		"healthy_nodes": s.HealthyNodes,
		"suspect_nodes": s.SuspectNodes,
		"dead_nodes":    s.DeadNodes,
		"uptime":        time.Since(h.startTime).String(),
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

func (h *Handler) Gossip(w http.ResponseWriter, req *http.Request) {
	var body GossipRequest
	if !decodeBody(w, req, h.maxBodyBytes, &body) {
		return
	}
	h.memberList.Merge(body.Members)
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(h.memberList.GetAll()); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// SyncStateResponse is returned by GET /sync. Root is a hash of all bucket
// hashes; a matching root means the two nodes are in sync. Buckets narrows
// divergence to a specific key range without transferring any keys.
type SyncStateResponse struct {
	Root    uint32   `json:"root"`
	Buckets []uint32 `json:"buckets"`
}

type SyncKeysRequest struct {
	Keys []string `json:"keys"`
}

// SyncSibling carries a single causally-distinct version of a key, including
// the vector clock needed for the receiving node to apply it correctly.
type SyncSibling struct {
	Value   string            `json:"value,omitempty"`
	Deleted bool              `json:"deleted,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"`
}

type SyncKeysResponse struct {
	Entries map[string][]SyncSibling `json:"entries"`
}

// SyncBucketKeysResponse is returned by GET /sync/bucket-keys.
type SyncBucketKeysResponse struct {
	Keys []string `json:"keys"`
}

// GetSyncBucketKeys returns the key names in a specific bucket of a vnode range.
// Used by the primary during bidirectional anti-entropy to discover keys the
// replica holds that the primary does not.
func (h *Handler) GetSyncBucketKeys(w http.ResponseWriter, req *http.Request) {
	vnodeParam := req.URL.Query().Get("vnode")
	bucketParam := req.URL.Query().Get("bucket")
	if vnodeParam == "" || bucketParam == "" {
		http.Error(w, "vnode and bucket params required", http.StatusBadRequest)
		return
	}
	parsedVnode, err := strconv.ParseUint(vnodeParam, 10, 32)
	if err != nil {
		http.Error(w, "invalid vnode param", http.StatusBadRequest)
		return
	}
	parsedBucket, err := strconv.Atoi(bucketParam)
	if err != nil || parsedBucket < 0 || parsedBucket >= merkle.BucketCount {
		http.Error(w, "invalid bucket param", http.StatusBadRequest)
		return
	}
	vnodeHash := uint32(parsedVnode)

	// Fast path: serve from the pre-maintained tree without a store scan.
	if h.syncTrees != nil {
		if keys, ok := h.syncTrees.BucketKeys(vnodeHash, parsedBucket); ok {
			writeBucketKeys(w, keys)
			return
		}
	}

	// Fallback: scan the store for keys in the vnode range and bucket.
	vr, ok := h.ring.GetVnodeRange(vnodeHash)
	if !ok {
		http.Error(w, "unknown vnode", http.StatusNotFound)
		return
	}
	hashes, err := h.store.KeyHashes()
	if err != nil {
		log.Printf("sync bucket keys scan: %v", err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	var keys []string
	for key := range hashes {
		if vr.Contains(merkle.HashKey(key)) && merkle.BucketIndex(key) == parsedBucket {
			keys = append(keys, key)
		}
	}
	writeBucketKeys(w, keys)
}

// writeBucketKeys encodes a bucket-keys response, normalizing a nil slice to an
// empty array so the JSON is `[]` rather than `null`.
func writeBucketKeys(w http.ResponseWriter, keys []string) {
	if keys == nil {
		keys = []string{}
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncBucketKeysResponse{Keys: keys}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// PushSyncEntries applies a batch of entries sent by a primary node. The
// request body uses the same format as the SyncKeysResponse so the primary can
// reuse its existing serialization path.
func (h *Handler) PushSyncEntries(w http.ResponseWriter, req *http.Request) {
	var body SyncKeysResponse
	if !decodeBody(w, req, h.maxInternalBodyBytes, &body) {
		return
	}
	for key, sibs := range body.Entries {
		for _, sib := range sibs {
			v := store.VectorClockVersion{Clocks: sib.Clocks}
			var err error
			if sib.Deleted {
				err = h.store.Delete(key, v)
			} else {
				err = h.store.Put(key, sib.Value, v)
			}
			if err != nil {
				log.Printf("sync push apply %s: %v", key, err)
			}
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

// GetSyncState returns the root hash and per-bucket hashes for the requested
// vnode (?vnode=<endHash>). It serves from the pre-maintained Merkle tree when
// available, falling back to an on-the-fly scan of the local store. Both paths
// produce identical hashes (the tree and the scan share ComputeBucketHash /
// ComputeRootHash).
func (h *Handler) GetSyncState(w http.ResponseWriter, req *http.Request) {
	param := req.URL.Query().Get("vnode")
	if param == "" {
		http.Error(w, "vnode param required", http.StatusBadRequest)
		return
	}
	parsed, err := strconv.ParseUint(param, 10, 32)
	if err != nil {
		http.Error(w, "invalid vnode param", http.StatusBadRequest)
		return
	}
	vnodeHash := uint32(parsed)

	// Fast path: serve from the pre-maintained tree without a store scan.
	if h.syncTrees != nil {
		if root, buckets, ok := h.syncTrees.SyncState(vnodeHash); ok {
			writeSyncState(w, root, buckets)
			return
		}
	}

	// Fallback: recompute bucket hashes by scanning the local store.
	vr, ok := h.ring.GetVnodeRange(vnodeHash)
	if !ok {
		http.Error(w, "unknown vnode", http.StatusNotFound)
		return
	}
	hashes, err := h.store.KeyHashes()
	if err != nil {
		log.Printf("sync state scan: %v", err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	buckets := make([]map[string]uint32, merkle.BucketCount)
	for i := range buckets {
		buckets[i] = make(map[string]uint32)
	}
	for key, hash := range hashes {
		if !vr.Contains(merkle.HashKey(key)) {
			continue
		}
		buckets[merkle.BucketIndex(key)][key] = hash
	}
	bucketHashes := make([]uint32, merkle.BucketCount)
	for i, entries := range buckets {
		bucketHashes[i] = merkle.ComputeBucketHash(entries)
	}
	writeSyncState(w, merkle.ComputeRootHash(bucketHashes), bucketHashes)
}

// writeSyncState encodes a sync-state response from a root and its bucket hashes.
func writeSyncState(w http.ResponseWriter, root uint32, buckets []uint32) {
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncStateResponse{Root: root, Buckets: buckets}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// GetSyncKeys returns the full entry (all siblings with vector clocks) for
// each requested key. Used by the anti-entropy loop to fetch entries from a
// divergent bucket so the caller can apply repairs via the normal write path.
func (h *Handler) GetSyncKeys(w http.ResponseWriter, req *http.Request) {
	var body SyncKeysRequest
	if !decodeBody(w, req, h.maxInternalBodyBytes, &body) {
		return
	}
	entries := make(map[string][]SyncSibling, len(body.Keys))
	for _, key := range body.Keys {
		entry, ok, err := h.store.Get(key)
		if err != nil {
			log.Printf("sync keys read %s: %v", key, err)
			continue
		}
		if !ok {
			continue
		}
		sibs := make([]SyncSibling, len(entry.Siblings))
		for i, sib := range entry.Siblings {
			sibs[i] = SyncSibling{Value: sib.Value, Deleted: sib.Deleted, Clocks: sib.Version.Clocks}
		}
		entries[key] = sibs
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(SyncKeysResponse{Entries: entries}); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}
