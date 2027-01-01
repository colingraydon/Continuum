package api

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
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
	errLocalWrite        = "local store write failed"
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
	// DefaultConsistency, when non-empty, is the consistency level for key
	// requests that do not pass ?consistency=, in place of WriteQuorum and
	// ReadQuorum. Callers validate it with ValidateDefaultConsistency. Empty
	// keeps the numeric quorums.
	DefaultConsistency string
	ReplicaTimeout     time.Duration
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
	// CASRing, when non-nil, is the seat ring paxos voters are resolved
	// from: a ring that keeps every member ever seen, dead ones included,
	// so a key's CAS replica set does not shift when failure detection
	// drops a member from the placement ring. Keep it current with
	// TrackCASSeat from the membership callback. Nil falls back to the
	// placement ring, which is only safe when no member can die (tests).
	CASRing *ring.Ring
	// TLS, when non-nil, makes every node-to-node request HTTPS, verified with
	// this configuration. It must match the cluster: either every node serves
	// TLS or none does. Nil keeps plaintext HTTP. See internal/tlsconf.
	TLS *tls.Config
	// RequirePeerCert refuses the node-to-node routes (see isPeerRequest)
	// to callers that did not present a certificate the server verified.
	// The server's TLS config must request client certificates.
	RequirePeerCert bool
	// APITokens, when non-empty, require "Authorization: Bearer <token>" on
	// every route except GET /health and GET /metrics, and are attached to
	// this node's own node-to-node requests (see internal/apitoken). Every
	// node must hold the same tokens. Empty leaves the API open.
	APITokens apitoken.Tokens
	// Observer receives request and key-lookup events. Nil drops them.
	Observer Observer
	// MetricsHandler, when non-nil, is served at GET /metrics. The node
	// passes internal/metrics' handler; nil leaves the route unregistered.
	MetricsHandler http.Handler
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
	ring *ring.Ring
	// casRing holds the CAS seats; see HandlerConfig.CASRing.
	casRing    *ring.Ring
	aggregator *stats.Aggregator
	memberList *gossip.MemberList
	store      *store.Store
	hintStore  *hintstore.HintStore
	// hintWriters tracks the goroutines bufferHints leaves behind to collect
	// late replica results; see WaitForHintWrites.
	hintWriters sync.WaitGroup
	// leave refuses writes once a graceful leave drains; see DrainForLeave.
	leave     leaveGate
	syncTrees SyncTreeProvider
	selfID    string
	// selfDC is this node's data center, the scope for LOCAL_ consistency
	// levels. Empty when unlabeled, which disqualifies those levels.
	selfDC            string
	replicationFactor int
	writeQuorum       int
	readQuorum        int
	// defaultConsistency replaces writeQuorum/readQuorum for requests with no
	// ?consistency= param; see HandlerConfig.DefaultConsistency.
	defaultConsistency string
	startTime          time.Time
	replicaClient      *http.Client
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
	// crossDCCASClient is casClient for a replica in another DC: twice the
	// WAN replica budget. Selected by casClientForDC.
	crossDCCASClient *http.Client
	// acceptor holds this node's replica-side paxos state for conditional
	// writes. Defaults to memory-only; main installs a persistent one
	// alongside a persistent store (see SetPaxosAcceptor).
	acceptor *paxos.Acceptor
	// ballotCounter is the high-water mark of paxos ballots minted or
	// observed by this node's coordinator side.
	ballotCounter atomic.Uint64
	// clockCounter is the high-water mark of the self clock components this
	// node minted for keys it does not own; see nextClockCounter.
	clockCounter atomic.Uint64

	// apiTokens gate the routes; see HandlerConfig.APITokens.
	apiTokens apitoken.Tokens
	// observer and metricsHandler: see HandlerConfig.
	observer       Observer
	metricsHandler http.Handler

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
		casRing:              casRingOr(cfg.CASRing, r),
		aggregator:           stats.NewAggregator(r, ml),
		memberList:           ml,
		store:                s,
		hintStore:            hs,
		selfID:               cfg.SelfID,
		selfDC:               cfg.SelfDC,
		replicationFactor:    cfg.ReplicationFactor,
		writeQuorum:          cfg.WriteQuorum,
		readQuorum:           cfg.ReadQuorum,
		defaultConsistency:   cfg.DefaultConsistency,
		startTime:            time.Now(),
		replicaClient:        nodeClient(cfg.ReplicaTimeout, transport),
		crossDCClient:        nodeClient(crossDCTimeout(cfg), transport),
		casClient:            nodeClient(2*cfg.ReplicaTimeout, transport),
		crossDCCASClient:     nodeClient(2*crossDCTimeout(cfg), transport),
		acceptor:             paxos.NewAcceptor(),
		scheme:               NodeScheme(cfg.TLS),
		requirePeerCert:      cfg.RequirePeerCert,
		apiTokens:            cfg.APITokens,
		observer:             observerOrNop(cfg.Observer),
		metricsHandler:       cfg.MetricsHandler,
		maxBodyBytes:         orDefault(cfg.MaxBodyBytes, DefaultMaxBodyBytes),
		maxInternalBodyBytes: orDefault(cfg.MaxInternalBodyBytes, DefaultMaxInternalBodyBytes),
	}
}

// nodeClient builds a client for node-to-node requests. It never follows
// redirects: a peer has no reason to send one, and following it resends the
// same method and body to another path, so a sub-write would land on a
// different key while its ack still counted toward quorum.
func nodeClient(timeout time.Duration, transport http.RoundTripper) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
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
	return apitoken.Transport(cfg.APITokens, baseTransport(cfg))
}

// baseTransport is the node-to-node transport before the API token is added:
// the injected one, a TLS clone of the default, or nil for the default.
func baseTransport(cfg HandlerConfig) http.RoundTripper {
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
	if h.isRemoteDC(nodeDC) {
		return h.crossDCClient
	}
	return h.replicaClient
}

// isRemoteDC reports whether a peer labeled nodeDC sits in another DC. Both
// labels must be set.
func (h *Handler) isRemoteDC(nodeDC string) bool {
	return h.selfDC != "" && nodeDC != "" && h.selfDC != nodeDC
}

// casClientForDC is clientForDC for paxos phase requests: the same DC rule,
// on the CAS budgets.
func (h *Handler) casClientForDC(nodeDC string) *http.Client {
	if h.isRemoteDC(nodeDC) {
		return h.crossDCCASClient
	}
	return h.casClient
}

// SetSyncTreeProvider installs the provider used to serve anti-entropy sync
// state without a store scan. Wired in main after the anti-entropy manager is
// built; when unset (e.g. in tests) the sync endpoints fall back to scanning.
func (h *Handler) SetSyncTreeProvider(p SyncTreeProvider) {
	h.syncTrees = p
}
