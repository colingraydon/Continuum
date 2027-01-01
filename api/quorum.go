package api

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/colingraydon/continuum/internal/ring"
)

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
// mapped against the replication factor (one=1, quorum=RF/2+1, all=RF). When
// the param is absent, the process default applies: the configured default
// level if there is one (see HandlerConfig.DefaultConsistency), else dflt. LOCAL_
// levels size against the coordinator's own DC target instead of the
// cluster-wide RF. An unrecognized or unusable level is an error; callers must
// reject the request with 400 before touching the store. "all" means all
// current replicas — like the configured W/R it is later clamped to the
// available replica set, so it tracks membership rather than acting as a hard
// durability floor.
func (h *Handler) requestedQuorum(req *http.Request, dflt int) (quorumSpec, error) {
	level := req.URL.Query().Get(consistencyParam)
	if level == "" {
		if h.defaultConsistency == "" {
			return quorumSpec{size: dflt}, nil
		}
		level = h.defaultConsistency
	}
	return h.levelQuorum(level)
}

// levelQuorum maps one named consistency level to its quorum.
func (h *Handler) levelQuorum(level string) (quorumSpec, error) {
	switch level {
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

// MultiDCDefaultConsistency is the default level for key requests that name
// none, on a node with per-DC replica targets and no explicit WRITE_QUORUM or
// READ_QUORUM. A cluster-wide majority of the summed RF needs acks from more
// than one DC (4 of 6 for us-east:3,eu-west:3), so it would put a WAN round
// trip on every default request and fail them all while one DC is down.
const MultiDCDefaultConsistency = consistencyLocalQuorum

// ValidateDefaultConsistency reports whether level can be the process-wide
// default for key requests. serial is refused because it is GET-only, and the
// LOCAL_ levels need per-DC replica targets (multiDC) to size against.
func ValidateDefaultConsistency(level string, multiDC bool) error {
	switch level {
	case consistencyOne, consistencyQuorum, consistencyAll:
		return nil
	case consistencyLocalOne, consistencyLocalQuorum:
		if !multiDC {
			return errors.New(errNoLocalDC)
		}
		return nil
	default:
		return fmt.Errorf("unknown consistency level %q (want one, quorum, all, local_one, or local_quorum)", level)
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

// replicaResult carries the outcome of a single replica fan-out attempt.
type replicaResult struct {
	nodeID string
	err    error
}

// containsNode reports whether id is one of nodes.
func containsNode(nodes []*ring.Node, id string) bool {
	for _, n := range nodes {
		if n.ID == id {
			return true
		}
	}
	return false
}

// quorumFanOut fans out a write operation to all non-self replica nodes,
// collects results until quorum is met, and returns the ack count (including
// self's pre-counted ack when self is one of nodes), in-flight count, failed
// node IDs, and the result channel so the caller can drain remaining results
// for hint buffering.
func (h *Handler) quorumFanOut(nodes []*ring.Node, spec quorumSpec, op func(*ring.Node) replicaResult) (acks, remaining int, failed []string, ch <-chan replicaResult) {
	counts := h.ackCounter(spec, nodes)
	// Self's local write counts only when self is one of the replicas: the
	// coordinator is in its own DC, so it then satisfies a LOCAL_ level as
	// readily as a cluster-wide one. A coordinator outside the replica set
	// holds no replica, and counting it would let W replicas' worth of acks
	// come from W-1 replicas, breaking the W+R>RF overlap (#201).
	if containsNode(nodes, h.selfID) {
		acks = 1
	}
	inner := make(chan replicaResult, len(nodes))
	pending := 0
	for _, n := range nodes {
		if n.ID == h.selfID {
			continue
		}
		pending++
		go func(n *ring.Node) { inner <- op(n) }(n)
	}
	// If quorum is already satisfied by self's ack (e.g. W=1 on a replica),
	// don't wait at all: the fan-out still happens, and the caller's hint-buffering goroutine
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
