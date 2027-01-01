package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
)

// handleReplicaRead serves a sub-read from a coordinator, returning the local
// entry (including any siblings) for clock merging on the coordinator side.
func (h *Handler) handleReplicaRead(w http.ResponseWriter, key string) {
	resp := NodeResponse{ID: h.selfID, Status: h.nodeStatus(h.selfID)}
	entry, ok, err := h.store.Get(key)
	if err != nil {
		slog.Error("read: replica read failed", "key", key, "err", err)
		http.Error(w, errLocalRead, http.StatusInternalServerError)
		return
	}
	if ok {
		resp = h.localEntryResponse(key, entry)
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

// leavingOwners returns the skipped owners that are leaving and not
// bootstrapping: the ones a read should still ask. See MemberLeaving.
func (h *Handler) leavingOwners(skipped []*ring.Node) []*ring.Node {
	var out []*ring.Node
	for _, n := range skipped {
		if m, ok := h.memberList.Get(n.ID); ok && m.Status == gossip.MemberLeaving && !m.Bootstrapping {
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
		r, err := h.readFromReplica(node, key)
		return readResult{nodeID: node.ID, resp: r, err: err}
	}
	entry, ok, err := h.store.Get(key)
	if err != nil {
		return readResult{nodeID: node.ID, err: err}
	}
	r := NodeResponse{ID: h.selfID, Status: h.nodeStatus(h.selfID)}
	if ok {
		r = h.localEntryResponse(key, entry)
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
// survivors. A set of only tombstones (one, or several from concurrent
// deletes) becomes a 404; multiple survivors otherwise are returned as a
// sibling conflict.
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
	if allDeleted(survivors) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	switch len(survivors) {
	case 0:
		// No replica held this key; return node info with no value.
	case 1:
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
	nodes, skipped := h.ring.GetHealthyReplicationNodes(key, h.replicationFactor)
	if len(nodes) == 0 {
		http.Error(w, errNoNodes, http.StatusServiceUnavailable)
		return
	}
	h.observer.KeyLookup()

	// A leaving owner is skipped for writes but still holds every value it
	// took before the leave, and it answers replica reads until its dead
	// notice. Read it too, and wait for one more answer per leaving owner,
	// so the read still overlaps both the owners' older writes and the
	// substitutes' newer ones.
	leaving := h.leavingOwners(skipped)
	readNodes := append(h.filterReadNodes(nodes), leaving...)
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
	readQuorum.size = min(readQuorum.size+h.countable(readQuorum, leaving), available)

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

// replicaKeyURL is the /keys/ URL for key on the node at address. The key is
// the decoded path the client sent, so it must be escaped again on the way
// out: concatenated raw, a "?" or "#" in it ends the path early and the
// replica stores the write under a truncated key (an ack that counts toward
// quorum for the wrong key), and a "%" fails to parse at all. "/" is
// escaped too: left raw, a key like "x/../victim" or "a//b" goes out as a
// path the replica's mux cleans and redirects to a different key. As
// "%2F" the mux matches the path as sent, and the replica's decoded
// req.URL.Path gives back the exact key.
func (h *Handler) replicaKeyURL(address, key string) string {
	u := url.URL{Scheme: h.scheme, Host: address, Path: keysPrefix + key, RawPath: keysPrefix + url.PathEscape(key)}
	return u.String()
}

// readFromReplica fetches the local entry for key from a replica node. The
// response includes the vector clock so the coordinator can merge versions.
// A replica in another DC gets the WAN budget (see clientForDC).
func (h *Handler) readFromReplica(node *ring.Node, key string) (NodeResponse, error) {
	req, err := http.NewRequest(http.MethodGet, h.replicaKeyURL(node.Address, key), nil)
	if err != nil {
		return NodeResponse{}, err
	}
	req.Header.Set(headerXProxiedFrom, h.selfID)
	resp, err := h.clientForDC(node.DC).Do(req)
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
