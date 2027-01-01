package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/ring"
)

// errSelfNode refuses a POST or DELETE /nodes naming the serving node. The
// node owns its own member entry; replacing it or marking it dead would cut
// the node off from the cluster.
const errSelfNode = "cannot add or remove the node serving this request"

// nodeIDs extracts the IDs of a node slice.
func nodeIDs(nodes []*ring.Node) []string {
	ids := make([]string, len(nodes))
	for i, n := range nodes {
		ids[i] = n.ID
	}
	return ids
}

func (h *Handler) nodeStatus(id string) string {
	m, ok := h.memberList.Get(id)
	if !ok {
		return "unknown"
	}
	return m.Status.String()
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
	if body.ID == h.selfID {
		http.Error(w, errSelfNode, http.StatusBadRequest)
		return
	}
	h.memberList.AddWithGossip(body.ID, body.Address, body.GossipAddress)
	w.WriteHeader(http.StatusCreated)
	node := NodeResponse{ID: body.ID, Address: body.Address, Status: "alive"}
	if err := json.NewEncoder(w).Encode(node); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// RemoveNode marks a node dead in this node's member list. The verdict is
// local and is not a removal record: a node that is still running supersedes
// it with its next heartbeat. It is meant for clearing a node that is already
// down; a running node leaves the cluster by shutting down (Gossiper.NotifyDead).
func (h *Handler) RemoveNode(w http.ResponseWriter, req *http.Request) {
	id := strings.TrimPrefix(req.URL.Path, "/nodes/")
	if id == "" {
		http.Error(w, "node id is required", http.StatusBadRequest)
		return
	}
	if id == h.selfID {
		http.Error(w, errSelfNode, http.StatusBadRequest)
		return
	}
	h.memberList.MarkDead(id)
	w.WriteHeader(http.StatusNoContent)
}

// GetNodes lists the nodes on this node's ring with their gossip status.
// With ?all=true it also lists the members gossip knows that are off the
// ring, which is where a dead member goes: that is how a graceful leave
// shows as leaving, then dead.
func (h *Handler) GetNodes(w http.ResponseWriter, req *http.Request) {
	nodes := h.ring.GetNodes()
	resp := make([]NodeResponse, 0, len(nodes))
	onRing := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		onRing[n.ID] = true
		nr := NodeResponse{ID: n.ID, Address: n.Address, Status: "unknown", Self: n.ID == h.selfID}
		if m, ok := h.memberList.Get(n.ID); ok {
			nr.Status, nr.GossipAddress = m.Status.String(), m.GossipAddr
		}
		resp = append(resp, nr)
	}
	if req.URL.Query().Get("all") == "true" {
		resp = append(resp, h.offRingMembers(onRing)...)
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// offRingMembers lists the gossip members not in onRing, sorted by ID.
func (h *Handler) offRingMembers(onRing map[string]bool) []NodeResponse {
	var out []NodeResponse
	for _, m := range h.memberList.GetAll() {
		if !onRing[m.ID] {
			out = append(out, NodeResponse{
				ID: m.ID, Address: m.Address, GossipAddress: m.GossipAddr,
				Status: m.Status.String(), Self: m.ID == h.selfID,
			})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// seedLookupTimeout bounds one SeedGossipAddr request. The joiner retries
// its bootstrap every second, so a seed that is unreachable for now must not
// hold up the retry for long.
const seedLookupTimeout = time.Second

// SeedGossipAddr asks the node at seed, an HTTP address from SEED_NODES, for
// the UDP address it receives gossip on: the gossip_address of the entry GET
// /nodes marks self. Seeds may use a different GOSSIP_PORT from the joiner
// (local multi-process clusters, port mapping), so the joiner cannot derive
// it from its own port.
func (h *Handler) SeedGossipAddr(seed string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), seedLookupTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.nodeURL(seed, "/nodes"), nil)
	if err != nil {
		return "", err
	}
	resp, err := h.replicaClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /nodes returned %d", resp.StatusCode)
	}
	var nodes []NodeResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, h.maxInternalBodyBytes)).Decode(&nodes); err != nil {
		return "", err
	}
	for _, n := range nodes {
		if n.Self && n.GossipAddress != "" {
			return n.GossipAddress, nil
		}
	}
	return "", errors.New("GET /nodes has no self entry with a gossip address")
}

func (h *Handler) GetStats(w http.ResponseWriter, req *http.Request) {
	s := h.aggregator.GetStats()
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
		"status":        h.healthStatus(),
		"total_nodes":   s.TotalNodes,
		"healthy_nodes": s.HealthyNodes,
		"suspect_nodes": s.SuspectNodes,
		"leaving_nodes": s.LeavingNodes,
		"dead_nodes":    s.DeadNodes,
		"uptime":        time.Since(h.startTime).String(),
		// persistent is false on a node started without DATA_DIR, whose data
		// does not survive a restart. Exposed so a memory-only node is visible
		// to operators and monitoring, not just in its startup log.
		"persistent": h.store.Persistent(),
	}
	w.Header().Set(contentTypeHeader, contentTypeJSON)
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		http.Error(w, errFailedWrite, http.StatusInternalServerError)
	}
}

// healthStatus is GET /health's status: "ok", or "leaving" once this node
// has announced a graceful leave (its member entry is leaving or dead).
func (h *Handler) healthStatus() string {
	if m, ok := h.memberList.Get(h.selfID); ok && m.Status != gossip.MemberAlive {
		return "leaving"
	}
	return "ok"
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
