package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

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
	// tombAt is the original write time (Unix nanoseconds) of a tombstone
	// being copied by read repair or hint replay; 0 for a new delete.
	tombAt int64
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

	version := h.mintVersion(key, incoming)

	// Sloppy quorum: fan out to the first RF *healthy* nodes on the ring and
	// wait for W acks. Unhealthy replicas are skipped in favor of the next
	// healthy nodes (so the write stays available while any W healthy nodes
	// exist) and each skipped intended owner gets a hint for later replay. The
	// fan-out happens even when self's ack already satisfies quorum (W=1) so
	// replicas still receive the write without waiting on anti-entropy.
	nodes, skipped := h.ring.GetHealthyReplicationNodes(key, h.replicationFactor)

	// Apply locally only when self is one of those replicas. A coordinator
	// outside the replica set must keep no copy: deletes and later writes go
	// to the replicas alone, so its copy would go stale, outlive the
	// tombstone's GC, and come back in scans and in its leave push (#202).
	if containsNode(nodes, h.selfID) {
		if err := h.applyLocalWrite(key, wr, version); err != nil {
			http.Error(w, wr.errMsg, http.StatusServiceUnavailable)
			return
		}
	}

	// Clamp to the replicas whose acks can count — the local-DC subset under a
	// LOCAL_ level. The floor of 1 keeps a level with no countable replica
	// unsatisfiable rather than trivially met. When self is a replica it is
	// countable, so a local level stays satisfiable by the coordinator alone
	// even when every local peer is down; a coordinator outside the replica
	// set counts for nothing and needs a real replica ack (#201).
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

// mintVersion returns the version a coordinated write of key is stored and
// replicated at: incoming (or, when empty, the local entry's merged clock)
// with this coordinator's own counter advanced past every value it minted.
func (h *Handler) mintVersion(key string, incoming store.VectorClockVersion) store.VectorClockVersion {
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

	// Increment self's counter.
	version := incoming.Increment(h.selfID)
	// A coordinator that does not own the key has no local copy to prove
	// which counters it already minted for it: it never kept one, or evicted
	// it after a ring change. Its counter comes from a node-wide monotonic
	// source instead, so a blind write can never reissue the clock of an
	// earlier write that replicas would drop this one as a duplicate of
	// (#200).
	if !h.ownsKey(key) {
		version.Clocks[h.selfID] = h.nextClockCounter(version.Clocks[h.selfID])
	}
	return version
}

// nextClockCounter returns a self clock component at or above floor and
// strictly above every value it returned before. Wall time in microseconds
// seeds it, as wall time seeds nextBallot, so a restarted node (whose
// counter starts at zero) still mints above everything it minted before the
// restart. Microseconds rather than nanoseconds keep the value below 2^53, so
// clients that parse clocks as JSON numbers in float64 read it exactly.
func (h *Handler) nextClockCounter(floor uint64) uint64 {
	for {
		prev := h.clockCounter.Load()
		next := max(uint64(time.Now().UnixMicro()), prev+1, floor)
		if h.clockCounter.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// applyLocalWrite applies wr to the local store at version v.
func (h *Handler) applyLocalWrite(key string, wr keyWrite, v store.VectorClockVersion) error {
	if wr.deleted {
		return h.store.Delete(key, v)
	}
	return h.store.Put(key, wr.value, v)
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
		slog.Warn("write: bootstrap clock failed", "key", key, "err", err)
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
		if err := h.store.DeleteWithAge(key, incoming, tombTime(body.TombAt)); err != nil {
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
		method, payload = http.MethodDelete, any(DeleteKeyRequest{Clocks: clocks, TombAt: wr.tombAt})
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

// replicateDeleteToSync sends a replica tombstone to addr: see
// replicateWriteToSync. tombAt is the tombstone's original write time (Unix
// nanoseconds) when it is a copy of an existing one, or 0.
func (h *Handler) replicateDeleteToSync(address, dc, key string, clocks map[string]uint64, tombAt int64) error {
	return h.replicateWriteToSync(address, dc, key, keyWrite{deleted: true, tombAt: tombAt}, clocks)
}
