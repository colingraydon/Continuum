package api

import (
	"log/slog"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/hintstore"
)

// bufferHints stores hints for replicas that failed to ack a write. It handles
// two cases:
//   - All results collected (remaining==0): hints are stored synchronously.
//   - In-flight goroutines remain (remaining>0): a background goroutine drains
//     the channel and stores hints for any failures, then adds the pre-quorum
//     failures too. The caller can return 204 immediately without waiting.
func (h *Handler) bufferHints(template hintstore.Hint, preQuorumFailed []string, remaining int, ch <-chan replicaResult) {
	// Stamp the write's time now, not after the slow replicas answer: for a
	// delete it becomes the target's tombstone age on replay.
	at := time.Now()
	storeFn := func(nodeIDs []string) {
		for _, id := range nodeIDs {
			hint := template
			hint.Clocks = cloneClocks(template.Clocks)
			hint.At = at
			h.hintStore.Store(id, hint)
		}
	}
	if remaining > 0 {
		captured := make([]string, len(preQuorumFailed))
		copy(captured, preQuorumFailed)
		h.hintWriters.Add(1)
		go func() {
			defer h.hintWriters.Done()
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

// WaitForHintWrites blocks until every hint-buffering goroutine started by a
// write has stored its hints. A write that met quorum returns before its
// slower replicas answer, so the HTTP drain does not cover these goroutines.
// Shutdown calls this after the drain and before the hint flush and close, so
// a hint for a replica that timed out is persisted rather than stored after
// the log is closed. Each goroutine ends within one replica timeout.
func (h *Handler) WaitForHintWrites() {
	h.hintWriters.Wait()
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
	slog.Info("hinted handoff: delivering hints", "hints", len(hints), "node", nodeID)
	var requeued int
	dc := h.ring.NodeDC(nodeID)
	for _, hint := range hints {
		var err error
		if hint.Deleted {
			// The hint's time is when the delete was buffered, so the target's
			// tombstone ages from the delete, not from this replay.
			err = h.replicateDeleteToSync(address, dc, hint.Key, hint.Clocks, tombNanos(hint.At))
		} else {
			err = h.replicateToSync(address, dc, hint.Key, hint.Value, hint.Clocks)
		}
		if err != nil {
			slog.Warn("hinted handoff: deliver hint failed", "key", hint.Key, "node", nodeID, "err", err)
			h.hintStore.Store(nodeID, hint)
			requeued++
		}
	}
	if requeued > 0 {
		slog.Warn("hinted handoff: re-buffered undelivered hints", "hints", requeued, "node", nodeID)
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

// OnHintLoss is the hint store's loss handler: it runs when hints for a node
// are dropped undelivered, by the per-node cap or the TTL. It schedules a
// targeted anti-entropy pass for that node, so the lost writes are repaired
// soon after the node is back instead of whenever the round-robin cycle
// reaches their vnodes (slowest for a remote DC).
//
// The pass waits until the node is alive: against a node that is still down it
// would spend a full vnode sweep on connection timeouts.
func (h *Handler) OnHintLoss(nodeID string, dropped int) {
	slog.Warn("hinted handoff: dropped undelivered hints; scheduling anti-entropy resync", "hints", dropped, "node", nodeID)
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
