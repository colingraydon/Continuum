package api

import (
	"log"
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
