package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
)

// Bootstrap retry backoff bounds. Vars so tests can shorten them.
var (
	bootstrapRetryMin = 500 * time.Millisecond
	bootstrapRetryMax = 10 * time.Second
)

// Bootstrap pulls every key range this node will replicate from the nodes
// that held it before it joined. Called once on join, after the HTTP server
// is up and the node has heard from a peer. That covers the ranges where it
// is a non-primary replica as well as its primary ranges: once it leaves
// bootstrapping, each peer evicts every key it no longer replicates, so at
// RF>1 the peer this node pushes out of a range drops its copy whether or
// not this node is the range's primary (#184). A range whose pull fails is
// retried with backoff until it succeeds. It returns an error only when ctx
// ends first; the caller must then stay bootstrapping.
func (h *Handler) Bootstrap(ctx context.Context) error {
	slog.Info("migration: bootstrapping replica vnode ranges")
	if err := h.pullReplicaRanges(ctx); err != nil {
		return err
	}
	slog.Info("migration: bootstrap complete")
	return nil
}

// BootstrapReplicaRanges pulls every key range this node replicates, as
// Bootstrap does. Used when a node rejoins after the downtime gate discarded
// its data: a wiped rejoiner previously vouched for its entire replica set
// and must not vote in read sets or CAS quorums with absent state, so repair
// has to cover everything it replicates before the bootstrapping flag
// clears (fault-harness finding #10).
func (h *Handler) BootstrapReplicaRanges(ctx context.Context) error {
	slog.Info("migration: re-bootstrapping replica vnode ranges after data discard")
	if err := h.pullReplicaRanges(ctx); err != nil {
		return err
	}
	slog.Info("migration: replica-range bootstrap complete")
	return nil
}

// pullReplicaRanges pulls every range this node replicates on the current
// ring, retrying failures; see pullUntilComplete.
func (h *Handler) pullReplicaRanges(ctx context.Context) error {
	return h.pullUntilComplete(ctx, func() []ring.VnodeRange {
		return h.ring.GetReplicaVnodeRanges(h.selfID, h.replicationFactor)
	})
}

// pullUntilComplete pulls every range that ranges returns, retrying the ones
// that fail with capped exponential backoff. ranges is re-read each round so
// ring changes during the retries (a peer learned late, a source declared
// dead) are picked up; a range already pulled is not pulled again.
func (h *Handler) pullUntilComplete(ctx context.Context, ranges func() []ring.VnodeRange) error {
	done := make(map[uint32]bool)
	wait := bootstrapRetryMin
	for {
		failed := h.pullRanges(ranges(), done)
		if failed == 0 {
			return nil
		}
		slog.Warn("migration: vnode ranges failed to pull; retrying", "failed", failed, "wait", wait)
		select {
		case <-ctx.Done():
			return fmt.Errorf("migration: %d vnode ranges not pulled: %w", failed, ctx.Err())
		case <-time.After(wait):
		}
		wait = min(wait*2, bootstrapRetryMax)
	}
}

// pullRanges pulls each range not yet in done, marks the ones that pulled
// cleanly, and returns how many failed. Sources are the replicas of the range
// on the ring without this node: the nodes that held it before this node took
// it over. On the live ring the old owner is no longer in the replica set (at
// RF=1 the set is this node alone), yet it is the one node sure to have the
// data, and it evicts the range once bootstrapping ends.
func (h *Handler) pullRanges(ranges []ring.VnodeRange, done map[uint32]bool) int {
	before := h.ring.Without(h.selfID)
	failed := 0
	for _, vr := range ranges {
		if done[vr.End] {
			continue
		}
		if h.pullRangeFromAll(before, vr) {
			done[vr.End] = true
		} else {
			failed++
		}
	}
	return failed
}

// pullRangeFromAll pulls vr from every source on before, merging entries into
// the local store via the standard vector clock path. It reports whether
// every source answered.
func (h *Handler) pullRangeFromAll(before *ring.Ring, vr ring.VnodeRange) bool {
	ok := true
	for _, src := range before.GetReplicationNodesForHash(vr.End, h.replicationFactor) {
		if err := h.pullVnodeRange(src.Address, src.DC, vr.End); err != nil {
			slog.Warn("migration: pull vnode failed", "vnode", vr.End, "source", src.ID, "err", err)
			ok = false
		}
	}
	return ok
}

// applyEntries merges a map of key→siblings into the local store using the
// standard vector clock path, skipping empty keys (see applyPeerEntries).
// Used during bootstrap bucket pulls. It returns the first store error.
func (h *Handler) applyEntries(entries map[string][]SyncSibling) error {
	return h.applyPeerEntries("migration", entries)
}

// pullVnodeRange fetches all keys in the vnode range ending at vnodeHash from
// srcAddr by iterating all 16 Merkle buckets and merging each entry into the
// local store via the standard vector clock path. srcDC is the source's data
// center, which picks the timeout budget (see clientForDC).
func (h *Handler) pullVnodeRange(srcAddr, srcDC string, vnodeHash uint32) error {
	for b := 0; b < merkle.BucketCount; b++ {
		keys, err := h.migFetchBucketKeys(srcAddr, srcDC, vnodeHash, b)
		if err != nil {
			return fmt.Errorf("bucket %d keys: %w", b, err)
		}
		if len(keys) == 0 {
			continue
		}
		entries, err := h.migFetchSyncKeys(srcAddr, srcDC, keys)
		if err != nil {
			return fmt.Errorf("bucket %d entries: %w", b, err)
		}
		// A range whose entries did not all land is not pulled: the caller
		// retries it, and the source keeps its copy until it is.
		if err := h.applyEntries(entries); err != nil {
			return fmt.Errorf("bucket %d apply: %w", b, err)
		}
	}
	return nil
}

// pushTarget is a node a leave push goes to. dc picks the timeout budget.
type pushTarget struct {
	addr string
	dc   string
}

// collectKeyForPush adds the given key's siblings to toPush, keyed by each
// alive node that owns the key on after, the ring as it will be once this
// node has left. That set includes the node that inherits this node's slot;
// the current replica set does not, and at RF=1 it holds no one but this
// node.
func (h *Handler) collectKeyForPush(after *ring.Ring, key string, toPush map[pushTarget]map[string][]SyncSibling) {
	entry, ok, err := h.store.Get(key)
	if err != nil {
		slog.Error("migration: read failed", "key", key, "err", err)
		return
	}
	if !ok {
		return
	}
	// Same wire form as anti-entropy, so a lone tombstone keeps its age.
	sibs := h.syncSiblings(key, entry)
	for _, n := range after.GetReplicationNodes(key, h.replicationFactor) {
		m, ok := h.memberList.Get(n.ID)
		if !ok || m.Status != gossip.MemberAlive {
			continue
		}
		target := pushTarget{addr: m.Address, dc: n.DC}
		if toPush[target] == nil {
			toPush[target] = make(map[string][]SyncSibling)
		}
		toPush[target][key] = sibs
	}
}

// PushKeysToSuccessors sends every locally-held key this node replicates on
// the current ring to the alive nodes that replicate it once this node is
// gone, in a single batched push per target. Called during graceful shutdown
// after the HTTP drain, while this node is still on its own ring, so data
// survives a planned node departure. A key this node does not replicate is a
// leftover copy that deletes never reach (#202); pushing it could bring the
// key back after its tombstone is collected, so it stays behind.
func (h *Handler) PushKeysToSuccessors() {
	after := h.ring.Without(h.selfID)
	toPush := make(map[pushTarget]map[string][]SyncSibling) // target → key → siblings
	hashes, err := h.store.KeyHashes()
	if err != nil {
		slog.Error("migration: push scan failed", "err", err)
		return
	}
	for key := range hashes {
		if h.ownsKey(key) {
			h.collectKeyForPush(after, key, toPush)
		}
	}

	slog.Info("migration: pushing keys to successor nodes", "successors", len(toPush))
	for target, entries := range toPush {
		if err := h.migPushSyncEntries(target.addr, target.dc, entries); err != nil {
			slog.Warn("migration: push failed", "addr", target.addr, "err", err)
		}
	}
}

// CleanupStaleKeys evicts any key from the local store that this node is no
// longer responsible for according to the current ring state. Called after
// Bootstrap completes (self cleanup) and when a peer exits bootstrapping
// (ring has changed, some keys may have moved to the new node). Evicting on
// a peer's exit is safe because the peer's Bootstrap pulled every range it
// replicates, not only its primary ranges.
func (h *Handler) CleanupStaleKeys() {
	evicted := 0
	hashes, err := h.store.KeyHashes()
	if err != nil {
		slog.Error("migration: cleanup scan failed", "err", err)
		return
	}
	for key := range hashes {
		if !h.ownsKey(key) {
			if err := h.store.Evict(key); err != nil {
				slog.Error("migration: evict failed", "key", key, "err", err)
				continue
			}
			evicted++
		}
	}
	if evicted > 0 {
		slog.Info("migration: evicted stale keys after ring change", "evicted", evicted)
	}
}

// ownsKey reports whether this node is in key's replica set on the current
// ring.
func (h *Handler) ownsKey(key string) bool {
	return containsNode(h.ring.GetReplicationNodes(key, h.replicationFactor), h.selfID)
}

// The mig* requests below take the peer's DC so a WAN hop gets the cross-DC
// budget. Bootstrap retries a failed pull until it succeeds, so a WAN source
// held to the same-DC timeout could keep a joiner bootstrapping forever.

func (h *Handler) migFetchBucketKeys(addr, dc string, vnodeHash uint32, bucket int) ([]string, error) {
	url := h.nodeURL(addr, fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=%d", vnodeHash, bucket))
	resp, err := h.clientForDC(dc).Get(url)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("sync bucket-keys returned %d", resp.StatusCode)
	}
	var result SyncBucketKeysResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Keys, nil
}

func (h *Handler) migFetchSyncKeys(addr, dc string, keys []string) (map[string][]SyncSibling, error) {
	body, err := json.Marshal(SyncKeysRequest{Keys: keys})
	if err != nil {
		return nil, err
	}
	resp, err := h.clientForDC(dc).Post(h.nodeURL(addr, "/sync/keys"), "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("sync keys returned %d", resp.StatusCode)
	}
	var result SyncKeysResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result.Entries, nil
}

func (h *Handler) migPushSyncEntries(addr, dc string, entries map[string][]SyncSibling) error {
	body, err := json.Marshal(SyncKeysResponse{Entries: entries})
	if err != nil {
		return err
	}
	resp, err := h.clientForDC(dc).Post(h.nodeURL(addr, "/sync/push"), "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("sync push returned %d", resp.StatusCode)
	}
	return nil
}
