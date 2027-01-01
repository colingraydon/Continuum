package antientropy

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/colingraydon/continuum/internal/apitoken"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

const (
	syncInterval = 30 * time.Second
	gcInterval   = 5 * time.Minute
	// defaultCrossDCEvery paces cross-DC repair at a quarter of the local
	// cadence. Anti-entropy compares a Merkle root per vnode per round, so an
	// unpaced loop pays a WAN round trip for every vnode of every remote
	// replica — the overwhelming majority of which report "identical". Local
	// repair keeps the full-speed cadence; the WAN pays it every 4th round.
	defaultCrossDCEvery = 4
	// GCTTL is the default minimum age a tombstone must reach before it is
	// eligible for garbage collection AND the maximum downtime a single node
	// can tolerate while persisting state. cmd/continuum lets the operator
	// change it (TOMBSTONE_GC_TTL_MS) and uses the same value for the
	// downtime gate: a node down longer than the window discards local data
	// and re-bootstraps, so it can never resurrect a tombstone that other
	// replicas have already purged. See docs/persistence.md for the full
	// safety argument.
	GCTTL = 24 * time.Hour
)

// Manager maintains one Merkle tree per vnode this node replicates and drives
// anti-entropy syncs from primary to replicas (Dynamo-style: primary initiates,
// replicas are passive). It keeps trees for the full replica set — not just the
// primary ranges it drives sync for — so it can serve sync state (GET /sync,
// /sync/bucket-keys) straight from a tree instead of rescanning the whole store
// on every request. The round-robin initiation order stays the primary subset:
// a node only drives sync for vnodes it is primary for.
type Manager struct {
	mu                sync.RWMutex
	trees             map[uint32]*merkle.Tree    // replicated vnode end hash → tree
	ranges            map[uint32]ring.VnodeRange // replicated vnode end hash → range
	order             []uint32                   // sorted primary vnode end hashes; deterministic sync order
	cursor            int                        // next index into order
	r                 *ring.Ring
	s                 *store.Store
	selfID            string
	replicationFactor int
	client            *http.Client
	syncEvery         time.Duration
	// selfDC labels this node's data center; "" means unlabeled, in which case
	// every replica is treated as local and the cross-DC cadence never engages.
	selfDC string
	// crossDCEvery paces WAN repair: a replica in another DC is synced only on
	// every Nth round. 1 (or an unlabeled node) means every round, which is the
	// pre-multi-DC behavior.
	crossDCEvery int
	// gcTTL is the tombstone GC window; see SetGCTTL.
	gcTTL time.Duration
	// observer receives sync and GC events; see SetObserver.
	observer Observer
	// rounds counts sync rounds, independent of the vnode cursor, so the
	// cross-DC cadence is a property of elapsed time rather than of which vnode
	// happens to come up next.
	rounds uint64
	// scheme is "https" once SetTLS is called, else "http".
	scheme string
	// rebuildMu serializes rebuilds. touched is non-nil only while a rebuild
	// runs: it holds keys that Update or RemoveFromTrees changed since the
	// rebuild installed its empty trees. It is swapped under m.mu (write) and
	// added to under m.mu (read) plus touchMu.
	rebuildMu sync.Mutex
	touchMu   sync.Mutex
	touched   map[string]struct{}
	// filling is true from the moment a rebuild installs its empty trees
	// until its replay ends. The trees are incomplete then, so SyncState and
	// BucketKeys do not serve them. A rebuild whose store scan fails leaves
	// filling set and rebuildPending set, so the trees stay unservable and
	// the next sync round retries the rebuild. Both guarded by m.mu.
	filling        bool
	rebuildPending bool
}

func New(r *ring.Ring, s *store.Store, selfID string, replicationFactor int, timeout time.Duration) *Manager {
	return NewWithSnapshot(r, s, selfID, replicationFactor, timeout, "")
}

// newBare constructs a Manager without building any trees; callers must
// follow with RestoreSnapshot or rebuild.
func newBare(r *ring.Ring, s *store.Store, selfID string, replicationFactor int, timeout time.Duration) *Manager {
	return &Manager{
		r:                 r,
		s:                 s,
		selfID:            selfID,
		replicationFactor: replicationFactor,
		client:            &http.Client{Timeout: timeout},
		scheme:            "http",
		syncEvery:         syncInterval,
		crossDCEvery:      defaultCrossDCEvery,
		gcTTL:             GCTTL,
		observer:          nopObserver{},
	}
}

// SetGCTTL overrides the tombstone GC window (default GCTTL). It must be the
// same on every node, and the same value the downtime gate and compaction
// use. Non-positive values are ignored. Call before Start.
func (m *Manager) SetGCTTL(d time.Duration) {
	if d <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gcTTL = d
}

// SetSelfDC labels this node's data center, enabling the cross-DC sync cadence.
// Unlabeled nodes treat every replica as local.
func (m *Manager) SetSelfDC(dc string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.selfDC = dc
}

// SetCrossDCSyncEvery paces WAN repair: replicas in another DC are synced on
// every nth round. Values below 1 are clamped to 1 (sync every round).
func (m *Manager) SetCrossDCSyncEvery(n int) {
	if n < 1 {
		n = 1
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.crossDCEvery = n
}

// SetSyncInterval overrides how often the primary-driven sync round runs.
// Non-positive values are ignored. Call before Start.
func (m *Manager) SetSyncInterval(d time.Duration) {
	if d > 0 {
		m.syncEvery = d
	}
}

// SetTLS makes sync requests HTTPS, verified with cfg. Every node in the
// cluster must agree: a node serving plaintext cannot answer an HTTPS sync.
// Call before Start. A transport set by SetHTTPTransport is kept.
func (m *Manager) SetTLS(cfg *tls.Config) {
	m.scheme = "https"
	if m.client.Transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = cfg
		m.client.Transport = t
	}
}

// SetAPITokens makes sync requests carry the cluster API token (see
// internal/apitoken). Call after SetTLS and SetHTTPTransport, since it wraps
// whichever transport they installed. Empty tokens change nothing.
func (m *Manager) SetAPITokens(t apitoken.Tokens) {
	m.client.Transport = apitoken.Transport(t, m.client.Transport)
}

// syncURL is the URL of path on the peer at addr.
func (m *Manager) syncURL(addr, path string) string {
	return m.scheme + "://" + addr + path
}

// SetHTTPTransport replaces the transport used for sync requests to replicas.
// The simulation harness injects its in-memory network here; production
// leaves the default. Call before Start.
func (m *Manager) SetHTTPTransport(rt http.RoundTripper) {
	m.client.Transport = rt
}

// rebuild replaces the trees and ranges for the given replicated ranges, sets
// the sync order to the primary subset, and repopulates the trees from the
// current store state (one full scan). Called at startup and whenever a sync
// round observes that membership changed the replicated range set.
//
// Writes keep arriving through Update and RemoveFromTrees while the scan
// runs, and they land in the new trees. The scan may have read a key before
// such a write, so its hash for that key can be older than the tree's. Those
// keys are recorded in m.touched, and the replay skips them: the last
// callback for a key always reflects the store's latest state.
func (m *Manager) rebuild(replicaRanges []ring.VnodeRange, primaryEnds []uint32) {
	// Serialize rebuilds: an older scan replayed into a newer rebuild's trees
	// would bypass that rebuild's touched set.
	m.rebuildMu.Lock()
	defer m.rebuildMu.Unlock()

	m.mu.Lock()
	m.trees = make(map[uint32]*merkle.Tree, len(replicaRanges))
	m.ranges = make(map[uint32]ring.VnodeRange, len(replicaRanges))
	for _, vr := range replicaRanges {
		m.trees[vr.End] = merkle.New()
		m.ranges[vr.End] = vr
	}
	m.order = make([]uint32, len(primaryEnds))
	copy(m.order, primaryEnds)
	sort.Slice(m.order, func(i, j int) bool { return m.order[i] < m.order[j] })
	m.cursor = 0
	m.touched = make(map[string]struct{})
	m.filling = true
	m.mu.Unlock()

	hashes, err := m.s.KeyHashes()
	if err == nil {
		m.replayScan(hashes)
	}

	m.mu.Lock()
	m.touched = nil
	// On a failed scan the trees hold only what callbacks added since the
	// rebuild began. Serving them would tell a peer that every other key is
	// absent, so they stay unservable until a retry succeeds.
	m.filling = err != nil
	m.rebuildPending = err != nil
	m.mu.Unlock()
	if err != nil {
		slog.Error("antientropy: rebuild scan failed; trees unservable until the next sync round retries", "err", err)
	}
}

// rebuildReplayBatch bounds how many keys replayScan installs per hold of the
// write lock, so a large replay does not stall writers for the whole scan.
const rebuildReplayBatch = 1024

// replayScan installs scanned hashes into the trees, skipping keys a
// callback has changed since the rebuild started. It holds m.mu for writing
// while it checks and sets each batch, so no Update or RemoveFromTrees can
// run between the touched check and the tree write.
func (m *Manager) replayScan(hashes map[string]uint32) {
	n := 0
	m.mu.Lock()
	for key, hash := range hashes {
		if _, ok := m.touched[key]; !ok {
			if tree := m.treeForLocked(merkle.HashKey(key)); tree != nil {
				tree.Update(key, hash)
			}
		}
		if n++; n%rebuildReplayBatch == 0 {
			m.mu.Unlock()
			m.mu.Lock()
		}
	}
	m.mu.Unlock()
}

// treeForLocked returns the tree whose range holds keyHash, or nil. Caller
// holds m.mu.
func (m *Manager) treeForLocked(keyHash uint32) *merkle.Tree {
	for end, vr := range m.ranges {
		if vr.Contains(keyHash) {
			return m.trees[end]
		}
	}
	return nil
}

// markTouchedLocked records key as changed during a rebuild, so the rebuild's
// replay does not overwrite it. No-op outside a rebuild. Caller holds m.mu
// for reading; touchMu serializes concurrent callers.
func (m *Manager) markTouchedLocked(key string) {
	if m.touched == nil {
		return
	}
	m.touchMu.Lock()
	m.touched[key] = struct{}{}
	m.touchMu.Unlock()
}

// maybeRebuild recomputes the replicated ranges from the current ring and
// rebuilds the trees when membership has changed them. Membership events are
// rare, so the full store scan a rebuild costs is acceptable; every other
// round this is a cheap comparison. The primary subset that drives sync
// initiation can only change when the replicated set does (a node is primary
// of a vnode exactly when it owns that vnode, which also puts the vnode in its
// replica set), so an unchanged range set leaves the order — and its cursor —
// intact.
func (m *Manager) maybeRebuild() {
	replicaRanges := m.r.GetReplicaVnodeRanges(m.selfID, m.replicationFactor)
	m.mu.RLock()
	same := rangesEqual(m.ranges, replicaRanges)
	pending := m.rebuildPending
	m.mu.RUnlock()
	switch {
	case pending:
		slog.Info("antientropy: retrying failed rebuild", "vnodes", len(replicaRanges))
	case same:
		return
	default:
		slog.Info("antientropy: replicated ranges changed; rebuilding trees", "vnodes", len(replicaRanges))
	}
	m.rebuild(replicaRanges, vnodeEnds(m.r.GetPrimaryVnodeRanges(m.selfID)))
}

// vnodeEnds extracts the End hash of each range.
func vnodeEnds(ranges []ring.VnodeRange) []uint32 {
	ends := make([]uint32, len(ranges))
	for i, vr := range ranges {
		ends[i] = vr.End
	}
	return ends
}

// SyncState returns the root and per-bucket hashes of the maintained tree for
// vnodeHash, or ok=false when this node keeps no tree for it (it is not a
// replica of that vnode, a membership change has not been observed yet, or a
// rebuild is still filling the tree). The
// root is derived from the returned bucket hashes so the two are always mutually
// consistent and identical to the on-the-fly scan path.
func (m *Manager) SyncState(vnodeHash uint32) (root uint32, buckets []uint32, ok bool) {
	tree, ok := m.servableTree(vnodeHash)
	if !ok {
		return 0, nil, false
	}
	buckets = make([]uint32, merkle.BucketCount)
	for i := range buckets {
		buckets[i] = tree.BucketHash(i)
	}
	return merkle.ComputeRootHash(buckets), buckets, true
}

// BucketKeys returns the sorted keys in bucket of the maintained tree for
// vnodeHash, or ok=false when this node keeps no complete tree for it (see
// SyncState).
func (m *Manager) BucketKeys(vnodeHash uint32, bucket int) (keys []string, ok bool) {
	tree, ok := m.servableTree(vnodeHash)
	if !ok {
		return nil, false
	}
	return tree.BucketKeys(bucket), true
}

// servableTree returns the tree for vnodeHash if it may be served to a peer.
// During a rebuild the trees hold only part of the store, and a peer reading
// one would take a missing key as absent: a joining node pulling its ranges
// would mark a range done without it. The caller then scans the store.
func (m *Manager) servableTree(vnodeHash uint32) (*merkle.Tree, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.filling {
		return nil, false
	}
	tree, ok := m.trees[vnodeHash]
	return tree, ok
}

// treesIncomplete reports whether the trees are mid-rebuild or left partial
// by a failed rebuild scan.
func (m *Manager) treesIncomplete() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.filling
}

// rangesEqual reports whether the current range map matches the freshly
// computed primary ranges exactly (same vnodes, same bounds).
func rangesEqual(cur map[uint32]ring.VnodeRange, next []ring.VnodeRange) bool {
	if len(cur) != len(next) {
		return false
	}
	for _, vr := range next {
		if got, ok := cur[vr.End]; !ok || got != vr {
			return false
		}
	}
	return true
}

// Update routes a store write to the correct primary vnode's Merkle tree.
// Keys not belonging to any primary range are ignored (replicas don't maintain
// trees; they serve sync state on-the-fly from the store).
func (m *Manager) Update(key string, hash uint32) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if tree := m.treeForLocked(merkle.HashKey(key)); tree != nil {
		tree.Update(key, hash)
		m.markTouchedLocked(key)
	}
}

// Start launches the background sync loop. Cancelled when ctx is done.
func (m *Manager) Start(ctx context.Context) {
	go m.syncLoop(ctx)
}

func (m *Manager) syncLoop(ctx context.Context) {
	syncTicker := time.NewTicker(m.syncEvery)
	gcTicker := time.NewTicker(gcInterval)
	defer syncTicker.Stop()
	defer gcTicker.Stop()
	for {
		select {
		case <-syncTicker.C:
			m.syncRound()
		case <-gcTicker.C:
			m.runGC()
		case <-ctx.Done():
			return
		}
	}
}

// runGC removes tombstones older than the GC window and evicts them from the
// primary's Merkle trees so future syncs reflect the purged state.
func (m *Manager) runGC() {
	m.mu.RLock()
	ttl := m.gcTTL
	m.mu.RUnlock()
	// Remove each key from the trees under the store lock, so a concurrent
	// Put of the key cannot update the tree first and then lose it (#209).
	purged, err := m.s.GCTombstonesFunc(ttl, m.RemoveFromTrees)
	if err != nil {
		slog.Error("antientropy: GC failed", "err", err)
		return
	}
	m.obs().TombstonesPurged(len(purged))
	if len(purged) > 0 {
		slog.Info("antientropy: GC purged tombstones", "tombstones", len(purged))
	}
}

// RemoveFromTrees removes key from whichever primary vnode tree owns it.
// Called by the store's onEvict callback when a key is evicted during cleanup
// or dropped by compaction, and by tombstone GC. The store calls it with its
// lock held, so it must not call back into the store.
func (m *Manager) RemoveFromTrees(key string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if tree := m.treeForLocked(merkle.HashKey(key)); tree != nil {
		tree.Remove(key)
		m.markTouchedLocked(key)
	}
}

// syncRound refreshes the primary ranges if membership changed, then syncs
// the next vnode in the deterministic round-robin order. Cycling (rather
// than sampling randomly) bounds full-keyspace repair at exactly
// len(order) rounds; random selection had an unbounded worst case and a
// coupon-collector expected time.
func (m *Manager) syncRound() {
	m.maybeRebuild()
	if m.treesIncomplete() {
		// The retry failed again. A partial tree would mark every missing
		// key as a difference; wait for the next round instead.
		return
	}

	end, ok := m.nextVnode()
	if !ok {
		return
	}

	m.mu.Lock()
	tree := m.trees[end]
	selfDC := m.selfDC
	m.rounds++
	// Offset by one so the first round after start crosses the WAN rather than
	// waiting out a full multiple: a node that just came up is exactly when
	// remote divergence is most likely.
	crossDC := (m.rounds-1)%uint64(m.crossDCEvery) == 0
	m.mu.Unlock()

	nodes := m.r.GetReplicationNodesForHash(end, m.replicationFactor)
	for _, node := range nodes {
		if node.ID == m.selfID {
			continue
		}
		if isRemoteDC(selfDC, node.DC) && !crossDC {
			continue
		}
		if err := m.syncWithReplica(node.Address, end, tree); err != nil {
			slog.Warn("antientropy: sync failed", "node", node.ID, "vnode", end, "err", err)
		}
	}
}

// isRemoteDC reports whether a replica sits across the WAN from us. Either
// label being empty means we cannot tell the two apart, so the replica is
// treated as local and repaired at the full cadence — an unlabeled cluster
// behaves exactly as it did before multi-DC.
func isRemoteDC(selfDC, nodeDC string) bool {
	return selfDC != "" && nodeDC != "" && selfDC != nodeDC
}

// ResyncWithNode runs an immediate anti-entropy pass with one node, over every
// vnode in this node's replica set that the target also replicates. It is for
// a known loss (the target's buffered hints were dropped), which the
// round-robin loop would only reach after len(order) rounds: 75 minutes at 150
// vnodes and the 30s default, longer across the WAN.
//
// It walks the whole replica set, not just the primary ranges the background
// round drives, because the coordinator that dropped the hints is primary for
// only some of the keys it accepted. Pushing from a non-primary is safe:
// syncWithReplica reconciles by vector clock, so a redundant push is a no-op.
//
// It runs synchronously, one Merkle root comparison per shared vnode, so
// callers run it in a background goroutine.
func (m *Manager) ResyncWithNode(nodeID, address string) {
	m.maybeRebuild()

	m.mu.RLock()
	order := make([]uint32, 0, len(m.trees))
	trees := make(map[uint32]*merkle.Tree, len(m.trees))
	for end, tree := range m.trees {
		order = append(order, end)
		trees[end] = tree
	}
	m.mu.RUnlock()
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })

	var synced, failed int
	for _, end := range order {
		if !m.replicates(nodeID, end) {
			continue
		}
		tree := trees[end]
		if tree == nil {
			continue
		}
		if err := m.syncWithReplica(address, end, tree); err != nil {
			slog.Warn("antientropy: resync failed", "node", nodeID, "vnode", end, "err", err)
			failed++
			continue
		}
		synced++
	}
	slog.Info("antientropy: resync complete", "node", nodeID, "synced", synced, "failed", failed)
}

// replicates reports whether nodeID is in the replica set for this vnode.
func (m *Manager) replicates(nodeID string, end uint32) bool {
	for _, n := range m.r.GetReplicationNodesForHash(end, m.replicationFactor) {
		if n.ID == nodeID {
			return true
		}
	}
	return false
}

// nextVnode returns the next vnode end hash in the round-robin order, or
// false when there are no primary ranges.
func (m *Manager) nextVnode() (uint32, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.order) == 0 {
		return 0, false
	}
	end := m.order[m.cursor%len(m.order)]
	m.cursor = (m.cursor + 1) % len(m.order)
	return end, true
}

// snapshotBucketEntries captures the current siblings for each key in localKeys
// so we push the pre-merge state — there is no point sending back data the
// replica just gave us.
func (m *Manager) snapshotBucketEntries(localKeys []string) map[string][]syncSibling {
	snap := make(map[string][]syncSibling)
	for _, key := range localKeys {
		entry, ok, err := m.s.Get(key)
		if err != nil {
			slog.Error("antientropy: snapshot read failed", "key", key, "err", err)
			continue
		}
		if ok {
			snap[key] = m.syncSiblings(key, entry)
		}
	}
	return snap
}

// syncSiblings converts entry to its wire form. A lone tombstone also carries
// the time it was first written, so the receiver keeps the original GC window.
func (m *Manager) syncSiblings(key string, entry store.Entry) []syncSibling {
	sibs := make([]syncSibling, len(entry.Siblings))
	for j, sib := range entry.Siblings {
		sibs[j] = syncSibling{Value: sib.Value, Deleted: sib.Deleted, Clocks: sib.Version.Clocks}
	}
	if len(sibs) == 1 && sibs[0].Deleted {
		if at, ok, err := m.s.TombstoneAge(key); err == nil && ok {
			sibs[0].TombAt = at.UnixNano()
		}
	}
	return sibs
}

// tombTime decodes a wire tombstone time; 0 (field omitted, as older nodes
// do) is the zero time, which DeleteWithAge treats as "now".
func tombTime(nanos int64) time.Time {
	if nanos == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanos)
}

// applyBucketEntries merges a set of key→siblings from a replica into the
// primary's local store using the standard vector clock path. Per-key write
// failures are logged and skipped so a single bad write doesn't abort the
// whole sync round.
func (m *Manager) applyBucketEntries(entries map[string][]syncSibling) {
	for key, sibs := range entries {
		for _, sib := range sibs {
			v := store.VectorClockVersion{Clocks: sib.Clocks}
			var err error
			if sib.Deleted {
				err = m.s.DeleteWithAge(key, v, tombTime(sib.TombAt))
			} else {
				err = m.s.Put(key, sib.Value, v)
			}
			if err != nil {
				slog.Error("antientropy: apply failed", "key", key, "err", err)
			}
		}
	}
}

// syncBucket reconciles a single divergent bucket between the primary and a
// replica: it snapshots primary entries for the push batch, pulls remote
// entries and applies them locally, and returns any fetch error.
func (m *Manager) syncBucket(addr string, vnodeHash uint32, local *merkle.Tree, bucket int, toPush map[string][]syncSibling) error {
	localKeys := local.BucketKeys(bucket)
	remoteKeys, err := m.fetchBucketKeys(addr, vnodeHash, bucket)
	if err != nil {
		return fmt.Errorf("bucket %d keys: %w", bucket, err)
	}
	allKeys := union(localKeys, remoteKeys)
	if len(allKeys) == 0 {
		return nil
	}

	for k, v := range m.snapshotBucketEntries(localKeys) {
		toPush[k] = v
	}

	entries, err := m.fetchSyncKeys(addr, allKeys)
	if err != nil {
		return fmt.Errorf("bucket %d: %w", bucket, err)
	}
	m.applyBucketEntries(entries)
	return nil
}

// syncWithReplica bidirectionally syncs the primary's vnode against the replica
// at addr. For each divergent bucket it:
//   - pulls entries the replica has that are newer than or absent from the primary
//   - pushes entries the primary has that are newer than or absent from the replica
func (m *Manager) syncWithReplica(addr string, vnodeHash uint32, local *merkle.Tree) (err error) {
	result, pushed := SyncInSync, 0
	defer func() {
		if err != nil {
			result = SyncFailed
		}
		m.obs().VnodeSynced(result, pushed)
	}()

	state, err := m.fetchSyncState(addr, vnodeHash)
	if err != nil {
		return err
	}
	if state.Root == local.RootHash() {
		return nil
	}
	result = SyncRepaired

	// Collect all entries to push at the end so a single HTTP call carries the
	// full batch rather than one call per key.
	toPush := make(map[string][]syncSibling)

	for i, replicaBucketHash := range state.Buckets {
		if replicaBucketHash == local.BucketHash(i) {
			continue
		}
		if err := m.syncBucket(addr, vnodeHash, local, i, toPush); err != nil {
			return err
		}
	}

	// Push: send the primary's entries to the replica in one batch.
	if len(toPush) > 0 {
		if err := m.pushSyncEntries(addr, toPush); err != nil {
			return fmt.Errorf("push: %w", err)
		}
		pushed = len(toPush)
	}
	return nil
}

type syncStateResponse struct {
	Root    uint32   `json:"root"`
	Buckets []uint32 `json:"buckets"`
}

type syncKeysRequest struct {
	Keys []string `json:"keys"`
}

type syncSibling struct {
	Value   string            `json:"value,omitempty"`
	Deleted bool              `json:"deleted,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"`
	// TombAt is a lone tombstone's original write time (Unix nanoseconds).
	// Omitted otherwise, and by nodes that predate the field.
	TombAt int64 `json:"tomb_at,omitempty"`
}

type syncKeysResponse struct {
	Entries map[string][]syncSibling `json:"entries"`
}

func (m *Manager) fetchSyncState(addr string, vnodeHash uint32) (syncStateResponse, error) {
	resp, err := m.client.Get(m.syncURL(addr, fmt.Sprintf("/sync?vnode=%d", vnodeHash)))
	if err != nil {
		return syncStateResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var state syncStateResponse
	return state, json.NewDecoder(resp.Body).Decode(&state)
}

func (m *Manager) fetchSyncKeys(addr string, keys []string) (map[string][]syncSibling, error) {
	body, err := json.Marshal(syncKeysRequest{Keys: keys})
	if err != nil {
		return nil, err
	}
	resp, err := m.client.Post(m.syncURL(addr, "/sync/keys"), "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var result syncKeysResponse
	return result.Entries, json.NewDecoder(resp.Body).Decode(&result)
}

// fetchBucketKeys returns the key names in a specific bucket of a vnode range
// from the replica. Used to discover keys the replica has that the primary
// does not, enabling the pull side of bidirectional sync.
func (m *Manager) fetchBucketKeys(addr string, vnodeHash uint32, bucket int) ([]string, error) {
	resp, err := m.client.Get(m.syncURL(addr, fmt.Sprintf("/sync/bucket-keys?vnode=%d&bucket=%d", vnodeHash, bucket)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var result struct {
		Keys []string `json:"keys"`
	}
	return result.Keys, json.NewDecoder(resp.Body).Decode(&result)
}

// pushSyncEntries sends a batch of primary entries to the replica via a single
// HTTP call so the replica can apply any it is missing or behind on.
func (m *Manager) pushSyncEntries(addr string, entries map[string][]syncSibling) error {
	body, err := json.Marshal(syncKeysResponse{Entries: entries})
	if err != nil {
		return err
	}
	resp, err := m.client.Post(m.syncURL(addr, "/sync/push"), "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("push: replica returned %d", resp.StatusCode)
	}
	return nil
}

// union returns a deduplicated slice containing every string in a or b.
func union(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, s := range a {
		seen[s] = struct{}{}
	}
	for _, s := range b {
		seen[s] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	return out
}
