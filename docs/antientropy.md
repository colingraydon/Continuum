# Anti-Entropy (`internal/antientropy`)

> Background repair layer that uses Merkle trees to detect and correct divergent replicas.

## Overview

Anti-entropy is the durable safety net beneath hinted handoff and read repair. Hinted handoff closes the gap for replicas that missed writes while briefly down. Read repair fixes stale replicas inline on reads. Anti-entropy covers everything else: replicas that diverged while hints were lost, nodes that restarted and lost in-memory hints, and any divergence that slipped through the other two layers.

Every node keeps an in-memory Merkle tree for each vnode range it replicates. The primary for a range *drives* sync. On every sync tick (`SYNC_INTERVAL_MS`, default 30 seconds), the node takes the next vnode range from its **primary** ranges, in a deterministic round-robin order, and compares it against each of that range's replicas. Divergent buckets are reconciled bidirectionally. Replicas *serve* sync state from the same maintained trees, so a comparison reads precomputed hashes rather than rescanning the store. When ring membership changes the set of ranges this node replicates, the manager detects it at the next tick and rebuilds its trees from a store scan.

## How It Works

### Merkle Trees

Each Merkle tree covers one vnode range and is partitioned into 16 hash buckets. Keys within the vnode range are assigned to buckets by `keyHash % 16`. Each bucket's hash is a murmur3 digest of its sorted (key, entry-hash) pairs. Each pair is written as the key's length (a uvarint), the key, then the 4-byte entry hash. The length prefix keeps the encoding unambiguous. Without it, a key followed by its hash could read as a different split into keys and hashes, so two different key sets could hash the same and never be reconciled. The length prefix changed every bucket hash. In a cluster that mixes nodes from before and after that change, every bucket compares unequal, so the first pass re-syncs each range once. The repair is a no-op by vector clock, and the snapshot file still loads because it stores (key, entry-hash) pairs, not bucket hashes. An entry hash folds together each sibling's value hash and a canonical hash of its vector clock. The tree's root hash is a murmur3 digest of the 16 bucket hashes in order.

Comparing two Merkle trees requires sending 16 bucket hashes (64 bytes) plus the root hash. If the root hashes match, the replicas are in sync and no further work is done. If the root hashes differ, the per-bucket comparison identifies exactly which buckets diverged, so the sync work is bounded to only the affected keys.

Why 16 buckets? 16 is a power of 2 that divides the 2^32 hash space evenly. It is small enough that comparing bucket hashes across the network is cheap (a single small JSON payload per replica). It is also large enough to give granular divergence detection. With 16 buckets, a single divergent key triggers a sync of 1/16 of the vnode range rather than the entire range.

### Precomputed Value Hashes

Each store entry carries a `Hash uint32`, which is a murmur3 hash of the value computed at write time. The entry hash fed to the trees XORs each sibling's value hash with a canonical hash of its vector clock. Because of this, two replicas holding the same value at different clocks still hash differently. Without the clock component, that divergence would be invisible to sync forever (a fault-harness finding). When the anti-entropy manager registers an `onUpdate` callback with the store, the store notifies it of every accepted write with the key and its new entry hash. The Merkle tree is updated incrementally, so no full scan is needed after each write.

### Sync Cycle

On every sync tick, the manager first re-derives its replicated ranges from the ring. If membership changed them, it rebuilds its trees; otherwise this is a cheap comparison. It then advances a round-robin cursor over its sorted **primary** vnode ends and runs `syncWithReplica` against each replica in that range's replica set. Cycling guarantees that every primary range is synced exactly once per `N` ticks, where `N` is the number of primary vnodes. Random selection had an unbounded worst case.

`syncWithReplica` fetches the replica's Merkle state (`GET /sync?vnode=<endHash>`). The replica serves its bucket hashes from the tree it maintains for that range. It falls back to a store scan if it has no tree for the vnode yet, or while a rebuild is still filling its trees. The primary then compares each bucket hash against its local tree and calls `syncBucket` for each divergent bucket.

### Bidirectional Sync

For each divergent bucket, the primary:

1. Fetches the replica's key list for that bucket (`GET /sync/bucket-keys`)
2. Computes the union of local keys and remote keys
3. Pushes entries the replica is missing or behind on via `POST /sync/push`
4. Fetches the replica's versions of keys the primary is missing or behind on via `POST /sync/keys`, then merges them locally

Vector clock semantics handle all cases throughout. Dominated entries are dropped silently, concurrent entries become siblings, and idempotent entries are no-ops.

### Tombstone GC

Every 5 minutes, `GCTombstones` runs on the store. An entry is eligible for GC if:

- It has exactly one sibling
- That sibling is a tombstone (`Deleted=true`)
- The tombstone is older than `GCTTL` (24 hours by default; set by `TOMBSTONE_GC_TTL_MS`, the same on every node)

Eligible entries are purged from the store and removed from the Merkle trees. The removal runs while the store still holds its lock, so a write to the same key that arrives during GC updates the tree after the removal and is not undone by it.

Each sync tick covers only one primary vnode, so the headroom is best counted in full passes over the keyspace, not in ticks. A full pass takes `primary vnodes × SYNC_INTERVAL_MS`: 75 minutes for a node that is primary for 150 vnodes at the 30-second default. The 24-hour TTL therefore allows about 19 full passes for a tombstone to reach every live replica before GC runs. A replica in another data center is synced only every 4th tick by default (`CROSS_DC_SYNC_EVERY`), so it gets about 4.

Startup enforces a floor on that headroom. A node refuses to start if `TOMBSTONE_GC_TTL_MS` is shorter than four full passes. It counts its own vnodes as `REPLICAS × SELF_WEIGHT`, and with `SELF_DC` set it multiplies the pass by `CROSS_DC_SYNC_EVERY`. One pass is not enough: a replica is repaired only when its range comes up, and a failed sync waits for the next pass. At the defaults the floor is 5 hours, or 20 hours with `SELF_DC` set, so the 24-hour default passes in both cases. Raising `SYNC_INTERVAL_MS`, `REPLICAS`, `SELF_WEIGHT` or `CROSS_DC_SYNC_EVERY` raises the floor too.

When anti-entropy copies a tombstone, it sends the time the tombstone was written (`tomb_at` on the sync payload), and the receiver keeps that time instead of starting a new window. Read repair and hint replay do the same on the replica `DELETE` (see [API](api.md)). Without it, a replica that had already purged the tombstone could pull it back from a slower peer with a fresh 24 hours, then hand it back after that peer purged, so the two would pass it around forever. A node that predates the field omits it, and the receiver then uses its own clock, as before. The store writes the tombstone and its age in one step, and the WAL record holds the same age, so a restart keeps it too. One case still falls back to the local time: if the node already had the same tombstone and it has left the memtable, the older age is not applied. That only delays its GC.

> **Failure Mode - Tombstone Resurrection**
>
> If a node is partitioned for longer than `GCTTL` and the primary GCs a tombstone during that window, a naive reconnect would resurrect the deleted key. It would do so from the stale live value that the partitioned node still holds. With persistence enabled (`DATA_DIR`), the recovery driver enforces this invariant in code. A node that was down longer than `GCTTL` (less a margin of `GCTTL`/24, one hour at the default) discards its local data and re-bootstraps from peers, so it can never reintroduce a value that other replicas have already GC'd. With persistence disabled, the same property holds for a trivial reason: an in-memory node loses all state on restart. See [docs/persistence.md](persistence.md) for the recovery flow.

### Metrics

Each vnode comparison with a replica counts once in `continuum_antientropy_vnode_syncs_total`, labeled `in_sync`, `repaired` or `failed`. `continuum_antientropy_keys_pushed_total` counts the entries sent to replicas during repair, and `continuum_antientropy_tombstones_purged_total` counts tombstones removed by GC. A steady stream of `repaired` means replicas keep diverging, for example because writes keep missing a replica. A rising `failed` count means a replica is unreachable for sync. See [Operations](operations.md#prometheus-metrics).

### Metrics

Each vnode comparison with a replica counts once in `continuum_antientropy_vnode_syncs_total`, labeled `in_sync`, `repaired` or `failed`. `continuum_antientropy_keys_pushed_total` counts the entries sent to replicas during repair, and `continuum_antientropy_tombstones_purged_total` counts tombstones removed by GC. A steady stream of `repaired` means replicas keep diverging, for example because writes keep missing a replica. A rising `failed` count means a replica is unreachable for sync. See [Operations](operations.md#prometheus-metrics).

## Design Decisions

### Primary-Driven Sync over Gossip-Driven Sync

The choice: the vnode primary initiates all sync, and replicas respond passively.

The alternative is gossip-driven sync, where any node can initiate repair with any other. Primary-driven sync is simpler. Only one node per vnode range runs the comparison logic, so there are no races between two nodes simultaneously syncing the same range in opposite directions. The primary is also the node with the authoritative Merkle tree in memory, so it is the natural initiator.

The tradeoff: if the primary is down, anti-entropy for that vnode range does not run until the primary recovers or a successor is elected. Read repair and hinted handoff are the fallbacks during that window. In the current design there is no automatic failover of the primary role. Ring position determines the primary, and ring position changes only when nodes join or leave.

### Maintained Replica Trees over On-the-Fly Computation

The choice: every node maintains an incremental Merkle tree for each vnode range it replicates, not just the ranges it is primary for. It serves sync state (`GET /sync`, `/sync/bucket-keys`) straight from those trees. A store scan is retained only as a fallback for a vnode whose tree is not present yet (a membership-change race).

Replicas originally computed bucket hashes on-the-fly, scanning the store for keys in the requested range on every sync request. That was cheap when the store was in-memory. But once the LSM engine made the dataset disk-resident, `KeyHashes` became a full read of every SSTable. So each sync request cost **O(total data)**, paid repeatedly under steady-state gossip. Maintaining trees turns each request back into an O(buckets) read of precomputed hashes.

The trees are kept current by the same `onUpdate` / `onEvict` callbacks the primary already uses, so replica sub-writes (from `/replicate`) update the tree with no extra machinery. Both callbacks run under the store lock, so the tree sees writes and removals (eviction, tombstone GC, keys dropped by compaction) in the order the store applied them. A removal that ran after the lock was released could land after a newer write to the same key and leave the tree without a key the store holds (#209). The tree's `BucketHash`/`RootHash` are byte-identical to the scan path's `ComputeBucketHash`/`ComputeRootHash`, so nodes still agree on hashes exactly. The change is pure cost reduction, with no protocol change.

The tradeoff: a node now trees every local key rather than only its primary-range keys. That is ~RF× more tree metadata (one `uint32` per key). This is the same order as the store's own key set and is the inherent cost of not scanning. Trees live in memory and are rebuilt from one store scan on membership change. Clean restarts skip even the startup scan by restoring a snapshot (see [Tree Snapshots on Clean Shutdown](#tree-snapshots-on-clean-shutdown) below).

### TTL-Based Tombstone GC over Per-Replica Confirmation Tracking

The choice: purge tombstones after `GCTTL` (24 hours), relying on anti-entropy coverage plus the recovery driver's downtime gate.

With per-replica confirmation tracking, the primary would record which replicas have acknowledged a tombstone and purge it only when all live replicas have confirmed receipt. This is strictly safer, because it has no resurrection risk. But it requires the primary to persist ack state, handle replica churn (nodes joining mid-tracking), and define what "all replicas" means dynamically.

Bidirectional sync makes the TTL approach viable. On every sync round, the primary pushes tombstones to replicas, not just pulling from them. So a tombstone written on any node propagates outward within a few sync cycles, regardless of whether the replica ever initiates contact. About 19 full passes of headroom before GC (see [Tombstone GC](#tombstone-gc)) is more than enough for any live replica to receive the tombstone.

The tradeoff: a node partitioned (or shut down) for longer than `GCTTL` would risk resurrecting GC'd tombstones if it rejoined with stale live values. With persistence enabled, the recovery driver enforces a max-downtime invariant. Such a node refuses to load its local data and re-bootstraps from peers instead. The trade is that any writes it accepted that hadn't reached quorum are lost. Cassandra accepts the same risk with `gc_grace_seconds`.

### One Vnode per Tick, Round-Robin

The choice: one vnode is synced per tick (`SYNC_INTERVAL_MS`, default 30 seconds), cycling deterministically through the sorted primary vnode ends.

A shorter interval would detect divergence faster but add more background HTTP traffic between nodes. A longer interval would reduce traffic but widen the window during which replicas are inconsistent. 30 seconds is a reasonable default for a system where hinted handoff and read repair handle the acute cases, and anti-entropy is the slow but thorough backstop. The original design sampled ranges at random, and round-robin replaced it (a fault-harness finding). Round-robin bounds a full keyspace pass at exactly `vnodes x interval`, instead of a coupon-collector expected time with an unbounded tail.

The tradeoff: a full pass still scales linearly with vnode count. A node that is primary for 150 vnodes takes 75 minutes per pass at the default interval. When faster convergence matters, tune `SYNC_INTERVAL_MS` or `REPLICAS`. If that isn't enough, the next steps are to prioritize ranges with known divergence or to sync several vnodes per tick.

### A Slower Cadence across the WAN

The choice: a replica in another DC is compared every `CROSS_DC_SYNC_EVERY` rounds (default 4), and replicas in the local DC keep the full cadence. Both sides must carry a DC label for the pacing to engage, so an unlabeled cluster is unchanged.

A sync round costs one Merkle root comparison per replica, and the overwhelming majority of them report "identical". That is the design working. Paying a WAN round trip for each of those spends the most expensive link in the cluster to learn nothing. Pacing the WAN separately keeps local repair fast, which is usually where the acute divergence is anyway.

The round-robin bound scales with it: a full cross-DC pass takes `vnodes x interval x CROSS_DC_SYNC_EVERY`. The first round after startup always crosses the WAN rather than waiting out a full multiple, because a node that just came up is when remote divergence is most likely.

The tradeoff: remote divergence takes proportionally longer to find. That is the right trade only because anti-entropy is the *slow* path by design. Hinted handoff and read repair handle the acute cases. Also, a hint that is dropped rather than delivered now escalates to a targeted pass (below) instead of waiting for this cycle.

### Targeted Resync on Hint Loss

The choice: `ResyncWithNode` drives an immediate pass with one node across every vnode the two share, bypassing the round-robin cursor and the cross-DC cadence. It is triggered when a coordinator's buffered hints for that node are dropped undelivered.

The background cycle repairs the same divergence eventually, but "eventually" is a full pass. That is 75 minutes at 150 vnodes and the default interval, multiplied again for a remote DC. That is the right cost for background drift and the wrong one for a known, bounded loss. When hints are dropped, the coordinator knows exactly which peer is now missing writes.

Unlike the background round, the pass walks the node's **entire replica set** rather than the primary subset it normally initiates for. A coordinator is primary for only a fraction of the keys it accepts. So a pass scoped to its primary ranges would leave most of the dropped writes unrepaired. Pushing from a non-primary is safe for the same reason the background sync is: reconciliation is by vector clock, so a redundant push is idempotent.

The tradeoff: a full shared-vnode sweep is far more expensive than one round, so it is deliberately not on any periodic path. It fires only on a hint drop, and only once the target is alive. Escalating into a still-dark DC would burn the sweep on connection timeouts.

### Replicated Ranges Rebuilt on Membership Change

The choice: each sync tick re-derives the ranges this node replicates from the ring. Only when they changed does it rebuild the Merkle trees, with one `KeyHashes` scan. The primary subset that drives sync initiation can only change when the replicated set does. A node is primary of a vnode exactly when it owns that vnode, and that also puts the vnode in its replica set. So whenever the range set is unchanged, the round-robin order and its cursor are left intact.

Ranges were previously computed once at startup, so a node that started alone considered itself primary for the whole keyspace forever (another fault-harness finding). Comparing the range set is cheap enough to do every tick. The expensive scan only runs on actual membership events, which are rare.

Writes keep arriving while the scan runs, and they update the new trees as usual. The scan may have read a key before such a write, so its hash for that key can be older than the one the tree already holds. The rebuild therefore records every key that a write or eviction touches during the scan, and its replay skips those keys. Without this, the replay could put back the stale hash, and a replica that also missed the newer write would then compare equal and never be repaired.

Until the replay ends, the new trees hold only part of the store, so the node does not serve them: `GET /sync` and `GET /sync/bucket-keys` scan the store instead. A joining node pulls its ranges through `GET /sync/bucket-keys`, and the old owner usually rebuilds right then, because the join changed its ranges. A half-filled tree would show the joiner an empty bucket, and the joiner would leave bootstrapping without those keys.

A rebuild whose store scan fails, for example on a table block that fails its CRC check, keeps its trees unservable in the same way. The failed trees hold only the keys that writes added after the rebuild began, so serving them would tell a peer that every other key is absent. The node also skips its own sync rounds, and each sync tick retries the rebuild until a scan succeeds. A scan after the store has closed its tables at shutdown fails too, so a rebuild at that point cannot install empty trees.

The tradeoff: a rebuild discards incremental tree state and rescans the store, which is O(total data). A future refinement could diff the old and new range sets and move only the affected keys.

### Tree Snapshots on Clean Shutdown

The choice: with `DATA_DIR` set, graceful shutdown writes the trees to `merkle.json`. The write is atomic and uses the same temp-fsync-rename commit that the table manifest uses. The snapshot is stamped with the store's applied WAL sequence and the range set the trees cover. Startup restores the snapshot instead of scanning every table, but only when its sequence matches the store's recovered `LastSeq` exactly. Any mismatch, corruption, or absence falls back to the full rebuild. Startup deletes the snapshot after reading it, whether or not it was used, so only a clean shutdown leaves one on disk. The snapshot waits for a running rebuild to end, and it writes nothing while a failed rebuild has left the trees partial. The next start then rebuilds from a scan.

The sequence check is the safety argument. WAL-tail replay deliberately suppresses the `onUpdate` callbacks that keep trees current. So a snapshot taken before a crash would silently miss whatever the tail replayed. Matching sequences mean the store state is byte-identical to what the trees were built against. One kind of change does not advance the sequence: a compaction that drops an expired tombstone. If a run restored the snapshot, compacted a tombstone away and then crashed, a snapshot left on disk would still match and restore trees holding a key the store no longer has. Deleting the snapshot at startup closes that gap. The snapshot also carries the topology (ranges and sync order) it was built under. Once gossip re-converges to the same membership, the per-tick range comparison passes and nothing rescans. A genuinely changed topology triggers the usual rebuild.

The tradeoff: only clean restarts get the O(load) fast path. Crash recovery rebuilds exactly as before (correct, just not faster). Startup restore cost is proportional to key count (~110 ns per key to replay pairs into trees), not to table bytes.

## See Also

- [Ring](ring.md): provides vnode ranges and replica sets
- [KV Store](https://github.com/colingraydon/Continuum/blob/main/internal/store/store.go): source of truth for all entries; fires `onUpdate` and `onEvict` callbacks
- [Read Repair](read-repair.md): inline complement that catches divergence on the read path
- [Hinted Handoff](hinted-handoff.md): the faster-reacting durability layer that anti-entropy backs up
- [API](api.md): sync endpoints (`/sync`, `/sync/keys`, `/sync/bucket-keys`, `/sync/push`)
