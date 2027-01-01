# The Hash Ring (`internal/ring`)

> The routing engine. Given a key, find the node responsible for it. Nothing else.

## Overview

The ring owns one responsibility: it maps keys to nodes with O(log n) lookups and minimal key movement when the cluster topology changes. It has no knowledge of HTTP, gossip, or storage.

The gossip layer drives membership entirely, through a callback registered in `main.go`. No other package ever mutates the ring directly. When a node joins, dies, or recovers, gossip fires `AddZonedNode` or `RemoveNode` on the ring. The ring has no opinion on why. The callback gets one event at a time with the member's current state, so a late event cannot undo a newer one: the ring ends up matching the member list (see [Gossip](gossip.md#event-driven-ring-updates-over-polling)).

## How It Works

### Virtual Nodes

Each physical node is represented as multiple virtual nodes (vnodes) distributed across the ring. `REPLICAS` sets the number of vnodes per node (default 150). Each vnode is placed at position `murmur3(nodeID + "#" + index)` on the 2^32 integer ring.

More vnodes per node means a smoother key distribution and less imbalance when a node is added or removed. With 150 vnodes per node in a 3-node cluster, each node owns roughly 150 out of 450 ring positions. When a fourth node joins, it claims roughly 112 positions from its neighbors. That redistributes about 25% of the key space, compared to 33% if there were only 3 positions.

Two vnodes can hash to the same point. When they do, the node with the lowest ID owns the point, and the other claimants wait in a shadow list. When the owner leaves, the lowest waiting claimant takes the point over. Removing a node removes only its own claims. That holds even when two of one node's own vnodes share a point, so the node lists that hash twice: removing the first copy promotes the waiting claimant, and the second copy leaves the promoted vnode alone. So ownership depends only on membership, never on the order in which nodes joined, and every node computes the same ring.

### Key Lookup

```
hash(key) → position [0, 2^32)
↓
Red-Black Tree Ceiling(position) → first vnode ≥ position
↓
If none found → wrap to first vnode on ring
↓
If health filter set → skip suspect/leaving/dead nodes, walk forward
↓
Return physical node for that vnode
```

The `Ceiling()` operation on the RBT is O(log n), where n is the total vnode count. The ring is stored as a linear sorted structure, but it is a logical circle, and wrap-around handles that.

### Weighted Nodes

A node with weight W receives `round(REPLICAS * W)` vnodes, minimum 1.

A node with `SELF_WEIGHT=2.0` gets twice as many vnodes as a default node and handles roughly twice the key space. A node with `SELF_WEIGHT=0.5` gets half. This allows heterogeneous hardware, because a node with more memory or compute can absorb proportionally more load. Weights are capped at 16. Each node's weight reaches every other node over unauthenticated gossip, so without a cap one datagram claiming an enormous weight would make every node try to build billions of vnodes.

### Replication Node Walk

`GetReplicationNodes(key, n)` returns N distinct physical nodes clockwise from a key's ring position. It walks forward through vnodes and collects physical nodes. It skips vnodes that belong to nodes it already collected, and it keeps going until it finds N distinct nodes or has gone once around the ring.

When nodes carry zones (see below), the walk is zone-aware. It passes over a node whose zone is already represented in the set, as long as unvisited nodes might still bring new zones. The walk always takes the first clockwise owner, so zones never change the primary for a key. If the walk exhausts every node before the set fills (fewer zones than replicas), the passed-over nodes take the remaining slots in ring order. So the replica set never shrinks below `min(n, nodeCount)`.

`GetHealthyReplicationNodes(key, n)` is the sloppy-quorum variant that the coordinator read/write paths use. The intended owners come from the zone-aware walk, which ignores health, so every node agrees on who owns a key and hints land on real owners. Healthy substitutes then replace the unhealthy owners. The substitutes come from the rest of the ring in walk order, and zones that the healthy set does not already cover are preferred. The unhealthy owners are returned separately as the nodes to hint. With no health filter installed, it behaves identically to `GetReplicationNodes`.

### Zones

`AddZonedNode(id, address, zone, weight)` labels a node with the failure domain it lives in: a rack, an availability zone, or a data center, whatever granularity a deployment cares about losing at once. The label comes from the node's own `SELF_ZONE` setting and travels to every other node through gossip membership. So each node's local ring computes the same zone-aware placement without any coordination.

An empty zone means unzoned. An unzoned node fills any slot and never conflicts with another node. A cluster that sets no zones anywhere gets exactly the pre-zone placement. A mixed cluster (some nodes zoned, some not) degrades gracefully rather than failing.

Zone uniqueness is scoped within a data center. The walk compares `(dc, zone)` pairs, not bare zone names. So `rack1` in `us-east` and `rack1` in `eu-west` are distinct failure domains, and both can hold a replica of the same key. With no DC labels anywhere, this collapses to plain zone comparison and leaves single-DC placement unchanged.

### Data Centers

Nodes carry a data-center label (`SELF_DC`, via `AddZonedNodeDC`). The data center is the failure domain above the zone. On its own, the label only scopes zone uniqueness as described above. Installing per-DC replica targets with `SetDCReplication`, which is wired to `REPLICATION_FACTOR_BY_DC`, promotes the DC to the outermost placement dimension.

`walkRingDC` walks the same clockwise order. But instead of one cluster-wide count, it fills each DC's own target independently. It applies zone spreading inside each DC, and it falls back to a repeated zone there when that DC has fewer zones than its target. The passed `factor` is ignored. With a table installed, the table is authoritative, and the cluster-wide replication factor is the sum of its values.

Two properties fall out of treating each DC as its own budget:

- A DC absent from the table gets no replicas. The table must name every DC meant to carry data. The node refuses to start if `SELF_DC` is empty or unlisted.
- DCs never borrow from each other. A DC with fewer nodes than its target yields a short replica set rather than topping up from across the WAN. Topping up would relocate that DC's durability to the far side of the link that the feature exists to survive. `healthyReplicasDC` applies the same rule to sloppy quorum. Substitutes for an unhealthy owner come from that owner's own DC. So a whole-DC outage leaves the remote DC's set intact and reports every local owner for hinting.

The `local_quorum` and `local_one` consistency levels build on this placement, counting acks only inside the coordinator's DC. See [multi-DC](multi-dc.md).

### Key Counters

Each physical node carries an atomic `int64` key counter. It increments on each successful single-node lookup (`GetNode`). The replica-set walk (`GetReplicationNodes`) does not touch it. When a node is removed from the ring, its counter is discarded with it. These counters feed the `/stats` load distribution report and the Prometheus variance gauge.

## Design Decisions

### Zone Spreading in the Walk over a Placement Table

The choice is to make zone awareness a filter applied during the clockwise walk, rather than a separately maintained placement table. The walk defers nodes whose zone is already represented, and it falls back to them if zones run out.

This is the shape of Cassandra's NetworkTopologyStrategy. Placement stays a pure function of the ring plus membership metadata. So any node can compute any key's replica set locally, and all nodes agree as long as gossip has converged. A placement table (explicit key-range-to-replica assignments) would allow more balanced placement. But it needs its own replication, versioning, and repair story, which is the class of problem the consistent hash ring exists to avoid.

The tradeoff is that zone-aware placement changes which nodes own which keys the moment zones are configured, exactly like adding a node does. Enabling zones on an existing cluster shifts replica sets. Anti-entropy must repair the moved ranges before the old copies are only found on non-owners. Deferred-then-fallback selection can also skew load toward zones with fewer nodes, because a small zone is picked once per set regardless of its size. Balanced zones keep this moot.

### Per-DC Budgets over One Cluster-Wide Factor

The choice is that, with a per-DC table installed, each DC fills an independent replica budget. A DC never borrows a slot from another DC, even when that leaves the set short of the nominal total.

The point of a per-DC replica count is that each DC can serve the key alone. Silently substituting a remote node for a missing local one would keep the total looking right while quietly destroying that guarantee. The failure would surface only during the DC outage that the configuration was meant to survive. A short set is the honest signal, and the skipped owners still flow through hinted handoff.

The tradeoff is that an under-provisioned DC degrades availability rather than transparently healing. If `us-east:3` only has two nodes, every key there is one node short, and a quorum sized for the full total is harder to reach. This is a configuration error the operator should see. But it does mean the table has to track the real topology, because there is no gossiped runtime topology map yet (see [multi-DC](multi-dc.md)).

The choice is an `emirpasic/gods` Red-Black Tree, keyed by vnode hash.

A sorted slice gives O(log n) lookups via binary search, but O(n) inserts and deletes because of element shifting. With 150 vnodes per node and a 10-node cluster, the slice has 1,500 entries. Every join or departure requires shifting up to 150 entries. The RBT gives O(log n) for all three operations. Its `Ceiling()` method also maps directly to the ring's successor semantics without any adaptation.

The tradeoff is that the RBT has higher per-operation constant overhead than a slice: pointer chasing, color-bit checks, and rotations on write. For a system where reads (lookups) vastly outnumber writes (topology changes), a slice would win on raw lookup speed. The choice favors low worst-case write cost over maximum read throughput. That is the right call for a routing layer that must handle node failures without stalling.

### Murmur3 over Cryptographic Hashes

The choice is `murmur3`, the same hash function Cassandra uses for consistent hashing.

Murmur3 is faster than MD5 or SHA-1 and has better distribution than FNV-32a for short strings. Security is not a requirement. These hashes determine ring positions and value fingerprints, not authentication or integrity guarantees.

The tradeoff is that Murmur3 has known collision attacks. An adversary who controls key names can craft inputs that all hash to the same vnode and overload a single node. For a multi-tenant system with untrusted clients, a cryptographic hash or a keyed PRF would be needed. For this use case the risk is acceptable.

### sync.RWMutex over a Plain Mutex

The choice is `sync.RWMutex` for the ring's internal state.

Lookups happen concurrently across all active goroutines handling HTTP requests. Topology changes (add/remove node) are rare, because they happen only when gossip detects membership changes. RWMutex allows unlimited concurrent readers with exclusive writers.

The tradeoff is that RWMutex has higher overhead than a plain mutex on uncontended writes, due to reader tracking bookkeeping. In a write-heavy scenario, with constant topology churn, this overhead compounds. In a stable cluster the write path is cold enough that the overhead is negligible.

### Atomic Key Counters over Lock-Protected Counters

The choice is a `sync/atomic.Int64` per physical node for key count tracking.

Incrementing a counter under the ring's write lock would block all concurrent readers during what is otherwise a purely statistical operation. Atomic operations allow counter updates to run concurrently with ongoing lookups at no synchronization cost.

The tradeoff is that atomic counters are not composed with the RBT mutation in a single transaction. There is a brief window where a counter reflects a lookup whose underlying ring state has since changed. This is acceptable, because key counts are used for load reporting and Prometheus metrics, not routing decisions. Approximate counts are sufficient.

### Stats Read at Scrape Time over a Metrics Import

The ring does not import the metrics package. It exposes its state through plain stats, and `cmd/continuum` registers a stats function with `internal/metrics` (`RegisterCluster`). The ring gauges are then read from one stats snapshot each time Prometheus scrapes `GET /metrics`. The ring also offers `SetUpdateCallback(fn func(nodeCount, vnodeCount int))`, which fires on every topology change, for a caller that wants to be told of changes instead. The ring itself has no dependency on metrics, HTTP, or the API package.

The tradeoff is more wiring boilerplate in `cmd/continuum`. The caller must explicitly connect each integration point, rather than it happening automatically. The payoff is that the ring package can be tested in isolation without a metrics registry or the HTTP layer.

## See Also

- [Gossip](gossip.md) fires `AddZonedNode` and `RemoveNode` on membership changes.
- [Replication](replication.md) calls `GetHealthyReplicationNodes` to build replica sets for reads and writes.
- [Anti-Entropy](antientropy.md) queries the ring for vnode ranges to sync.
- [Operations](operations.md): the `REPLICAS`, `SELF_WEIGHT`, and `SELF_ZONE` env vars
