# Architecture

> A distributed key-value store built on consistent hashing, gossip-based membership, and vector clock conflict resolution.

## System Diagram

```mermaid
flowchart TD
    Client([Client])

    subgraph api [api package]
        HTTP[HTTP Handlers\nread repair / data migration]
    end

    subgraph internals [internal packages]
        Ring[Ring\nRBT + vnodes + murmur3]
        Store[KV Store\nvector clocks + tombstones]
        WAL[WAL + SSTables\nLSM crash-durable storage]
        Gossip[Gossip\nUDP membership + failure detection]
        AE[Anti-Entropy\nMerkle sync + tombstone GC]
        HH[Hint Store\ndurability buffer]
        Stats[Stats Aggregator]
    end

    Client -- HTTP --> HTTP

    HTTP -- route key --> Ring
    HTTP -- read / write / evict --> Store
    HTTP -- membership query --> Gossip

    Gossip -- alive / dead transition --> Ring
    Gossip -- alive transition --> HH
    Gossip -- bootstrapped transition --> HTTP

    Store -- onUpdate callback --> AE
    Store -- onEvict callback --> AE
    Store -- append + fsync per mutation, memtable flush --> WAL
    WAL -- open tables + replay tail on startup --> Store

    HH -- replay writes on recovery --> HTTP
    AE -- HTTP sync endpoints --> HTTP

    Ring -- node + vnode counts --> Stats
    Gossip -- alive / suspect / dead counts --> Stats
    Stats -- aggregated view --> HTTP
```

## Layers

| Layer | Package | Role |
| ----- | ------- | ---- |
| Hash Ring | `internal/ring` | Routes keys to nodes via consistent hashing and spreads replicas across failure-domain zones. With per-DC replica counts configured, it places a full replica set in each data center (see [multi-DC](multi-dc.md)) |
| Gossip | `internal/gossip` | Membership, failure detection, cluster convergence |
| KV Store | `internal/store` | LSM storage engine: memtable with vector clock versioning, flushes to SSTables, merged reads across generations |
| WAL + SSTables | `internal/wal`, `internal/sstable` | Append-only log with CRC framing, plus immutable sorted tables with bloom filters. Recovery opens the tables and replays the WAL tail |
| Anti-Entropy | `internal/antientropy` | Background Merkle-tree repair of divergent replicas |
| Hint Store | `internal/hintstore` | Durability buffer for writes to temporarily-down replicas |
| Stats | `internal/stats` | Aggregates ring and gossip state into a single view |
| Metrics | `internal/metrics` | The only package that imports Prometheus. Owns the node's registry and implements `api.Observer` |
| HTTP API | `api` | Transport, read repair, data migration. Reports request events to an injected `Observer` |

Each internal package has a strict boundary. The ring knows nothing about HTTP or membership. The gossip layer knows nothing about storage or replication. Wiring happens entirely in `main.go`.

## Write Path

A `PUT /keys/:key` call flows like this:

1. `metricsMiddleware` reports latency and request count to the handler's `Observer`.
2. The `PutKey` handler decodes `{"value": "...", "clocks": {...}}`.
3. The handler increments its own vector clock entry and writes to the local `Store`. With `DATA_DIR` set, the write is appended to the WAL and fsynced before the in-memory state is modified. A fsync failure returns 503 without fan-out.
4. `ring.GetHealthyReplicationNodes(key, factor)` returns the first N *healthy* nodes clockwise. When nodes advertise `SELF_ZONE`, these nodes are spread across failure-domain zones. This is a sloppy quorum: unhealthy home replicas are skipped in favor of substitutes, and each skipped intended owner gets a hint.
5. Goroutines fan the write out to each non-self replica with `X-Proxied-From` set.
6. The coordinator waits for W acks. Self counts as one. W is the process default or the request's `?consistency=` level. The coordinator returns 204 on quorum, or 503 if quorum cannot be reached.
7. A background goroutine drains the in-flight goroutines that hadn't reported when quorum was met, and records hints for any failures.

## Read Path

A `GET /keys/:key` call flows like this:

1. The `GetNode` handler extracts the key.
2. `ring.GetHealthyReplicationNodes(key, factor)` returns the healthy replica set, excluding bootstrapping nodes. It uses the same sloppy walk as writes, so the read reaches substitutes that hold sloppy writes.
3. Goroutines fan the read out to all replicas with `X-Proxied-From` set.
4. The coordinator waits for R responses and merges all sibling sets into the canonical result.
5. If a replica's response is a proper subset of the merged result, a background goroutine repairs that replica asynchronously.
6. The merged result is returned to the client.

## Background Processes

Several background loops run on every node.

The gossip loop runs every 1 second. Each node increments its heartbeat, picks up to 3 random alive peers (fanout=3), and pushes its full member list to each. Membership changes propagate across the cluster in O(log n) rounds.

Anti-entropy sync runs every sync tick (`SYNC_INTERVAL_MS`, default 30 seconds). On each tick, the next primary vnode in a deterministic round-robin order is compared against each replica, so a full keyspace pass takes exactly vnodes x interval. Replicated ranges are re-derived each tick, and the trees are rebuilt when membership changed them. Replicas serve sync state from the same maintained trees rather than rescanning the store. Divergent buckets are reconciled bidirectionally.

Tombstone GC runs every 5 minutes. It purges uncontested tombstones older than 24 hours from the store and from the Merkle trees.

Two more hint loops run per node. Hint expiry checks every 5 minutes for hints older than 1 hour and discards them. For any keys that were not replayed in time, it defers to anti-entropy. The hint delivery sweep (`HINT_DELIVERY_INTERVAL_MS`, default 30 seconds) delivers buffered hints to any currently-alive target. It backstops the event-driven alive-transition delivery for targets that never present that edge (e.g. an asymmetric partition). With `DATA_DIR` set, a compaction loop (30 seconds) also merges SSTables per the size-tiered policy.

## Dependency Rules

- `internal/ring`, `internal/gossip`, `internal/hintstore`, `internal/merkle`, `internal/fsutil` have no imports from other internal packages
- `internal/wal` has no imports from other internal packages
- `internal/store` imports `internal/wal` and `internal/fsutil`
- `internal/antientropy` imports `ring`, `store`, `merkle`, and `fsutil`
- `internal/stats` imports `ring` and `gossip`
- `api` imports all internal packages
- Wiring and configuration live entirely in `cmd/continuum/main.go`

Because of this structure, every internal package is independently testable without mocking the rest of the system.
