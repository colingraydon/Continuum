# Architecture

> A distributed key-value store built on consistent hashing, gossip-based membership, and vector clock conflict resolution.

## System Diagram

<figure class="cx-arch-figure" markdown="0"><svg class="cx-arch" viewBox="0 0 770 586" role="img" aria-labelledby="cx-arch-title cx-arch-desc" xmlns="http://www.w3.org/2000/svg"><title id="cx-arch-title">Continuum node architecture</title><desc id="cx-arch-desc">A client calls the HTTP API of any node. The API routes keys with the hash ring, reads and writes the store, which appends to the write-ahead log and flushes to SSTables, and runs CAS rounds through the Paxos acceptor. Gossip keeps membership and updates the ring. Replica calls, gossip, anti-entropy and hint handoff connect each node to its peers. Package names are under internal/, except api.</desc><defs><marker id="cx-arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path class="head" d="M0,1 L9,5 L0,9 z"/></marker></defs><rect class="box client" x="178" y="16" width="220" height="50" rx="9"/><text class="t" x="288" y="38" text-anchor="middle">Client</text><text class="d" x="288" y="56" text-anchor="middle">HTTP(S), optional token</text><rect class="frame" x="12" y="92" width="552" height="478" rx="14"/><text class="k" x="32" y="118">ONE CONTINUUM NODE</text><rect class="api" x="32" y="132" width="512" height="86" rx="10"/><text class="t" x="50" y="160">HTTP API <tspan class="pkg" dx="4">api</tspan></text><text class="d" x="50" y="184">Coordinates each request: quorum fan-out, read repair,</text><text class="d" x="50" y="203">sessions, scans, CAS and migration. Any node, any key.</text><line class="edge" x1="288" y1="66" x2="288" y2="130" marker-end="url(#cx-arr)"/><text class="lbl" x="296" y="102" text-anchor="start">HTTP</text><rect class="box" x="32" y="270" width="156" height="72" rx="9"/><text class="t" x="46" y="294">Store</text><text class="pkg" x="46" y="312">store</text><text class="d" x="46" y="330">memtable · clocks</text><rect class="box" x="32" y="372" width="156" height="72" rx="9"/><text class="t" x="46" y="396">Write-ahead log</text><text class="pkg" x="46" y="414">wal</text><text class="d" x="46" y="432">CRC · group commit</text><rect class="box" x="32" y="474" width="156" height="72" rx="9"/><text class="t" x="46" y="498">SSTables</text><text class="pkg" x="46" y="516">sstable</text><text class="d" x="46" y="534">sorted · bloom filters</text><rect class="box" x="210" y="270" width="156" height="72" rx="9"/><text class="t" x="224" y="294">Hash ring</text><text class="pkg" x="224" y="312">ring</text><text class="d" x="224" y="330">vnodes · zones · DCs</text><rect class="box" x="210" y="372" width="156" height="72" rx="9"/><text class="t" x="224" y="396">Paxos acceptor</text><text class="pkg" x="224" y="414">paxos</text><text class="d" x="224" y="432">per-key CAS ballots</text><rect class="box" x="210" y="474" width="156" height="72" rx="9"/><text class="t" x="224" y="498">Metrics</text><text class="pkg" x="224" y="516">metrics</text><text class="d" x="224" y="534">Prometheus text</text><rect class="box" x="388" y="270" width="156" height="72" rx="9"/><text class="t" x="402" y="294">Gossip</text><text class="pkg" x="402" y="312">gossip</text><text class="d" x="402" y="330">UDP · HMAC</text><rect class="box" x="388" y="372" width="156" height="72" rx="9"/><text class="t" x="402" y="396">Anti-entropy</text><text class="pkg" x="402" y="414">antientropy</text><text class="d" x="402" y="432">Merkle · tombstone GC</text><rect class="box" x="388" y="474" width="156" height="72" rx="9"/><text class="t" x="402" y="498">Hint store</text><text class="pkg" x="402" y="516">hintstore</text><text class="d" x="402" y="534">for down replicas</text><line class="edge" x1="110" y1="220" x2="110" y2="268" marker-end="url(#cx-arr)"/><text class="lbl" x="118" y="255" text-anchor="start">read · write</text><line class="edge" x1="288" y1="220" x2="288" y2="268" marker-end="url(#cx-arr)"/><text class="lbl" x="296" y="255" text-anchor="start">route key</text><line class="edge" x1="466" y1="220" x2="466" y2="268" marker-end="url(#cx-arr)"/><text class="lbl" x="474" y="255" text-anchor="start">hints · CAS</text><line class="edge" x1="110" y1="342" x2="110" y2="370" marker-end="url(#cx-arr)"/><text class="lbl" x="118" y="361" text-anchor="start">append + fsync</text><line class="edge" x1="110" y1="444" x2="110" y2="472" marker-end="url(#cx-arr)"/><text class="lbl" x="118" y="463" text-anchor="start">flush · compact</text><line class="edge" x1="388" y1="306" x2="368" y2="306" marker-end="url(#cx-arr)"/><rect class="peer ghost" x="670" y="142" width="104" height="418" rx="12"/><rect class="peer ghost" x="665" y="137" width="104" height="428" rx="12"/><rect class="peer" x="660" y="132" width="104" height="428" rx="12"/><text class="t" x="674" y="160">Peer nodes</text><text class="d" x="674" y="182">Same layers,</text><text class="d" x="674" y="200">no leader.</text><line class="edge peer-edge" x1="546" y1="175" x2="658" y2="175" marker-end="url(#cx-arr)" marker-start="url(#cx-arr)"/><text class="lbl" x="603" y="167" text-anchor="middle">replica calls</text><line class="edge peer-edge" x1="546" y1="306" x2="658" y2="306" marker-end="url(#cx-arr)" marker-start="url(#cx-arr)"/><text class="lbl" x="603" y="298" text-anchor="middle">UDP gossip</text><line class="edge peer-edge" x1="546" y1="408" x2="658" y2="408" marker-end="url(#cx-arr)" marker-start="url(#cx-arr)"/><text class="lbl" x="603" y="400" text-anchor="middle">Merkle sync</text><line class="edge peer-edge" x1="546" y1="510" x2="658" y2="510" marker-end="url(#cx-arr)" marker-start="url(#cx-arr)"/><text class="lbl" x="603" y="502" text-anchor="middle">hint handoff</text></svg></figure>

## Layers

| Layer | Package | Role |
| ----- | ------- | ---- |
| Hash Ring | `internal/ring` | Routes keys to nodes via consistent hashing and spreads replicas across failure-domain zones. With per-DC replica counts configured, it places a full replica set in each data center (see [multi-DC](multi-dc.md)) |
| Gossip | `internal/gossip` | Membership, failure detection, cluster convergence |
| KV Store | `internal/store` | LSM storage engine: memtable with vector clock versioning, flushes to SSTables, merged reads across generations |
| WAL + SSTables | `internal/wal`, `internal/sstable` | Append-only log with CRC framing, plus immutable sorted tables with bloom filters. Recovery opens the tables and replays the WAL tail |
| Paxos | `internal/paxos` | Replica-side acceptor for the per-key paxos rounds behind CAS writes and serial reads. With `DATA_DIR` set, its promises and accepts go to their own log |
| Anti-Entropy | `internal/antientropy` | Background Merkle-tree repair of divergent replicas |
| Hint Store | `internal/hintstore` | Durability buffer for writes to temporarily-down replicas |
| Stats | `internal/stats` | Aggregates ring and gossip state into a single view |
| Metrics | `internal/metrics` | Owns the node's registry and serves it on `GET /metrics` in the Prometheus text format, with only the standard library (no Prometheus Go client). Implements the `Observer` interfaces of `api`, `wal`, `store`, `paxos`, `gossip` and `antientropy` |
| HTTP API | `api` | Transport, read repair, data migration. Reports request events to an injected `Observer` |

Each internal package has a strict boundary. The ring knows nothing about HTTP or membership. The gossip layer knows nothing about storage or replication. Wiring happens entirely in `cmd/continuum`.

## Write Path

A `PUT /keys/:key` call flows like this:

1. `metricsMiddleware` reports latency and request count to the handler's `Observer`.
2. The `PutKey` handler decodes `{"value": "...", "clocks": {...}}`.
3. The handler increments its own vector clock entry. When it is in the replica set from step 4, it writes to the local `Store`; a coordinator outside the replica set keeps no copy. With `DATA_DIR` set, the write is appended to the WAL and fsynced before the in-memory state is modified. A fsync failure returns 503 without fan-out.
4. `ring.GetHealthyReplicationNodes(key, factor)` returns the first N *healthy* nodes clockwise. When nodes advertise `SELF_ZONE`, these nodes are spread across failure-domain zones. This is a sloppy quorum: unhealthy home replicas are skipped in favor of substitutes, and each skipped intended owner gets a hint.
5. Goroutines fan the write out to each non-self replica with `X-Proxied-From` set.
6. The coordinator waits for W acks. Self counts as one only when it is in the replica set from step 4. W is the process default or the request's `?consistency=` level. The coordinator returns 204 on quorum, or 503 if quorum cannot be reached.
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

The gossip loop runs every 1 second. Each node increments its heartbeat, picks up to 3 random alive or leaving peers (fanout=3), and pushes its full member list to each. It also probes one suspect or dead member, so a partition that outlasts the suspect timeout still heals (see [Gossip](gossip.md#probing-suspect-and-dead-members)). Membership changes propagate across the cluster in O(log n) rounds.

Anti-entropy sync runs every sync tick (`SYNC_INTERVAL_MS`, default 30 seconds). On each tick, the next primary vnode in a deterministic round-robin order is compared against each replica, so a full keyspace pass takes exactly vnodes x interval. Replicated ranges are re-derived each tick, and the trees are rebuilt when membership changed them. Replicas serve sync state from the same maintained trees rather than rescanning the store. Divergent buckets are reconciled bidirectionally.

Tombstone GC runs every 5 minutes. It purges uncontested tombstones older than the GC window (`TOMBSTONE_GC_TTL_MS`, default 24 hours) from the store and from the Merkle trees.

Two more hint loops run per node. Hint expiry checks every 5 minutes for hints older than `HINT_TTL_MS` (default 1 hour) and discards them. For any keys that were not replayed in time, it defers to anti-entropy. The hint delivery sweep (`HINT_DELIVERY_INTERVAL_MS`, default 30 seconds) delivers buffered hints to any currently-alive target. It backstops the event-driven alive-transition delivery for targets that never present that edge (e.g. an asymmetric partition). With `DATA_DIR` set, a compaction loop (30 seconds) also merges SSTables per the size-tiered policy.

## Dependency Rules

- `internal/ring`, `internal/gossip`, `internal/merkle`, `internal/sstable` and `internal/fsutil` have no imports from other internal packages
- `internal/wal` imports `fsutil`
- `internal/hintstore` imports `wal` and `fsutil`
- `internal/paxos` imports `wal`
- `internal/store` imports `wal`, `sstable` and `fsutil`
- `internal/antientropy` imports `ring`, `store`, `merkle`, `fsutil` and `apitoken`
- `internal/stats` imports `ring` and `gossip`
- `api` imports `ring`, `gossip`, `store`, `hintstore`, `merkle`, `paxos`, `stats` and `apitoken`
- `internal/metrics` imports `api`, `gossip`, `paxos`, `ring` and `sstable`. Outside its own test helpers, only `cmd/continuum` imports it
- Wiring and configuration live entirely in `cmd/continuum` (`main.go`, `config.go`, `node.go`, `persist.go`, `logging.go`)

Because of this structure, every internal package is independently testable without mocking the rest of the system.
