# HTTP API (`api`)

> Transport layer. Exposes all operations over HTTP, reports instrumentation events to an injected `Observer`, and wires internal packages together.

## Overview

The API package is the integration point. Handlers are thin. They decode the request, delegate to the appropriate internal package, and serialize the response. All business logic lives in the internal packages.

The API also owns two non-trivial behaviors that do not fit cleanly in a single internal package. One is read repair, which requires access to both the ring and the store. The other is data migration, which requires access to gossip, the ring, and the store simultaneously.

Every endpoint that takes a JSON body reads at most `MAX_BODY_BYTES` (8 MiB by default) from a client. Node-to-node bodies (replica sub-writes, the paxos phases, `/sync/keys` and `/sync/push`) get `MAX_INTERNAL_BODY_BYTES` (256 MiB). A larger body gets **413** before it is fully read. A body that is not valid JSON gets 400. See [Operations](operations.md) for both settings.

A node in a graceful shutdown answers **503** `node is leaving the cluster` once it has drained: to client key requests and scans, replica sub-writes, `POST /sync/push`, and `POST`/`DELETE /nodes`. It keeps serving replica reads, anti-entropy reads, the paxos phases and the status routes until its listener closes. Peers have routed writes around it by then. A client that gets this 503 should retry on another node. See [Operations](operations.md#shutdown).

If the node has `API_TOKEN` set, every request except `GET /health` and `GET /metrics` needs `Authorization: Bearer <token>`. Without it, the node answers **401** with a `WWW-Authenticate: Bearer` header. See [Security](security.md#api-token).

## Internal Headers and Endpoints

`X-Proxied-From` is set on all replica sub-requests. When a handler receives a request with this header, it treats itself as a replica, not a coordinator. It stores the value directly, without fan-out and without buffering hints. Coordinator fan-out, hinted handoff delivery, read repair, and anti-entropy sync pushes all use it. A replica read of a key whose only sibling is a tombstone also returns `tomb_at`, the tombstone's original write time in Unix nanoseconds. A replica `DELETE` body can carry the same `tomb_at` field when it copies an existing tombstone (read repair and hint replay do this), and the replica then keeps that age for tombstone GC. Without the field, the tombstone ages from the time the replica applies it. A coordinator `DELETE` ignores the field.

Node-to-node clients do not follow redirects. A peer that answers with a redirect counts as a failed reply, so a write can never land on a different key than the one it was sent for.

`POST /paxos/prepare`, `POST /paxos/propose` and `POST /paxos/commit` are the replica-side phases of the per-key paxos round behind `?cas=true` writes and `?consistency=serial` reads. A prepare response carries the replica's committed state for the key, plus any accepted-but-uncommitted mutation. Propose records an accept. Commit applies the decided mutation to the store before clearing the round.

## Endpoints

### Keys

**Write a value**
```
PUT /keys/:key
Content-Type: application/json

{"value": "alice"}
```
Returns 204 with an `X-Session-Clock` response header. The header carries the write's resulting vector clock as a JSON object. The write fans out to the replica set. An optional `clocks` field carries an existing vector clock forward. If the field is omitted, the receiving node's clock is used as the base.

The key is the URL-decoded path after `/keys/`, taken as-is. To keep `/`, `?`, `#` or `%` in a key, percent-encode it (for example `x%2F..%2Fy` for the key `x/../y`). Replica sub-requests re-encode the key the same way, so every replica stores the exact key the client sent.

**Read a value**
```
GET /keys/:key
```
Returns the merged result across R replicas. If no siblings exist:
```json
{
  "id": "node2",
  "address": "node2:8080",
  "status": "alive",
  "value": "alice"
}
```
If concurrent writes produced siblings:
```json
{
  "id": "node2",
  "address": "node2:8080",
  "status": "alive",
  "siblings": [
    { "value": "alice", "clocks": { "node1": 2 } },
    { "value": "bob",   "clocks": { "node2": 1 } }
  ]
}
```
If every surviving sibling is a tombstone, the read returns 404. That includes several concurrent tombstones from deletes through different coordinators.

**Delete a value**
```
DELETE /keys/:key
Content-Type: application/json

{"clocks": {"node1": 2}}
```
Returns 204 with an `X-Session-Clock` header that carries the tombstone's clock. The delete writes a tombstone sibling at an incremented clock. The tombstone participates in conflict resolution identically to a value write.

**Per-request consistency**

All three key endpoints accept an optional `?consistency=` query parameter. It overrides the process-configured quorum for that request (`WRITE_QUORUM` for PUT/DELETE, `READ_QUORUM` for GET):

| Level | Quorum | Meaning |
| ----- | ------ | ------- |
| `one` | 1 | Fastest; one replica's ack suffices (the coordinator's own, when it is a replica) |
| `quorum` | RF/2 + 1 | Majority of the replication factor |
| `all` | RF | Every current replica must respond |
| `local_one` | 1 | Like `one`, counted only in the coordinator's DC |
| `local_quorum` | localRF/2 + 1 | Majority of the coordinator's *own* DC replicas |
| `serial` | RF/2 + 1 | GET only: linearizable read via a paxos prepare round |

```
PUT /keys/session-token?consistency=all
GET /keys/profile?consistency=one
PUT /keys/cart?consistency=local_quorum
GET /keys/lock-owner?consistency=serial
```

An unrecognized level returns 400 without any side effect. `serial` on a write is rejected the same way. Writes that want serial semantics use `?cas=true`. If the parameter is absent, the process default applies: `DEFAULT_CONSISTENCY` if one is in force, otherwise `WRITE_QUORUM`/`READ_QUORUM`. On a multi-DC node with neither quorum set, that default is `local_quorum` (see [Operations](operations.md)). Like the configured W/R, `one`/`quorum`/`all` are clamped to the currently available replica set. So `all` means "all current replicas", not a hard durability floor (see [Replication](replication.md)). A `serial` read instead requires a true majority of the key's replica set, and without one it fails with a retryable 503. It observes every decided CAS round through majority intersection, and it finishes any in-flight round before answering. See [Client Consistency](client-consistency.md).

**Local consistency levels**

`local_one` and `local_quorum` count acknowledgements only from replicas in the coordinator's own data center, so a request never blocks on a slow or unreachable remote DC. `local_quorum` sizes against that DC's own replica target, not the cluster-wide RF. For example, with `REPLICATION_FACTOR_BY_DC=us-east:3,eu-west:3` the cluster RF is 6, and `quorum` needs 4 acks spanning both DCs. `local_quorum` needs only 2 from `us-east`. A whole-DC outage or a severed WAN link therefore fails `quorum` but not `local_quorum`.

Narrowing applies to the *counting*, never the fan-out. Remote replicas still receive every write and read, but their responses simply do not satisfy the quorum. A `local_quorum` write is fully replicated to every DC. The coordinator just stops waiting once its own DC has answered, and the remote requests complete in the background.

Both levels require the node to be labeled (`SELF_DC`) and its DC to appear in `REPLICATION_FACTOR_BY_DC`. Without that, there is no per-DC target to size against. In a single-DC cluster `local_quorum` would merely restate `quorum`. So requesting either level returns **400**, not a silent reinterpretation. If the configuration is valid but the key happens to have no replica in the local DC, the request returns **503**. That case is transient, since membership may restore one. See [multi-DC](multi-dc.md).

**Conditional writes (CAS)**
```
PUT /keys/:key?cas=true
Content-Type: application/json

{"value": "bob", "clocks": {"node1": 2}}
```
`?cas=true` on PUT or DELETE makes the `clocks` field a precondition. The write is applied only if it causally dominates every committed sibling of the key. Otherwise it is rejected with 412 instead of creating a sibling. An empty or absent `clocks` field means "expect no current value", so a CAS PUT doubles as insert-if-absent.

Every CAS runs one single-decree paxos round among the key's replica set (prepare, propose, commit). So concurrent CAS writes to a key serialize cluster-wide no matter which coordinators they hit, and for each generation of a value exactly one racing writer gets 204. Losers get 412 when the coordinator can prove the precondition failed with no side effects. When it cannot, they get a retryable 503 (quorum unavailable, round contended, or an in-flight round was finished first). Any `cas` value other than `true` or `false` returns 400 without side effects. See [Client Consistency](client-consistency.md) for the protocol and its guarantees.

**Session reads**
```
GET /keys/:key
X-Session-Clock: {"node1": 2}
```
An `X-Session-Clock` request header holds the JSON clock returned by a previous write or read of the same key. The header asks the coordinator to guarantee that the result dominates that clock, which gives read-your-writes and monotonic reads. If the initial quorum read does not cover the session clock, the coordinator escalates to every replica. If the cluster still cannot produce a covering result, the read fails with 503 rather than silently returning stale data. Every coordinator GET response carries the observed merged clock back in `X-Session-Clock`, including the 404 for a tombstone. A malformed header returns 400.

**Scan keys by prefix**
```
GET /keys?prefix=user:&limit=100&after=user:41
```
Ordered prefix enumeration across the whole cluster. The coordinator fans a local scan to every alive node. It merges per-key sibling sets with the same vector clock dominance rules as point reads. `prefix` is required. `limit` defaults to 100 (max 1000). `after` is the exclusive resume cursor from a previous page's `next`.

```json
{
  "items": [
    { "key": "user:42", "value": "alice" },
    { "key": "user:43", "siblings": [ { "value": "bob", "clocks": {"n1": 2} },
                                      { "value": "carol", "clocks": {"n2": 1} } ] }
  ],
  "next": "user:43"
}
```

An empty `next` means the scan is complete. If any alive node fails to respond, the scan returns 503 rather than a partial result. With `X-Proxied-From` set, the endpoint returns the node-local scan (raw sibling sets, tombstones included). That is the internal format the coordinator consumes. See [Range Scans](range-scans.md) for the merge and pagination semantics.

### Nodes

**Add a node**
```
POST /nodes
Content-Type: application/json

{"id": "node1", "address": "node1:8080"}
```
Registers the node in the gossip member list and the ring. Triggers a gossip exchange. Returns 400 if `id` is the ID of the node serving the request. A node already holds its own entry, and replacing it would cut the node off from the cluster.

**Remove a node**
```
DELETE /nodes/:id
```
Marks the node as dead in this node's member list and removes it from this node's ring. Returns 400 if `:id` is the ID of the node serving the request.

The removal is local and lasts only until newer gossip about the node arrives. Use it to clear a node that is already down. A node that is still running sends a newer heartbeat within a gossip round, and that heartbeat brings it back to `alive` and onto the ring. To take a running node out of the cluster, shut it down. A graceful shutdown tells every peer that the node is leaving, and later that it is dead.

**List all nodes**
```
GET /nodes
GET /nodes?all=true
```
Returns the members on this node's ring with their current gossip status: `alive`, `suspect`, or `leaving`. A dead member leaves the ring, so it drops off this list. With `?all=true` the list also has every member gossip knows that is off the ring, such as a dead one. A graceful shutdown shows there as `leaving`, then `dead`.
```json
[
  {"id": "node1", "address": "10.0.0.1:8080", "status": "alive", "gossip_address": "10.0.0.1:8081", "self": true},
  {"id": "node2", "address": "10.0.0.2:8080", "status": "alive", "gossip_address": "10.0.0.2:8081"}
]
```
`gossip_address` is the UDP address the node receives gossip on, when it is known. `self` is `true` on the entry for the node serving the request. A node joining through `SEED_NODES` reads both to find its seed's gossip address.

**Get replication nodes for a key**
```
POST /replicate
Content-Type: application/json

{"key": "user:123", "factor": 3}
```
Returns the N nodes that own replicas of this key. Useful for topology inspection and debugging.

### Health and Stats

**Health check**
```
GET /health
```
```json
{
  "status": "ok",
  "total_nodes": 3,
  "healthy_nodes": 3,
  "suspect_nodes": 0,
  "leaving_nodes": 0,
  "dead_nodes": 0,
  "uptime": "4h32m10s",
  "persistent": true
}
```
`status` is `ok`, or `leaving` once the node has started a graceful shutdown (see [Operations](operations.md#shutdown)). The response stays 200 while the node is leaving.

`healthy_nodes`, `suspect_nodes`, `leaving_nodes` and `dead_nodes` count gossip members by status, this node included. A leaving node announced a graceful shutdown and is pushing its keys. A dead node is taken off the ring but stays in the member list, so it counts in `dead_nodes` until it comes back or this node restarts. `/stats` counts the same way.

`persistent` is `false` on a node started without `DATA_DIR`. That node holds its data in memory only and loses it when the process exits.

**Ring and membership stats**
```
GET /stats
```
```json
{
  "total_nodes": 3,
  "total_vnodes": 450,
  "healthy_nodes": 2,
  "suspect_nodes": 1,
  "leaving_nodes": 0,
  "dead_nodes": 0,
  "distribution": [
    {
      "node_id": "node1",
      "address": "node1:8080",
      "vnode_count": 150,
      "key_count": 342,
      "percentage": 34.2
    }
  ],
  "most_loaded": "node1",
  "least_loaded": "node3",
  "variance": 4.22
}
```

**Prometheus metrics**
```
GET /metrics
```
Prometheus text format, version 0.0.4, gzip-compressed when the request sends `Accept-Encoding: gzip`. See [Operations](operations.md#prometheus-metrics) for the full metric list.

### Gossip

**Exchange gossip state**
```
POST /gossip
Content-Type: application/json

{"members": [...]}
```
Used internally by the gossip protocol. Merges the provided member list with the local view and returns this node's current member list. Not intended for direct client use.

### Anti-Entropy Sync

The anti-entropy manager uses these endpoints during background sync. They are HTTP endpoints on the standard port, not a separate service.

**Get sync state for a vnode range**
```
GET /sync?vnode=<endHash>
```
Returns the Merkle tree state for the vnode range ending at `endHash`. The node serves it from the incrementally maintained tree for that range. It falls back to a store scan when it holds no tree yet, or while a rebuild is still filling its trees:
```json
{
  "root": 3829104721,
  "buckets": [1234567890, 0, 987654321, ...]
}
```

**Fetch keys in a sync bucket**
```
GET /sync/bucket-keys?vnode=<endHash>&bucket=<0-15>
```
Returns the key names held in a specific Merkle bucket within a vnode range. The primary uses it during bidirectional sync to discover keys that the replica holds and the primary does not. A joining node uses it to list the keys it pulls. Like `GET /sync`, it scans the store while a rebuild is filling the trees.

**Fetch full entries for specific keys**
```
POST /sync/keys
Content-Type: application/json

{"keys": ["user:123", "user:456"]}
```
Returns the full sibling sets for the requested keys, including vector clocks and tombstone state. A key whose only sibling is a tombstone also carries `tomb_at`, the tombstone's original write time in Unix nanoseconds, so the receiver keeps its GC window. A requested key the node does not hold is left out. If the local store fails to read any requested key, the whole request returns **500**, so a caller never mistakes an unreadable key for an absent one.

**Push entries to a replica**
```
POST /sync/push
Content-Type: application/json

{"entries": {"user:123": [{"value": "alice", "clocks": {"node1": 1}}]}}
```
Applies a batch of entries to the local store. The replica merges each entry through the standard vector clock conflict resolution path. A tombstone with `tomb_at` keeps that original age, and one without it ages from the time it is applied. An entry with an empty key is skipped and logged, and the rest of the batch still applies. Returns 204 when every entry applied. If the local store rejects an entry (for example, the disk is full), the node still tries the rest of the batch and then returns **503**, so the sender knows the batch did not land.

### Hinted Handoff

Hint delivery has no HTTP endpoint. Two things trigger it internally. One is the gossip `onChange` callback when a node transitions to alive. The other is a periodic sweep (`HINT_DELIVERY_INTERVAL_MS`) that delivers to any currently-alive target. In either case the coordinator drains its buffered hints for that node and replays them as replica sub-writes (`PUT`/`DELETE /keys/:key` with `X-Proxied-From` set). A delete hint sends the time it was buffered as `tomb_at`. Hints that fail to deliver are re-buffered with their original TTL.

## Prometheus Metrics

| Metric | Type | Description |
| ------ | ---- | ----------- |
| `continuum_http_requests_total` | Counter | Request count by method, route, status. `path` is the matched route (`/keys/`, not `/keys/cart`), or `unmatched` for a 404/405. An unrecognized method is labeled `OTHER` |
| `continuum_http_request_duration_seconds` | Histogram | Request latency by method and route (same labels) |
| `continuum_ring_node_count` | Gauge | Current physical node count |
| `continuum_ring_vnode_count` | Gauge | Current virtual node count |
| `continuum_ring_key_lookups_total` | Counter | Total key lookups performed |
| `continuum_ring_distribution_variance` | Gauge | Key distribution variance across nodes |
| `continuum_ring_healthy_nodes` | Gauge | Nodes currently alive per gossip |
| `continuum_ring_suspect_nodes` | Gauge | Nodes currently suspect per gossip |
| `continuum_ring_leaving_nodes` | Gauge | Nodes currently leaving per gossip: they announced a graceful shutdown and are pushing their keys |
| `continuum_ring_dead_nodes` | Gauge | Nodes currently dead per gossip, counted until they come back or this node restarts |
| `continuum_hints_pending` | Gauge | Hints buffered per target node (`node` label), awaiting delivery |
| `continuum_hints_lost_total` | Counter | Hints per target node dropped undelivered (cap eviction or TTL expiry). Those writes reach that replica only through anti-entropy |
| `continuum_antientropy_vnode_syncs_total` | Counter | Anti-entropy vnode comparisons with a replica, by `result`: `in_sync` (Merkle roots matched), `repaired` (divergent buckets reconciled), `failed` (retried on a later round) |
| `continuum_antientropy_keys_pushed_total` | Counter | Entries anti-entropy sent to replicas while repairing |
| `continuum_antientropy_tombstones_purged_total` | Counter | Tombstones removed by GC after the tombstone GC window |
| `continuum_wal_appends_total` | Counter | Records appended to the store's write-ahead log |
| `continuum_wal_append_bytes_total` | Counter | Bytes appended to the store's WAL, frame headers included |
| `continuum_wal_fsync_duration_seconds` | Histogram | Latency of each fsync of the store's WAL. `_count` is the number of fsyncs, including the one before each segment rotation and at close |
| `continuum_wal_group_commit_records` | Histogram | Records each WAL fsync made durable (the group-commit batch). A mean near 1 under load means writers are not batching |
| `continuum_wal_segment_rotations_total` | Counter | WAL segments closed and replaced with a new one once the active segment reaches its size limit (64 MiB) |
| `continuum_flush_duration_seconds` | Histogram | Time to write each memtable flush to an SSTable and install it in the manifest. `_count` is the number of flushes |
| `continuum_flush_bytes_total` | Counter | SSTable bytes written by memtable flushes |
| `continuum_compaction_duration_seconds` | Histogram | Time for each finished compaction round. `_count` is the number of rounds |
| `continuum_compaction_tables_in_total` | Counter | SSTables merged away by compaction |
| `continuum_compaction_tables_out_total` | Counter | SSTables compaction wrote (one per round, or none when every entry was dropped) |
| `continuum_compaction_tombstones_dropped_total` | Counter | Aged tombstones compaction removed at the bottom of the LSM |
| `continuum_store_tables` | Gauge | SSTables currently attached to the store. A count that keeps climbing means compaction is falling behind flushes |
| `continuum_paxos_cas_requests_total` | Counter | Conditional writes this node coordinated, by `outcome`: `committed` (204), `precondition_failed` (412), `unavailable` (503: no majority, an under-applied commit, or a precondition failure after proposing), `contended` (503 after every attempt lost to a higher ballot), `in_flight` (503 after finishing another coordinator's round) |
| `continuum_paxos_phase_duration_seconds` | Histogram | Time for each coordinator paxos phase to reach a majority, by `phase`: `prepare`, `propose`, `commit`. Serial reads report their prepare |
| `continuum_paxos_inflight_rounds_finished_total` | Counter | Rounds this node committed on behalf of another coordinator's accepted but unfinished write |
| `continuum_paxos_acceptor_votes_total` | Counter | Prepares and accepts this node's acceptor answered, by `phase` (`prepare`, `accept`) and `result` (`granted`, `rejected`: a higher ballot was already promised) |
| `continuum_gossip_datagrams_sent_total` | Counter | Gossip datagrams written to the UDP socket |
| `continuum_gossip_datagrams_received_total` | Counter | Gossip datagrams read from the UDP socket, before authentication and decoding |
| `continuum_gossip_datagrams_dropped_total` | Counter | Received gossip datagrams discarded, by `reason`: `auth` (no valid HMAC tag), `parse` (not a gossip message), `too_large` (truncated by the 64 KiB receive buffer), `queue_full` (receive queue full) |
| `continuum_gossip_suspicions_total` | Counter | Members this node's failure detector moved from alive to suspect |
| `continuum_gossip_suspect_to_dead_total` | Counter | Members moved from suspect to dead on this node |
| `continuum_gossip_refutations_total` | Counter | Times this node advanced its incarnation to refute gossip that it was suspect, dead, or on a stale epoch |
| `continuum_block_cache_hits_total` | Counter | SSTable block cache hits |
| `continuum_block_cache_misses_total` | Counter | SSTable block cache misses |
| `continuum_block_cache_bytes` | Gauge | Decompressed block bytes held by the block cache, including per-entry overhead |
| `continuum_block_cache_entries` | Gauge | Blocks currently held by the block cache |
