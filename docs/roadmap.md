# Roadmap

What is planned, what is a known gap, and what shipped recently.

## Performance and storage

- **Sharded store** - split the single store mutex into 256 shards; partially superseded by the LSM engine, so benchmark first to see whether it still pays
- **Streaming bootstrap and decommission** - node join pulls keys as one JSON batch per bucket and graceful shutdown materializes the entire dataset in memory for a single push per successor; replace both with chunked, resumable streaming so migration survives datasets larger than RAM
- **Read-time merge and leveled compaction** - the LSM currently folds older-generation state into the memtable on write so reads stop at the first generation hit, which forces size-tiered compaction over contiguous recency runs; moving the merge to the read path (k-way across tables) unlocks leveled compaction with bounded space amplification and early-terminating scans
- **Key-value separation (WiscKey)** - store large values in a dedicated append-only value log with SSTables holding keys plus pointers, cutting compaction write amplification; the hard parts are value-log garbage collection against live pointers and crash recovery across two logs
- **Backpressure and admission control** - nothing currently stops a compaction stall or slow replica from cascading; add write stalls with a real policy when flush falls behind, coordinator load shedding when fan-out queues grow, and overload signaling at the HTTP layer

## Data model

- **CRDT sibling auto-merge** - Riak-style server-side data types (counter, set, LWW-register) so clients can opt out of manual sibling resolution
- **Key TTL** - per-key expiry; interacts with tombstones, compaction, and replica clock skew
- **Secondary indexes** - local per-node index maintained on write plus a scatter-gather query path, building on the range-scan machinery

## Cluster and operations

- **Token-aware Go client** - a client library that hashes keys locally and talks directly to a replica, skipping the coordinator hop
- **Multi-DC follow-ups** - `EACH_QUORUM`, and a gossiped runtime topology map in place of static per-DC config; see [docs/multi-dc.md](multi-dc.md)
- **Per-node certificate identity** - with peer certificates required, any member's certificate is accepted for any node-to-node request; bind a certificate to the node ID it acts as

## Known gaps, not planned yet

These are listed in [docs/security.md](security.md#not-in-scope-today) so the boundary is explicit: per-client identity and per-key authorization (`API_TOKEN` is one shared secret), encryption at rest, gossip confidentiality, and rate limiting beyond the request-body caps and server timeouts.


## Shipped

- **Leaving state for graceful shutdown** ([#191](https://github.com/colingraydon/Continuum/issues/191)) - a node that shuts down now gossips `leaving` before it stops taking requests. Coordinators write around it and keep reading from it until it is dead, so `consistency=all` and W=RF requests succeed through a planned restart. `GET /nodes`, `GET /health`, `GET /stats` and the `continuum_ring_leaving_nodes` gauge show the state. See [Operations](operations.md#shutdown)
- **Structured logs** - the node logs with `log/slog`, as `key=value` text or JSON (`LOG_FORMAT`), with a configurable level (`LOG_LEVEL`). Each message keeps its component prefix, and keys, node IDs and errors are separate fields. See [Operations](operations.md#logs)
- **Storage, paxos and gossip metrics** - `/metrics` now covers WAL appends, fsync latency and group-commit batch size, flush and compaction, CAS outcomes and paxos phase latency, and gossip datagrams and failure-detector transitions. See [Operations](operations.md#prometheus-metrics)
- **Standard-library metrics** - `GET /metrics` still serves the Prometheus text format and works with a Prometheus server and Grafana unchanged, but the node no longer depends on the Prometheus Go client. `internal/metrics` has its own registry, Go runtime and `/proc` process collectors, and text exporter, with the same family names, labels, HELP text and buckets as before. Golden files pin every family, and a separate test module parses the endpoint with Prometheus's own parser. The node now links 3 third-party modules instead of 12, its binary is 21% smaller (linux/amd64, 10.7 MB to 8.5 MB), and the per-request metrics call no longer allocates. See [Operations](operations.md#prometheus-metrics)
- **TLA+ specification** - `specs/Replication.tla` models quorum writes, crash/recovery, hinted handoff, anti-entropy, tombstones and the downtime gate, and TLC checks `NoResurrection` and `Durability` exhaustively over the bounded state space (`make spec`). It proved both tombstone-GC guards load-bearing and showed that a downtime-gate wipe costs durability budget exactly as a permanent failure does - a stronger statement than the prose made. Writes fan out **per replica**, so the model admits partial delivery and a replica crashing mid-fan-out. **Trace conformance** (`make spec-trace`) closes the loop: a recorded execution of a real cluster is replayed against the model, so a spec that drifts from the implementation is caught rather than quietly becoming fiction. It caught an unrealistic event ordering on its first run, and rejects corrupted traces. See [docs/tla-spec.md](tla-spec.md)
- **Multi-DC replication** - per-DC replica counts (`REPLICATION_FACTOR_BY_DC`) drive placement, so a key keeps a full replica set in each DC, and `?consistency=local_quorum` acknowledges from the coordinator's own DC alone - a severed WAN link no longer fails those writes. Both the simulation and fault harnesses run cross-DC partition scenarios proving it. The cross-DC delivery path is hardened too: a WAN timeout budget for remote replica hops, anti-entropy paced separately across the WAN (`CROSS_DC_SYNC_EVERY`), and hints dropped undelivered escalating to a targeted repair pass rather than waiting on the background cycle. See [docs/multi-dc.md](multi-dc.md)
- **Transport security** - `TLS_CERT_FILE`/`TLS_KEY_FILE`/`TLS_CA_FILE` make a node serve and dial HTTPS (TLS 1.3) for client and node-to-node traffic. `TLS_REQUIRE_PEER_CERT=true` adds mTLS: node-to-node routes, including joining the ring, require a certificate from the cluster CA. `GOSSIP_KEY` authenticates gossip datagrams with HMAC-SHA256. `API_TOKEN` puts the HTTP API, including node-to-node routes, behind a shared bearer token. The full posture, including what else is out of scope today, is in [docs/security.md](security.md)
