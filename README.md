# Continuum

[![CI](https://github.com/colingraydon/Continuum/actions/workflows/ci.yml/badge.svg)](https://github.com/colingraydon/Continuum/actions/workflows/ci.yml)
[![CodeQL](https://github.com/colingraydon/Continuum/actions/workflows/codeql.yml/badge.svg)](https://github.com/colingraydon/Continuum/actions/workflows/codeql.yml)
[![codecov](https://codecov.io/gh/colingraydon/Continuum/branch/main/graph/badge.svg)](https://codecov.io/gh/colingraydon/Continuum)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=colingraydon_Continuum&metric=alert_status)](https://sonarcloud.io/project/overview?id=colingraydon_Continuum)
[![Go Report Card](https://goreportcard.com/badge/github.com/colingraydon/continuum)](https://goreportcard.com/report/github.com/colingraydon/continuum)
[![Go](https://img.shields.io/badge/go-1.26-blue)](https://go.dev)
[![License](https://img.shields.io/github/license/colingraydon/Continuum)](LICENSE)
[![Docs](https://img.shields.io/badge/docs-continuum-F0A93C)](https://colingraydon.github.io/Continuum/)

**[Read the documentation site →](https://colingraydon.github.io/Continuum/)**

A distributed key-value store implementing the core data layer patterns from Cassandra and Dynamo - written in Go.

Continuum maps keys to nodes with a consistent hash ring and tracks cluster membership through a gossip protocol, so there is no coordinator to elect or lose. Writes fan out to N replicas spread across failure-domain zones (rack, AZ, DC) under a sloppy quorum whose consistency level is tunable per request, from one replica to all. Concurrent writes surface as vector clock siblings instead of being silently overwritten, and divergent replicas heal through three layers: inline read repair, event-driven hinted handoff, and background Merkle-tree anti-entropy.

Set `DATA_DIR` and the store becomes an LSM engine. Every write goes through a CRC-checked write-ahead log whose fsyncs are batched across concurrent writers by group commit. The memtable flushes to immutable, bloom-filtered SSTables once it crosses a size threshold, and reads merge across generations. State survives restart, and the write path is no longer bound by RAM. Buffered hints get their own append-only log too, so writes owed to a down replica outlive a coordinator crash rather than leaning on anti-entropy alone.

Clients that need more than eventual consistency opt in per request. Conditional writes run a single-decree Paxos round per key, Cassandra-LWT style with promises fsynced to their own log, and reject on a clock mismatch instead of forking a sibling. Serial reads ride that same prepare phase for linearizability. A session-clock header buys read-your-writes and monotonic reads.

A porcupine-based checker holds the CAS path to that claim: racing-client histories must linearize per key, through kills, restarts, and asymmetric partitions, in both the process-level fault harness and a seeded in-process simulation.

**18M** key routings/s &nbsp;·&nbsp; **7.6M** memtable reads/s &nbsp;·&nbsp; **1.4M** cached SSTable reads/s &nbsp;·&nbsp; **9.5K** quorum writes/s at **~100 µs** p50 &nbsp;·&nbsp; **7.5×** durable write throughput from group commit

<sub>One Apple M3 Max; exact percentiles in [docs/data](docs/data/benchmarks.json), method and full tables in [Benchmarks](docs/benchmarks.md).</sub>

---

## Architecture

```mermaid
flowchart TB
    Client([Client]) --> HTTP[HTTP Handlers]

    subgraph core [internal - core]
        direction LR
        Ring[Ring]
        Gossip[Gossip]
        Store[KV Store / Memtable]
        subgraph storage [LSM storage]
            direction LR
            WAL[WAL - group commit]
            SST[SSTables + Bloom]
            Compact[Compaction]
        end
    end

    subgraph bg [internal - background]
        direction LR
        AE[Anti-Entropy]
        HH[Hint Store]
        HintLog[Hint Log]
    end

    HTTP --> Ring
    HTTP --> Gossip
    HTTP --> Store
    Gossip --> Ring

    Store -->|append| WAL
    Store -->|flush| SST
    Compact -->|merge| SST

    Gossip --> HH
    Store --> AE
    HH -->|persist| HintLog

    AE -.->|sync| HTTP
    HH -.->|replay| HTTP
```

| Layer | Package | Role |
| ----- | ------- | ---- |
| Hash Ring | `internal/ring` | Routes keys to nodes via consistent hashing with a Red-Black Tree and virtual nodes |
| Gossip | `internal/gossip` | Cluster membership and failure detection over UDP without a central coordinator |
| KV Store | `internal/store` | LSM engine: vector clock versioning, tombstone deletes, ordered skiplist memtable, flush, merged reads |
| WAL + SSTables | `internal/wal`, `internal/sstable` | Crash-durable append-only log with CRC framing; immutable sorted tables with bloom filters, per-block compression, and a shared block cache |
| Paxos CAS | `internal/paxos` | Single-decree consensus per key behind conditional writes and serial reads; promises persisted to their own log |
| Anti-Entropy | `internal/antientropy` | Background Merkle-tree comparison and bidirectional repair of divergent replicas |
| Hint Store | `internal/hintstore` | Durability buffer that replays missed writes when a down replica recovers |
| HTTP API | `api` | Transport, quorum fan-out, read repair, data migration, Prometheus instrumentation |

---

## Quick Start

**Single node**

```bash
make run
```

**Three-node cluster with Prometheus and Grafana**

```bash
make docker-run
```

| Service | Address |
| ------- | ------- |
| node1 | `http://localhost:8080` |
| node2 | `http://localhost:8082` |
| node3 | `http://localhost:8083` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` (admin / admin) |

**Write and read a key**

```bash
curl -X PUT http://localhost:8080/keys/user:123 \
  -H "Content-Type: application/json" \
  -d '{"value": "alice"}'

curl http://localhost:8080/keys/user:123
```

**Development commands**

```bash
make test      # unit and integration tests
make e2e       # end-to-end tests (spawns real processes)
make fault     # fault-injection suite (kills, hangs, partitions, packet loss)
make sim       # seeded in-process cluster simulation (SIM_SEEDS=n to sweep)
make bench     # benchmarks
make lint      # golangci-lint
make coverage  # HTML coverage report
```

---

## Documentation

| Doc | Contents |
| --- | -------- |
| [Architecture](docs/architecture.md) | System diagram, layer map, write and read path narratives |
| [Hash Ring](docs/ring.md) | RBT, murmur3, virtual nodes, weighted allocation, zone-aware placement, health filter |
| [Gossip](docs/gossip.md) | UDP transport, membership lifecycle, failure detection, convergence |
| [Replication](docs/replication.md) | Vector clocks, sloppy quorum, per-request consistency levels, sibling surfacing, fan-out implementation |
| [Anti-Entropy](docs/antientropy.md) | Merkle trees, bidirectional sync, tombstone GC safety argument, tree snapshots on clean shutdown |
| [Hinted Handoff](docs/hinted-handoff.md) | Durability gap, hint lifecycle, event-driven delivery, graceful flush |
| [Persistence](docs/persistence.md) | WAL framing, snapshot format, recovery flow, downtime gate |
| [SSTable](docs/sstable.md) | Immutable sorted table format: compressed data blocks, sparse index, bloom filter, shared block cache |
| [Read Repair](docs/read-repair.md) | Async repair, always-repair-on-conflict, X-Proxied-From path reuse |
| [Client Consistency](docs/client-consistency.md) | Paxos-backed conditional writes, linearizable serial reads, and session guarantees: 412 on clock mismatch, X-Session-Clock, read escalation |
| [Range Scans](docs/range-scans.md) | Merged LSM prefix scan per node, scatter-gather coordinator, pagination horizon |
| [Backup and Restore](docs/backup-restore.md) | Hard-linked point-in-time table snapshots; restore through the existing recovery path |
| [Data Migration](docs/data-migration.md) | Pull on join, push on leave, bootstrapping state machine |
| [Fault Injection](docs/fault-injection.md) | Process-level fault harness: proxies, kill/hang/partition scenarios, durability and convergence invariants |
| [History Checking](docs/history-checking.md) | Porcupine linearizability verification of CAS histories; the churn-window violation it surfaced as finding #7 |
| [Simulation Testing](docs/simulation.md) | Whole cluster in one process behind a seeded in-memory network: generated fault schedules, compressed time, race-detector coverage |
| [Testing](docs/testing.md) | The full test pyramid: unit and fault-seam tests, randomized store model, in-process clusters, process E2E, fault injection |
| [API Reference](docs/api.md) | All endpoints with request/response examples and internal headers |
| [Operations](docs/operations.md) | Env vars, Docker setup, Makefile targets, Prometheus metrics |
| [Benchmarks](docs/benchmarks.md) | Full-stack measurements: ring, LSM store, group commit, Merkle sync, gossip codec, quorum round trips |
| [Design: Paxos CAS](docs/paxos-cas-design.md) | The design doc the consensus-backed CAS implementation followed: protocol, safety notes, wiring plan |

---

## What's Next

**Performance and storage**

- **Sharded store** - split the single store mutex into 256 shards; partially superseded by the LSM engine, so benchmark first to see whether it still pays
- **Streaming bootstrap and decommission** - node join pulls keys as one JSON batch per bucket and graceful shutdown materializes the entire dataset in memory for a single push per successor; replace both with chunked, resumable streaming so migration survives datasets larger than RAM
- **Read-time merge and leveled compaction** - the LSM currently folds older-generation state into the memtable on write so reads stop at the first generation hit, which forces size-tiered compaction over contiguous recency runs; moving the merge to the read path (k-way across tables) unlocks leveled compaction with bounded space amplification and early-terminating scans
- **Key-value separation (WiscKey)** - store large values in a dedicated append-only value log with SSTables holding keys plus pointers, cutting compaction write amplification; the hard parts are value-log garbage collection against live pointers and crash recovery across two logs
- **Backpressure and admission control** - nothing currently stops a compaction stall or slow replica from cascading; add write stalls with a real policy when flush falls behind, coordinator load shedding when fan-out queues grow, and overload signaling at the HTTP layer

**Data model**

- **CRDT sibling auto-merge** - Riak-style server-side data types (counter, set, LWW-register) so clients can opt out of manual sibling resolution
- **Key TTL** - per-key expiry; interacts with tombstones, compaction, and replica clock skew
- **Secondary indexes** - local per-node index maintained on write plus a scatter-gather query path, building on the range-scan machinery

**Cluster and operations**

- **Token-aware Go client** - a client library that hashes keys locally and talks directly to a replica, skipping the coordinator hop
- **Multi-DC follow-ups** - `EACH_QUORUM`, and a gossiped runtime topology map in place of static per-DC config; see [docs/multi-dc.md](docs/multi-dc.md)
- **Per-node certificate identity** - with peer certificates required, any member's certificate is accepted for any node-to-node request; bind a certificate to the node ID it acts as

**Known gaps, not planned yet**

These are listed in [docs/security.md](docs/security.md#not-in-scope-today) so the boundary is explicit: per-client identity and per-key authorization (`API_TOKEN` is one shared secret), encryption at rest, gossip confidentiality, and rate limiting beyond the request-body caps and server timeouts.

**Shipped**

- **TLA+ specification** - `specs/Replication.tla` models quorum writes, crash/recovery, hinted handoff, anti-entropy, tombstones and the downtime gate, and TLC checks `NoResurrection` and `Durability` exhaustively over the bounded state space (`make spec`). It proved both tombstone-GC guards load-bearing and showed that a downtime-gate wipe costs durability budget exactly as a permanent failure does - a stronger statement than the prose made. Writes fan out **per replica**, so the model admits partial delivery and a replica crashing mid-fan-out. **Trace conformance** (`make spec-trace`) closes the loop: a recorded execution of a real cluster is replayed against the model, so a spec that drifts from the implementation is caught rather than quietly becoming fiction. It caught an unrealistic event ordering on its first run, and rejects corrupted traces. See [docs/tla-spec.md](docs/tla-spec.md)
- **Multi-DC replication** - per-DC replica counts (`REPLICATION_FACTOR_BY_DC`) drive placement, so a key keeps a full replica set in each DC, and `?consistency=local_quorum` acknowledges from the coordinator's own DC alone - a severed WAN link no longer fails those writes. Both the simulation and fault harnesses run cross-DC partition scenarios proving it. The cross-DC delivery path is hardened too: a WAN timeout budget for remote replica hops, anti-entropy paced separately across the WAN (`CROSS_DC_SYNC_EVERY`), and hints dropped undelivered escalating to a targeted repair pass rather than waiting on the background cycle. See [docs/multi-dc.md](docs/multi-dc.md)
- **Transport security** - `TLS_CERT_FILE`/`TLS_KEY_FILE`/`TLS_CA_FILE` make a node serve and dial HTTPS (TLS 1.3) for client and node-to-node traffic. `TLS_REQUIRE_PEER_CERT=true` adds mTLS: node-to-node routes, including joining the ring, require a certificate from the cluster CA. `GOSSIP_KEY` authenticates gossip datagrams with HMAC-SHA256. `API_TOKEN` puts the HTTP API, including node-to-node routes, behind a shared bearer token. The full posture, including what else is out of scope today, is in [docs/security.md](docs/security.md)
