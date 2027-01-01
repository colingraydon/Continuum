# Operations

> Running, configuring, and observing a Continuum cluster.

## Environment Variables

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SELF_ID` | value of `SELF_ADDRESS` | Node identifier used in vector clocks, gossip, and logs |
| `SELF_ADDRESS` | `localhost:8080` | HTTP address the node advertises to peers (and binds, unless `HTTP_BIND_PORT` is set) |
| `HTTP_BIND_PORT` | port of `SELF_ADDRESS` | Port the HTTP listener actually binds. Set it when the advertised address differs from the local listener (NAT, port mapping, fault-injection proxies) |
| `GOSSIP_PORT` | `8081` | UDP port the gossip listener binds |
| `GOSSIP_ADVERTISE_ADDR` | host of `SELF_ADDRESS` + `GOSSIP_PORT` | UDP address peers send gossip to. Set it when nodes use heterogeneous gossip ports (local multi-process clusters) or sit behind port mapping |
| `REPLICAS` | `150` | Virtual nodes per physical node |
| `REPLICATION_FACTOR` | `3` | Number of replicas per key (ignored when `REPLICATION_FACTOR_BY_DC` is set) |
| `REPLICATION_FACTOR_BY_DC` | (none) | Per-DC replica targets, `dc:count` comma-separated (e.g. `us-east:3,eu-west:3`). Replaces `REPLICATION_FACTOR` with the sum. See [multi-DC](multi-dc.md) |
| `WRITE_QUORUM` | majority (`RF/2 + 1`) | Replica acks required before returning 204. You can override it per request with `?consistency=` (including `local_quorum`). On a multi-DC node, the default for a request with no `?consistency=` is `local_quorum` unless you set this or `READ_QUORUM` |
| `READ_QUORUM` | majority (`RF/2 + 1`) | Replica responses required for a consistent read. You can override it per request with `?consistency=` (including `local_quorum`) |
| `DEFAULT_CONSISTENCY` | `local_quorum` when `REPLICATION_FACTOR_BY_DC` is set, otherwise (none) | Consistency level for key requests with no `?consistency=`: `one`, `quorum`, `all`, `local_one` or `local_quorum`. It replaces `WRITE_QUORUM`/`READ_QUORUM` for those requests, so startup fails if you set both. Set `quorum` to restore a cluster-wide default on a multi-DC node. See [multi-DC](multi-dc.md#configuring-it) |
| `REPLICA_TIMEOUT_MS` | `500` | Timeout in milliseconds for inter-node replication and read calls |
| `SYNC_INTERVAL_MS` | `30000` | Interval between anti-entropy sync rounds. A longer interval makes a full pass longer, and `TOMBSTONE_GC_TTL_MS` must cover four passes |
| `HINT_DELIVERY_INTERVAL_MS` | `30000` | Interval between hint delivery sweeps to alive targets (a backstop for event-driven delivery) |
| `LEAVE_NOTICE_WAIT_MS` | `2000` | How long a graceful shutdown waits after it announces `leaving`, and again after it announces `dead`, so peers act on each notice before the next step. The default is two gossip rounds. A node with no peers skips both waits. See [Shutdown](#shutdown) |
| `CROSS_DC_REPLICA_TIMEOUT_MS` | `REPLICA_TIMEOUT_MS`, at least `2000` | Timeout for a replica hop to another DC: writes, reads, scans and migration. Paxos phases for CAS get twice this. When unset, it is the larger of `REPLICA_TIMEOUT_MS` and 2000, so a hop to another DC never gets less time than a hop inside one. Applies only between two DC-labeled nodes |
| `CROSS_DC_SYNC_EVERY` | `4` | Anti-entropy syncs a replica in another DC every nth round. `1` restores the pre-multi-DC behavior of every round |
| `API_TOKEN` | (none) | Shared secret, at least 32 bytes. When set, every HTTP request except `GET /health` and `GET /metrics` needs `Authorization: Bearer <token>`, and nodes send it on their own node-to-node requests. Comma-separate two tokens to rotate (send the first, accept any). Use it with TLS. See [Security](security.md#api-token) |
| `TOMBSTONE_GC_TTL_MS` | `86400000` (24 h) | Tombstone GC window (`GCTTL`). Anti-entropy and compaction purge tombstones older than this, and the downtime gate uses it. It must be the same on every node. Minimum 1 h. It must also cover four full anti-entropy passes, `REPLICAS × SELF_WEIGHT × SYNC_INTERVAL_MS`, times `CROSS_DC_SYNC_EVERY` when `SELF_DC` is set, or startup fails. The defaults need 5 h, or 20 h with `SELF_DC`. See [Anti-entropy](antientropy.md#tombstone-gc) |
| `HINT_TTL_MS` | `3600000` (1 h) | How long an undelivered hint is kept. It must be shorter than `TOMBSTONE_GC_TTL_MS`, or startup fails: a hint delivered after its key's tombstone was purged would bring the deleted value back |
| `HINT_CAP_PER_NODE` | `10000` | Buffered hints per target node. Past the cap the oldest are evicted and left to anti-entropy |
| `GOSSIP_KEY` | (none) | Shared secret, at least 32 bytes, that signs and verifies every gossip datagram. Comma-separate two keys to rotate (sign with the first, accept any). See [Security](security.md#gossip-authentication) |
| `SEED_NODES` | (none) | Comma-separated HTTP addresses to bootstrap from on first join. Spaces around each address and empty entries are ignored. The joiner asks each seed for its gossip address with `GET /nodes`, so a seed may use a different `GOSSIP_PORT` |
| `SELF_WEIGHT` | `1.0` | Capacity weight for vnode allocation. `2.0` gives twice the vnodes. Capped at `16` |
| `SELF_ZONE` | (none) | Failure-domain label (rack, AZ). Replica placement spreads each key across distinct zones |
| `SELF_DC` | (none) | Data-center label, the failure domain above `SELF_ZONE`. Drives per-DC placement when `REPLICATION_FACTOR_BY_DC` is set (see [multi-DC](multi-dc.md)) |
| `TLS_CERT_FILE` | (none) | PEM certificate this node serves HTTPS with and presents to peers. Set with `TLS_KEY_FILE`; see [Security](security.md#transport-security) |
| `TLS_KEY_FILE` | (none) | PEM private key for `TLS_CERT_FILE` |
| `TLS_CA_FILE` | (none) | PEM CA bundle that peers' certificates are checked against. Empty uses the system roots |
| `TLS_REQUIRE_PEER_CERT` | `false` | `true` makes node-to-node routes (replica sub-requests, `/nodes` changes, gossip, paxos, sync) require a certificate from `TLS_CA_FILE`. See [Security](security.md#peer-certificates) |
| `DATA_DIR` | (none) | Directory for WAL + SSTable persistence. Empty disables persistence (memory-only): the node logs a warning at startup and `GET /health` reports `"persistent": false`. The bundled `compose.yaml` runs memory-only |
| `MEMTABLE_MAX_BYTES` | `16777216` (16 MiB) | Memtable size that triggers a flush to an SSTable (requires `DATA_DIR`) |
| `BLOCK_CACHE_BYTES` | `16777216` (16 MiB) | Shared LRU cache over decompressed SSTable blocks. `0` disables it (requires `DATA_DIR`) |
| `MAX_BODY_BYTES` | `8388608` (8 MiB) | Largest JSON body a client can send to the key, node, gossip and replicate endpoints. A larger body gets 413, so this also caps a single value's size |
| `MAX_INTERNAL_BODY_BYTES` | `268435456` (256 MiB) | Largest node-to-node body: replica sub-writes, the paxos phases, and the anti-entropy and migration batches on `/sync/keys` and `/sync/push`. Keep it well above `MAX_BODY_BYTES`, because a replica sub-write wraps the client's value in clocks |
| `LOG_FORMAT` | `text` | Log output format: `text` (`key=value` lines) or `json` (one JSON object per line). See [Logs](#logs) |
| `LOG_LEVEL` | `info` | Lowest level logged: `debug`, `info`, `warn` or `error` |

These notes cover specific variables.

An unset or empty variable takes its default. A numeric variable that is set to a value that does not parse, or that is out of range, stops the process with a fatal error that names the variable. The node does not fall back to the default. Counts, sizes, quorums and `_MS` durations must be positive integers, and `SELF_WEIGHT` must be a positive number. `BLOCK_CACHE_BYTES` accepts any integer, because `0` or less turns the cache off.

`SELF_ID` defaults to the resolved value of `SELF_ADDRESS`, not the string "SELF_ADDRESS". If `SELF_ADDRESS=node1:8080` and `SELF_ID` is unset, the node identifies itself as `node1:8080`. If you want a stable, human-readable identity that is independent of the address, set `SELF_ID` explicitly.

The node validates `WRITE_QUORUM` and `READ_QUORUM` at startup. It also validates `DEFAULT_CONSISTENCY`: an unknown level, `serial` (GET-only), a `local_` level without `REPLICATION_FACTOR_BY_DC`, or a value set together with `WRITE_QUORUM`/`READ_QUORUM` stops the process with a fatal error. If either exceeds `REPLICATION_FACTOR`, the process exits with a fatal error, because a quorum that can never be reached would cause all writes or reads to return 503 immediately.

`SEED_NODES` is only used at startup. It does not need to list every node in the cluster, because one live seed is sufficient to join. If it is omitted, the node starts as a standalone single-node cluster.

`SELF_WEIGHT` follows the formula `round(REPLICAS * SELF_WEIGHT)`, with a minimum of 1 vnode. A weight of `0.5` on a 150-replica configuration gives 75 vnodes and roughly half the key space.

`SELF_ZONE` propagates through gossip, so every node computes the same zone-aware placement from its local ring. If it is unset everywhere, placement is plain ring order. Give all nodes in the same rack (or AZ) the same label. The label text itself carries no meaning. Setting zones on a cluster that already holds data moves some replica ownership, as adding a node does. Anti-entropy repairs the moved ranges over the following sync rounds.

`SELF_DC` labels the data center a node lives in, which is the failure domain above `SELF_ZONE`. It propagates through gossip and appears per node in `/stats`. Zone uniqueness is scoped within a DC. So `rack1` in `us-east` and `rack1` in `eu-west` are distinct failure domains, not a placement conflict.

`REPLICATION_FACTOR_BY_DC` turns the DC into the outermost placement dimension. Each listed DC keeps its own replica count for every key, and zone spreading applies independently inside each one. It replaces `REPLICATION_FACTOR`. `REPLICATION_FACTOR` becomes the sum of the per-DC targets and continues to size quorums, so `us-east:3,eu-west:3` gives an effective RF of 6 and a default quorum of 4. Because the table is authoritative, three rules follow:

- A DC that is absent from the table holds no replicas, so the table must name every DC that should carry data. Startup fails if `SELF_DC` is empty or missing from the table, since that node would silently store nothing.
- A DC with fewer nodes than its target yields a short replica set. It does not borrow a slot from another DC, because topping up across the WAN would relocate exactly the durability the table asks for.
- A node outage is absorbed within its own DC. Sloppy-quorum substitutes are drawn from the failed owner's DC. A whole-DC outage leaves the remote DC's set intact, with the local owners reported for hinting.

The table is static config and must be identical on every node. That keeps placement a deterministic pure function of the ring and membership. Setting it on a cluster that already holds data moves replica ownership, as enabling zones does. Anti-entropy repairs the moved ranges over the following sync rounds.

Setting the table also unlocks the `local_one` and `local_quorum` per-request consistency levels. They count acknowledgements only within the coordinator's own DC, so they keep serving through a remote-DC outage. Both require this variable plus a matching `SELF_DC`. Without them, they return 400. See [multi-DC](multi-dc.md) and the [API reference](api.md).

`DATA_DIR` enables crash-durable persistence. The node appends every `PUT`/`DELETE`/`EVICT`/`GC` to a write-ahead log and fsyncs it before it updates the in-memory store. When the memtable exceeds `MEMTABLE_MAX_BYTES`, the node flushes it to an immutable SSTable and deletes the covered WAL segments. A final flush runs on graceful shutdown. On restart, the node opens its SSTables and replays the WAL tail before it joins gossip. A node that was down longer than `GCTTL` (24 h by default, `TOMBSTONE_GC_TTL_MS`), minus a small margin, discards its local data and re-bootstraps from peers (see [Shutdown](#shutdown)). That way the cluster cannot resurrect tombstones that other replicas have already purged. Pre-LSM data dirs (snapshot-based) are migrated to an SSTable automatically on first startup. See [docs/persistence.md](persistence.md) and [docs/sstable.md](sstable.md) for formats and recovery flow.

## Logs

The node writes structured logs to stderr with Go's `log/slog`. The default `text` format writes one `key=value` line per record, for example `time=... level=WARN msg="migration: push failed" addr=node2:8080 err="..."`. `LOG_FORMAT=json` writes the same fields as one JSON object per line, for log shippers. Each message starts with its component (`persist:`, `gossip:`, `migration:`, `antientropy:` and so on), so you can still grep by component. Values such as keys, node IDs and errors are separate fields, not part of the message.

`LOG_LEVEL` sets the lowest level that is logged. Failures that lose data or stop a local operation (a failed flush, WAL or hint-log write, or an apply to the local store) log at `error`. Failures that the node retries or repairs later (an unreachable peer, a failed hint delivery, a stale Merkle snapshot) log at `warn`. Routine progress (startup, bootstrap, shutdown steps, membership changes) logs at `info`. A startup failure logs at `error` and exits with status 1. An invalid `LOG_FORMAT` or `LOG_LEVEL` stops startup.

Log lines changed shape when the node moved from the standard `log` package to `log/slog`. A line such as `migration: push to node2:8080 failed: ...` is now `msg="migration: push failed" addr=node2:8080 err=...`. Update any alert or parser that matches the old text.

## Running Locally

To run a single node:
```bash
make run
```

To run a three-node cluster (Docker + Prometheus + Grafana):
```bash
make docker-run
```

| Service | Address |
| ------- | ------- |
| node1 API | `http://localhost:8080` |
| node2 API | `http://localhost:8082` |
| node3 API | `http://localhost:8083` |
| Prometheus | `http://localhost:9090` |
| Grafana | `http://localhost:3000` (admin / admin) |

In Grafana, add `http://prometheus:9090` as a Prometheus data source.

## Container image

The image is built in two stages. Go compiles a static binary (`CGO_ENABLED=0`)
in a builder stage, and the runtime stage is distroless `static-debian13:nonroot`.
That runtime holds the binary, CA certificates and an unprivileged `nonroot`
user (uid 65532), and nothing else. There is no shell or package manager, so
`docker exec ... sh` does not work. Use the HTTP API, `/stats` and `/metrics`
to inspect a node.

- Both base images are pinned by digest. Dependabot bumps each tag and digest
  together, and CI scans the built image with Trivy, failing on HIGH or
  CRITICAL vulnerabilities that have a fix.
- The process runs as uid 65532, so a `DATA_DIR` volume must be writable by
  that user.
- The image exposes 8080 (HTTP) and 8081/udp (gossip).

## Makefile Targets

| Target | Description |
| ------ | ----------- |
| `make run` | Build and run a single node with default config |
| `make docker-run` | Start the 3-node Docker Compose cluster |
| `make test` | Run all unit and integration tests |
| `make test-race` | Run all tests under the race detector |
| `make e2e` | Run in-process cluster tests (`TestE2E*` in `api`) |
| `make e2e-integration` | Run process-based end-to-end tests (spawns real binaries) |
| `make fault` | Run the fault-injection suite (kills, hangs, partitions, packet loss) |
| `make sim` | Run the seeded in-process cluster simulation (`SIM_SEEDS=n` widens the sweep) |
| `make sim-race` | The same suite under the race detector |
| `make bench` | Run all benchmarks with memory stats |
| `make bench-ci` | Run the CPU-bound benchmark subset used by the CI regression gate |
| `make bench-report` | Regenerate the published percentile dataset in `docs/data/` (run on a known machine) |
| `make lint` | Run golangci-lint |
| `make workflow-lint` | Run actionlint over `.github/workflows` |
| `make vulncheck` | Run govulncheck over the module and the standard library of the toolchain `go.mod` selects |
| `make fuzz` | Run each fuzz target for `FUZZTIME` (default 60s) |
| `make spec` | Model-check the TLA+ specification with TLC (needs a JDK) |
| `make spec-trace` | Record a real execution and replay it against the spec (needs a JDK) |
| `make patch-coverage` | Diff coverage against `BASE` (default `origin/main`), the gate CI runs on PRs |
| `make coverage` | Generate HTML coverage report |

## Generating Test Traffic

```bash
./scripts/traffic.sh http://localhost:8080 1000
```

This sends 1,000 random PUT requests to the specified node.

## Prometheus Metrics

Each node exposes its metrics at `GET /metrics` on its HTTP port, in the Prometheus text format (version 0.0.4). The response is gzip-compressed when the scraper sends `Accept-Encoding: gzip`, as a Prometheus server does. Any Prometheus server, and Grafana through it, can scrape the endpoint.

The metrics live on a registry the node owns (`internal/metrics`). The registry, the exporter and the collectors use only the Go standard library. The node does not depend on the Prometheus Go client. The registry also carries the standard Go runtime (`go_*`) and process (`process_*`) families, with the same names, labels and HELP text as the Prometheus Go client's default collectors. On Linux, which the Docker image runs, all nine `process_*` families are exported. A darwin build exports five of them. It leaves out `process_resident_memory_bytes`, `process_virtual_memory_bytes` and the two `process_network_*` counters, which the standard library cannot read there. The ring, membership and block cache gauges are read when Prometheus scrapes, so they are current whether or not anyone calls `GET /stats`.

`internal/metrics/testdata/families.golden` and `process_linux.golden` list every family the endpoint serves, with its type, HELP text, label names and buckets. A test fails if the endpoint drifts from them, and `make conformance` parses the endpoint with Prometheus's own text parser and checks it against the same files.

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
| `continuum_ring_dead_nodes` | Gauge | Nodes currently dead per gossip. A dead node leaves the ring but stays in the member list, so it counts here until it comes back or this node restarts |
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

These Grafana queries are useful:

```
rate(continuum_http_requests_total[1m])
rate(continuum_http_request_duration_seconds_sum[1m])
rate(continuum_block_cache_hits_total[5m]) / (rate(continuum_block_cache_hits_total[5m]) + rate(continuum_block_cache_misses_total[5m]))
continuum_ring_healthy_nodes
continuum_ring_suspect_nodes
continuum_ring_leaving_nodes
continuum_ring_dead_nodes
continuum_ring_distribution_variance
continuum_ring_key_lookups_total
histogram_quantile(0.99, rate(continuum_wal_fsync_duration_seconds_bucket[5m]))
rate(continuum_wal_group_commit_records_sum[5m]) / rate(continuum_wal_group_commit_records_count[5m])
sum by (outcome) (rate(continuum_paxos_cas_requests_total[5m]))
rate(continuum_gossip_datagrams_dropped_total[5m])
```

## Shutdown

Continuum shuts down gracefully on `SIGINT` or `SIGTERM`. It does these steps in order:

1. Marks itself `leaving` in the member list, bumps its heartbeat so the entry outranks the one peers hold, and sends it to every alive or leaving peer, not just the usual fanout of 3. Then it waits `LEAVE_NOTICE_WAIT_MS` (default 2 seconds). Coordinators that see the notice send new writes to the next healthy node on the ring, with a hint for the leaving node, as they do for a down node. They still read from the leaving node, because it holds every value it took before the leave. During the wait the node still serves every route, so a request that chose it before the notice arrived still succeeds. Gossip keeps running in both directions until step 4.
2. Drains. The node now refuses client requests on `/keys`, replica sub-writes (`PUT` and `DELETE /keys/:key` with `X-Proxied-From`), `POST /sync/push` and `POST`/`DELETE /nodes` with 503 `node is leaving the cluster`, and waits up to 30 seconds for those already in flight. It keeps serving replica reads and local scans (`GET` with `X-Proxied-From`), the anti-entropy reads (`GET /sync`, `GET /sync/bucket-keys`, `POST /sync/keys`), the paxos phases, `POST /gossip`, `POST /replicate`, and `GET /health`, `/nodes`, `/stats` and `/metrics`. After this step the node takes no new writes, so the next steps hand off everything it acknowledged. A write that met its quorum may still be waiting on a slower replica, so the node also waits, for at most one replica timeout, until those writes have stored a hint for each replica that failed.
3. Pushes every local key it replicates on the current ring to the alive nodes that replicate it once this node is gone: its replica set on the ring without this node, which includes the node that takes over this node's slot. See [Data migration](data-migration.md#leave-push-based-migration).
4. Marks itself as dead in the member list and broadcasts that to all alive or leaving peers, with a heartbeat bump so peers take the notice over the `leaving` entry. Then it waits `LEAVE_NOTICE_WAIT_MS` again, still serving the routes step 2 kept open, so peers stop reading from it before its listener closes. Then it stops its gossip loops.
5. Closes the HTTP listener and drains the requests still in flight, with a 30-second timeout.
6. Flushes pending hints to any currently-alive nodes, including hints that requests stored during the drain. Then it closes the hint log, so the hints that remain are on disk for the next start.
7. Waits for a running compaction to finish, if `DATA_DIR` is set.
8. Finalizes persistence, if `DATA_DIR` is set. It flushes the memtable to a final SSTable, truncates the WAL segments that the table covers, closes the table readers and WAL, and writes `meta.json` with `last_clean_shutdown = now`.
9. Closes the paxos acceptor log. With `DATA_DIR` set, it then writes the Merkle tree snapshot (`merkle.json`), so the next clean start skips the full store scan. See [Anti-entropy](antientropy.md#tree-snapshots-on-clean-shutdown).
10. Stops the gossip transport.

A node with no peers skips both waits. With peers, a graceful shutdown takes about twice `LEAVE_NOTICE_WAIT_MS` plus the push. Give the process manager enough time before it sends `SIGKILL` (Docker's default is 10 seconds).

The push in step 3 and the flush in step 6 are best-effort. If a successor is unreachable, those keys and hints are not retried. Anti-entropy covers the gap.

Why the steps are in this order ([#191](https://github.com/colingraydon/Continuum/issues/191)): before the `leaving` state, the node closed its listener first and stayed `alive` in gossip until its dead notice. Coordinators kept it in every replica set, so a request that needed every replica (`consistency=all`, or a quorum equal to the replication factor) failed for the whole push. Now coordinators write around the node before it stops taking writes, and read from it until it is dead. A request at `consistency=all` or W=RF succeeds throughout a graceful leave: writes go to the next healthy node, or the quorum shrinks to the replicas that are left, as it does for a down node. Reads wait for one more answer per leaving owner, so a read still overlaps both the owner's older writes and the substitute's newer ones. The fault test `TestFault_GracefulLeaveStrictConsistency` and the e2e test `TestProcessGracefulLeaveStrictQuorum` check this.

What the leaving state does not cover:

- The node keeps its seat among the paxos voters until it is dead, and it keeps taking paxos rounds during the push. At RF=1, a CAS commit that lands on the leaving node after its push started is not pushed, so it is lost when the node stops. At RF of 2 or more the other voters hold the commit.
- Peers buffer a hint for the leaving node for each write they send around it. The hints are delivered if the node comes back, which is what a planned restart wants. If it never comes back, they wait for `HINT_TTL_MS`, as they did before.
- A node that crashes while it is leaving stays `leaving` until its peers' stale threshold (5 seconds), then goes straight to `dead`. Until then reads that need its answer fail, as they do for a node that crashes while alive.

The downtime gate reads `meta.json` on the next start. A running node also refreshes `last_alive` in `meta.json` once a minute, so the gate measures how long the node was actually down, from the later of `last_alive` and `last_clean_shutdown`. A node that crashes recovers by opening its SSTables and replaying the WAL tail. If it was down longer than `GCTTL` minus a margin of `GCTTL`/24 (23 hours at the default), or `meta.json` is missing entirely, the node discards its local data and re-bootstraps. It does this rather than risk resurrecting tombstones that peers have already purged. See [Persistence](persistence.md#tombstone-gc-safety).

## CI Pipeline

These jobs run on every push and pull request to `main` (see [docs/testing.md](testing.md) for what each layer covers):

- **test**: `go vet` + `go test`, with coverage upload to Codecov.
- **e2e-integration**: process-based end-to-end tests with a 120-second timeout.
- **fault-injection**: the fault-injection suite with a 900-second timeout.
- **simulation**: the seeded in-process cluster simulation, run twice (`-count=2`) with `SIM_SEEDS=5`. It gets its own runner instead of sharing one with the fault suite. Both are timing-sensitive, and when they run together they starve each other into spurious failures.

> **Why the simulation runs more than once**
>
> A single run is weak evidence for timing-sensitive scenarios. Something that fails one run in five still looks green 80% of the time. That is how a ~20% flake in the cross-DC hint-overflow scenario survived three pull requests of a check that gates merges. `-count=2` roughly doubles the chance of catching one per PR. `SIM_SEEDS` widens the seeded schedules explored per scenario.
>
> This improves the odds rather than guaranteeing anything, and it is not the main defence. The flake in question asserted cluster-wide convergence while it deliberately switched off the mechanism that produces it. No amount of repetition fixes a scenario that asserts something its own setup cannot deliver. Repetition catches the ones that slip through anyway.
- **lint**: golangci-lint.
- **bench-regression** (pull requests only): measures the CPU-bound benchmark subset at the PR's base commit and at its head, on the same runner, in alternating rounds (`scripts/bench-ab.sh`). It compares the results with `benchstat` and fails on statistically significant time regressions above 20% (`scripts/benchguard.sh`, threshold via `BENCH_REGRESSION_THRESHOLD`). The interleaving matters. If one side were measured after the other, any drift during the job would land entirely on whichever ran second and read as a one-sided regression. Only the `sec/op` table is gated, because the ring's custom `variance` and `vnodes` units are not costs. Insignificant deltas (`~`) never fail the gate. Benchmarks that are fsync-bound, that set up a cluster, or that take multiple milliseconds are excluded as too noisy or slow for CI. Run `make bench` locally for those.
- **spec**: model-checks the TLA+ specification (`specs/Replication.tla`) with TLC. It runs no Continuum code. It enumerates every interleaving of the modelled protocol within bounded constants, so it guards the design rather than the implementation. It also replays a recorded execution of a real cluster against the model (`make spec-trace`), so the spec cannot drift from the implementation unnoticed. See [the spec docs](tla-spec.md).
- **vulncheck**: govulncheck over the module and the standard library it builds with. The `go` directive in `go.mod` picks the toolchain, so a stale patch release shows up as standard-library findings and fails the job until the directive is bumped.
- **workflow-lint**: actionlint over `.github/workflows`. Workflow files are configuration that GitHub parses itself. So a syntax error in one does not fail a run. It makes the workflow unreadable and no job starts, which looks identical to a green PR. This job is the only thing that turns that into a visible failure.

- **patch-coverage** (pull requests only): fails when less than 80% of the changed statements in the diff are covered (`cmd/patchcov`).
- **sonar-branch-gate** (pushes to `main` only): fails the run when SonarQube Cloud's branch quality gate is red for the merged commit (`scripts/sonar-branch-gate.sh`).

> **Why diff coverage is gated in CI rather than by Codecov**
>
> Codecov reports patch coverage, and `codecov.yml` marks that status informational. That means it always reports success, whatever the number is. So requiring the `codecov/patch` context blocks a merge only when Codecov fails to answer at all. It is an availability dependency with no signal in it. The `patch-coverage` job computes the same measure inside CI. There, `make patch-coverage` reproduces the verdict, and the logs name the uncovered lines. Codecov keeps its report, its PR comment, and the README badge. The coverage upload in the `test` job feeds all of them, and none of them depend on the status check.
>
> The two numbers will not match exactly, by design. Codecov measures *lines*. `patchcov` measures *statements*, because a Go coverage profile records statement blocks. A changed line that carries no statement (a comment, an import, a bare brace) is neither covered nor uncovered. So it is excluded from both sides of the ratio instead of counted as a miss. A diff with no coverable statements at all (docs, workflows) reports "nothing to gate" and passes instead of reporting 0%.
>
> The 80% floor sits deliberately below the 90% project floor. The reason is the same one for which `codecov.yml` made patch informational in the first place: the storage engine has filesystem-error branches (`fsync`/`rename`/`close`) that cannot be exercised without an injection seam. The floor catches a diff that is largely untested, without failing one that touches those paths.

> **Two Sonar analyses, only one of which can gate**
>
> The required `SonarCloud Code Analysis` check validates a pull request's diff. After a merge, Sonar runs a *second, different* analysis against the branch, scoped to the project's new-code window. It can fail where the PR passed, because the two score different sets of lines. That second analysis cannot gate anything by construction, because it only exists once the merge has already happened.
>
> So `main` can be red on Sonar while every check on the merge commit is green. That is not a misconfiguration, and no change to the required-checks list fixes it. It happened after #90: `main` sat red for three hours with a green merge commit, because nothing was watching. `sonar-branch-gate` is the watcher. It does not prevent the red. It makes the red visible as a failed CI run.
>
> The job binds its verdict to a specific commit (each Sonar analysis reports the git revision it ran on). It does not ask "is the branch red right now", which would read the previous commit's verdict in the seconds before the new analysis lands. Automatic Analysis skips commits with no analyzable source change, such as a docs-only merge. A commit with no analysis at all reports loudly and passes rather than failing the build.

**docker** runs after `test`, `e2e-integration`, `fault-injection` and `lint` pass. It builds the image and scans it with Trivy, failing on HIGH or CRITICAL vulnerabilities that have a fix available. Unfixable ones are reported but do not fail the job.

**coverage-gate** enforces a hard 90% statement-coverage floor, excluding `cmd/`, which matches the ignore list in `codecov.yml`. Codecov's own project status is advisory. This job is what gates a merge.

**CodeQL** runs as a separate workflow on push, PR, and a weekly schedule (Mondays at 8am UTC). Results appear in the Security tab under Code scanning.

**Dependabot** opens grouped PRs weekly for Go modules, GitHub Actions, and the Docker and Docker Compose base images. Patch and minor updates are approved and queued for auto-merge.

Note what "auto-merge" waits on. GitHub holds the merge for the branch's required status checks, not for every job on this page. The required set is:

| Required | Source |
| -------- | ------ |
| `test`, `lint`, `e2e-integration`, `fault-injection`, `simulation`, `docker`, `workflow-lint`, `patch-coverage` | repository ruleset |
| `coverage-gate`, `SonarCloud Code Analysis` | branch protection |

Three jobs are advisory. Two of them deliberately:

- `bench-regression` is statistical. Even when it is measured in interleaved rounds, it can flag a run, and blocking merges on noise is worse than reading the number.
- `spec` postdates the ruleset and has not been added to it. Model checking is deterministic, so there is no noise argument for leaving it out. It is simply not wired in yet.

- `vulncheck` is not in the ruleset either. It also runs on every push and PR, but a failure does not block a merge.

This used to read "only `coverage-gate` and SonarCloud are required", which was true when written: PR #89 landed on `main` with `bench-regression` red because nothing else gated it.
