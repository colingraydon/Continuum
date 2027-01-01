# Persistence

> Status: implemented (v2, LSM). The store persists data with a WAL and SSTables, gated by the `DATA_DIR` environment variable. v1 wrote a snapshot only at shutdown. v2 replaced that with memtable flushes to immutable SSTables ([docs/sstable.md](sstable.md)), and legacy snapshot dirs migrate automatically. Group commit batches the WAL fsyncs on the `Put`/`Delete` hot path across concurrent writers. Buffered hints persist to their own append-only log ([docs/hinted-handoff.md](hinted-handoff.md)).

## Why

Before this work every layer held state in memory only. A graceful single-node restart survived, because successors and anti-entropy refilled the node, but a whole-cluster restart lost every key. The goal was to make the store crash-durable and the cluster cold-startable.

## What persists, what's derived

| Layer | Persists? | Why |
| ----- | --------- | --- |
| `internal/store` | Yes | Authoritative KV data. Vector clocks live inside `Sibling.Version`, so they ride along with entries. `tombstoneAges` persists too, because restart must not reset TTL. |
| `internal/hintstore` | Yes | Buffered hints persist to an append-only log in `DATA_DIR/hints` and replay at startup, so a coordinator restart no longer drops them. See [Hinted Handoff](hinted-handoff.md). |
| `internal/paxos` | Yes | Acceptor promises and accepts persist to an append-only log in `DATA_DIR/paxos`, fsynced before the acceptor replies. A promise a crash could revoke would let two majorities accept conflicting values. |
| `internal/gossip` | No | MemberList reconstructs by gossiping with seed nodes. |
| `internal/ring` | No | Derived from gossip membership + config. |
| `internal/antientropy` | Yes (snapshot) | Merkle trees snapshot to `merkle.json` at clean shutdown and restore at startup when the WAL sequence matches. Startup deletes the snapshot after reading it, so only a clean shutdown leaves one. Otherwise `rebuild()` repopulates them from `store.KeyHashes()`. |

## On-disk layout

```
DATA_DIR/
  meta.json                  node_id, last_clean_shutdown, last_alive, latest_seq
  incarnation                gossip epoch (decimal uint64); advanced each restart
  merkle.json                Merkle tree snapshot from the last clean shutdown,
                             stamped with the WAL sequence it covers
  tables/MANIFEST            the live table set, newest first, plus the highest
                             WAL sequence they cover and the next file number
  tables/NNNNNNNN.sst        immutable SSTable, named by a monotonic file number
  tables/NNNNNNNN.sst.tmp    in-flight flush or compaction; cleaned up at startup
  wal/NNNNNNNN.wal           segment starting at sequence NNNNNNNN
  hints/NNNNNNNN.wal         hint log segments (same framing as the store WAL)
  paxos/NNNNNNNN.wal         paxos acceptor log segments

  snap/NNNNNNNN.snap         legacy v1 snapshot; migrated to an SSTable on
                             first startup, then removed
```

The WAL is segmented and rotates at 64 MB. Each new segment's directory is fsynced before the segment takes its first record, so a power loss cannot drop a segment whose records were already acknowledged. When the memtable exceeds `MEMTABLE_MAX_BYTES` (default 16 MiB), the store flushes it to a new SSTable and deletes the segments that the flush fully covers. The `MANIFEST` is the source of truth for which tables are live. Flush and compaction both rewrite it atomically (temp file, fsync, rename, fsync the directory), because compaction must swap N tables for one in a single step. A table file the manifest does not list, such as one left by a crashed compaction, is removed at startup. A directory from before the manifest existed is migrated on first open. The table rename is atomic and sibling-set merging is idempotent, so a crash anywhere in the flush sequence is safe. Either the WAL still covers the data, or the table and WAL briefly overlap and replay re-merges harmlessly.

## WAL record format

Records are length-prefixed, CRC32-checked binary frames. The header is fixed, so torn-tail detection is simple:

```
[crc32: 4][len: 4][seq: 8][payload: len-8]
```

The CRC covers `len | seq | payload`. `len` includes the seq plus payload bytes, so the total on-disk record size is `8 + len`. On replay, any record whose CRC fails or whose `len` runs past EOF marks the tail of the newest segment, and replay truncates there. A CRC mismatch mid-stream (in an older segment) is corruption. In that case replay bails and requires operator intervention.

The `internal/wal` package is type-agnostic: `Append([]byte)` takes an opaque payload. The first byte of the payload is the record-type tag, which `internal/store` defines. This keeps WAL framing free of store-specific concerns, and it lets the store evolve record formats without touching the WAL.

### Record payloads (defined in `internal/store`)

The first byte of the payload is the type tag. The remaining bytes are the type-specific encoding below.

- PUT: `key_len(2) | key | value_len(4) | value | n(2) | (id_len(2) | id | counter(8))×n`
- DELETE: `key_len(2) | key | tombstone_at_ns(8) | n(2) | (id_len(2) | id | counter(8))×n`
- EVICT: `key_len(2) | key`. Local-only cleanup for keys outside this node's primary range.
- GC: `n(4) | (key_len(2) | key)×n`. Purged tombstones. The GC pass emits this record so that replay across a GC boundary doesn't resurrect them.
- CHECKPOINT: `snapshot_seq(8)`. Written after a snapshot lands. It lets replay skip ahead.

Notes:
- `tombstone_at_ns` is the original wall time when the Delete was first accepted. Never use `time.Now()` at replay, because that would reset TTL and break GC safety.
- Concurrent siblings: each sibling is its own logical record. Replay re-runs `applySibling` and they re-converge.

## SSTable contents

Tables store `(key, value)` byte pairs in the format described in
[docs/sstable.md](sstable.md). The store owns the value encoding:

```
ENTRY (0x00): sib_count(2) | siblings | has_tomb(1) | tomb_at_ns(8)?
EVICT (0x01): nothing - the key was migrated away; shadows older tables
```

`tomb_at` rides along so that compaction can apply tombstone GC later. The
legacy v1 snapshot format (same sibling layout, single file, written at
shutdown) remains readable for one-time migration only.

## Write path

```
acquire s.mu
merged := mergeSibling(key, incoming)   // folds in frozen/table state; one
                                        // bloom-guarded table probe
if dropped (dominated/idempotent) { release; return nil }  // no WAL append
err := wal.Append(rec); err = wal.Sync()
if err != nil { return err } // memory not modified; WAL is the truth
commit merged entry to memtable; onUpdate(merged hash)
release s.mu
maybe flush (threshold crossed → freeze memtable, write table outside lock)
return nil
```

Key invariants:
- The store acks to the caller only after `Sync()` returns. Reads never see writes that aren't on disk.
- If `Append` or `Sync` fails, memory is not modified. The WAL is the source of truth, and memory catches up on replay. A partial fsync that left a record on disk but didn't ack is fine, because replay will apply it.
- Dominated and idempotent writes are dropped before the WAL append, so the log only contains writes that changed state.
- Read-merge-write invariant: a write merges any older-generation (frozen/table) state for its key into the memtable. So a generation that holds a key holds its complete merged sibling set, and reads stop at the first generation hit. There is no read-time multi-table merging.
- `Put`, `Delete`, `Evict` return `error`. `Get` and `KeyHashes` do too, since reads can now touch disk. Callers (handler, anti-entropy apply path) propagate or log.

## Recovery flow

1. Read `meta.json`. If `node_id != SELF_ID`, refuse to start. This prevents accidental data-dir reuse across nodes.
2. Downtime gate: if `now - max(last_alive, last_clean_shutdown) > gcTTL - gcTTL/24` (23 h of the 24 h window) OR meta is missing, skip steps 3–6. Clear data files and return an empty store. When the clear actually discarded data, the node rejoins as bootstrapping. A bootstrapping node is excluded from read sets and from paxos CAS voting. It waits for peers, pulls its entire replica set back via `BootstrapReplicaRanges()`, and only then clears the flag. (Fault-harness finding #10 was a wiped node that still voted with absent state, which let serial reads merge to stale history. A wiped node with no peers within a grace period serves standalone.) A running node refreshes `last_alive` every minute, so a crashed node recovers normally unless it was actually down for most of `gcTTL`. See "Tombstone GC safety" below.
3. Clean up any `*.sst.tmp` (and legacy `*.snap.tmp`) left from a crashed flush.
4. Open every `tables/*.sst`, newest first. Set `applied_seq` to the highest table name. Legacy migration: if there are no tables but a v1 snapshot exists, load it as memtable contents and use its `sequence_at` instead. After step 6 it is flushed out as the first SSTable, and the snap files are removed.
5. Walk `wal/` segments in sequence order. For each record:
   - CRC mismatch or short read in the newest segment's tail → truncate to last good offset.
   - CRC mismatch mid-stream (older segment) → corruption, bail.
   - `seq ≤ applied_seq` → already covered by a table, skip.
   - `PUT`/`DELETE`/`EVICT` with an empty key → skip. The store now rejects the empty key (`store.ErrEmptyKey`) because an SSTable cannot hold it, but an older WAL can still contain one. Applying it would make every later flush fail.
   - `PUT`/`DELETE` → store apply path with `onUpdate` suppressed. It merges against table-resident state. Tables are attached first, so the read-merge-write invariant holds after replay.
   - `EVICT` → eviction path. It leaves an evict marker if the key is still visible in a table.
   - `GC` → remove keys + `tombstoneAges` directly.
   - `CHECKPOINT` → legacy v1 record, decoded and ignored.
6. Open the next WAL segment for writes and install the flush policy. If the WAL ends below the recovered `LastSeq`, the writer first rotates to a new segment that starts at `LastSeq + 1`. This can happen after a power loss: a flush can record a sequence in the manifest's `MaxSeq` before the WAL fsync that covers it, so the WAL loses that record but the table keeps it. Without the skip, new writes would reuse sequences at or below `applied_seq`, and the next replay would drop them. After recovery, the Merkle trees restore from `merkle.json` when its stamped WAL sequence matches the recovered `LastSeq` (a clean restart). Otherwise `ae.rebuild()` repopulates them from `store.KeyHashes()`, which is a merged scan across memtable + tables. That is the crash-recovery path, since WAL replay suppresses tree callbacks. Only now does startup proceed, and gossip stays in bootstrapping until recovery is done. (`meta.json` is rewritten only at the next clean shutdown.)

## Flush flow

The write that pushes the memtable past `MEMTABLE_MAX_BYTES` triggers a flush.
Shutdown also forces one:

1. Under `s.mu`: move the active memtable (entries + evict markers + tombstone ages) to the *frozen* slot and install a fresh one. Reads consult memtable → frozen → tables, so nothing disappears.
2. Outside the lock: walk the frozen memtable in key order (the skiplist is already sorted). Stream the entries through the SSTable writer to `tables/NNNNNNNN.sst.tmp`, named by the highest WAL seq the memtable covers. Then fsync, rename, and fsync the directory.
3. Under `s.mu`: attach the new table reader at the front, clear the frozen slot.
4. `TruncateThrough(seq)` deletes WAL segments the table now covers.

A failed flush leaves the frozen memtable in place, and the next write retries.
Only one flush runs at a time. A write that crosses the threshold while
another flush runs skips its own flush. A forced flush (`Flush()`, used by
shutdown and backup) waits for the running flush to finish and then flushes
what is left. The triggering writer pays the flush latency
inline. This is a deliberate simplification over a background flush thread,
and the group-commit PR is the natural place to move it off the write path.

## Shutdown flow

After the HTTP drain, the key push and the hint flush, `finalize()` runs (the full order is in [Operations](operations.md#shutdown)):

1. `Flush()` the memtable to a final SSTable (truncates covered WAL segments). If a flush started by a write is still running, `Flush()` waits for it first.
2. Close table readers and the WAL. `CloseTables()` stops new flushes and compactions, waits for running ones to commit their manifest, and waits for in-flight table reads before it closes the readers. After it returns, no flush or compaction writes a manifest. Before this rule, a flush still running at shutdown could write a manifest that named only its own table, and the next startup deleted every other SSTable as an orphan (#207).
3. Write meta with `last_clean_shutdown = now` (and `last_alive = now`), fsync.

While the node runs, an alive heartbeat rewrites meta with `last_alive = now` once a minute, keeping `last_clean_shutdown` as it was. Every meta write fsyncs the temp file before renaming it into place, so a crash cannot leave an empty `meta.json`, which would fail recovery.

## Tombstone GC safety

The original 1-hour `gcTTL` rested on an implicit assumption: that no node is down longer than the anti-entropy propagation window. Persistence breaks that assumption. Once data survives restart, a node can come back days later carrying a write that was tombstoned + GC'd elsewhere, and resurrect it.

### Mechanism: self-enforcing downtime gate

Cassandra's `gc_grace_seconds` approach relies on an operator invariant. Here the recovery flow enforces the invariant in code instead:

- While the node runs with valid local data, write `last_alive` into `meta.json` once a minute. On graceful shutdown, write `last_clean_shutdown` (and `last_alive`). The heartbeat starts only once local data is valid: right after recovery, or after bootstrapping ends for a joining or wiped node. A crash mid-bootstrap therefore leaves the old timestamps in place, and the gate fires again on restart.
- On startup, measure downtime from the later of the two timestamps and compare it against `gcTTL` minus a margin of `gcTTL/24` (one hour of 24). If exceeded (or meta is missing), refuse to load local data. The node clears its data files and re-enters bootstrapping. It stays excluded from read sets and paxos CAS voting until it has pulled its entire replica set back via `BootstrapReplicaRanges()`, not just its primary ranges. A wiped node vouches for every key it replicates, so voting with absent state would merge reads to stale history (fault-harness finding #10).
- Bump `gcTTL` from 1 h → 24 h. That covers realistic outages without letting tombstones accumulate indefinitely.

Why the heartbeat. The gate first measured from `last_clean_shutdown` alone, which only a graceful shutdown wrote. That measured the wrong thing. A node that ran for more than `gcTTL` and then crashed discarded all of its data on restart, even after a ten-second outage. A node that had never shut down cleanly discarded its data on every crash restart. A whole-cluster power loss after a day of uptime would have wiped every node. The heartbeat measures how long the node was actually down. It can overstate downtime by up to a minute, which errs toward discarding.

Why the margin. Measuring from the clean shutdown always overstated downtime, so it covered one case that an exact measure does not. A tombstone written just before a crash may not have reached this node yet. If the node then stays down until peers GC that tombstone, it comes back without it. Firing an hour early keeps that safe as long as a live replica receives a tombstone within an hour of its write, which is far above the 30-second anti-entropy interval.

Configuring the window. `TOMBSTONE_GC_TTL_MS` sets `gcTTL` (default 24 h, minimum 1 h). Anti-entropy GC, compaction and this gate all use the same value, and it must be the same on every node: a node with a shorter window purges tombstones that a node with a longer one still expects peers to hold. The 1-hour minimum keeps the margin (`gcTTL/24`) well above the one-minute heartbeat. The window must also cover four full anti-entropy passes, or startup fails (see [Tombstone GC](antientropy.md#tombstone-gc)). `HINT_TTL_MS` must be shorter than the window, or startup fails. A hint holds a write made before it was buffered, so a hint that outlived the window could reach a replica after the replica purged a newer tombstone for that key, and the old value would come back.

What the heartbeat does not cover. A node that keeps running but is partitioned from its peers for longer than `gcTTL` keeps heartbeating, so the gate does not fire for it. That gap is not new: the gate only ever ran at startup, so it never covered a node that did not restart.

Trade-off: a node down longer than `gcTTL` discards its *entire* local dataset. Cassandra has the same risk when `nodetool repair` is forgotten. We just fail closed automatically instead of resurrecting.

That cost is larger than "writes it accepted that hadn't reached quorum", which is how this paragraph originally put it. The [TLA+ model](tla-spec.md#what-the-gate-costs) found a trace where a write that *had* reached full quorum is lost. The write lands on two replicas, and one of them is permanently lost. The gate then wipes the other, because it happened to be down across a GC pass. The gate cannot tell that the node it is wiping holds the newest copy of something.

So a gate wipe consumes durability budget exactly as a permanent failure does. A cluster tolerating `RF - W` failures tolerates `RF - W` failures *and gate wipes combined*, not each separately. This does not change the design, because resurrection is the worse outcome and the alternatives were weighed below. But it belongs in the operational picture: a node returning from a long outage is a durability event, not merely an availability one.

### Alternatives considered

- Documented max-downtime, no enforcement. This is simpler but operationally fragile.
- Per-replica tombstone acks. This is cleaner in theory, but it is a real protocol change. Acks need to flow through anti-entropy, replica-set membership changes complicate it, and permanently-dead replicas need handling. Probably not worth it.

## Edge cases considered

Framing / WAL:
- Torn write at tail of newest segment → CRC catches it, truncate to last good offset.
- CRC mismatch mid-stream → corruption, bail. Don't attempt to skip, because record framing depends on length fields.
- Disk full → `Append` returns error → `Put` returns error → handler returns 503. There is no fan-out to replicas, because the local write failed.

Flush / tables:
- Crash mid-flush → `.sst.tmp` left behind and cleaned up at startup. The WAL still covers everything in the frozen memtable, so no data is lost.
- Crash after rename but before WAL truncation → the table and WAL overlap, and replay re-merges the covered records idempotently.
- WAL retention rule: segments are only deleted *after* the covering table is fsynced and renamed. The currently-open segment is never deleted.
- Identity check: two nodes pointed at the same `DATA_DIR` would silently clobber each other. `meta.json` carries `node_id`, and a mismatch → refuse to start.
- A tombstone GC pass skips tombstones whose key is still visible in a table, because purging only the memtable copy would resurrect the older table value on read. Table-resident tombstones are reclaimed at compaction.

Replay:
- `Delete` records must replay with their original `tombstone_at_ns`, not `time.Now()`.
- `GC` records emitted into the WAL prevent a replay-after-GC from resurrecting purged keys.
- Tables must be attached *before* replay, so replayed records merge against table state. That preserves the read-merge-write invariant.
- `onUpdate` (Merkle hook) is suppressed during replay, and `ae.rebuild()` runs once at the end.

Startup ordering:
- WAL replay must complete before gossip allows peers to see this node as alive. Otherwise other coordinators fan reads/writes here while the store is half-loaded. The node stays in bootstrapping until `recover()` returns.

Ring topology shifted while down:
- `Bootstrap()` and `CleanupStaleKeys()` already handle this. With persistence, very long downtime triggers the bootstrap-fresh path. Shorter downtime trusts the local tables and lets anti-entropy + stale-key cleanup converge. `CleanupStaleKeys` uses the eviction path, so keys already flushed to tables get shadowed by evict markers until compaction drops them.

## v1 PR scope (historical - superseded by the LSM phases in docs/sstable.md)

### In

1. New package `internal/wal`: `Writer` (Append, Sync, Rotate, Close), `Reader` (Next iterator with tail truncation), record types, framing, and tests for round-trip / torn tail / multi-segment replay / mid-stream corruption.
2. Snapshot read+write in `internal/store/snapshot.go`. Identity check. Header CRC.
3. `Store` gains optional `wal *wal.Writer` and `seq uint64`. `Put`/`Delete`/`Evict` append before applying and return `error`. `GCTombstones` emits a `GC` record. The replay path bypasses the WAL and suppresses callbacks.
4. `meta.json` read/write.
5. `recover()` and `finalize()` drivers in `cmd/continuum/persist.go`. They are wired into the `main.go` ordering: recover → AE → gossip start → ListenAndServe → bootstrap (if seeds) → mark alive. Shutdown adds `finalize()` after `FlushHints`.
6. Downtime gate enforced in `recover()`. Bump `gcTTL` to 24 h with an updated safety comment.
7. New env var `DATA_DIR`. Empty → memory-only mode (preserves current test behavior).
8. API change: `Put`/`Delete`/`Evict` return `error`. The handler returns 503 on local store failure without fanning out. The `/sync/push` and bootstrap apply paths log each failed key and continue with the rest. Then `/sync/push` returns 503 and the bootstrap pull of that range fails and is retried.
9. Tests:
   - `internal/wal/*_test.go` (framing, torn tail, rotation, replay, corruption).
   - `internal/store/snapshot_test.go` (round-trip, identity refusal, header CRC).
   - `internal/store/durability_test.go` (write → close → reopen → verify, including tombstone ages).
   - `tests/persistence_test.go` (e2e: single node restart, cluster-of-3 restart).
   - Unit test for the downtime gate (stale `last_clean_shutdown` → empty store).
10. Docs: this file, plus a touch to `docs/architecture.md` (WAL+snapshot box) and `docs/operations.md` (DATA_DIR).

### Deferred

The v1 plan deferred these. Their status now:

- Group commit. Done: concurrent writers share one batched fsync (see the fsync ceiling below).
- Hint store persistence. Done: hints have their own append-only log, replayed at startup.
- Periodic snapshots. Replaced: the memtable flushes to an SSTable on a size threshold, so the WAL no longer grows until the next restart.
- Sharded store. Still open. One store mutex serializes the in-memory merge.
- Bounded write queue / backpressure. Still open.
- Parallel replay. Still open, and it depends on the sharded store.

## Scale considerations

This is a quick reference of what bites as the cluster grows, roughly in order:

- fsync ceiling: ~500-1k writes/sec/node with a per-write fsync. Done: the `Put`/`Delete` hot path now appends under `s.mu`, releases, then batches the fsync via `wal.SyncUpTo` (group commit), so concurrent writers collapse into one flush. This trades a small visibility-before-durability window (the write is acknowledged only after its batched fsync) for far fewer syscalls. `continuum_wal_group_commit_records` shows the batch each fsync covers.
- Single store lock: one `RWMutex` over the memtable still serializes the in-memory merge. Splitting the store into shards (256 by key hash) would remove that, and would also allow parallel WAL replay.
- Vector clock bloat: every node that ever wrote a key leaves an entry in its clock forever. At 100-node clusters with hot keys, that is real GB of clock overhead. Dotted version vectors (Riak) or timestamp-bounded pruning fix it.
- WAL replay time: bounded by the memtable size, because a flush deletes the WAL segments it covers. A larger `MEMTABLE_MAX_BYTES` buys fewer flushes at the cost of a longer replay.
- Anti-entropy bucket depth: 16 buckets/vnode is too coarse at high key counts. Cassandra uses depth-15. It is an easy parameter to expose.
- Flush and compaction IO contention: a token-bucket throttle on table writes would keep them from stealing IOPS from the WAL fsync.
- Bootstrap of a new node: sequential vnode fetch takes hours at 100 GB/node. Parallelize across vnodes and source nodes.
- Backpressure: put a bounded write queue in front of the WAL appender, and return 503 instead of OOMing when fsync stalls.

### Observability

The store's WAL reports appends and bytes (`continuum_wal_appends_total`, `continuum_wal_append_bytes_total`), each fsync's latency (`continuum_wal_fsync_duration_seconds`), the records each fsync made durable (`continuum_wal_group_commit_records`), and segment rotations (`continuum_wal_segment_rotations_total`). Flushes report their duration and table bytes (`continuum_flush_duration_seconds`, `continuum_flush_bytes_total`), compaction reports its rounds, tables in and out, and dropped tombstones (`continuum_compaction_*`), and `continuum_store_tables` is the attached table count. See [Operations](operations.md#prometheus-metrics). The hint log and the paxos acceptor log use the same WAL code but do not report to these series.

Still to add: `wal_segment_count`, `replay_duration_seconds`, `replay_records_total`, `store_keys`, `store_tombstones`, `clock_avg_size` (early warning for clock bloat).
