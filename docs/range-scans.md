# Range Scans

> Ordered prefix enumeration. Each node runs a merged iterator over its LSM
> generations, and a scatter-gather `GET /keys?prefix=` runs across the cluster.

## Overview

Point reads answer "what is key K". Range scans answer "what keys start with
P". Two layers cooperate:

1. Node-local merged scan (`store.Scan`). This is one node's ordered, visible
   view of a prefix range across its memtable, frozen memtable, and SSTables.
2. Scatter-gather coordinator (`GET /keys?prefix=`). It fans the local scan
   out to every alive node and merges per-key sibling sets with the same vector
   clock dominance rules as point reads.

## Node-Local Merged Scan

`Store.Scan(prefix, after, limit)` returns up to `limit` visible keys in
ascending order, starting strictly after the cursor `after`.

The LSM's read-merge-write invariant does the heavy lifting. Every write folds
older-generation state for its key into the memtable, so the newest generation
that holds a key has its complete merged sibling set. A scan therefore never
merges siblings across generations. It only tracks which generation is newest
for each key:

1. Tables, oldest → newest. The scan seeks each table to the scan start with
   `sstable.IterFrom` (an index binary search, not a full walk). It then
   iterates the table until the first key that no longer matches the prefix.
   Newer tables overwrite older entries, and an evict marker deletes the key
   from the result. Tables whose largest key precedes the range are skipped
   entirely.
2. Frozen memtable, then active memtable. These are map passes filtered by the
   range. Their entries replace table state wholesale, and evictions hide keys.

Locking matches `KeyHashes`. The table-reader guard (`tablesRW`) is held across
table IO so compaction cannot close a reader mid-scan. The store mutex is held
only for the in-memory overlays. The scan captures the table list, the frozen
memtable and the active memtable together, and overlays those exact
memtables. A flush can finish during the table IO and turn the active memtable
into a table that the captured list does not have. Overlaying the captured
memtable keeps its writes in the result. Writes that land in the new memtable
after that point happened during the scan, so the scan may omit them.

`Scan` results include tombstone-only entries on purpose. The coordinator merge
below explains why.

## Scatter-Gather Coordinator

Keys are placed by hash, so a prefix has no home node. Matching keys are spread
across every node's ranges. `GET /keys?prefix=` therefore fans out to every
alive, non-bootstrapping member. For self it uses the local store, and for
peers it uses `X-Proxied-From`-marked local scans. It then merges the results:

- For each key, the sibling sets from all nodes merge under vector clock
  dominance (the same `mergeResponses` that point reads use). Dominated
  versions drop, and concurrent versions surface as siblings.
- A key whose surviving siblings are all tombstones is omitted. That covers
  one tombstone, and several left by concurrent deletes. This is why
  local scans must return tombstones. If they didn't, a node that still holds a
  stale live value would resurrect a deleted key in scan results. The tombstone
  must be present at the merge to dominate it.
- Results are sorted and cut at `limit`, with a `next` cursor for resumption.

### The pagination horizon

Each node returns its smallest `limit` matches. A key can be trusted as fully
merged only if every node had the chance to report it. So the trusted range
ends at the smallest last key among the nodes whose page filled. A full page
may have cut off later keys, but a partial page means the node exhausted its
range. Keys beyond that horizon are dropped from the current page and revisited
after the cursor advances.

`next` is the last emitted key when the page filled, and otherwise the horizon.
An empty `next` means the scan is done. Without this, a node with many small
keys could shadow another node's keys out of a page entirely, and the client
would silently skip them.

## API

```
GET /keys?prefix=<p>&limit=<n>&after=<cursor>
```

| Param | Default | Meaning |
| ----- | ------- | ------- |
| `prefix` | (required) | Key prefix to enumerate; empty is rejected |
| `limit` | 100 (max 1000) | Maximum items per page |
| `after` | (none) | Exclusive resume cursor from a previous page's `next` |

```json
{
  "items": [
    { "key": "user:1", "value": "alice" },
    { "key": "user:2", "siblings": [ {"value": "bob", "clocks": {"n1": 2}},
                                     {"value": "carol", "clocks": {"n2": 1}} ] }
  ],
  "next": "user:2"
}
```

If `X-Proxied-From` is set, the endpoint serves the node-local scan instead
(raw sibling sets, tombstones included). This is the internal wire format that
the coordinator consumes.

## Consistency Contract

- A scan consults all alive nodes, which is a superset of every key's replica
  set. It merges with the same dominance rules as reads, so it reflects
  at least everything any single healthy replica knows.
- Because a scan also reads nodes that do not replicate a key, a stale copy on
  a non-owner would be listed once the key's tombstone is collected on its
  replicas. Coordinators therefore keep no copy of keys they do not replicate
  (#202). Copies a node kept from before a ring change are evicted when the
  new owner finishes bootstrapping.
- If any alive node fails to respond, the scan returns 503 rather than a
  partial result. Silently missing a failed node's keys is worse than an error
  the client can retry.
- Scans are not snapshots. Concurrent writes may or may not appear, and
  pagination pages are independent reads. Scans do not trigger read repair
  (a possible future refinement).

## Design Decisions

### Fan Out to All Nodes, Fail Closed

A prefix maps to no particular vnode, so any correct scan must consult every
node that might hold matching keys, which is all of them. The alternatives are
worse. Per-vnode scatter needs RF requests per vnode, which is hundreds of
requests at `REPLICAS=150`. A global index is a second write path to keep
consistent. One local scan per node is the cheapest complete coverage. Failing
closed on any node error keeps the contract crisp: a 200 means the result
reflects the whole live cluster.

The tradeoff is that scan availability is the intersection of all nodes'
availability, and each scan costs O(cluster size) requests regardless of how
few keys match. Both are acceptable for an operation that is inherently
cluster-wide.

### Reuse Point-Read Merge Semantics

Scans reuse `mergeResponses` verbatim, so a key surfaces in a scan exactly as
it would in a `GET /keys/{key}`. It gets the same dominance, the same sibling
surfacing, and the same tombstone handling. There is one behavioral difference.
Point reads repair the stale replicas they discover, but scans do not. Repair
fan-out for up to `limit` keys per page would turn a read into a write storm,
and anti-entropy covers it.

### Ordered Skiplist Memtable

The memtable is an ordered skiplist (`internal/store/skiplist.go`), so a scan
seeks to the range start and walks only the matching keys. This is the same
bounded walk that the table scan uses, since keys with a given prefix form a
contiguous range. Point writes stay O(log m), and the overlay no longer sweeps
and sorts the whole memtable on every scan. A narrow-prefix page over a
10k-key memtable drops from a full O(m) sweep to ~100 touched keys (see
`BenchmarkStoreScanMemtablePrefix`).

## See Also

- [SSTable](sstable.md): `IterFrom` seek support
- [Replication](replication.md): the dominance merge scans reuse
- [Anti-Entropy](antientropy.md): the repair layer scans lean on
- [API Reference](api.md): endpoint reference
