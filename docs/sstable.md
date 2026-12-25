# SSTable

> Status: complete (phases 1–5). `internal/sstable` is the on-disk table
> format. The store flushes its memtable to tables when the memtable passes a
> size threshold, and it serves merged reads across the memtable and the
> tables (see [docs/persistence.md](persistence.md) for the flush and recovery
> flows). It also runs size-tiered compaction with a manifest for atomic table
> swaps, compresses data blocks, and serves hot reads from a shared block
> cache. See [Roadmap](#roadmap).

## Why

The v1 store was an in-memory map, made durable by a WAL and a snapshot taken
only at shutdown. That design caps the dataset at RAM. It makes restart cost
proportional to the total WAL history since the last snapshot, and it leaves
no path to range scans. The LSM (log-structured merge) architecture, which
Cassandra, RocksDB, and LevelDB use, fixes all three with the same move: never
update data in place, only append.

The three LSM components map onto Continuum like this:

| Component | LSM role | Continuum |
| --------- | -------- | --------- |
| Memtable | In-memory table absorbing all writes | `store.data`, bounded by `MEMTABLE_MAX_BYTES` |
| WAL | Crash durability for the memtable | `internal/wal`, truncated on flush |
| SSTable | Immutable sorted on-disk table, written when the memtable fills | this package |

When the memtable reaches a size threshold, the store writes it out as one
SSTable and replaces it with a fresh memtable. The WAL segments
that cover the flushed data are deleted. Reads check the memtable first, then the
tables from newest to oldest. A background compaction process merges tables to
bound read amplification and to reclaim superseded data.

## File format

Each table is one immutable file:

```
[data block]...  [index block]  [bloom block]  [footer: 50 bytes]
```

A data block has the layout `payload | type:1 | crc32:4`. The type byte
selects the payload encoding: `0` is raw and `1` is
[S2](https://github.com/klauspost/compress/tree/master/s2) (snappy-family)
compressed. The type byte sits under the CRC, so corruption is detected before
decompression is attempted. The payload holds
`(key_len:2 | key | val_len:4 | val)...` entries sorted by key. Blocks target
`BlockSize` (default 4 KiB, measured uncompressed). A block closes at the
first entry that pushes it past that size, so a single oversized entry gets
its own block. Version-1 tables (footer `version = 1`) have no type byte and
are always raw. Readers accept both versions, and writers emit version 2.

The index block has the layout `count:4 | (first_key_len:2 | first_key | offset:8 |
len:4)×count | largest_key_len:2 | largest_key | crc32:4`. It holds one entry
per data block: the block's first key, its file offset, and its on-disk length
(including the type and CRC trailer). Readers hold the whole index in memory.

The bloom block has the layout `k:1 | bits | crc32:4`. It is a standard Bloom
filter sized at `BitsPerKey` (default 10, ~1% false positives). It uses
Kirsch–Mitzenmacher double hashing over murmur3-128:
`bit_i = (h1 + i·h2) mod m`. False negatives are impossible, so a miss skips
the table with zero disk reads.

The footer is a fixed 50 bytes at the end of the file:
`index_off:8 | index_len:8 | bloom_off:8 | bloom_len:8 | entry_count:8 |
version:2 | crc32:4 | magic:4 ("CSST")`. Readers locate it from the file
size, so tables are self-describing.

## Read path

`Open`/`NewReader` reads the footer, the index, and the bloom filter once and
verifies their CRCs. It also validates the data block extents against the
footer before the reader is usable. A `Get` then runs these steps:

1. Check the Bloom filter. Most tables that don't hold the key stop here.
2. Binary search the in-memory index for the one block whose key range can
   contain the key.
3. Look up the block cache. A hit serves the decompressed block from memory
   with no disk read, no CRC check, and no decompression.
4. On a miss, do one `ReadAt` for that block, verify the CRC, decompress, and
   then scan linearly within the block (with an early exit once a larger key
   is seen).

So a point lookup costs at most one disk read per table. `Iter` walks blocks
in order for full scans, and compaction and Merkle rebuild build on it.
`IterFrom(start)` seeks with the same index binary search that a `Get` uses,
and it iterates from the first key ≥ start. This is what bounds range scans to
the requested prefix instead of the whole table (see
[Range Scans](range-scans.md)). Readers are immutable and safe for concurrent
use.

## Write path

`Writer.Add` requires strictly increasing keys and streams completed data
blocks to the underlying writer. Only the current block, the index, and the
bloom hashes are buffered. Each block is S2-compressed as it closes, and it is
stored raw when compression does not shrink it. So incompressible data never
pays a size penalty. It pays only for the wasted encode attempt.
`Options.DisableCompression` skips the attempt entirely. `Finish` flushes the
last block and appends the index, the bloom block, and the footer. The package
does not touch the filesystem on the write path. The caller owns durability,
with the same contract as the snapshot writer: write to a temp file, `Finish`,
fsync, rename, fsync the directory.

## Design decisions

The values are opaque. Like `internal/wal`, the package stores `(key, value)`
byte pairs and never interprets values. The sibling-set encoding stays in
`internal/store`, which also avoids an import cycle once the store consumes
this package.

Sibling merge is the LSM merge operator. Textbook LSMs resolve multiple
versions of a key by sequence number, and the newest wins. Continuum can't do
that, because a key's value is a set of vector-clocked siblings. Entries are
merged with the same sibling-union logic used everywhere else: union the
sibling sets, then drop the dominated ones. That operation is commutative,
associative, and idempotent. So tables can be merged in any order, any number
of times, without losing a causally-newest write, and that is exactly the
property compaction needs.

Merging happens at write time, not read time. A write first folds any
older-generation state for its key into the memtable (one bloom-guarded table
probe). The result is an invariant: a generation that holds a key holds its
complete merged sibling set. Because of this, reads stop at the first
generation hit, newest-first: memtable, frozen memtable, tables. No read
assembles siblings from multiple tables, and compaction reduces to "keep the
newest version of each key".

Tombstone GC moves into compaction. A tombstone in an old immutable table
can't be deleted in place. Phase 4 handles it the way Cassandra does: a
tombstone older than `gcTTL` that reaches the bottom of a merge is simply not
written to the output table. The existing GC-record WAL machinery then only
covers the memtable.

CRCs are everywhere, and each is verified at the right time. Footer, index,
and bloom CRCs are checked once at open. Data block CRCs are checked on every
read, since blocks are read lazily. The CRC covers the compressed payload and
the type byte, so a corrupt block is rejected before the decompressor ever
sees it. This is the same corruption philosophy as the WAL: detect, don't
guess.

Compression is per-block and self-describing. S2 (the snappy lineage, which is
the default trade-off in LevelDB and Cassandra) favors decompression speed
over ratio. That is the right fit for a read path that decompresses a 4 KiB
block per point lookup. The writer uses S2's Snappy-compatible encoder, since
the S2-only encoders are deprecated upstream. The reader's S2 decoder reads
both forms, so tables written before the switch need no migration.

Upstream points to MinLZ as the successor. Moving to it would need a new block
type value and a second codec in the reader, and it would buy little: on store
blocks the Snappy-compatible encoder compresses to the same size as S2, and S2
decoding is not deprecated. So the tables stay on S2 until there's a measured
reason to change.

The decision is made block by block. A block that the encoder cannot shrink is
stored raw and marked by its type byte. So mixed tables need no global flag,
and future codecs only need a new type value.

The block cache holds decompressed blocks and is shared store-wide. One
byte-capped LRU (`BLOCK_CACHE_BYTES`, default 16 MiB) serves every table
reader, whether flushed, compacted, or reopened. So its budget is a single
number per node rather than per table. Because caching happens after
decompression, a hit skips the disk read, the CRC check, *and* the
decompress. The trade is that cached bytes are larger than their on-disk
form. This is the standard LSM choice (RocksDB does the same), because hit
latency is what the cache exists to buy. Entries are keyed by a never-reused
per-reader id + block offset. So a retired table's entries cannot be wrongly
served, and they simply age out of the LRU.

Point lookups fill the cache, and iterators only consult it. A compaction or
full-table scan touches every block exactly once. If it populated the cache,
it would evict the hot read set to remember blocks nobody will ask for again.
Scans still benefit from blocks that point reads made hot.

## Limits

| Limit | Value | Enforced by |
| ----- | ----- | ----------- |
| Key size | 64 KiB − 1 | `Add` |
| Value size | 1 GiB | `Add` |
| Keys per table | bounded by `entry_count:8` | practically unbounded |

## Roadmap

1. SSTable format *(done)*: writer, reader, iterator, bloom filter, and
   corruption handling.
2. Memtable flush *(done)*: the memtable is bounded by `MEMTABLE_MAX_BYTES`
   and freezes and flushes to seq-named tables (no manifest needed until
   compaction). WAL truncation is keyed to flush instead of the shutdown
   snapshot. Legacy snapshots are migrated.
3. Merged read path *(done, and it landed with phase 2, since clearing the
   memtable without table-aware reads would lose data)*: `Get` walks
   generations newest-first. `KeyHashes` and Merkle rebuild scan tables.
   Evict markers shadow migrated-away keys.
4. Compaction *(done)*: size-tiered (Cassandra's default), folding in
   tombstone GC and evict-marker purge. It introduces a manifest for the
   atomic N-tables-to-one swap.
5. Block compression + block cache *(done)*: format v2 with per-block S2
   compression and raw fallback, plus a shared byte-capped LRU over
   decompressed blocks with a fill-on-point-read policy.
