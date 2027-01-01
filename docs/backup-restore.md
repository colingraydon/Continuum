# Backup and Restore

Continuum's on-disk state is a set of *immutable* SSTables plus a `MANIFEST`
that names the live set (see [Persistence](persistence.md) and
[SSTable](sstable.md)). Immutability makes a point-in-time backup nearly free.
The tables never change after they are written, so a backup only has to capture
*which* tables are live and preserve those files. `Store.Backup` does exactly
that with hard links.

## What a backup is

`Store.Backup(destDir)` produces a directory that is itself a valid tables
directory. It holds a `MANIFEST` plus one hard link per live SSTable:

1. Flush. The store first flushes the active memtable to an SSTable, so writes
   that were still in memory are captured on disk. Backup therefore requires
   flushing to be enabled via `SetFlushPolicy`. A memory-only store has nothing
   on disk to snapshot. If a flush started by a write is still running, Backup
   waits for it first, so its writes are in the backup too. A store whose
   tables are closed refuses to back up.
2. Snapshot the live set. Under the store read lock, the store captures the
   current manifest's table list and hard-links each `.sst` file into
   `destDir`. Holding the read lock across the links serializes against
   compaction. A retired table is unlinked only after a new manifest that
   excludes it is committed under the store lock, and that cannot happen while
   the read lock is held. Once the links exist, they share the tables' inodes,
   so later compaction of the live copy cannot destroy the backup.
3. Commit the manifest. The store writes the captured manifest into `destDir`
   with the same atomic temp-file + rename + directory-fsync used everywhere
   else, so the backup becomes durable as a unit.

Because the copy is by hard link, a backup is near-instant. It consumes no extra
space until one side is compacted away. It returns a `BackupInfo` with the table
count and the highest WAL sequence the backup covers.

### Constraints

- `destDir` must be on the same filesystem as the data directory, because hard
  links do not cross devices.
- `destDir` must not already hold a backup. `Backup` refuses to write over an
  existing `MANIFEST`, so two backups never mix their table sets in one
  directory.

## Restore

Restore is the ordinary recovery path and needs no special code. A backup
directory has the same shape as `DATA_DIR/tables`, so either of these works:

- Point a fresh store's `OpenTables` at the backup directory.
- Copy the backup's contents into a data directory's `tables/` folder and start
  the node normally. Startup attaches the tables through `OpenTables` and
  replays any WAL tail on top.

Either way, the restored store reads the same immutable table data the backup
captured, including its recency order and covered sequence.

## See Also

- [Persistence](persistence.md): the recovery path a restore reuses
- [SSTable](sstable.md): the immutable table format backups link
