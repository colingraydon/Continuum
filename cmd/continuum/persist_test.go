package main

import (
	"context"
	"encoding/binary"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/store"
)

func vc(clocks map[string]uint64) store.VectorClockVersion {
	return store.VectorClockVersion{Clocks: clocks}
}

func TestRecoverStore_EmptyDataDir(t *testing.T) {
	s, p, err := recoverStore("", "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if p != nil {
		t.Fatalf("expected nil persistence for empty data dir")
	}
	if s == nil {
		t.Fatalf("expected non-nil store")
	}
}

func TestRecoverStore_FreshDir(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if p == nil {
		t.Fatalf("expected non-nil persistence")
	}
	if s == nil {
		t.Fatalf("expected non-nil store")
	}
	// tables and wal dirs should exist.
	if _, err := os.Stat(filepath.Join(dir, tablesDirName)); err != nil {
		t.Fatalf("tables dir missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, walDirName)); err != nil {
		t.Fatalf("wal dir missing: %v", err)
	}
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	// meta.json should now exist.
	if _, err := os.Stat(filepath.Join(dir, metaFile)); err != nil {
		t.Fatalf("meta missing after finalize: %v", err)
	}
}

func TestRecoverStore_RoundTripPreservesData(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k1", "v1", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := s.Put("k2", "v2", vc(map[string]uint64{"a": 2})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := s.Delete("k3", vc(map[string]uint64{"a": 3})); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	// Reopen and verify.
	s2, p2, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore reopen: %v", err)
	}
	defer p2.finalize()
	if e, ok, _ := s2.Get("k1"); !ok || e.Siblings[0].Value != "v1" {
		t.Fatalf("k1 missing or wrong after reopen: %v", e)
	}
	if e, ok, _ := s2.Get("k2"); !ok || e.Siblings[0].Value != "v2" {
		t.Fatalf("k2 missing or wrong after reopen: %v", e)
	}
	if e, ok, _ := s2.Get("k3"); !ok || !e.Siblings[0].Deleted {
		t.Fatalf("k3 should be tombstoned: %v", e)
	}
}

func TestRecoverStore_RoundTripWithoutSnapshot(t *testing.T) {
	// Skip finalize on the first lifecycle so recovery has to replay the WAL
	// from scratch with no snapshot to skip ahead from. The WAL records are
	// still on disk because each Put fsyncs them.
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Write meta manually with a recent last_clean_shutdown so the downtime
	// gate doesn't fire on the next open.
	meta := persistMeta{NodeID: "node-A", LastCleanShutdown: time.Now()}
	if err := writePersistMeta(filepath.Join(dir, metaFile), meta); err != nil {
		t.Fatalf("writeMeta: %v", err)
	}
	// Close the writer without taking a snapshot.
	if err := p.w.Close(); err != nil {
		t.Fatalf("wal close: %v", err)
	}

	s2, p2, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore reopen: %v", err)
	}
	defer p2.finalize()
	if e, ok, _ := s2.Get("k"); !ok || e.Siblings[0].Value != "v" {
		t.Fatalf("k missing or wrong after WAL-only recovery: %v", e)
	}
}

func TestRecoverStore_DowntimeGateDiscardsData(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	// Backdate both timestamps well past the TTL: the node was down that long.
	prior, _, _ := readPersistMeta(filepath.Join(dir, metaFile))
	prior.LastCleanShutdown = time.Now().Add(-25 * time.Hour)
	prior.LastAlive = prior.LastCleanShutdown
	if err := writePersistMeta(filepath.Join(dir, metaFile), prior); err != nil {
		t.Fatalf("writeMeta: %v", err)
	}

	s2, p2, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore reopen: %v", err)
	}
	defer p2.finalize()
	if _, ok, _ := s2.Get("k"); ok {
		t.Fatalf("key should be discarded after downtime gate fires")
	}
}

func TestRecoverStore_IdentityMismatchRefused(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	_, _, err = recoverStore(dir, "node-B", time.Hour, 1<<20, 0)
	if err == nil || !strings.Contains(err.Error(), "data dir owned by") {
		t.Fatalf("expected identity mismatch, got %v", err)
	}
}

func TestRecoverStore_CleansSnapTmp(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, snapDirName), 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	junk := filepath.Join(dir, snapDirName, "00000000000000000001.snap.tmp")
	if err := os.WriteFile(junk, []byte("garbage"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	defer p.finalize()
	if _, err := os.Stat(junk); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("snap.tmp should be cleaned up: %v", err)
	}
}

func TestFinalize_NilReceiverNoOp(t *testing.T) {
	var p *persistence
	if err := p.finalize(); err != nil {
		t.Fatalf("nil finalize: %v", err)
	}
}

func TestRecoverStore_CrashWithoutFinalizeDiscardsData(t *testing.T) {
	// Simulate: writes go through the WAL, process crashes before finalize
	// and before any alive heartbeat (as a bootstrapping node would).
	// Recovery has no meta → downtime gate fires → data is discarded.
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Simulate SIGKILL: close the WAL handle (mimics kernel reaping the fd)
	// but do not call finalize. No meta.json gets written.
	if err := p.w.Close(); err != nil {
		t.Fatalf("wal close: %v", err)
	}

	s2, p2, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore reopen: %v", err)
	}
	defer p2.finalize()
	if _, ok, _ := s2.Get("k"); ok {
		t.Fatalf("expected store empty after gate fires, found key")
	}
}

func TestRecoverStore_TruncatesCoveredWALAfterFinalize(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	for i := range 3 {
		if err := s.Put("k", "v", vc(map[string]uint64{"a": uint64(i + 1)})); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	// The single segment containing seqs 1..3 is the current segment and is
	// preserved by TruncateThrough — only segments fully covered by a later
	// segment are eligible. There should still be exactly one .wal file.
	entries, err := os.ReadDir(filepath.Join(dir, walDirName))
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	count := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".wal") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected 1 wal segment after finalize, got %d", count)
	}
}

func TestRecoverStore_TablesRecoverAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	if err := s.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := p.finalize(); err != nil { // flushes the memtable to an SSTable
		t.Fatalf("finalize: %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, tablesDirName))
	if err != nil {
		t.Fatalf("ReadDir tables: %v", err)
	}
	sst := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".sst") {
			sst++
		}
	}
	if sst != 1 {
		t.Fatalf("expected 1 sstable after finalize, got %d", sst)
	}

	s2, p2, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore reopen: %v", err)
	}
	defer p2.finalize()
	if s2.TableCount() != 1 {
		t.Fatalf("TableCount after reopen = %d, want 1", s2.TableCount())
	}
	if e, ok, _ := s2.Get("k"); !ok || e.Siblings[0].Value != "v" {
		t.Fatalf("k missing or wrong after table recovery: %v", e)
	}
}

func TestRecoverStore_MigratesLegacySnapshot(t *testing.T) {
	dir := t.TempDir()
	snapDir := filepath.Join(dir, snapDirName)
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	// Build a pre-LSM layout by hand: a snapshot file plus fresh meta.
	legacy := store.New()
	if err := legacy.Put("k", "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
	f, err := os.Create(filepath.Join(snapDir, "00000000000000000001.snap"))
	if err != nil {
		t.Fatalf("Create snap: %v", err)
	}
	hdr := store.SnapHeader{NodeID: "node-A", Epoch: 1, SequenceAt: 0}
	if err := legacy.Snapshot(f, hdr); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	meta := persistMeta{NodeID: "node-A", LastCleanShutdown: time.Now()}
	if err := writePersistMeta(filepath.Join(dir, metaFile), meta); err != nil {
		t.Fatalf("writeMeta: %v", err)
	}

	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	defer p.finalize()
	if e, ok, _ := s.Get("k"); !ok || e.Siblings[0].Value != "v" {
		t.Fatalf("legacy key missing after migration: %v", e)
	}
	if s.TableCount() != 1 {
		t.Fatalf("TableCount = %d, want 1 (migrated snapshot)", s.TableCount())
	}
	// Legacy snapshot files are removed once the SSTable is durable.
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		t.Fatalf("ReadDir snap: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("snap dir should be empty after migration, found %d entries", len(entries))
	}
}

// crashWAL mimics SIGKILL for a store opened by recoverStore: the kernel
// reaps the WAL fd, and finalize never runs.
func crashWAL(t *testing.T, p *persistence) {
	t.Helper()
	if err := p.w.Close(); err != nil {
		t.Fatalf("wal close: %v", err)
	}
}

func mustRecover(t *testing.T, dir string) (*store.Store, *persistence) {
	t.Helper()
	s, p, err := recoverStore(dir, "node-A", time.Hour, 1<<20, 0)
	if err != nil {
		t.Fatalf("recoverStore: %v", err)
	}
	return s, p
}

func mustPut(t *testing.T, s *store.Store, key string) {
	t.Helper()
	if err := s.Put(key, "v", vc(map[string]uint64{"a": 1})); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

func assertKept(t *testing.T, dir, key string) {
	t.Helper()
	s, p := mustRecover(t, dir)
	defer p.finalize()
	if e, ok, _ := s.Get(key); !ok || e.Siblings[0].Value != "v" {
		t.Fatalf("%s should survive the restart; got ok=%v entry=%v", key, ok, e)
	}
	if p.discardedData {
		t.Fatal("downtime gate fired on a short outage")
	}
}

// The bug this guards: the gate used to measure from the last clean
// shutdown only, so a node that had never shut down cleanly lost all of its
// data on every crash restart.
func TestRecoverStore_CrashAfterMarkAliveKeepsData(t *testing.T) {
	dir := t.TempDir()
	s, p := mustRecover(t, dir)
	if err := p.markAlive(); err != nil {
		t.Fatalf("markAlive: %v", err)
	}
	mustPut(t, s, "k")
	crashWAL(t, p)
	assertKept(t, dir, "k")
}

// The other half of the bug: a node up longer than the TTL since its last
// clean shutdown lost its data on a crash, however short the outage.
func TestRecoverStore_CrashLongAfterCleanShutdownKeepsData(t *testing.T) {
	dir := t.TempDir()
	s, p := mustRecover(t, dir)
	mustPut(t, s, "k")
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	s, p = mustRecover(t, dir)
	mustPut(t, s, "k2")
	if err := p.markAlive(); err != nil {
		t.Fatalf("markAlive: %v", err)
	}
	crashWAL(t, p)

	// The run lasted 25h: the clean shutdown is old, the heartbeat is recent.
	path := filepath.Join(dir, metaFile)
	m, _, _ := readPersistMeta(path)
	m.LastCleanShutdown = time.Now().Add(-25 * time.Hour)
	if err := writePersistMeta(path, m); err != nil {
		t.Fatalf("writeMeta: %v", err)
	}
	assertKept(t, dir, "k")
	assertKept(t, dir, "k2")
}

func TestDowntimeGateFired(t *testing.T) {
	now := time.Now()
	old := now.Add(-25 * time.Hour)
	recent := now.Add(-time.Minute)
	cases := []struct {
		name    string
		m       persistMeta
		hasMeta bool
		want    bool
	}{
		{"no meta", persistMeta{}, false, true},
		{"meta without timestamps", persistMeta{NodeID: "a"}, true, true},
		{"recent clean shutdown, pre-heartbeat format", persistMeta{LastCleanShutdown: recent}, true, false},
		{"old clean shutdown, pre-heartbeat format", persistMeta{LastCleanShutdown: old}, true, true},
		{"old clean shutdown, recent heartbeat", persistMeta{LastCleanShutdown: old, LastAlive: recent}, true, false},
		{"recent clean shutdown, old heartbeat", persistMeta{LastCleanShutdown: recent, LastAlive: old}, true, false},
		{"heartbeat only, recent", persistMeta{LastAlive: recent}, true, false},
		{"both old", persistMeta{LastCleanShutdown: old, LastAlive: old}, true, true},
		// The margin: down 23.5h of a 24h window still fires.
		{"inside the margin", persistMeta{LastAlive: now.Add(-23*time.Hour - 30*time.Minute)}, true, true},
		{"just outside the margin", persistMeta{LastAlive: now.Add(-22*time.Hour - 30*time.Minute)}, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := downtimeGateFired(tc.m, tc.hasMeta, 24*time.Hour); got != tc.want {
				t.Fatalf("downtimeGateFired = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMarkAlive_PreservesLastCleanShutdown(t *testing.T) {
	dir := t.TempDir()
	_, p := mustRecover(t, dir)
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	path := filepath.Join(dir, metaFile)
	before, _, _ := readPersistMeta(path)

	_, p = mustRecover(t, dir)
	defer p.finalize()
	if err := p.markAlive(); err != nil {
		t.Fatalf("markAlive: %v", err)
	}
	after, _, _ := readPersistMeta(path)
	if !after.LastCleanShutdown.Equal(before.LastCleanShutdown) {
		t.Fatalf("last_clean_shutdown changed: %v -> %v", before.LastCleanShutdown, after.LastCleanShutdown)
	}
	if !after.LastAlive.After(before.LastCleanShutdown) {
		t.Fatalf("last_alive %v not after the prior clean shutdown %v", after.LastAlive, before.LastCleanShutdown)
	}
	if after.NodeID != "node-A" {
		t.Fatalf("node_id = %q", after.NodeID)
	}
}

func TestMarkAlive_AfterFinalizeIsNoOp(t *testing.T) {
	dir := t.TempDir()
	_, p := mustRecover(t, dir)
	if err := p.finalize(); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	path := filepath.Join(dir, metaFile)
	before, _, _ := readPersistMeta(path)
	time.Sleep(5 * time.Millisecond)
	if err := p.markAlive(); err != nil {
		t.Fatalf("markAlive after finalize: %v", err)
	}
	after, _, _ := readPersistMeta(path)
	if !after.LastAlive.Equal(before.LastAlive) {
		t.Fatalf("heartbeat after finalize rewrote meta: %v -> %v", before.LastAlive, after.LastAlive)
	}
}

func TestMarkAlive_NilReceiverNoOp(t *testing.T) {
	var p *persistence
	if err := p.markAlive(); err != nil {
		t.Fatalf("nil markAlive: %v", err)
	}
}

func TestMarkAlive_WriteErrorReturned(t *testing.T) {
	dir := t.TempDir()
	_, p := mustRecover(t, dir)
	defer crashWAL(t, p)
	p.dataDir = filepath.Join(dir, "missing")
	if err := p.markAlive(); err == nil {
		t.Fatal("markAlive into a missing dir succeeded")
	}
}

func TestStartAliveHeartbeat_WritesBeforeReturning(t *testing.T) {
	dir := t.TempDir()
	_, p := mustRecover(t, dir)
	defer p.finalize()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startAliveHeartbeat(ctx, p)
	m, ok, err := readPersistMeta(filepath.Join(dir, metaFile))
	if err != nil || !ok || m.LastAlive.IsZero() {
		t.Fatalf("no heartbeat on record after start: ok=%v err=%v meta=%+v", ok, err, m)
	}
	startAliveHeartbeat(ctx, nil) // memory-only mode: no-op
}

func TestWarnIfMemoryOnly(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dataDir  string
		wantWarn bool
	}{
		{"memory-only", "", true},
		{"persistent", "/var/lib/continuum", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange: capture the log.
			var buf strings.Builder
			log.SetOutput(&buf)
			t.Cleanup(func() { log.SetOutput(os.Stderr) })

			// Act
			warnIfMemoryOnly(tc.dataDir)

			// Assert
			if got := strings.Contains(buf.String(), memoryOnlyWarning); got != tc.wantWarn {
				t.Errorf("warning logged = %v, want %v; log: %q", got, tc.wantWarn, buf.String())
			}
		})
	}
}

// dropLastWALRecord simulates a power cut that loses the newest segment's
// last record before its fsync.
func dropLastWALRecord(t *testing.T, dir string) {
	t.Helper()
	segs, err := filepath.Glob(filepath.Join(dir, walDirName, "*.wal"))
	if err != nil || len(segs) == 0 {
		t.Fatalf("no wal segments: %v", err)
	}
	seg := segs[len(segs)-1]
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	// Frame: crc:4 | len:4 | seq+payload:len.
	var off, last int
	for off+8 <= len(data) {
		last = off
		off += 8 + int(binary.BigEndian.Uint32(data[off+4:off+8]))
	}
	if err := os.Truncate(seg, int64(last)); err != nil {
		t.Fatal(err)
	}
}

// A flush can record a seq as the manifest's MaxSeq before the WAL fsync that
// covers it. If power is lost first, the WAL restarts below MaxSeq. New
// writes must still get sequences above it, or the next replay skips them.
func TestRecoverStore_WALStartsPastTableMaxSeq(t *testing.T) {
	dir := t.TempDir()
	s, p := mustRecover(t, dir)
	if err := p.markAlive(); err != nil {
		t.Fatalf("markAlive: %v", err)
	}
	mustPut(t, s, "a")
	mustPut(t, s, "b")
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	crashWAL(t, p)
	dropLastWALRecord(t, dir)

	s, p = mustRecover(t, dir)
	mustPut(t, s, "c")
	if got := p.w.NextSeq() - 1; got <= 2 {
		t.Errorf("new write got seq %d, want one past table MaxSeq 2", got)
	}
	crashWAL(t, p)
	assertKept(t, dir, "c")
}
