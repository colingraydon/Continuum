package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/colingraydon/continuum/internal/sstable"
	"github.com/colingraydon/continuum/internal/store"
	"github.com/colingraydon/continuum/internal/wal"
)

// On-disk layout under DATA_DIR:
//
//   meta.json               identity + last_clean_shutdown + last_alive +
//                           latest_seq
//   incarnation             this node's gossip epoch, advanced on each restart
//   tables/NNNNNNNN.sst     immutable SSTables, named by the WAL sequence
//                           they cover (highest = replay skip threshold)
//   tables/NNNNNNNN.sst.tmp in-flight flush (cleaned at startup)
//   wal/NNNNNNNN.wal        segmented write-ahead log
//
//   snap/NNNNNNNN.snap      legacy (pre-LSM) snapshot; migrated to an
//                           SSTable on first startup, then removed
//
// recoverStore() runs on startup. markAlive() runs once local data is valid and
// then periodically. finalize() runs on graceful shutdown.

const (
	metaFile        = "meta.json"
	snapDirName     = "snap"
	walDirName      = "wal"
	tablesDirName   = "tables"
	snapSuffix      = ".snap"
	snapTmpSuffix   = ".snap.tmp"
	incarnationFile = "incarnation"
)

type persistMeta struct {
	NodeID            string    `json:"node_id"`
	LastCleanShutdown time.Time `json:"last_clean_shutdown"`
	// LastAlive is the latest heartbeat from a run whose local data was
	// valid. Older meta files lack it and fall back to LastCleanShutdown.
	LastAlive time.Time `json:"last_alive,omitempty"`
	LatestSeq uint64    `json:"latest_seq"`
}

// lastAlive is the latest moment the node is known to have been running with
// valid local data: its last heartbeat or its last clean shutdown.
func (m persistMeta) lastAlive() time.Time {
	if m.LastAlive.After(m.LastCleanShutdown) {
		return m.LastAlive
	}
	return m.LastCleanShutdown
}

// persistence holds the open WAL writer and dir paths so finalize can
// reuse them at shutdown.
type persistence struct {
	dataDir string
	nodeID  string
	s       *store.Store
	w       *wal.Writer
	// discardedData is set when the downtime gate threw away non-empty
	// local storage. The node then rejoins as bootstrapping: its store can
	// no longer vouch for the keys it replicates, so it must stay out of
	// read sets and CAS quorums until it has pulled its replica ranges back
	// (fault-harness finding #10). A first-ever start (nothing to discard)
	// does not set it.
	discardedData bool

	// mu serializes meta writes between the alive heartbeat and finalize.
	// closed is set by finalize so a late heartbeat cannot follow it.
	mu        sync.Mutex
	closed    bool
	lastClean time.Time
}

// recoverStore opens dataDir, applies the downtime gate, attaches SSTables
// (migrating a legacy snapshot if one is present), replays the WAL tail, and
// returns the populated store plus a persistence handle for shutdown.
// memtableMaxBytes sets the flush threshold; blockCacheBytes sizes the
// shared SSTable block cache (<= 0 disables it). If dataDir is empty,
// persistence is disabled and a fresh in-memory store is returned with nil
// persistence.
func recoverStore(dataDir, nodeID string, gcTTL time.Duration, memtableMaxBytes, blockCacheBytes int64) (*store.Store, *persistence, error) {
	if dataDir == "" {
		return store.New(), nil, nil
	}

	walDir, tablesDir, err := setupDataDirs(dataDir)
	if err != nil {
		return nil, nil, err
	}
	snapDir := filepath.Join(dataDir, snapDirName)

	m, hasMeta, err := readPersistMeta(filepath.Join(dataDir, metaFile))
	if err != nil {
		return nil, nil, err
	}
	if hasMeta && m.NodeID != "" && m.NodeID != nodeID {
		return nil, nil, fmt.Errorf("persist: data dir owned by %q, not %q", m.NodeID, nodeID)
	}

	s := store.New()
	// The cache must be installed before OpenTables so every reader — restored,
	// flushed, or compacted — is attached to it.
	s.SetBlockCache(sstable.NewCache(blockCacheBytes))
	p := &persistence{dataDir: dataDir, nodeID: nodeID, s: s, lastClean: m.LastCleanShutdown}

	if downtimeGateFired(m, hasMeta, gcTTL) {
		logDowntimeGate(m, hasMeta, gcTTL)
		p.discardedData = dirsHaveFiles(snapDir, walDir, tablesDir)
		if err := clearStorageFiles(snapDir, walDir, tablesDir); err != nil {
			return nil, nil, err
		}
		return openWALAndReturn(s, p, walDir, tablesDir, memtableMaxBytes)
	}

	skipBelow, migrate, err := loadTablesOrSnapshot(s, tablesDir, snapDir, nodeID)
	if err != nil {
		return nil, nil, err
	}
	if err := replayWALSegments(s, walDir, skipBelow); err != nil {
		return nil, nil, err
	}
	if _, _, err := openWALAndReturn(s, p, walDir, tablesDir, memtableMaxBytes); err != nil {
		return nil, nil, err
	}
	if migrate {
		if err := finishSnapshotMigration(s, snapDir); err != nil {
			return nil, nil, err
		}
	}
	return s, p, nil
}

// loadTablesOrSnapshot attaches existing SSTables and returns the WAL
// replay-skip threshold. For a pre-LSM data dir (no tables but a snapshot
// present) it instead loads the snapshot into the memtable and reports
// migrate=true, so the caller flushes it out as the first SSTable after the
// WAL opens.
func loadTablesOrSnapshot(s *store.Store, tablesDir, snapDir, nodeID string) (skipBelow uint64, migrate bool, err error) {
	skipBelow, err = s.OpenTables(tablesDir)
	if err != nil {
		return 0, false, err
	}
	if s.TableCount() > 0 {
		return skipBelow, false, nil
	}
	snapSeq, loaded, err := loadSnapshotIfPresent(s, snapDir, nodeID)
	if err != nil {
		return 0, false, err
	}
	if loaded {
		return snapSeq, true, nil
	}
	return skipBelow, false, nil
}

// finishSnapshotMigration flushes the migrated snapshot to its first SSTable
// and removes the legacy snapshot files.
func finishSnapshotMigration(s *store.Store, snapDir string) error {
	if err := s.Flush(); err != nil {
		return fmt.Errorf("persist: migrate snapshot to sstable: %w", err)
	}
	if err := clearDirFiles(snapDir); err != nil {
		return err
	}
	slog.Info("persist: migrated legacy snapshot to sstable")
	return nil
}

func setupDataDirs(dataDir string) (walDir, tablesDir string, err error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return "", "", fmt.Errorf("persist: mkdir %s: %w", dataDir, err)
	}
	walDir = filepath.Join(dataDir, walDirName)
	tablesDir = filepath.Join(dataDir, tablesDirName)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return "", "", err
	}
	if err := os.MkdirAll(tablesDir, 0o755); err != nil {
		return "", "", err
	}
	if err := cleanupSnapTmp(filepath.Join(dataDir, snapDirName)); err != nil {
		return "", "", err
	}
	return walDir, tablesDir, nil
}

// gateMargin is how much earlier than gcTTL the downtime gate fires: 1/24 of
// the window, one hour of the 24h GCTTL. A tombstone written just before a
// crash may not have reached this node yet; if the node then stays down until
// peers GC it, the node comes back without it. Firing at gcTTL - gateMargin
// keeps that safe as long as a live replica receives a tombstone within the
// margin of its write, far above the 30-second anti-entropy interval.
func gateMargin(gcTTL time.Duration) time.Duration {
	return gcTTL / 24
}

// downtimeGateFired reports whether the node may have missed a tombstone GC
// while it was down. Downtime is measured from the last moment the node is
// known to have been alive with valid data, so a crash costs only the time it
// was down. No meta, or meta with no timestamp, proves nothing and fires the
// gate.
func downtimeGateFired(m persistMeta, hasMeta bool, gcTTL time.Duration) bool {
	last := m.lastAlive()
	return !hasMeta || last.IsZero() || time.Since(last) > gcTTL-gateMargin(gcTTL)
}

func logDowntimeGate(m persistMeta, hasMeta bool, gcTTL time.Duration) {
	if hasMeta {
		slog.Warn("persist: node was last alive longer ago than GCTTL minus margin; discarding local data and re-bootstrapping",
			"last_alive_ago", time.Since(m.lastAlive()).Round(time.Second), "gc_ttl", gcTTL, "margin", gateMargin(gcTTL))
	} else {
		slog.Info("persist: no prior meta; starting fresh")
	}
}

func loadSnapshotIfPresent(s *store.Store, snapDir, nodeID string) (uint64, bool, error) {
	snapPath, err := findLatestSnapshot(snapDir)
	if err != nil {
		return 0, false, err
	}
	if snapPath == "" {
		return 0, false, nil
	}
	f, err := os.Open(snapPath)
	if err != nil {
		return 0, false, fmt.Errorf("persist: open snapshot: %w", err)
	}
	hdr, err := s.LoadSnapshot(f, nodeID)
	_ = f.Close()
	if err != nil {
		return 0, false, fmt.Errorf("persist: load snapshot: %w", err)
	}
	slog.Info("persist: loaded legacy snapshot",
		"epoch", hdr.Epoch, "sequence_at", hdr.SequenceAt, "entries", hdr.EntryCount)
	return hdr.SequenceAt, true, nil
}

func replayWALSegments(s *store.Store, walDir string, skipBelow uint64) error {
	r, err := wal.NewReader(walDir)
	if err != nil {
		return err
	}
	lastSeq, err := s.Replay(r, skipBelow)
	_ = r.Close()
	if err != nil {
		return fmt.Errorf("persist: replay: %w", err)
	}
	if r.TornTail() {
		slog.Warn("persist: torn tail detected at WAL end; will be truncated on next open")
	}
	if lastSeq > skipBelow {
		slog.Info("persist: replayed WAL", "through_seq", lastSeq, "skipped_through", skipBelow)
	}
	return nil
}

func openWALAndReturn(s *store.Store, p *persistence, walDir, tablesDir string, memtableMaxBytes int64) (*store.Store, *persistence, error) {
	w, err := wal.Open(walDir)
	if err != nil {
		return nil, nil, err
	}
	// Tables or a snapshot can cover sequences the WAL lost in a power cut
	// (a flush can finish before the WAL fsync). Start past them so new
	// writes are never at or below the next replay's skip threshold.
	if err := w.AdvanceTo(s.LastSeq() + 1); err != nil {
		_ = w.Close()
		return nil, nil, err
	}
	p.w = w
	s.SetWAL(w)
	s.SetFlushPolicy(tablesDir, memtableMaxBytes)
	return s, p, nil
}

// markAlive records in meta that the node is running with valid local data.
// The downtime gate measures from this heartbeat, so it must only be called
// once the data is valid: after recovery when the node is not bootstrapping,
// or after bootstrapping ends. Until then meta keeps its old timestamps, and a
// crash mid-bootstrap still fires the gate on restart. A no-op after finalize
// and on a nil receiver (memory-only mode).
func (p *persistence) markAlive() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	return p.writeMeta(p.lastClean, time.Now())
}

func (p *persistence) writeMeta(lastClean, lastAlive time.Time) error {
	next := persistMeta{
		NodeID:            p.nodeID,
		LastCleanShutdown: lastClean,
		LastAlive:         lastAlive,
		LatestSeq:         p.s.LastSeq(),
	}
	if err := writePersistMeta(filepath.Join(p.dataDir, metaFile), next); err != nil {
		return fmt.Errorf("persist: write meta: %w", err)
	}
	return nil
}

// finalize flushes the memtable to a final SSTable (which truncates covered
// WAL segments), closes the table readers and the WAL, and updates meta with
// last_clean_shutdown and last_alive. Safe to call on a nil receiver — useful for
// memory-only mode.
func (p *persistence) finalize() error {
	if p == nil {
		return nil
	}
	if err := p.s.Flush(); err != nil {
		return fmt.Errorf("persist: final flush: %w", err)
	}
	if err := p.s.CloseTables(); err != nil {
		return fmt.Errorf("persist: close tables: %w", err)
	}
	if err := p.w.Close(); err != nil {
		return fmt.Errorf("persist: close wal: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	now := time.Now()
	return p.writeMeta(now, now)
}

func readPersistMeta(path string) (persistMeta, bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return persistMeta{}, false, nil
	}
	if err != nil {
		return persistMeta{}, false, fmt.Errorf("persist: read meta: %w", err)
	}
	var m persistMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return persistMeta{}, false, fmt.Errorf("persist: parse meta: %w", err)
	}
	return m, true, nil
}

func writePersistMeta(path string, m persistMeta) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	// Sync the temp file before the rename. Without it a crash can leave the
	// rename durable but the contents not, and an empty or partial meta.json
	// fails recovery. The heartbeat rewrites meta every minute, so the window
	// is not rare.
	tmp := path + ".tmp"
	if err := writeFileSync(tmp, data); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return fsyncDir(filepath.Dir(path))
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func fsyncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return f.Sync()
}

// incarnationStore persists this node's gossip incarnation (epoch) across
// restarts, Cassandra-generation style. Refutation lets a crash-restarted node
// relearn its epoch from what peers remember, but that needs an inbound gossip
// a node buried as dead might never receive. A persisted incarnation makes the
// node self-sufficient: on restart it loads the last value, advances past it,
// and its very first gossip already dominates any stale entry — no peer round
// trip required. The file holds a single decimal uint64.
type incarnationStore struct {
	path string
	mu   sync.Mutex
}

func newIncarnationStore(dataDir string) *incarnationStore {
	return &incarnationStore{path: filepath.Join(dataDir, incarnationFile)}
}

// load returns the last persisted incarnation, or 0 if none is stored yet or
// the file is missing/unreadable/corrupt — all treated as a fresh start, which
// is safe because a lower-than-remembered value simply falls back to refutation.
func (s *incarnationStore) load() uint64 {
	data, err := os.ReadFile(s.path)
	if err != nil {
		return 0
	}
	v, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// store atomically persists v (temp + fsync + rename + dir fsync) so a crash
// mid-write cannot leave a torn value. It is monotonic: a value at or below
// the one already on disk is not written. The refutation sink runs outside
// the member lock, so two advances can call store concurrently and the older
// one can take mu last; writing it would let the next restart reuse an epoch
// peers have already seen. mu makes the read-compare-write one step.
func (s *incarnationStore) store(v uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v <= s.load() {
		return nil
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(strconv.FormatUint(v, 10)); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return fsyncDir(filepath.Dir(s.path))
}

func findLatestSnapshot(snapDir string) (string, error) {
	entries, err := os.ReadDir(snapDir)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("persist: read snap dir: %w", err)
	}
	var snaps []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if !strings.HasSuffix(e.Name(), snapSuffix) {
			continue
		}
		snaps = append(snaps, e.Name())
	}
	if len(snaps) == 0 {
		return "", nil
	}
	sort.Strings(snaps)
	return filepath.Join(snapDir, snaps[len(snaps)-1]), nil
}

func cleanupSnapTmp(snapDir string) error {
	entries, err := os.ReadDir(snapDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if strings.HasSuffix(e.Name(), snapTmpSuffix) {
			_ = os.Remove(filepath.Join(snapDir, e.Name()))
		}
	}
	return nil
}

// dirsHaveFiles reports whether any of the directories contains at least one
// regular file — i.e. whether a downtime-gate clear actually discards data.
func dirsHaveFiles(dirs ...string) bool {
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() {
				return true
			}
		}
	}
	return false
}

func clearStorageFiles(dirs ...string) error {
	for _, dir := range dirs {
		if err := clearDirFiles(dir); err != nil {
			return err
		}
	}
	return nil
}

func clearDirFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
			return fmt.Errorf("persist: remove %s: %w", e.Name(), err)
		}
	}
	return nil
}
