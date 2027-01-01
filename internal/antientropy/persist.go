package antientropy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/colingraydon/continuum/internal/fsutil"
	"github.com/colingraydon/continuum/internal/merkle"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/store"
)

// treeSnapshot is the on-disk form of the manager's Merkle state: every
// replicated range's key→entryHash pairs, the range set and primary sync
// order they were built against, and the WAL sequence the store had applied
// when the snapshot was taken. Trees are keyed by the vnode end hash
// (stringified for JSON map keys); bucket layout is not persisted because it
// is derivable from each key.
type treeSnapshot struct {
	LastSeq uint64                       `json:"last_seq"`
	Ranges  []ring.VnodeRange            `json:"ranges"`
	Order   []uint32                     `json:"order"`
	Trees   map[string]map[string]uint32 `json:"trees"`
}

// NewWithSnapshot is New with startup-scan avoidance: when snapshotPath names
// a snapshot whose WAL sequence matches the store's recovered state exactly,
// the trees are restored from it instead of scanning every table. Any
// mismatch, parse failure, or missing file falls back to the full rebuild —
// the worst case is New's exact behavior. Pass "" to always rebuild.
//
// The snapshot is removed once read, whether or not it was used, so only a
// clean shutdown (SaveSnapshot) leaves one. Some changes do not advance the
// WAL sequence, such as a compaction that drops an expired tombstone. If the
// process crashed after one, a kept snapshot would still match LastSeq and
// restore trees that hold keys the store no longer has.
func NewWithSnapshot(r *ring.Ring, s *store.Store, selfID string, replicationFactor int, timeout time.Duration, snapshotPath string) *Manager {
	m := newBare(r, s, selfID, replicationFactor, timeout)
	if snapshotPath != "" {
		restored := m.RestoreSnapshot(snapshotPath)
		removeSnapshot(snapshotPath)
		if restored {
			slog.Info("antientropy: restored Merkle trees from snapshot", "seq", s.LastSeq())
			return m
		}
	}
	m.rebuild(r.GetReplicaVnodeRanges(selfID, replicationFactor), vnodeEnds(r.GetPrimaryVnodeRanges(selfID)))
	return m
}

// removeSnapshot deletes the snapshot at path and syncs its directory so the
// removal survives a crash. A missing file is fine. Other failures are only
// logged: the trees in memory are correct either way, and the next clean
// shutdown overwrites the file.
func removeSnapshot(path string) {
	if err := os.Remove(path); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			slog.Warn("antientropy: remove Merkle snapshot failed", "err", err)
		}
		return
	}
	if err := fsutil.SyncDir(filepath.Dir(path)); err != nil {
		slog.Warn("antientropy: sync Merkle snapshot dir failed", "err", err)
	}
}

// errTreesIncomplete is returned by SaveSnapshot when the trees do not cover
// the store: a restore would serve them as complete.
var errTreesIncomplete = errors.New("antientropy: trees incomplete (rebuild failed); snapshot not written")

// SaveSnapshot atomically writes the manager's current trees to path. Call at
// graceful shutdown, after writes have drained, so the store's LastSeq is
// final and the trees are quiescent. It waits for a running rebuild to end,
// and it writes nothing when a failed rebuild left the trees partial.
func (m *Manager) SaveSnapshot(path string) error {
	m.rebuildMu.Lock()
	defer m.rebuildMu.Unlock()
	snap := treeSnapshot{
		LastSeq: m.s.LastSeq(),
		Trees:   make(map[string]map[string]uint32),
	}
	m.mu.RLock()
	if m.filling {
		m.mu.RUnlock()
		return errTreesIncomplete
	}
	for end, vr := range m.ranges {
		snap.Ranges = append(snap.Ranges, vr)
		snap.Trees[strconv.FormatUint(uint64(end), 10)] = m.trees[end].Dump()
	}
	snap.Order = append(snap.Order, m.order...)
	m.mu.RUnlock()

	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("antientropy: encode snapshot: %w", err)
	}
	return fsutil.WriteFileAtomic(path, data)
}

// RestoreSnapshot installs the trees, ranges, and sync order from the
// snapshot at path, reporting whether it was usable. A snapshot is rejected
// (returning false, state untouched) when it is missing, unreadable, or was
// taken at a different WAL sequence than the store recovered to — in that
// case the trees would silently miss whatever the WAL tail replayed, because
// replay suppresses the onUpdate callbacks that keep trees current.
func (m *Manager) RestoreSnapshot(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var snap treeSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		slog.Warn("antientropy: snapshot unreadable, rebuilding", "err", err)
		return false
	}
	if snap.LastSeq != m.s.LastSeq() {
		slog.Warn("antientropy: snapshot sequence differs from recovered store; rebuilding", "snapshot_seq", snap.LastSeq, "store_seq", m.s.LastSeq())
		return false
	}

	trees := make(map[uint32]*merkle.Tree, len(snap.Trees))
	ranges := make(map[uint32]ring.VnodeRange, len(snap.Ranges))
	for _, vr := range snap.Ranges {
		entries, ok := snap.Trees[strconv.FormatUint(uint64(vr.End), 10)]
		if !ok {
			slog.Warn("antientropy: snapshot missing tree for vnode; rebuilding", "vnode", vr.End)
			return false
		}
		t := merkle.New()
		for key, hash := range entries {
			t.Update(key, hash)
		}
		trees[vr.End] = t
		ranges[vr.End] = vr
	}

	m.mu.Lock()
	m.trees = trees
	m.ranges = ranges
	m.order = append([]uint32(nil), snap.Order...)
	m.cursor = 0
	m.mu.Unlock()
	return true
}
