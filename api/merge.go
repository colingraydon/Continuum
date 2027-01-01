package api

import (
	"log/slog"

	"github.com/colingraydon/continuum/internal/store"
)

// entryToResponse converts a store entry to a NodeResponse, surfacing siblings
// when concurrent writes exist.
func entryToResponse(id, status string, entry store.Entry) NodeResponse {
	r := NodeResponse{ID: id, Status: status}
	switch len(entry.Siblings) {
	case 1:
		sib := entry.Siblings[0]
		r.Clocks = sib.Version.Clocks
		if sib.Deleted {
			r.Deleted = true
		} else {
			r.Value = sib.Value
		}
	default:
		for _, sib := range entry.Siblings {
			r.Siblings = append(r.Siblings, SiblingResponse{
				Value:   sib.Value,
				Clocks:  sib.Version.Clocks,
				Deleted: sib.Deleted,
			})
		}
	}
	return r
}

// localEntryResponse is entryToResponse for this node's own copy of key. A
// lone tombstone also carries its original write time (TombAt) for read
// repair.
func (h *Handler) localEntryResponse(key string, entry store.Entry) NodeResponse {
	r := entryToResponse(h.selfID, h.nodeStatus(h.selfID), entry)
	if r.Deleted {
		if at, ok, err := h.store.TombstoneAge(key); err == nil && ok {
			r.TombAt = at.UnixNano()
		}
	}
	return r
}

// mergeCandidate is an intermediate type used during sibling merging. tombAt
// is a lone tombstone's original write time, 0 when unknown.
type mergeCandidate struct {
	value   string
	clocks  map[string]uint64
	deleted bool
	tombAt  int64
}

func collectCandidates(responses []NodeResponse) []mergeCandidate {
	var all []mergeCandidate
	for _, r := range responses {
		if len(r.Siblings) > 0 {
			for _, s := range r.Siblings {
				all = append(all, mergeCandidate{s.Value, s.Clocks, s.Deleted, 0})
			}
		} else if r.Value != "" || r.Deleted {
			all = append(all, mergeCandidate{r.Value, r.Clocks, r.Deleted, r.TombAt})
		}
	}
	return all
}

func isCandidateDominated(i int, cv store.VectorClockVersion, all []mergeCandidate) bool {
	for j, other := range all {
		if i == j {
			continue
		}
		if cv.HappensBefore(store.VectorClockVersion{Clocks: other.clocks}) {
			return true
		}
	}
	return false
}

// duplicateIndex returns the index of the survivor with clock cv, or -1.
func duplicateIndex(cv store.VectorClockVersion, survivors []mergeCandidate) int {
	for i, s := range survivors {
		if cv.Equal(store.VectorClockVersion{Clocks: s.clocks}) {
			return i
		}
	}
	return -1
}

// olderTombAt returns the older of two tomb_at values, ignoring 0 (unknown).
func olderTombAt(a, b int64) int64 {
	if a == 0 || (b != 0 && b < a) {
		return b
	}
	return a
}

// mergeResponses merges sibling sets from multiple replica responses into the
// canonical set of surviving siblings. Entries dominated by a higher-clock
// sibling are dropped; genuinely concurrent entries are preserved. The caller
// interprets an all-tombstone set as deleted (404, see allDeleted) and
// multiple survivors otherwise as a conflict (siblings). Nil means no replica
// held the key.
func mergeResponses(responses []NodeResponse) []SiblingResponse {
	all := collectCandidates(responses)
	if len(all) == 0 {
		return nil
	}

	var survivors []mergeCandidate
	for i, c := range all {
		cv := store.VectorClockVersion{Clocks: c.clocks}
		if isCandidateDominated(i, cv, all) {
			continue
		}
		// The same tombstone from several replicas keeps the oldest age, so
		// repair never makes a copy younger than one that already exists.
		if d := duplicateIndex(cv, survivors); d >= 0 {
			survivors[d].tombAt = olderTombAt(survivors[d].tombAt, c.tombAt)
		} else {
			survivors = append(survivors, c)
		}
	}

	out := make([]SiblingResponse, len(survivors))
	for i, s := range survivors {
		out[i] = SiblingResponse{Value: s.value, Clocks: s.clocks, Deleted: s.deleted, TombAt: s.tombAt}
	}
	return out
}

// allDeleted reports whether survivors is non-empty and every survivor is a
// tombstone. Concurrent deletes leave several tombstone survivors, and the key
// is just as deleted as with one, so GET answers 404 and a scan skips it.
func allDeleted(survivors []SiblingResponse) bool {
	for _, s := range survivors {
		if !s.Deleted {
			return false
		}
	}
	return len(survivors) > 0
}

// staleReplicas returns a nodeID→address map for every response that is
// missing at least one surviving sibling. A replica is stale if its sibling
// set is a proper subset of the survivors (matched by equal clocks).
func staleReplicas(responses []NodeResponse, survivors []SiblingResponse, addrByID map[string]string) map[string]string {
	stale := make(map[string]string)
	for _, r := range responses {
		if !responseHasAllSurvivors(r, survivors) {
			if addr, ok := addrByID[r.ID]; ok {
				stale[r.ID] = addr
			}
		}
	}
	return stale
}

func responseHasAllSurvivors(r NodeResponse, survivors []SiblingResponse) bool {
	for _, s := range survivors {
		sv := store.VectorClockVersion{Clocks: s.Clocks}
		found := false
		if len(r.Siblings) > 0 {
			for _, rs := range r.Siblings {
				if sv.Equal(store.VectorClockVersion{Clocks: rs.Clocks}) {
					found = true
					break
				}
			}
		} else {
			found = sv.Equal(store.VectorClockVersion{Clocks: r.Clocks})
		}
		if !found {
			return false
		}
	}
	return true
}

func (h *Handler) repairSurvivor(key, nodeID, addr string, s SiblingResponse) {
	v := store.VectorClockVersion{Clocks: s.Clocks}
	if nodeID == h.selfID {
		var err error
		if s.Deleted {
			err = h.store.DeleteWithAge(key, v, tombTime(s.TombAt))
		} else {
			err = h.store.Put(key, s.Value, v)
		}
		if err != nil {
			slog.Error("read repair: local store failed", "node", nodeID, "key", key, "err", err)
		}
		return
	}
	var err error
	dc := h.ring.NodeDC(nodeID)
	if s.Deleted {
		err = h.replicateDeleteToSync(addr, dc, key, s.Clocks, s.TombAt)
	} else {
		err = h.replicateToSync(addr, dc, key, s.Value, s.Clocks)
	}
	if err != nil {
		slog.Warn("read repair: repair failed", "node", nodeID, "key", key, "err", err)
	}
}

// repairReplicas pushes all surviving siblings to each stale replica. For the
// coordinator itself the write goes directly to the local store; for remote
// nodes it uses the existing replica HTTP path. Failures are logged; anti-
// entropy covers any keys that could not be repaired.
func (h *Handler) repairReplicas(key string, survivors []SiblingResponse, stale map[string]string) {
	for nodeID, addr := range stale {
		for _, s := range survivors {
			h.repairSurvivor(key, nodeID, addr, s)
		}
	}
}
