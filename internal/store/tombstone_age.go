package store

import (
	"fmt"
	"time"
)

// TombstoneAge returns the wall time recorded for key's tombstone. ok is false
// unless key's visible entry is a lone tombstone with a recorded age. Like
// Get, it may read from disk when the key lives only in a table.
//
// Anti-entropy sends this age with the tombstone, so a replica that pulls a
// tombstone back after purging its own copy keeps the original GC clock
// instead of starting a fresh one.
func (s *Store) TombstoneAge(key string) (age time.Time, ok bool, err error) {
	s.mu.RLock()
	if v, found := s.mem.get(key); found {
		s.mu.RUnlock()
		return memTombstoneAge(v)
	}
	if f := s.frozen; f != nil {
		if v, found := f.get(key); found {
			s.mu.RUnlock()
			return memTombstoneAge(v)
		}
	}
	tables := s.tables
	// Same reader guard as Get: compaction cannot close a captured reader.
	s.tablesRW.RLock()
	s.mu.RUnlock()
	defer s.tablesRW.RUnlock()
	return tableTombstoneAge(tables, key)
}

// DeleteWithAge is Delete for a tombstone that already exists elsewhere and
// carries the time it was first written (at). A lone local tombstone at
// exactly version v takes the older of its own age and at. A zero at, or one
// newer than the local age, changes nothing, so a peer that omits the age gets
// plain Delete behavior.
//
// The age is part of the write: it goes into the memtable and the WAL record
// together with the tombstone, so a concurrent reader or a flush never sees a
// fresh age first (#228). When the tombstone was already here, only an
// in-memory copy has its age lowered; a WAL replay of that key keeps the
// original record's time, which only delays GC and never purges early.
func (s *Store) DeleteWithAge(key string, v VectorClockVersion, at time.Time) error {
	return s.deleteAt(key, v, at)
}

// adoptedTombstoneAge is the age for a freshly merged entry: at when merged is
// a lone tombstone at exactly v and at is before now, otherwise now.
func adoptedTombstoneAge(merged Entry, v VectorClockVersion, at, now time.Time) time.Time {
	if at.IsZero() || !at.Before(now) {
		return now
	}
	if !loneTombstone(merged) || !merged.Siblings[0].Version.Equal(v) {
		return now
	}
	return at
}

// lowerTombstoneAgeLocked gives the memtable's lone tombstone at v the age at
// when at is older. It covers a DeleteWithAge whose tombstone was already
// here, so mergeSibling made no change. The caller holds s.mu.
func (s *Store) lowerTombstoneAgeLocked(key string, v VectorClockVersion, at time.Time) {
	if at.IsZero() {
		return
	}
	cur, ok := s.mem.get(key)
	if !ok || cur.evicted || cur.age.IsZero() || !at.Before(cur.age) {
		return
	}
	if !loneTombstone(cur.entry) || !cur.entry.Siblings[0].Version.Equal(v) {
		return
	}
	s.mem.setAge(key, at)
}

// loneTombstone reports whether e is a single tombstone sibling, the only
// shape whose age is tracked.
func loneTombstone(e Entry) bool {
	return len(e.Siblings) == 1 && e.Siblings[0].Deleted
}

func memTombstoneAge(v memValue) (time.Time, bool, error) {
	if v.evicted || v.age.IsZero() || !loneTombstone(v.entry) {
		return time.Time{}, false, nil
	}
	return v.age, true, nil
}

// tableTombstoneAge returns the tombstone age of key's newest table copy.
func tableTombstoneAge(tables []liveTable, key string) (time.Time, bool, error) {
	kb := []byte(key)
	for _, t := range tables {
		val, found, err := t.r.Get(kb)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("store: table lookup %q: %w", key, err)
		}
		if !found {
			continue
		}
		e, evicted, at, hasTomb, err := decodeTableEntryFull(val)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("store: decode table entry %q: %w", key, err)
		}
		if evicted || !hasTomb || !loneTombstone(e) {
			return time.Time{}, false, nil
		}
		return at, true, nil
	}
	return time.Time{}, false, nil
}
