package store

import (
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/wal"
)

// TestDeleteWithAge covers which incoming ages replace the local tombstone's.
// The local tombstone is written by Delete (age ≈ now) unless prior says
// otherwise; want reports whether the stored age should end up equal to at.
func TestDeleteWithAge(t *testing.T) {
	v1 := newTestVC(map[string]uint64{"a": 1})
	v2 := newTestVC(map[string]uint64{"a": 2})
	old := time.Now().Add(-48 * time.Hour)
	cases := []struct {
		name  string
		prior func(s *Store) // state before DeleteWithAge
		v     VectorClockVersion
		at    time.Time
		want  bool
	}{
		{"absent key takes the incoming age", nil, v1, old, true},
		{"same tombstone, younger local age", func(s *Store) { _ = s.Delete("k", v1) }, v1, old, true},
		{"zero age keeps local time", nil, v1, time.Time{}, false},
		{"future age ignored", nil, v1, time.Now().Add(time.Hour), false},
		{"newer local tombstone kept", func(s *Store) { _ = s.Delete("k", v2) }, v1, old, false},
		{"older local age kept", func(s *Store) {
			_ = s.Delete("k", v1)
			s.SetTombstoneAge("k", old.Add(-time.Hour))
		}, v1, old, false},
		{"live value wins", func(s *Store) { _ = s.Put("k", "x", v2) }, v1, old, false},
		{"concurrent value leaves no lone tombstone", func(s *Store) {
			_ = s.Put("k", "x", newTestVC(map[string]uint64{"b": 1}))
		}, v1, old, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			if tc.prior != nil {
				tc.prior(s)
			}
			if err := s.DeleteWithAge("k", tc.v, tc.at); err != nil {
				t.Fatalf("DeleteWithAge: %v", err)
			}
			got, ok, err := s.TombstoneAge("k")
			if err != nil {
				t.Fatalf("TombstoneAge: %v", err)
			}
			if same := ok && got.Equal(tc.at); same != tc.want {
				t.Errorf("age = %v (ok=%v), incoming %v: adopted=%v, want %v", got, ok, tc.at, same, tc.want)
			}
		})
	}
}

// TestTombstoneAgeFromTable reads the age back once the tombstone is flushed,
// and reports nothing for live, evicted or missing keys.
func TestTombstoneAgeFromTable(t *testing.T) {
	s, _, _ := newFlushStore(t, 0)
	old := time.Now().Add(-48 * time.Hour).Truncate(time.Nanosecond)
	_ = s.DeleteWithAge("dead", newTestVC(map[string]uint64{"a": 1}), old)
	_ = s.Put("live", "v", newTestVC(map[string]uint64{"a": 1}))
	_ = s.Put("gone", "v", newTestVC(map[string]uint64{"a": 1}))
	if err := s.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	_ = s.Evict("gone")

	if got, ok, err := s.TombstoneAge("dead"); err != nil || !ok || got.UnixNano() != old.UnixNano() {
		t.Errorf("dead: age %v ok=%v err=%v, want %v", got, ok, err, old)
	}
	for _, key := range []string{"live", "gone", "missing"} {
		if _, ok, err := s.TombstoneAge(key); err != nil || ok {
			t.Errorf("%s: ok=%v err=%v, want no age", key, ok, err)
		}
	}
}

// TestDeleteWithAge_SurvivesFlush applies DeleteWithAge on a store that
// flushes after every write. The incoming age must be part of the write
// itself: set afterwards, it misses the tombstone once the memtable is
// frozen, and the tombstone keeps a fresh GC window (#228).
func TestDeleteWithAge_SurvivesFlush(t *testing.T) {
	s, _, _ := newFlushStore(t, 1)
	old := time.Now().Add(-23 * time.Hour)
	if err := s.DeleteWithAge("k", newTestVC(map[string]uint64{"a": 1}), old); err != nil {
		t.Fatalf("DeleteWithAge: %v", err)
	}
	got, ok, err := s.TombstoneAge("k")
	if err != nil || !ok || !got.Equal(old) {
		t.Fatalf("age = %v (ok=%v, err=%v), want %v", got, ok, err, old)
	}
}

// TestDeleteWithAge_ReplayKeepsAge checks that the WAL record carries the
// adopted age, so a restart does not restart the tombstone's GC window.
func TestDeleteWithAge_ReplayKeepsAge(t *testing.T) {
	dir := t.TempDir()
	s := New()
	w := openTestWAL(t, dir)
	s.SetWAL(w)
	old := time.Now().Add(-23 * time.Hour)
	if err := s.DeleteWithAge("k", newTestVC(map[string]uint64{"a": 1}), old); err != nil {
		t.Fatalf("DeleteWithAge: %v", err)
	}
	_ = w.Close()

	s2 := New()
	r, err := wal.NewReader(dir)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer func() { _ = r.Close() }()
	if _, err := s2.Replay(r, 0); err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if got, ok, err := s2.TombstoneAge("k"); err != nil || !ok || !got.Equal(old) {
		t.Fatalf("replayed age = %v (ok=%v, err=%v), want %v", got, ok, err, old)
	}
}
