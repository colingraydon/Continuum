package api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/colingraydon/continuum/internal/hintstore"
	"github.com/colingraydon/continuum/internal/store"
)

// tombAge is how old the seeded tombstones are: close to the 24h GC window, so
// a reset to "now" is easy to tell apart.
const tombAge = 23 * time.Hour

// assertTombAge fails unless h holds a lone tombstone for key whose age is
// within a second of want. A reset age (the bug in #204) is ~23h off.
func assertTombAge(t *testing.T, h *Handler, key string, want time.Time) {
	t.Helper()
	got, ok, err := h.store.TombstoneAge(key)
	if err != nil || !ok {
		t.Fatalf("%s: no tombstone age for %q (ok=%v, err=%v)", h.selfID, key, ok, err)
	}
	if d := got.Sub(want); d > time.Second || d < -time.Second {
		t.Fatalf("%s: tombstone age = %v, want %v (off by %v)", h.selfID, got, want, d)
	}
}

// TestReadRepair_KeepsTombstoneAge covers both read repair paths: a remote
// replica repaired over HTTP, and the coordinator's own store repaired from a
// replica's read. One node holds a tombstone written 23h ago; the other has
// already purged it. The quorum read must copy the tombstone with its age, or
// the purged node restarts its 24h window and the two can pass the tombstone
// back and forth (#204).
//
// Both stores flush after every write, so the repaired tombstone leaves the
// memtable inside the same call that writes it. An age applied after the
// write instead of with it then never lands, whichever replica answers
// first (#228).
func TestReadRepair_KeepsTombstoneAge(t *testing.T) {
	for _, holder := range []string{"coordinator", "replica"} {
		t.Run(holder+" holds the tombstone", func(t *testing.T) {
			h := newTestHandler(t, withQuorum(2, 1, 2), withStore(newFlushEveryWriteStore(t)))
			srv, peer := startTestNode(t, withSelf("peer"), withQuorum(2, 1, 2), withoutRingWiring(),
				withStore(newFlushEveryWriteStore(t)))
			h.memberList.Add("self", "localhost:1")
			h.memberList.Add("peer", strings.TrimPrefix(srv.URL, "http://"))

			src, dst := h, peer
			if holder == "replica" {
				src, dst = peer, h
			}
			at := time.Now().Add(-tombAge)
			if err := src.store.DeleteWithAge("k", store.VectorClockVersion{Clocks: map[string]uint64{"self": 2}}, at); err != nil {
				t.Fatalf("seed: %v", err)
			}

			w := httptest.NewRecorder()
			h.GetNode(w, httptest.NewRequest(http.MethodGet, "/keys/k", nil))
			if w.Code != http.StatusNotFound {
				t.Fatalf("GET = %d, want 404 for a tombstone", w.Code)
			}
			waitForKey(t, dst, "k")
			assertTombAge(t, dst, "k", at)
		})
	}
}

// newFlushEveryWriteStore returns a store that freezes and flushes its
// memtable after every write.
func newFlushEveryWriteStore(t *testing.T) *store.Store {
	t.Helper()
	s := store.New()
	s.SetFlushPolicy(t.TempDir(), 1)
	t.Cleanup(func() { _ = s.CloseTables() })
	return s
}

// waitForKey waits for the asynchronous read repair to reach h's store.
func waitForKey(t *testing.T, h *Handler, key string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok, _ := h.store.Get(key); ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("%s: read repair never wrote %q", h.selfID, key)
}

// TestDeliverHints_DeleteKeepsTombstoneAge checks that replaying a delete
// hint gives the target's tombstone the time the delete was buffered, not
// the time of the replay (#204). A hint buffered long ago must not restart
// the 24h window.
func TestDeliverHints_DeleteKeepsTombstoneAge(t *testing.T) {
	srv, target := startTestNode(t, withSelf("target"), withQuorum(1, 1, 1), withoutRingWiring())
	hs := hintstore.New(100, 48*time.Hour)
	h := newTestHandler(t, withHints(hs))
	h.memberList.Add("target", strings.TrimPrefix(srv.URL, "http://"))

	at := time.Now().Add(-tombAge)
	hs.Store("target", hintstore.Hint{Key: "k", Deleted: true, Clocks: map[string]uint64{"self": 1}, At: at})
	h.DeliverPendingHints()

	assertTombAge(t, target, "k", at)
}

// TestReplicaDelete_AppliesTombAt checks the replica side of the wire: a
// replica DELETE that carries tomb_at stores the tombstone with that age, and
// one without it ages from now, as before.
func TestReplicaDelete_AppliesTombAt(t *testing.T) {
	h := newTestHandler(t)
	at := time.Now().Add(-tombAge)
	for key, body := range map[string]string{
		"old": `{"clocks":{"a":1},"tomb_at":` + strconv.FormatInt(at.UnixNano(), 10) + `}`,
		"new": `{"clocks":{"a":1}}`,
	} {
		req := httptest.NewRequest(http.MethodDelete, "/keys/"+key, strings.NewReader(body))
		req.Header.Set(headerXProxiedFrom, "coord")
		w := httptest.NewRecorder()
		h.DeleteKey(w, req)
		if w.Code != http.StatusNoContent {
			t.Fatalf("replica DELETE %s = %d, want 204", key, w.Code)
		}
	}
	assertTombAge(t, h, "old", at)
	assertTombAge(t, h, "new", time.Now())
}

// TestMergeResponses_KeepsOldestTombAt checks that the same tombstone read
// from several replicas keeps the oldest known age, whatever the reply order,
// so repair never hands out a younger copy than one that exists.
func TestMergeResponses_KeepsOldestTombAt(t *testing.T) {
	clocks := map[string]uint64{"a": 1}
	for _, ages := range [][]int64{{0, 200, 100}, {100, 0, 200}, {200, 100, 0}} {
		var responses []NodeResponse
		for _, at := range ages {
			responses = append(responses, NodeResponse{Deleted: true, Clocks: clocks, TombAt: at})
		}
		survivors := mergeResponses(responses)
		if len(survivors) != 1 || survivors[0].TombAt != 100 {
			t.Errorf("ages %v: survivors = %+v, want one tombstone with TombAt 100", ages, survivors)
		}
	}
}
