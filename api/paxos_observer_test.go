package api

import (
	"net/http"
	"reflect"
	"testing"

	"github.com/colingraydon/continuum/internal/paxos"
)

// newObservedCASHandler is a self-only handler reporting to a fresh
// recordingObserver.
func newObservedCASHandler(t *testing.T) (*Handler, *recordingObserver) {
	t.Helper()
	h := newSelfOnlyHandler(t)
	obs := &recordingObserver{}
	h.observer = obs
	return h, obs
}

func TestCAS_ReportsCommitAndPhases(t *testing.T) {
	h, obs := newObservedCASHandler(t)

	if w := doPut(h, "/keys/k?cas=true", `{"value":"v"}`); w.Code != http.StatusNoContent {
		t.Fatalf("CAS: %d", w.Code)
	}

	want := map[string]int{PaxosPhasePrepare: 1, PaxosPhasePropose: 1, PaxosPhaseCommit: 1}
	if !reflect.DeepEqual(obs.outcomes, []string{CASCommitted}) || !reflect.DeepEqual(obs.phases, want) {
		t.Errorf("outcomes=%v phases=%v, want [committed] and %v", obs.outcomes, obs.phases, want)
	}
}

func TestCAS_ReportsTerminalOutcomes(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, h *Handler)
		want  string
		code  int
	}{
		{"precondition failed", func(t *testing.T, h *Handler) {
			if w := doPut(h, "/keys/k?cas=true", `{"value":"first"}`); w.Code != http.StatusNoContent {
				t.Fatalf("seed CAS: %d", w.Code)
			}
		}, CASPreconditionFailed, http.StatusPreconditionFailed},
		{"unavailable", func(_ *testing.T, h *Handler) {
			h.memberList.Add("dead1", "127.0.0.1:1")
			h.memberList.Add("dead2", "127.0.0.1:1")
		}, CASUnavailable, http.StatusServiceUnavailable},
		{"contended", func(t *testing.T, h *Handler) {
			rejections := -100 // the peer rejects every prepare
			peer := &contendingPeer{higher: paxos.Ballot{Counter: 1 << 62, Node: "z"}, rejectFirst: &rejections}
			h.memberList.Add("peer", peer.server(t).Listener.Addr().String())
		}, CASContended, http.StatusServiceUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, obs := newObservedCASHandler(t)
			tc.setup(t, h)
			obs.outcomes = nil

			if w := doPut(h, "/keys/k?cas=true", `{"value":"v"}`); w.Code != tc.code {
				t.Fatalf("CAS: %d, want %d", w.Code, tc.code)
			}

			if !reflect.DeepEqual(obs.outcomes, []string{tc.want}) {
				t.Errorf("outcomes = %v, want [%s]", obs.outcomes, tc.want)
			}
		})
	}
}

func TestCAS_ReportsFinishedInFlightRound(t *testing.T) {
	// Another coordinator's accepted but uncommitted write is on the only
	// acceptor, so this CAS must finish it first and then ask for a retry.
	h, obs := newObservedCASHandler(t)
	rival := paxos.Mutation{Key: "k", Value: "rival", Clocks: map[string]uint64{"other": 1}, Ballot: paxos.Ballot{Counter: 1, Node: "other"}}
	if _, err := h.acceptor.Accept(rival); err != nil {
		t.Fatal(err)
	}

	if w := doPut(h, "/keys/k?cas=true", `{"value":"v"}`); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("CAS: %d, want 503", w.Code)
	}

	if obs.finished != 1 || !reflect.DeepEqual(obs.outcomes, []string{CASInFlight}) {
		t.Errorf("finished=%d outcomes=%v, want 1 and [in_flight]", obs.finished, obs.outcomes)
	}
}
