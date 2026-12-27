package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestPaxosEvents(t *testing.T) {
	m := mustNew(t)

	m.CASFinished("committed")
	m.CASFinished("committed")
	m.CASFinished("contended")
	m.CASFinished("bogus") // unknown outcomes are ignored, not new series
	m.PaxosPhase("prepare", 2*time.Millisecond)
	m.InFlightRoundFinished()
	m.PaxosVote("accept", false)
	m.PaxosVote("accept", true)
	m.PaxosVote("accept", true)

	for _, c := range []struct {
		name string
		got  prometheus.Counter
		want float64
	}{
		{"committed", m.casOutcomes["committed"], 2},
		{"contended", m.casOutcomes["contended"], 1},
		{"in-flight finished", m.paxosInFlight, 1},
		{"accept granted", m.paxosVotes["accept"][1], 2},
		{"accept rejected", m.paxosVotes["accept"][0], 1},
	} {
		if got := testutil.ToFloat64(c.got); got != c.want {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
	// Every fixed outcome is exported from the start, so rate() works before
	// the first event; the unknown one added nothing.
	n, err := testutil.GatherAndCount(m.reg, "continuum_paxos_cas_requests_total")
	if err != nil || n != 5 {
		t.Errorf("cas series = %d (%v), want 5", n, err)
	}
	assertHistogram(t, m.paxosPhases["prepare"].(prometheus.Histogram), 1, 0.002)
}
