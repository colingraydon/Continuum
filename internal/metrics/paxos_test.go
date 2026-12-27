package metrics

import (
	"testing"
	"time"
)

func TestPaxosEvents(t *testing.T) {
	m := mustNew(t)

	m.CASFinished("committed")
	m.CASFinished("committed")
	m.CASFinished("contended")
	m.CASFinished("bogus") // unknown outcomes are ignored, not new series
	m.PaxosPhase("prepare", 2*time.Millisecond)
	m.PaxosPhase("bogus", time.Millisecond)
	m.InFlightRoundFinished()
	m.PaxosVote("accept", false)
	m.PaxosVote("accept", true)
	m.PaxosVote("accept", true)
	m.PaxosVote("bogus", true)

	assertSamples(t, m, map[string]float64{
		`continuum_paxos_cas_requests_total{outcome="committed"}`:                2,
		`continuum_paxos_cas_requests_total{outcome="contended"}`:                1,
		"continuum_paxos_inflight_rounds_finished_total":                         1,
		`continuum_paxos_acceptor_votes_total{phase="accept",result="granted"}`:  2,
		`continuum_paxos_acceptor_votes_total{phase="accept",result="rejected"}`: 1,
		`continuum_paxos_acceptor_votes_total{phase="prepare",result="granted"}`: 0,
		`continuum_paxos_phase_duration_seconds_count{phase="prepare"}`:          1,
		`continuum_paxos_phase_duration_seconds_sum{phase="prepare"}`:            0.002,
		`continuum_paxos_phase_duration_seconds_count{phase="commit"}`:           0,
	})
	// Every fixed outcome is exported from the start, so rate() works before
	// the first event; the unknown one added nothing.
	body := scrape(t, m)
	if n := seriesCount(body, "continuum_paxos_cas_requests_total"); n != 5 {
		t.Errorf("cas series = %d, want 5", n)
	}
	if n := seriesCount(body, "continuum_paxos_phase_duration_seconds_count"); n != 3 {
		t.Errorf("phase series = %d, want 3", n)
	}
}
