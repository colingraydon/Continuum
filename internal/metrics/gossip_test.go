package metrics

import "testing"

func TestGossipEvents(t *testing.T) {
	m := mustNew(t)

	m.DatagramSent()
	m.DatagramSent()
	m.DatagramReceived()
	m.DatagramDropped("auth")
	m.DatagramDropped("bogus") // unknown reasons are ignored, not new series
	m.MemberSuspected()
	m.SuspectDeclaredDead()
	m.Refuted()

	assertSamples(t, m, map[string]float64{
		"continuum_gossip_datagrams_sent_total":                    2,
		"continuum_gossip_datagrams_received_total":                1,
		`continuum_gossip_datagrams_dropped_total{reason="auth"}`:  1,
		`continuum_gossip_datagrams_dropped_total{reason="parse"}`: 0,
		"continuum_gossip_suspicions_total":                        1,
		"continuum_gossip_suspect_to_dead_total":                   1,
		"continuum_gossip_refutations_total":                       1,
	})
	if n := seriesCount(scrape(t, m), "continuum_gossip_datagrams_dropped_total"); n != 4 {
		t.Errorf("drop series = %d, want 4", n)
	}
}
