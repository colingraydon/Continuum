package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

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

	for _, c := range []struct {
		name string
		got  prometheus.Counter
		want float64
	}{
		{"sent", m.gossipSent, 2},
		{"received", m.gossipReceived, 1},
		{"auth drops", m.gossipDropped["auth"], 1},
		{"parse drops", m.gossipDropped["parse"], 0},
		{"suspected", m.gossipSuspected, 1},
		{"suspect to dead", m.gossipDied, 1},
		{"refuted", m.gossipRefuted, 1},
	} {
		if got := testutil.ToFloat64(c.got); got != c.want {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}
	n, err := testutil.GatherAndCount(m.reg, "continuum_gossip_datagrams_dropped_total")
	if err != nil || n != 4 {
		t.Errorf("drop series = %d (%v), want 4", n, err)
	}
}
