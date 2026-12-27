// Package metricstest builds a metrics.Metrics in which every family the node
// exports has at least one series. A family with labels shows its label names
// only once it has a series, so the golden-file and conformance tests need
// every one of them populated to compare the full set.
package metricstest

import (
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/metrics"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/sstable"
)

// Populated returns a new Metrics with every observer called at least once
// and every scrape-time source registered with fixed values.
func Populated() (*metrics.Metrics, error) {
	m, err := metrics.New()
	if err != nil {
		return nil, err
	}
	observeAll(m)
	if err := m.RegisterCluster(func() ring.RingStats {
		return ring.RingStats{TotalNodes: 3, TotalVNodes: 450, HealthyNodes: 2, SuspectNodes: 1, Variance: 0.25}
	}); err != nil {
		return nil, err
	}
	if err := m.RegisterBlockCache(func() sstable.CacheStats {
		return sstable.CacheStats{Hits: 3, Misses: 2, Bytes: 128, Entries: 1}
	}); err != nil {
		return nil, err
	}
	if err := m.RegisterTables(func() int { return 4 }); err != nil {
		return nil, err
	}
	pending := func() map[string]int { return map[string]int{"n2": 3} }
	lost := func() map[string]int { return map[string]int{"n3": 7} }
	if err := m.RegisterHints(pending, lost); err != nil {
		return nil, err
	}
	return m, nil
}

// observeAll calls every event method once.
func observeAll(m *metrics.Metrics) {
	m.HTTPRequest("GET", "/keys/", 200, 3*time.Millisecond)
	m.KeyLookup()
	m.VnodeSynced("repaired", 2)
	m.TombstonesPurged(1)
	m.WALAppended(64)
	m.WALFsynced(2, time.Millisecond)
	m.WALRotated()
	m.Flushed(4096, 10*time.Millisecond)
	m.Compacted(2, 1, 1, 20*time.Millisecond)
	m.CASFinished(api.CASCommitted)
	m.PaxosPhase(api.PaxosPhasePrepare, time.Millisecond)
	m.InFlightRoundFinished()
	m.PaxosVote(paxos.PhaseAccept, true)
	m.DatagramSent()
	m.DatagramReceived()
	m.DatagramDropped(gossip.DropAuth)
	m.MemberSuspected()
	m.SuspectDeclaredDead()
	m.Refuted()
}
