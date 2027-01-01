// Package metrics is the node's metrics registry and its GET /metrics
// endpoint, which serves the Prometheus text format. Every other package
// reports through a small observer interface it declares itself (for example
// api.Observer) or exposes plain stats functions, and only this package knows
// how they become series. It uses only the standard library: the registry,
// the Go runtime and process collectors and the text encoder are in this
// package, and the series match what client_golang exported before (see
// testdata/families.golden). Each node owns its registry, so two nodes in one
// test process each get their own series instead of sharing them or failing
// on a duplicate registration.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/sstable"
)

// Metrics owns a node's registry and its event-driven series. It implements
// api.Observer.
type Metrics struct {
	reg *registry
	// http holds one child per (method, route, status), which also points at
	// the (method, route) duration histogram, so a request is one lookup.
	http            *vec[httpKey, httpSeries]
	httpDuration    *vec[routeKey, histogram]
	ringKeyLookups  *counter
	aeVnodeSyncs    *vec[string, counter]
	aeKeysPushed    *counter
	aeTombstonesGCd *counter
	walAppends      *counter
	walBytes        *counter
	walFsync        *histogram
	walBatch        *histogram
	walRotations    *counter
	flushDuration   *histogram
	flushBytes      *counter
	compDuration    *histogram
	compTablesIn    *counter
	compTablesOut   *counter
	compTombstones  *counter
	// The paxos and gossip series have fixed label sets, so their children
	// are created up front: every series is exported from startup at zero,
	// and an unknown value adds no series.
	casOutcomes     map[string]*counter
	paxosPhases     map[string]*histogram
	paxosVotes      map[string][2]*counter // [rejected, granted]
	paxosInFlight   *counter
	gossipSent      *counter
	gossipReceived  *counter
	gossipDropped   map[string]*counter // by fixed drop reason
	gossipSuspected *counter
	gossipDied      *counter
	gossipRefuted   *counter
}

type httpKey struct {
	method, route string
	status        int
}

type routeKey struct{ method, route string }

type httpSeries struct {
	requests counter
	duration *histogram
}

// storageWorkBuckets spans flush and compaction times: 1ms to ~16s.
var storageWorkBuckets = exponentialBuckets(0.001, 2, 15)

// New returns Metrics on a fresh registry that also carries the Go runtime
// and process collectors.
func New() (*Metrics, error) {
	m := &Metrics{
		reg: newRegistry(),
		httpDuration: newVec([]string{"method", "path"},
			func(k routeKey) []string { return []string{k.method, k.route} },
			newHistogramFunc[routeKey](defBuckets)),
		ringKeyLookups:  new(counter),
		aeVnodeSyncs:    newVec([]string{"result"}, stringKey, newCounter[string]),
		aeKeysPushed:    new(counter),
		aeTombstonesGCd: new(counter),
		walAppends:      new(counter),
		walBytes:        new(counter),
		walFsync:        newHistogram(exponentialBuckets(0.0001, 2, 15)), // 100us to ~1.6s
		walBatch:        newHistogram(exponentialBuckets(1, 2, 10)),      // 1 to 512
		walRotations:    new(counter),
		flushDuration:   newHistogram(storageWorkBuckets),
		flushBytes:      new(counter),
		compDuration:    newHistogram(storageWorkBuckets),
		compTablesIn:    new(counter),
		compTablesOut:   new(counter),
		compTombstones:  new(counter),
	}
	m.http = newVec([]string{"method", "path", "status"},
		func(k httpKey) []string { return []string{k.method, k.route, strconv.Itoa(k.status)} },
		func(k httpKey) *httpSeries {
			return &httpSeries{duration: m.httpDuration.with(routeKey{k.method, k.route})}
		})
	cs := []collector{
		goCollector(),
		newProcessCollector(),
		counterVecFamily(desc{"continuum_http_requests_total", "Total number of HTTP requests by method, path, and status code"},
			m.http, func(s *httpSeries) *counter { return &s.requests }),
		histogramVecFamily(desc{"continuum_http_request_duration_seconds", "HTTP request latency by method and path"}, m.httpDuration),
		counterFamily(desc{"continuum_ring_key_lookups_total", "Total number of key lookups performed"}, m.ringKeyLookups),
		counterVecFamily(desc{"continuum_antientropy_vnode_syncs_total", "Anti-entropy vnode comparisons with a replica, by result (in_sync, repaired, failed)"},
			m.aeVnodeSyncs, self[counter]),
		counterFamily(desc{"continuum_antientropy_keys_pushed_total", "Entries anti-entropy sent to replicas while repairing divergent vnodes"}, m.aeKeysPushed),
		counterFamily(desc{"continuum_antientropy_tombstones_purged_total", "Tombstones removed by anti-entropy GC after the tombstone GC window"}, m.aeTombstonesGCd),
		counterFamily(desc{"continuum_wal_appends_total", "Records appended to the store's write-ahead log"}, m.walAppends),
		counterFamily(desc{"continuum_wal_append_bytes_total", "Bytes appended to the store's write-ahead log, frame headers included"}, m.walBytes),
		histogramFamily(desc{"continuum_wal_fsync_duration_seconds", "Latency of each fsync of the store's write-ahead log; the count is the number of fsyncs"}, m.walFsync),
		histogramFamily(desc{"continuum_wal_group_commit_records", "Records made durable by each fsync of the store's write-ahead log (group-commit batch size)"}, m.walBatch),
		counterFamily(desc{"continuum_wal_segment_rotations_total", "Segments the store's write-ahead log closed and replaced with a new one"}, m.walRotations),
		histogramFamily(desc{"continuum_flush_duration_seconds", "Time to write each memtable flush to an SSTable and install it; the count is the number of flushes"}, m.flushDuration),
		counterFamily(desc{"continuum_flush_bytes_total", "Bytes of SSTable written by memtable flushes"}, m.flushBytes),
		histogramFamily(desc{"continuum_compaction_duration_seconds", "Time for each finished compaction round; the count is the number of rounds"}, m.compDuration),
		counterFamily(desc{"continuum_compaction_tables_in_total", "SSTables merged away by compaction"}, m.compTablesIn),
		counterFamily(desc{"continuum_compaction_tables_out_total", "SSTables written by compaction"}, m.compTablesOut),
		counterFamily(desc{"continuum_compaction_tombstones_dropped_total", "Aged tombstones compaction removed at the bottom of the LSM"}, m.compTombstones),
	}
	cs = append(cs, m.newPaxosSeries()...)
	cs = append(cs, m.newGossipSeries()...)
	if err := m.reg.registerAll(cs...); err != nil {
		return nil, err
	}
	return m, nil
}

// HTTPRequest records one served request. method and route must already be
// bounded (see api's metricMethod and metricPath): they become labels.
func (m *Metrics) HTTPRequest(method, route string, status int, elapsed time.Duration) {
	s := m.http.with(httpKey{method, route, status})
	s.requests.inc()
	s.duration.observeDuration(elapsed)
}

// KeyLookup records one coordinator replica-set lookup for a key read.
func (m *Metrics) KeyLookup() { m.ringKeyLookups.inc() }

// VnodeSynced records one anti-entropy vnode comparison. It implements
// antientropy.Observer.
func (m *Metrics) VnodeSynced(result string, keysPushed int) {
	m.aeVnodeSyncs.with(result).inc()
	m.aeKeysPushed.add(int64(keysPushed))
}

// TombstonesPurged records one anti-entropy GC pass. It implements
// antientropy.Observer.
func (m *Metrics) TombstonesPurged(n int) { m.aeTombstonesGCd.add(int64(n)) }

// WALAppended records one WAL record. It implements wal.Observer.
func (m *Metrics) WALAppended(frameBytes int) {
	m.walAppends.inc()
	m.walBytes.add(int64(frameBytes))
}

// WALFsynced records one WAL fsync and the records it covered. It implements
// wal.Observer.
func (m *Metrics) WALFsynced(records int, elapsed time.Duration) {
	m.walFsync.observeDuration(elapsed)
	m.walBatch.observe(float64(records))
}

// WALRotated records one WAL segment rotation. It implements wal.Observer.
func (m *Metrics) WALRotated() { m.walRotations.inc() }

// newPaxosSeries builds the paxos series, fills m's child maps, and returns
// the collectors to register.
func (m *Metrics) newPaxosSeries() []collector {
	cas := newVec([]string{"outcome"}, stringKey, newCounter[string])
	phases := newVec([]string{"phase"}, stringKey, newHistogramFunc[string](defBuckets))
	votes := newVec([]string{"phase", "result"}, func(k [2]string) []string { return k[:] }, newCounter[[2]string])
	m.paxosInFlight = new(counter)

	m.casOutcomes = map[string]*counter{}
	for _, o := range []string{api.CASCommitted, api.CASPreconditionFailed, api.CASUnavailable, api.CASContended, api.CASInFlight} {
		m.casOutcomes[o] = cas.with(o)
	}
	m.paxosPhases = map[string]*histogram{}
	for _, p := range []string{api.PaxosPhasePrepare, api.PaxosPhasePropose, api.PaxosPhaseCommit} {
		m.paxosPhases[p] = phases.with(p)
	}
	m.paxosVotes = map[string][2]*counter{}
	for _, p := range []string{paxos.PhasePrepare, paxos.PhaseAccept} {
		m.paxosVotes[p] = [2]*counter{votes.with([2]string{p, "rejected"}), votes.with([2]string{p, "granted"})}
	}
	return []collector{
		counterVecFamily(desc{"continuum_paxos_cas_requests_total", "Conditional writes coordinated by this node, by outcome (committed, precondition_failed, unavailable, contended, in_flight)"},
			cas, self[counter]),
		histogramVecFamily(desc{"continuum_paxos_phase_duration_seconds", "Time for a coordinator paxos phase to reach a majority or hear from every replica, by phase (prepare, propose, commit)"},
			phases),
		counterVecFamily(desc{"continuum_paxos_acceptor_votes_total", "Prepares and accepts this node's acceptor answered, by phase (prepare, accept) and result (granted, rejected)"},
			votes, self[counter]),
		counterFamily(desc{"continuum_paxos_inflight_rounds_finished_total", "Rounds this node committed on behalf of another coordinator's accepted but unfinished write"}, m.paxosInFlight),
	}
}

// CASFinished records one conditional write's outcome. It implements
// api.Observer.
func (m *Metrics) CASFinished(outcome string) {
	if c, ok := m.casOutcomes[outcome]; ok {
		c.inc()
	}
}

// PaxosPhase records one coordinator phase's latency. It implements
// api.Observer.
func (m *Metrics) PaxosPhase(phase string, elapsed time.Duration) {
	if h, ok := m.paxosPhases[phase]; ok {
		h.observeDuration(elapsed)
	}
}

// InFlightRoundFinished records one round finished for another coordinator.
// It implements api.Observer.
func (m *Metrics) InFlightRoundFinished() { m.paxosInFlight.inc() }

// PaxosVote records one acceptor vote. It implements paxos.Observer.
func (m *Metrics) PaxosVote(phase string, granted bool) {
	c, ok := m.paxosVotes[phase]
	if !ok {
		return
	}
	if granted {
		c[1].inc()
	} else {
		c[0].inc()
	}
}

// newGossipSeries builds the gossip series, fills m's fields, and returns
// the collectors to register.
func (m *Metrics) newGossipSeries() []collector {
	dropped := newVec([]string{"reason"}, stringKey, newCounter[string])
	m.gossipDropped = map[string]*counter{}
	for _, r := range []string{gossip.DropAuth, gossip.DropParse, gossip.DropTooLarge, gossip.DropQueueFull} {
		m.gossipDropped[r] = dropped.with(r)
	}
	cs := []collector{counterVecFamily(desc{"continuum_gossip_datagrams_dropped_total", "Received gossip datagrams discarded, by reason (auth, parse, too_large, queue_full)"},
		dropped, self[counter])}
	for _, c := range []struct {
		dst  **counter
		name string
		help string
	}{
		{&m.gossipSent, "continuum_gossip_datagrams_sent_total", "Gossip datagrams written to the UDP socket"},
		{&m.gossipReceived, "continuum_gossip_datagrams_received_total", "Gossip datagrams read from the UDP socket, before authentication and decoding"},
		{&m.gossipSuspected, "continuum_gossip_suspicions_total", "Members this node's failure detector moved from alive to suspect"},
		{&m.gossipDied, "continuum_gossip_suspect_to_dead_total", "Members moved from suspect to dead on this node"},
		{&m.gossipRefuted, "continuum_gossip_refutations_total", "Times this node advanced its incarnation to refute gossip that it was suspect, dead, or on a stale epoch"},
	} {
		*c.dst = new(counter)
		cs = append(cs, counterFamily(desc{c.name, c.help}, *c.dst))
	}
	return cs
}

// DatagramSent records one gossip datagram sent. It implements
// gossip.Observer.
func (m *Metrics) DatagramSent() { m.gossipSent.inc() }

// DatagramReceived records one gossip datagram read. It implements
// gossip.Observer.
func (m *Metrics) DatagramReceived() { m.gossipReceived.inc() }

// DatagramDropped records one discarded gossip datagram. It implements
// gossip.Observer.
func (m *Metrics) DatagramDropped(reason string) {
	if c, ok := m.gossipDropped[reason]; ok {
		c.inc()
	}
}

// MemberSuspected records one alive-to-suspect transition. It implements
// gossip.Observer.
func (m *Metrics) MemberSuspected() { m.gossipSuspected.inc() }

// SuspectDeclaredDead records one suspect-to-dead transition. It implements
// gossip.Observer.
func (m *Metrics) SuspectDeclaredDead() { m.gossipDied.inc() }

// Refuted records one self-refutation. It implements gossip.Observer.
func (m *Metrics) Refuted() { m.gossipRefuted.inc() }

// Flushed records one memtable flush. It implements store.Observer.
func (m *Metrics) Flushed(tableBytes int64, elapsed time.Duration) {
	m.flushDuration.observeDuration(elapsed)
	m.flushBytes.add(tableBytes)
}

// Compacted records one compaction round. It implements store.Observer.
func (m *Metrics) Compacted(tablesIn, tablesOut, tombstonesDropped int, elapsed time.Duration) {
	m.compDuration.observeDuration(elapsed)
	m.compTablesIn.add(int64(tablesIn))
	m.compTablesOut.add(int64(tablesOut))
	m.compTombstones.add(int64(tombstonesDropped))
}

var (
	descNodes    = desc{"continuum_ring_node_count", "Current number of physical nodes in the ring"}
	descVNodes   = desc{"continuum_ring_vnode_count", "Current number of virtual nodes in the ring"}
	descVariance = desc{"continuum_ring_distribution_variance", "Current variance of key distribution across nodes"}
	descHealthy  = desc{"continuum_ring_healthy_nodes", "Current number of healthy nodes in the ring"}
	descSuspect  = desc{"continuum_ring_suspect_nodes", "Current number of suspect nodes in the ring"}
	descLeaving  = desc{"continuum_ring_leaving_nodes", "Current number of nodes in the ring that announced a graceful leave"}
	descDead     = desc{"continuum_ring_dead_nodes", "Current number of dead nodes in the ring"}
)

// RegisterCluster exposes ring size, membership health and key distribution,
// read from one stats snapshot per scrape. Reading at scrape keeps them
// current: they used to be set only inside GET /stats, so a node nobody
// polled reported stale health.
func (m *Metrics) RegisterCluster(stats func() ring.RingStats) error {
	return m.reg.register(snapshotCollector(
		[]desc{descNodes, descVNodes, descVariance, descHealthy, descSuspect, descLeaving, descDead},
		func() []scrapeValue {
			s := stats()
			return []scrapeValue{
				{descNodes, kindGauge, float64(s.TotalNodes)},
				{descVNodes, kindGauge, float64(s.TotalVNodes)},
				{descVariance, kindGauge, s.Variance},
				{descHealthy, kindGauge, float64(s.HealthyNodes)},
				{descSuspect, kindGauge, float64(s.SuspectNodes)},
				{descLeaving, kindGauge, float64(s.LeavingNodes)},
				{descDead, kindGauge, float64(s.DeadNodes)},
			}
		}))
}

var (
	descCacheHits    = desc{"continuum_block_cache_hits_total", "Total SSTable block cache hits"}
	descCacheMisses  = desc{"continuum_block_cache_misses_total", "Total SSTable block cache misses"}
	descCacheBytes   = desc{"continuum_block_cache_bytes", "Bytes of decompressed blocks currently held by the block cache, including per-entry overhead"}
	descCacheEntries = desc{"continuum_block_cache_entries", "Number of blocks currently held by the block cache"}
)

// RegisterBlockCache exposes the store's SSTable block cache counters, read
// at scrape time. With no cache configured every series reads zero.
func (m *Metrics) RegisterBlockCache(stats func() sstable.CacheStats) error {
	return m.reg.register(snapshotCollector(
		[]desc{descCacheHits, descCacheMisses, descCacheBytes, descCacheEntries},
		func() []scrapeValue {
			s := stats()
			return []scrapeValue{
				{descCacheHits, kindCounter, float64(s.Hits)},
				{descCacheMisses, kindCounter, float64(s.Misses)},
				{descCacheBytes, kindGauge, float64(s.Bytes)},
				{descCacheEntries, kindGauge, float64(s.Entries)},
			}
		}))
}

// RegisterTables exposes the number of SSTables the store has attached, read
// at scrape time. A count that keeps climbing means compaction is not keeping
// up with flushes, and reads probe more tables.
func (m *Metrics) RegisterTables(count func() int) error {
	return m.reg.register(valueFamily(desc{"continuum_store_tables", "SSTables currently attached to the store"},
		kindGauge, func() float64 { return float64(count()) }))
}

// RegisterHints exposes the hint store per target node, read at scrape time:
// pending is the number of hints buffered now, lost the cumulative number
// dropped undelivered (cap eviction or TTL expiry). A rising lost count means
// writes that only anti-entropy will carry to that replica. The node label is
// bounded by cluster membership.
func (m *Metrics) RegisterHints(pending, lost func() map[string]int) error {
	p := mapFamily(desc{"continuum_hints_pending", "Hints buffered for a target node, awaiting delivery"}, kindGauge, "node", pending)
	l := mapFamily(desc{"continuum_hints_lost_total", "Hints for a target node dropped undelivered (cap eviction or TTL expiry)"}, kindCounter, "node", lost)
	return m.reg.register(collector{
		names:   append(p.names, l.names...),
		collect: func(add func(family)) { p.collect(add); l.collect(add) },
	})
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler { return m.reg.handler() }
