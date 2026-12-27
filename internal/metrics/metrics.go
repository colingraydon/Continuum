// Package metrics is the node's single Prometheus adapter. Every other
// package reports through a small observer interface it declares itself (for
// example api.Observer) or exposes plain stats functions, and only this
// package imports client_golang. Collectors live on a registry the caller
// owns, never the global default, so two nodes in one test process each get
// their own series instead of sharing them or panicking on a duplicate
// registration.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/colingraydon/continuum/api"
	"github.com/colingraydon/continuum/internal/gossip"
	"github.com/colingraydon/continuum/internal/paxos"
	"github.com/colingraydon/continuum/internal/ring"
	"github.com/colingraydon/continuum/internal/sstable"
)

// Metrics owns a node's registry and its event-driven series. It implements
// api.Observer.
type Metrics struct {
	reg             *prometheus.Registry
	httpRequests    *prometheus.CounterVec
	httpDuration    *prometheus.HistogramVec
	ringKeyLookups  prometheus.Counter
	aeVnodeSyncs    *prometheus.CounterVec
	aeKeysPushed    prometheus.Counter
	aeTombstonesGCd prometheus.Counter
	walAppends      prometheus.Counter
	walBytes        prometheus.Counter
	walFsync        prometheus.Histogram
	walBatch        prometheus.Histogram
	walRotations    prometheus.Counter
	flushDuration   prometheus.Histogram
	flushBytes      prometheus.Counter
	compDuration    prometheus.Histogram
	compTablesIn    prometheus.Counter
	compTablesOut   prometheus.Counter
	compTombstones  prometheus.Counter
	// The paxos series have fixed label sets, so their children are created
	// up front: every series is exported from startup at zero, and an event
	// is a map lookup rather than a label hash.
	casOutcomes     map[string]prometheus.Counter
	paxosPhases     map[string]prometheus.Observer
	paxosVotes      map[string][2]prometheus.Counter // [rejected, granted]
	paxosInFlight   prometheus.Counter
	gossipSent      prometheus.Counter
	gossipReceived  prometheus.Counter
	gossipDropped   map[string]prometheus.Counter // by fixed drop reason
	gossipSuspected prometheus.Counter
	gossipDied      prometheus.Counter
	gossipRefuted   prometheus.Counter
}

// New returns Metrics on a fresh registry that also carries the Go runtime
// and process collectors, which the global default registry used to supply.
func New() (*Metrics, error) {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuum_http_requests_total",
			Help: "Total number of HTTP requests by method, path, and status code",
		}, []string{"method", "path", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "continuum_http_request_duration_seconds",
			Help:    "HTTP request latency by method and path",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "path"}),
		ringKeyLookups: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_ring_key_lookups_total",
			Help: "Total number of key lookups performed",
		}),
		aeVnodeSyncs: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuum_antientropy_vnode_syncs_total",
			Help: "Anti-entropy vnode comparisons with a replica, by result (in_sync, repaired, failed)",
		}, []string{"result"}),
		aeKeysPushed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_antientropy_keys_pushed_total",
			Help: "Entries anti-entropy sent to replicas while repairing divergent vnodes",
		}),
		aeTombstonesGCd: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_antientropy_tombstones_purged_total",
			Help: "Tombstones removed by anti-entropy GC after the tombstone GC window",
		}),
		walAppends: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_wal_appends_total",
			Help: "Records appended to the store's write-ahead log",
		}),
		walBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_wal_append_bytes_total",
			Help: "Bytes appended to the store's write-ahead log, frame headers included",
		}),
		walFsync: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuum_wal_fsync_duration_seconds",
			Help:    "Latency of each fsync of the store's write-ahead log; the count is the number of fsyncs",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 15), // 100us to ~1.6s
		}),
		walBatch: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuum_wal_group_commit_records",
			Help:    "Records made durable by each fsync of the store's write-ahead log (group-commit batch size)",
			Buckets: prometheus.ExponentialBuckets(1, 2, 10), // 1 to 512
		}),
		walRotations: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_wal_segment_rotations_total",
			Help: "Segments the store's write-ahead log closed and replaced with a new one",
		}),
		flushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuum_flush_duration_seconds",
			Help:    "Time to write each memtable flush to an SSTable and install it; the count is the number of flushes",
			Buckets: storageWorkBuckets,
		}),
		flushBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_flush_bytes_total",
			Help: "Bytes of SSTable written by memtable flushes",
		}),
		compDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuum_compaction_duration_seconds",
			Help:    "Time for each finished compaction round; the count is the number of rounds",
			Buckets: storageWorkBuckets,
		}),
		compTablesIn: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_compaction_tables_in_total",
			Help: "SSTables merged away by compaction",
		}),
		compTablesOut: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_compaction_tables_out_total",
			Help: "SSTables written by compaction",
		}),
		compTombstones: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuum_compaction_tombstones_dropped_total",
			Help: "Aged tombstones compaction removed at the bottom of the LSM",
		}),
	}
	pv := m.newPaxosSeries()
	dropped := m.newGossipSeries()
	for _, c := range []prometheus.Collector{
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.httpRequests, m.httpDuration, m.ringKeyLookups,
		m.aeVnodeSyncs, m.aeKeysPushed, m.aeTombstonesGCd,
		m.walAppends, m.walBytes, m.walFsync, m.walBatch, m.walRotations,
		m.flushDuration, m.flushBytes, m.compDuration, m.compTablesIn, m.compTablesOut, m.compTombstones,
		pv.cas, pv.phases, pv.votes, m.paxosInFlight,
		m.gossipSent, m.gossipReceived, dropped, m.gossipSuspected, m.gossipDied, m.gossipRefuted,
	} {
		if err := reg.Register(c); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// HTTPRequest records one served request. method and route must already be
// bounded (see api's metricMethod and metricPath): they become labels.
func (m *Metrics) HTTPRequest(method, route string, status int, elapsed time.Duration) {
	m.httpRequests.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.httpDuration.WithLabelValues(method, route).Observe(elapsed.Seconds())
}

// KeyLookup records one coordinator replica-set lookup for a key read.
func (m *Metrics) KeyLookup() { m.ringKeyLookups.Inc() }

// VnodeSynced records one anti-entropy vnode comparison. It implements
// antientropy.Observer.
func (m *Metrics) VnodeSynced(result string, keysPushed int) {
	m.aeVnodeSyncs.WithLabelValues(result).Inc()
	m.aeKeysPushed.Add(float64(keysPushed))
}

// TombstonesPurged records one anti-entropy GC pass. It implements
// antientropy.Observer.
func (m *Metrics) TombstonesPurged(n int) { m.aeTombstonesGCd.Add(float64(n)) }

// WALAppended records one WAL record. It implements wal.Observer.
func (m *Metrics) WALAppended(frameBytes int) {
	m.walAppends.Inc()
	m.walBytes.Add(float64(frameBytes))
}

// WALFsynced records one WAL fsync and the records it covered. It implements
// wal.Observer.
func (m *Metrics) WALFsynced(records int, elapsed time.Duration) {
	m.walFsync.Observe(elapsed.Seconds())
	m.walBatch.Observe(float64(records))
}

// WALRotated records one WAL segment rotation. It implements wal.Observer.
func (m *Metrics) WALRotated() { m.walRotations.Inc() }

// paxosVecs holds the paxos vectors for registration; Metrics keeps only
// their pre-created children.
type paxosVecs struct {
	cas    *prometheus.CounterVec
	phases *prometheus.HistogramVec
	votes  *prometheus.CounterVec
}

// newPaxosSeries builds the paxos series and fills m's child maps.
func (m *Metrics) newPaxosSeries() paxosVecs {
	v := paxosVecs{
		cas: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuum_paxos_cas_requests_total",
			Help: "Conditional writes coordinated by this node, by outcome (committed, precondition_failed, unavailable, contended, in_flight)",
		}, []string{"outcome"}),
		phases: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "continuum_paxos_phase_duration_seconds",
			Help:    "Time for a coordinator paxos phase to reach a majority or hear from every replica, by phase (prepare, propose, commit)",
			Buckets: prometheus.DefBuckets,
		}, []string{"phase"}),
		votes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuum_paxos_acceptor_votes_total",
			Help: "Prepares and accepts this node's acceptor answered, by phase (prepare, accept) and result (granted, rejected)",
		}, []string{"phase", "result"}),
	}
	m.paxosInFlight = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "continuum_paxos_inflight_rounds_finished_total",
		Help: "Rounds this node committed on behalf of another coordinator's accepted but unfinished write",
	})
	m.casOutcomes = map[string]prometheus.Counter{}
	for _, o := range []string{api.CASCommitted, api.CASPreconditionFailed, api.CASUnavailable, api.CASContended, api.CASInFlight} {
		m.casOutcomes[o] = v.cas.WithLabelValues(o)
	}
	m.paxosPhases = map[string]prometheus.Observer{}
	for _, p := range []string{api.PaxosPhasePrepare, api.PaxosPhasePropose, api.PaxosPhaseCommit} {
		m.paxosPhases[p] = v.phases.WithLabelValues(p)
	}
	m.paxosVotes = map[string][2]prometheus.Counter{}
	for _, p := range []string{paxos.PhasePrepare, paxos.PhaseAccept} {
		m.paxosVotes[p] = [2]prometheus.Counter{v.votes.WithLabelValues(p, "rejected"), v.votes.WithLabelValues(p, "granted")}
	}
	return v
}

// CASFinished records one conditional write's outcome. It implements
// api.Observer.
func (m *Metrics) CASFinished(outcome string) {
	if c, ok := m.casOutcomes[outcome]; ok {
		c.Inc()
	}
}

// PaxosPhase records one coordinator phase's latency. It implements
// api.Observer.
func (m *Metrics) PaxosPhase(phase string, elapsed time.Duration) {
	if h, ok := m.paxosPhases[phase]; ok {
		h.Observe(elapsed.Seconds())
	}
}

// InFlightRoundFinished records one round finished for another coordinator.
// It implements api.Observer.
func (m *Metrics) InFlightRoundFinished() { m.paxosInFlight.Inc() }

// PaxosVote records one acceptor vote. It implements paxos.Observer.
func (m *Metrics) PaxosVote(phase string, granted bool) {
	c, ok := m.paxosVotes[phase]
	if !ok {
		return
	}
	if granted {
		c[1].Inc()
	} else {
		c[0].Inc()
	}
}

// newGossipSeries builds the gossip series and returns the drop vector for
// registration; m keeps its pre-created children.
func (m *Metrics) newGossipSeries() *prometheus.CounterVec {
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	}
	m.gossipSent = counter("continuum_gossip_datagrams_sent_total", "Gossip datagrams written to the UDP socket")
	m.gossipReceived = counter("continuum_gossip_datagrams_received_total", "Gossip datagrams read from the UDP socket, before authentication and decoding")
	m.gossipSuspected = counter("continuum_gossip_suspicions_total", "Members this node's failure detector moved from alive to suspect")
	m.gossipDied = counter("continuum_gossip_suspect_to_dead_total", "Members moved from suspect to dead on this node")
	m.gossipRefuted = counter("continuum_gossip_refutations_total", "Times this node advanced its incarnation to refute gossip that it was suspect, dead, or on a stale epoch")
	dropped := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "continuum_gossip_datagrams_dropped_total",
		Help: "Received gossip datagrams discarded, by reason (auth, parse, too_large, queue_full)",
	}, []string{"reason"})
	m.gossipDropped = map[string]prometheus.Counter{}
	for _, r := range []string{gossip.DropAuth, gossip.DropParse, gossip.DropTooLarge, gossip.DropQueueFull} {
		m.gossipDropped[r] = dropped.WithLabelValues(r)
	}
	return dropped
}

// DatagramSent records one gossip datagram sent. It implements
// gossip.Observer.
func (m *Metrics) DatagramSent() { m.gossipSent.Inc() }

// DatagramReceived records one gossip datagram read. It implements
// gossip.Observer.
func (m *Metrics) DatagramReceived() { m.gossipReceived.Inc() }

// DatagramDropped records one discarded gossip datagram. It implements
// gossip.Observer.
func (m *Metrics) DatagramDropped(reason string) {
	if c, ok := m.gossipDropped[reason]; ok {
		c.Inc()
	}
}

// MemberSuspected records one alive-to-suspect transition. It implements
// gossip.Observer.
func (m *Metrics) MemberSuspected() { m.gossipSuspected.Inc() }

// SuspectDeclaredDead records one suspect-to-dead transition. It implements
// gossip.Observer.
func (m *Metrics) SuspectDeclaredDead() { m.gossipDied.Inc() }

// Refuted records one self-refutation. It implements gossip.Observer.
func (m *Metrics) Refuted() { m.gossipRefuted.Inc() }

// storageWorkBuckets spans flush and compaction times: 1ms to ~16s.
var storageWorkBuckets = prometheus.ExponentialBuckets(0.001, 2, 15)

// Flushed records one memtable flush. It implements store.Observer.
func (m *Metrics) Flushed(tableBytes int64, elapsed time.Duration) {
	m.flushDuration.Observe(elapsed.Seconds())
	m.flushBytes.Add(float64(tableBytes))
}

// Compacted records one compaction round. It implements store.Observer.
func (m *Metrics) Compacted(tablesIn, tablesOut, tombstonesDropped int, elapsed time.Duration) {
	m.compDuration.Observe(elapsed.Seconds())
	m.compTablesIn.Add(float64(tablesIn))
	m.compTablesOut.Add(float64(tablesOut))
	m.compTombstones.Add(float64(tombstonesDropped))
}

// RegisterCluster exposes ring size, membership health and key distribution,
// read from stats at scrape time. Reading at scrape keeps them current: they
// used to be set only inside GET /stats, so a node nobody polled reported
// stale health.
func (m *Metrics) RegisterCluster(stats func() ring.RingStats) error {
	return m.reg.Register(&clusterCollector{stats: stats})
}

// RegisterBlockCache exposes the store's SSTable block cache counters, read
// at scrape time. With no cache configured every series reads zero.
func (m *Metrics) RegisterBlockCache(stats func() sstable.CacheStats) error {
	for _, c := range blockCacheCollectors(stats) {
		if err := m.reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// RegisterTables exposes the number of SSTables the store has attached, read
// at scrape time. A count that keeps climbing means compaction is not keeping
// up with flushes, and reads probe more tables.
func (m *Metrics) RegisterTables(count func() int) error {
	return m.reg.Register(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "continuum_store_tables",
		Help: "SSTables currently attached to the store",
	}, func() float64 { return float64(count()) }))
}

// RegisterHints exposes the hint store per target node, read at scrape time:
// pending is the number of hints buffered now, lost the cumulative number
// dropped undelivered (cap eviction or TTL expiry). A rising lost count means
// writes that only anti-entropy will carry to that replica. The node label is
// bounded by cluster membership.
func (m *Metrics) RegisterHints(pending, lost func() map[string]int) error {
	return m.reg.Register(&hintCollector{pending: pending, lost: lost})
}

// Handler serves the registry in the Prometheus text format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

func blockCacheCollectors(stats func() sstable.CacheStats) []prometheus.Collector {
	return []prometheus.Collector{
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "continuum_block_cache_hits_total",
			Help: "Total SSTable block cache hits",
		}, func() float64 { return float64(stats().Hits) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "continuum_block_cache_misses_total",
			Help: "Total SSTable block cache misses",
		}, func() float64 { return float64(stats().Misses) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "continuum_block_cache_bytes",
			Help: "Bytes of decompressed blocks currently held by the block cache, including per-entry overhead",
		}, func() float64 { return float64(stats().Bytes) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "continuum_block_cache_entries",
			Help: "Number of blocks currently held by the block cache",
		}, func() float64 { return float64(stats().Entries) }),
	}
}

var (
	descNodes    = prometheus.NewDesc("continuum_ring_node_count", "Current number of physical nodes in the ring", nil, nil)
	descVNodes   = prometheus.NewDesc("continuum_ring_vnode_count", "Current number of virtual nodes in the ring", nil, nil)
	descVariance = prometheus.NewDesc("continuum_ring_distribution_variance", "Current variance of key distribution across nodes", nil, nil)
	descHealthy  = prometheus.NewDesc("continuum_ring_healthy_nodes", "Current number of healthy nodes in the ring", nil, nil)
	descSuspect  = prometheus.NewDesc("continuum_ring_suspect_nodes", "Current number of suspect nodes in the ring", nil, nil)
	descDead     = prometheus.NewDesc("continuum_ring_dead_nodes", "Current number of dead nodes in the ring", nil, nil)
)

// clusterCollector reads one stats snapshot per scrape and emits every ring
// gauge from it, so the gauges are consistent with each other.
type clusterCollector struct {
	stats func() ring.RingStats
}

func (c *clusterCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{descNodes, descVNodes, descVariance, descHealthy, descSuspect, descDead} {
		ch <- d
	}
}

func (c *clusterCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.stats()
	for _, g := range []struct {
		d *prometheus.Desc
		v float64
	}{
		{descNodes, float64(s.TotalNodes)},
		{descVNodes, float64(s.TotalVNodes)},
		{descVariance, s.Variance},
		{descHealthy, float64(s.HealthyNodes)},
		{descSuspect, float64(s.SuspectNodes)},
		{descDead, float64(s.DeadNodes)},
	} {
		ch <- prometheus.MustNewConstMetric(g.d, prometheus.GaugeValue, g.v)
	}
}

var (
	descHintsPending = prometheus.NewDesc("continuum_hints_pending", "Hints buffered for a target node, awaiting delivery", []string{"node"}, nil)
	descHintsLost    = prometheus.NewDesc("continuum_hints_lost_total", "Hints for a target node dropped undelivered (cap eviction or TTL expiry)", []string{"node"}, nil)
)

// hintCollector emits one pending gauge and one lost counter per node.
type hintCollector struct {
	pending, lost func() map[string]int
}

func (c *hintCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- descHintsPending
	ch <- descHintsLost
}

func (c *hintCollector) Collect(ch chan<- prometheus.Metric) {
	for node, n := range c.pending() {
		ch <- prometheus.MustNewConstMetric(descHintsPending, prometheus.GaugeValue, float64(n), node)
	}
	for node, n := range c.lost() {
		ch <- prometheus.MustNewConstMetric(descHintsLost, prometheus.CounterValue, float64(n), node)
	}
}
