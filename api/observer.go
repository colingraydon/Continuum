package api

import "time"

// Outcomes of a conditional write (?cas=true), reported to Observer once per
// request.
const (
	// CASCommitted: the write committed (204).
	CASCommitted = "committed"
	// CASPreconditionFailed: the clocks did not dominate the current value
	// and the request had not proposed, so nothing changed (412).
	CASPreconditionFailed = "precondition_failed"
	// CASUnavailable: no replica majority answered, the commit reached too
	// few replicas, or a precondition failed after this request had already
	// proposed (503).
	CASUnavailable = "unavailable"
	// CASContended: every attempt was outpaced by a higher ballot (503).
	CASContended = "contended"
	// CASInFlight: the round found another coordinator's unfinished write,
	// finished it instead, and asked the client to retry (503).
	CASInFlight = "in_flight"
)

// Paxos coordinator phases, reported to Observer with their latency.
const (
	PaxosPhasePrepare = "prepare"
	PaxosPhasePropose = "propose"
	PaxosPhaseCommit  = "commit"
)

// Observer receives the handler's instrumentation events. The node wires in
// internal/metrics; tests and embedders that pass none get nopObserver. Ring
// size, membership health and the block cache are not events: the metrics
// adapter reads them at scrape time.
type Observer interface {
	// HTTPRequest reports one served request. method and route are bounded
	// (metricMethod, metricPath), so they are safe to use as labels.
	HTTPRequest(method, route string, status int, elapsed time.Duration)
	// KeyLookup reports one coordinator replica-set lookup for a key read.
	KeyLookup()
	// CASFinished reports the outcome of one conditional write, one of the
	// CAS* constants.
	CASFinished(outcome string)
	// PaxosPhase reports how long one coordinator phase (a PaxosPhase*
	// constant) took to reach a majority or hear from every replica. Serial
	// reads report their prepare phase too.
	PaxosPhase(phase string, elapsed time.Duration)
	// InFlightRoundFinished reports that a coordinator committed another
	// coordinator's accepted but unfinished round before going on.
	InFlightRoundFinished()
}

type nopObserver struct{}

func (nopObserver) HTTPRequest(string, string, int, time.Duration) {}
func (nopObserver) KeyLookup()                                     {}
func (nopObserver) CASFinished(string)                             {}
func (nopObserver) PaxosPhase(string, time.Duration)               {}
func (nopObserver) InFlightRoundFinished()                         {}

// observerOrNop returns o, or a no-op Observer when o is nil.
func observerOrNop(o Observer) Observer {
	if o == nil {
		return nopObserver{}
	}
	return o
}
