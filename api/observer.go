package api

import "time"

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
}

type nopObserver struct{}

func (nopObserver) HTTPRequest(string, string, int, time.Duration) {}
func (nopObserver) KeyLookup()                                     {}

// observerOrNop returns o, or a no-op Observer when o is nil.
func observerOrNop(o Observer) Observer {
	if o == nil {
		return nopObserver{}
	}
	return o
}
