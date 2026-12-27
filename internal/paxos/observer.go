package paxos

// Acceptor phases reported to Observer.
const (
	// PhasePrepare: a coordinator's prepare, answered with a promise or a
	// rejection.
	PhasePrepare = "prepare"
	// PhaseAccept: a coordinator's propose, accepted or rejected.
	PhaseAccept = "accept"
)

// Observer receives the acceptor's instrumentation events. The node wires in
// internal/metrics; an acceptor with none set reports to a no-op. Events fire
// with the acceptor's lock held, so implementations must be cheap.
type Observer interface {
	// PaxosVote reports one prepare or accept this acceptor answered.
	// granted is false when a higher ballot was already promised. A request
	// that failed to persist is not a vote and is not reported.
	PaxosVote(phase string, granted bool)
}

type nopObserver struct{}

func (nopObserver) PaxosVote(string, bool) {}

// SetObserver installs o for vote events. Nil restores the no-op.
func (a *Acceptor) SetObserver(o Observer) {
	if o == nil {
		o = nopObserver{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.obs = o
}
