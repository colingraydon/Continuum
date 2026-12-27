package gossip

// Reasons a received datagram is dropped, reported to Observer.
const (
	// DropAuth: authentication is on and the datagram had no valid tag.
	DropAuth = "auth"
	// DropParse: the payload is not a gossip message.
	DropParse = "parse"
	// DropTooLarge: the datagram filled the whole receive buffer, so it was
	// truncated.
	DropTooLarge = "too_large"
	// DropQueueFull: the message decoded, but the receive queue was full.
	DropQueueFull = "queue_full"
)

// Observer receives gossip instrumentation events from the UDP Transport and
// the MemberList. The node wires in internal/metrics; with none set, each
// reports to a no-op. Membership counts by status are not events: the
// metrics adapter reads them from the ring stats at scrape time.
type Observer interface {
	// DatagramSent reports one datagram written to the socket.
	DatagramSent()
	// DatagramReceived reports one datagram read from the socket, before it
	// is authenticated or decoded.
	DatagramReceived()
	// DatagramDropped reports one received datagram discarded, for one of
	// the Drop* reasons.
	DatagramDropped(reason string)
	// MemberSuspected reports a member moving from alive to suspect.
	MemberSuspected()
	// SuspectDeclaredDead reports a member moving from suspect to dead.
	SuspectDeclaredDead()
	// Refuted reports that this node advanced its incarnation to refute
	// gossip claiming it is suspect or dead, or carrying a stale epoch.
	Refuted()
}

type nopObserver struct{}

func (nopObserver) DatagramSent()          {}
func (nopObserver) DatagramReceived()      {}
func (nopObserver) DatagramDropped(string) {}
func (nopObserver) MemberSuspected()       {}
func (nopObserver) SuspectDeclaredDead()   {}
func (nopObserver) Refuted()               {}

func observerOrNop(o Observer) Observer {
	if o == nil {
		return nopObserver{}
	}
	return o
}

// SetObserver installs o for datagram events. Nil restores the no-op. Call
// before Start: the receive loop reads it without a lock.
func (t *Transport) SetObserver(o Observer) { t.obs = observerOrNop(o) }

// SetObserver installs o for status transitions and refutations. Nil
// restores the no-op.
func (ml *MemberList) SetObserver(o Observer) {
	ml.mu.Lock()
	defer ml.mu.Unlock()
	ml.obs = observerOrNop(o)
}
