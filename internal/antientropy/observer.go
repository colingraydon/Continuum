package antientropy

// Results of comparing one vnode with one replica, reported to Observer.
const (
	// SyncInSync: the Merkle roots matched, nothing to repair.
	SyncInSync = "in_sync"
	// SyncRepaired: the roots differed and the divergent buckets were
	// reconciled in both directions.
	SyncRepaired = "repaired"
	// SyncFailed: the replica could not be reached or a step failed; the
	// vnode is retried on a later round.
	SyncFailed = "failed"
)

// Observer receives the manager's instrumentation events. The node wires in
// internal/metrics; a manager with none set reports to a no-op.
type Observer interface {
	// VnodeSynced reports one vnode comparison with one replica. keysPushed
	// counts the entries sent to the replica in that pass.
	VnodeSynced(result string, keysPushed int)
	// TombstonesPurged reports one GC pass that removed n tombstones.
	TombstonesPurged(n int)
}

type nopObserver struct{}

func (nopObserver) VnodeSynced(string, int) {}
func (nopObserver) TombstonesPurged(int)    {}

// SetObserver installs o for sync and GC events. Nil restores the no-op.
// Call before Start.
func (m *Manager) SetObserver(o Observer) {
	if o == nil {
		o = nopObserver{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observer = o
}

func (m *Manager) obs() Observer {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.observer
}
