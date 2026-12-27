// Package paxos implements the replica-side acceptor for single-decree
// Paxos per key — the Cassandra lightweight-transaction shape. Each CAS
// mutation runs one consensus round among the key's replica set: a
// coordinator prepares a ballot, gathers promises from a majority (learning
// both the committed state and any accepted-but-uncommitted mutation it must
// finish first), proposes the mutation, and commits once a majority accepts.
// There is no leader and no log: agreement is re-established per round, so
// membership churn never leaves a stale leader serving CAS from state that
// missed a write — the failure mode the previous primary-serialized design
// had (fault harness finding #7).
//
// Safety rests on acceptors remembering their promises across restarts, so
// the acceptor persists every state change to its own append-only log before
// acknowledging (the same pattern as the hint log). A crash-restarted node
// that forgot a promise could otherwise let two disjoint majorities accept
// conflicting values for one ballot.
package paxos

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/colingraydon/continuum/internal/wal"
)

// Ballot orders proposal attempts. Counter is the primary key (coordinators
// derive it from wall time, bumped past any ballot they have seen); Node
// breaks ties so two coordinators can never mint equal ballots.
type Ballot struct {
	Counter uint64 `json:"counter"`
	Node    string `json:"node"`
}

// Less reports whether b orders strictly before o.
func (b Ballot) Less(o Ballot) bool {
	if b.Counter != o.Counter {
		return b.Counter < o.Counter
	}
	return b.Node < o.Node
}

func (b Ballot) IsZero() bool { return b.Counter == 0 && b.Node == "" }

func (b Ballot) String() string { return fmt.Sprintf("%d@%s", b.Counter, b.Node) }

// Mutation is one round's value: the complete intended write, self-contained
// so any coordinator that learns it from a promise can re-propose and commit
// it verbatim (finishing another coordinator's in-flight round).
type Mutation struct {
	Key     string            `json:"key"`
	Value   string            `json:"value,omitempty"`
	Deleted bool              `json:"deleted,omitempty"`
	Clocks  map[string]uint64 `json:"clocks"` // the write's full vector clock version
	Ballot  Ballot            `json:"ballot"`
}

// keyState is one key's acceptor state. Promised gates prepares and accepts;
// Accepted holds the round in flight, cleared by commit; Committed is the
// highest ballot this replica has seen commit, which is what lets a
// coordinator distinguish a possibly-decided in-flight round from the stale
// debris of a superseded one.
type keyState struct {
	Promised  Ballot    `json:"promised"`
	Accepted  *Mutation `json:"accepted,omitempty"`
	Committed Ballot    `json:"committed,omitzero"`
}

// Promise is a successful Prepare response: the acceptor will reject
// anything below the promised ballot, and reports the accepted-uncommitted
// mutation (if any) alongside the highest committed ballot it has seen. A
// coordinator must finish an accepted mutation above every reported commit;
// one at or below a commit is a dead round's leftover and must be ignored —
// resurrecting it would overwrite the newer committed value.
type Promise struct {
	OK        bool      `json:"ok"`
	Promised  Ballot    `json:"promised"` // on !OK: the higher ballot that won
	Accepted  *Mutation `json:"accepted,omitempty"`
	Committed Ballot    `json:"committed,omitzero"`
}

// Acceptor holds per-key Paxos state, durably when opened with a log
// directory. All methods are safe for concurrent use.
type Acceptor struct {
	mu   sync.Mutex
	keys map[string]*keyState
	log  *wal.Writer // nil = memory-only (no persistence configured)
	obs  Observer    // vote events; see SetObserver
}

// NewAcceptor returns a memory-only acceptor: promises do not survive a
// restart. Use OpenAcceptor wherever the store itself is persistent.
func NewAcceptor() *Acceptor {
	return &Acceptor{keys: make(map[string]*keyState), obs: nopObserver{}}
}

// logRecord is one persisted state change: the full post-change state for a
// key. Replay keeps the last record per key.
type logRecord struct {
	Key   string   `json:"key"`
	State keyState `json:"state"`
}

// OpenAcceptor opens (or creates) a persistent acceptor backed by an
// append-only log in dir. Recovery replays the log, keeping the last record
// per key, then compacts it to one record per live key so the log does not
// grow with CAS traffic across restarts.
func OpenAcceptor(dir string) (*Acceptor, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("paxos: create log dir: %w", err)
	}
	keys, lastSeq, replayed, err := replayLog(dir)
	if err != nil {
		return nil, err
	}

	w, err := wal.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("paxos: open log: %w", err)
	}
	a := &Acceptor{keys: keys, log: w, obs: nopObserver{}}

	if err := a.compact(replayed, lastSeq); err != nil {
		return nil, err
	}
	return a, nil
}

// replayLog reads the append-only log in dir, keeping the last record per
// key, and returns the recovered state along with the highest sequence read
// and the number of records replayed (which compaction uses to decide
// whether the log is worth rewriting).
func replayLog(dir string) (keys map[string]*keyState, lastSeq uint64, replayed int, err error) {
	r, err := wal.NewReader(dir)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("paxos: open log reader: %w", err)
	}
	keys = make(map[string]*keyState)
	for {
		rec, err := r.Next()
		if errors.Is(err, io.EOF) {
			break // the end, or a torn tail the reader already stopped at
		}
		if err != nil {
			// Damage before the tail is corruption. Replaying only the prefix
			// would forget the promises and accepts after it, so refuse.
			_ = r.Close()
			return nil, 0, 0, fmt.Errorf("paxos: replay log: %w", err)
		}
		var lr logRecord
		if err := json.Unmarshal(rec.Payload, &lr); err != nil {
			_ = r.Close()
			return nil, 0, 0, fmt.Errorf("paxos: decode log record seq %d: %w", rec.Seq, err)
		}
		st := lr.State
		keys[lr.Key] = &st
		lastSeq = rec.Seq
		replayed++
	}
	if err := r.Close(); err != nil {
		return nil, 0, 0, fmt.Errorf("paxos: close log reader: %w", err)
	}
	return keys, lastSeq, replayed, nil
}

// compact rewrites the log to one record per live key and drops the replayed
// prefix, so the log does not grow with CAS traffic across restarts. It is a
// no-op when the log is already minimal (one record per key or fewer).
func (a *Acceptor) compact(replayed int, lastSeq uint64) error {
	if replayed <= len(a.keys) {
		return nil
	}
	// Start the compacted copy in a fresh segment, so every segment holding
	// the replayed records ends at or before lastSeq and can be dropped.
	if err := a.log.Rotate(); err != nil {
		return fmt.Errorf("paxos: compact rotate: %w", err)
	}
	for key, st := range a.keys {
		if err := a.appendLocked(key, st); err != nil {
			return fmt.Errorf("paxos: compact: %w", err)
		}
	}
	if err := a.log.Sync(); err != nil {
		return fmt.Errorf("paxos: compact sync: %w", err)
	}
	if err := a.log.TruncateThrough(lastSeq); err != nil {
		return fmt.Errorf("paxos: compact truncate: %w", err)
	}
	return nil
}

// appendLocked writes key's current state to the log. Callers must hold a.mu
// (or be single-threaded, as in recovery).
func (a *Acceptor) appendLocked(key string, st *keyState) error {
	if a.log == nil {
		return nil
	}
	payload, err := json.Marshal(logRecord{Key: key, State: *st})
	if err != nil {
		return err
	}
	_, err = a.log.Append(payload)
	return err
}

// persistLocked appends and fsyncs key's state. The fsync must complete
// before the acceptor's reply leaves the node: a promise that is not durable
// is a promise a crash can revoke, and revoked promises are how two
// majorities accept conflicting values.
func (a *Acceptor) persistLocked(key string, st *keyState) error {
	if err := a.appendLocked(key, st); err != nil {
		return err
	}
	if a.log == nil {
		return nil
	}
	return a.log.Sync()
}

// Prepare handles a coordinator's prepare: promise ballot b if nothing
// higher was already promised, reporting any accepted-uncommitted mutation.
func (a *Acceptor) Prepare(key string, b Ballot) (Promise, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	st, ok := a.keys[key]
	if !ok {
		st = &keyState{}
		a.keys[key] = st
	}
	if st.Promised.IsZero() || st.Promised.Less(b) {
		st.Promised = b
		if err := a.persistLocked(key, st); err != nil {
			return Promise{}, err
		}
	}
	if b.Less(st.Promised) {
		a.obs.PaxosVote(PhasePrepare, false)
		return Promise{OK: false, Promised: st.Promised}, nil
	}
	a.obs.PaxosVote(PhasePrepare, true)
	return Promise{OK: true, Promised: st.Promised, Accepted: st.Accepted, Committed: st.Committed}, nil
}

// Accept handles a coordinator's propose: accept the mutation unless a
// higher ballot has been promised since the prepare.
func (a *Acceptor) Accept(m Mutation) (Promise, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	st, ok := a.keys[m.Key]
	if !ok {
		st = &keyState{}
		a.keys[m.Key] = st
	}
	if m.Ballot.Less(st.Promised) {
		a.obs.PaxosVote(PhaseAccept, false)
		return Promise{OK: false, Promised: st.Promised}, nil
	}
	st.Promised = m.Ballot
	cp := m
	st.Accepted = &cp
	if err := a.persistLocked(m.Key, st); err != nil {
		return Promise{}, err
	}
	a.obs.PaxosVote(PhaseAccept, true)
	return Promise{OK: true, Promised: st.Promised}, nil
}

// Commit records that ballot b's round committed and clears any accepted
// mutation at or below it (a later round may already be in flight; its state
// must survive). The caller applies the mutation to the store before calling
// Commit, so a crash between the two only re-commits idempotently on the
// next round.
func (a *Acceptor) Commit(key string, b Ballot) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	st, ok := a.keys[key]
	if !ok {
		st = &keyState{}
		a.keys[key] = st
	}
	changed := false
	if st.Committed.Less(b) {
		st.Committed = b
		changed = true
	}
	if st.Accepted != nil && !b.Less(st.Accepted.Ballot) {
		st.Accepted = nil
		changed = true
	}
	if !changed {
		return nil
	}
	return a.persistLocked(key, st)
}

// Close flushes and closes the log. Memory-only acceptors are a no-op.
func (a *Acceptor) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.log == nil {
		return nil
	}
	return a.log.Close()
}
