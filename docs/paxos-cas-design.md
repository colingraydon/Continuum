# Design: Consensus-Backed CAS (`internal/paxos`, `api`)

> The plan that the implementation followed to replace primary-serialized
> conditional writes with a single-decree Paxos round per key. The change
> closes fault-harness finding #7. This page stays as the design record for
> the protocol. [Client Consistency](client-consistency.md) documents the
> shipped behavior.

## Status

| Piece | State |
| ----- | ----- |
| `internal/paxos` acceptor (ballots, prepare/accept/commit, persistent log with replay + compaction) | implemented, tested |
| Coordinator round, replica HTTP endpoints, serial reads (`api/paxos.go`) | implemented, tested |
| Fault/sim scenario flips to hard assertions | done (see the two implementation findings below) |

The flipped scenarios themselves forced three safety refinements, and a
later bug sweep found a fourth (stable voters, see the safety notes). None of
the three problems was visible to final-state checks, and the history
checker caught each of them within minutes of wiring:

1. Quorum denominators include dead members. The majority is computed over
   the replication factor capped by *total known membership including dead
   members*, never by the locally resolvable replica set. An isolated node
   that declared its peers dead had shrunk its replica set to itself, and it
   decided rounds as a disjoint "majority of one".
2. A retry must recognize its own committed mutation, and a proposed
   mutation forfeits 412. The write's version is deterministic across
   attempts. If a rival round resurrects and commits the proposal of attempt
   one while the coordinator saw only timeouts, the prepare of the retry
   finds a survivor with its exact version and value. That is success, not
   a conflict. Symmetrically, once anything was proposed, a
   failed precondition can no longer prove "no side effects". So it
   degrades from 412 to a retryable 503.
3. Superseded debris must not be resurrected. Acceptors track the highest
   ballot they have seen commit, and promises report it. The coordinator
   only "finishes" an accepted mutation whose ballot lies above every
   commit that any promise reports. Without this filter, a proposal
   accepted by a sub-majority (typically only its own coordinator) whose
   round then lost was later mistaken for an in-flight decision and
   re-proposed. That happened under a higher ballot, at acceptors that had
   since committed a newer value, and it forked history. Debris above
   every visible commit is genuinely undecidable-or-decided, and it is safe
   to finish. If it was decided, its accept majority intersects the prepare
   majority that reports it.

## Why

[History checking](history-checking.md) upgraded the CAS contract from a
claim to a checked property. The check failed exactly where
[Client Consistency](client-consistency.md) conceded it would. CAS
serializes against the *current primary's local state*, and membership churn
moves the primary role without moving the state. A new primary that missed
the last acknowledged write serves stale reads and accepts a CAS from the
superseded value, and that forks history. This is finding #7.
`LinearizableCASAcrossPrimaryFailover` / `...AcrossPartition` and the
simulation harness reproduce it reliably.

The fix is the one Cassandra chose for lightweight transactions: there is no
long-lived leader to fail over at all. Each CAS runs one single-decree Paxos
round among the replica set of the key. Any two rounds for a key must each
gather a majority, and two majorities always share an acceptor. So no
ring-view disagreement about *who coordinates* can fork history. The
intersection property replaces the "everyone agrees on the primary"
assumption. (Multi-Raft per token range was considered and rejected. Leader
lifecycles would have to be reconciled with vnode ownership churn, which is
the same failover problem again. On top of that comes log and snapshot
machinery that this system doesn't otherwise need.)

## Protocol

### Ballots

A ballot is `paxos.Ballot{Counter, Node}`, ordered by counter and then by
node id, so two coordinators can never mint equal ballots. Coordinators mint
counters from `max(unix-nanos, last-seen+1)`. That value is a per-handler
`atomic.Uint64` high-water mark, and every rejection's ballot is folded into
it (`observeBallot`), so retries leapfrog the round that beat them.

### The round (coordinator side, `?cas=true` PUT/DELETE)

The replica set is the strict ring walk (`GetReplicationNodes`, with the
health filter ignored), and majority = `len/2+1`. Paxos quorums must come
from a stable set. The healthy walk resizes with gossip verdicts, and
quorums over a shifting set lose the intersection guarantee. The coordinator
fans every phase out to all replicas and counts acks. Calls to itself
short-circuit to local calls.

1. Prepare `ballot` on all replicas. Each promise carries the replica's
   committed store entry for the key, so the prepare doubles as the quorum
   read. The promise also carries any accepted-but-uncommitted mutation.
   - If there are fewer than majority promises and a higher ballot was
     seen, observe it, back off, and retry. Retries are bounded at ~3
     attempts, then the coordinator returns 503 `contended`.
   - If there are fewer than majority promises and no higher ballot, return
     503 `unavailable`.
2. Finish in-flight rounds. If any promise carries an accepted mutation,
   re-propose the highest-ballot one under our ballot, commit it, and
   return 503 `retry`. That mutation may already have been decided
   (majority-accepted) without ever being applied. Deciding *our* mutation
   on top of an unfinished decision is how updates get lost. The client's
   retry then observes the settled state.
3. Precondition. Dominance-merge the committed entries from the promises
   (`mergeResponses`). The result is the freshest state that any majority
   can prove. The write's version is `client clocks + coordinator's own
   increment`; it must strictly dominate (`HappensBefore`) every merged
   sibling. If it does not, return 412 with no side effects. A persisted
   promise is the only trace. The client-facing semantics are the same as
   today, but they are evaluated against quorum state instead of one node's
   view.
4. Propose `Mutation{key, value, deleted, version.Clocks, ballot}` to all
   replicas. A majority of accepts is required. On a rejection, observe the
   ballot and go back into the retry loop.
5. Commit: apply on every replica, then clear the acceptor's round. The
   apply is a plain `store.Put/Delete` at the mutation's version, which
   dominates and merges to one sibling. Failures get hints, and
   anti-entropy is the backstop. Majority commit acks are required before
   the 204, so serial reads can rely on intersection. A partial commit
   returns 503: the outcome is unknown, and a later round finishes it.
6. 204 + `X-Session-Clock: version`.

### Serial reads (`GET ?consistency=serial`)

A serial read runs steps 1–2 only. It does a majority prepare and finishes
any in-flight round. Then it dominance-merges the committed entries from the
promises and responds through the normal `writeKeyResponse` path: 404 for a
tombstone, siblings for a conflict, and the session clock header.

The in-flight completion is not optional. A round accepted by a majority but
committed to one replica is *decided*. A plain quorum read that happens to
include that replica shows the new value, and a later one that misses it
shows the old one. Porcupine will flag that as a read regression. Prepare
intersects the accept majority, so the serial read always learns of the
decision and finishes it before it answers.

### Mutation self-containment

`paxos.Mutation` carries the complete write: key, value, tombstone flag,
full vector clock version, and ballot. So *any* coordinator that learns it
from a promise can finish the round verbatim. Re-commit is idempotent,
because an equal clock merges as an idempotent write and is dropped.

### Metrics

Each conditional write counts once in `continuum_paxos_cas_requests_total`
on the coordinator, by `outcome`: `committed` (204), `precondition_failed`
(412), `unavailable` (503: no majority answered, the commit reached too few
replicas, or a precondition failed after this request had proposed),
`contended` (503 after every attempt lost to a higher ballot), or
`in_flight` (503 after finishing another coordinator's round).
`continuum_paxos_phase_duration_seconds` times each prepare, propose and
commit phase to its majority, serial reads included, and
`continuum_paxos_inflight_rounds_finished_total` counts the rounds finished
on behalf of another coordinator. On the replica side,
`continuum_paxos_acceptor_votes_total` counts each prepare and accept the
acceptor answered, `granted` or `rejected`. A rising `contended` or
`rejected` share means coordinators are racing on the same keys. See
[Operations](operations.md#prometheus-metrics).

## Safety notes and edge cases

- Promise durability. The acceptor fsyncs every state change before it
  replies. It keeps its own append-only log through the `wal` package, and
  on open it replays the log and compacts it to one record per key. A
  promise that a crash can revoke is how two disjoint majorities accept
  conflicting values. Memory-only acceptors are only safe where the store
  is memory-only too. That is why the *simulation* harness, where a crash
  is total state loss by design, keeps its post-crash CAS check in detector
  mode. The fault harness (DATA_DIR set) flips to a hard assertion.
- Stale commits. `Commit(key, ballot)` clears the accepted round only if
  the ballot matches, because the commit of a slow round must not erase a
  newer accept. Apply-to-store happens *before* the acceptor clear, so a
  crash between them only re-commits idempotently.
- 412 vs races. The precondition check runs between prepare and propose
  with no lock. The ballot machinery is what serializes. A rival that
  prepares a higher ballot in that window makes our propose fail, and the
  retry re-reads state. So the check never needs the store mutex.
- Stable voters (issue #199). Majorities must be taken over one replica
  set that every coordinator agrees on. An earlier version took the voters
  from the placement ring, and that ring drops a member once gossip
  declares it dead. With more nodes than replicas, the walk then moves on
  to a node that never voted on the key. So the set shifted under failure
  detection, and two majorities no longer had to intersect. This window
  was not narrow. It opened after any clean partition or replica death:
  - Partition. Five nodes, RF 3, key K on `{n2,n3,n1}`. After a
    `{n2,n3} | {n1,n4,n5}` split, one side resolves `{n2,n3}` and the
    other `{n1,n4,n5}`. Each side holds a majority of 2, so a
    create-if-absent CAS commits on both sides.
  - Replica death. X commits on `{A,C}` while B misses it. C dies and the
    set becomes `{A,B,D}`. A prepare majority of `{B,D}` sees no trace of
    X, and a new round overwrites it.

  The voters now come from a separate *seat ring*. Every member takes its
  seats the first time any node sees it, in any state (alive, suspect,
  dead, leaving). It keeps them for good, just as the member list never
  forgets a member. A dead seat still counts toward the majority and
  cannot vote, so a minority side finds too few live voters and fails
  closed. Bootstrapping seats are excluded from voting as before. The
  placement ring is unchanged, and plain reads and writes still use its
  sloppy-quorum walk. The cost is that a member that never comes back
  keeps its seats. Its keys keep only one failure of CAS headroom until a
  node with the same ID rejoins. The simulation harness checks both
  scenarios above, and the fault harness runs a five-node replica-death
  history as a hard linearizability assertion.
- Mixed workloads. Non-CAS writes to a CAS key still merge as siblings,
  exactly as before. CAS keys should be CAS-only, and that contract is
  unchanged.
- Cost. CAS goes from 1 forwarded round trip to 3 phases, and each phase
  is a parallel fan-out. Serial reads cost a prepare. Contention costs
  retries with backoff (ballot dueling). Benchmark a healthy-cluster CAS
  before/after, and add it to `docs/benchmarks.md`.

## Wiring plan (`api`, `cmd`, tests)

Everything below existed as a working draft on `feat/paxos-cas` before it
was reverted in favor of this document. It re-derives in a session.

1. Handler state: `acceptor *paxos.Acceptor` (default
   `paxos.NewAcceptor()` in `NewHandler`), `ballotCounter atomic.Uint64`,
   and `SetPaxosAcceptor` for main. `nextBallot`/`observeBallot` work as
   described above.
2. Replica endpoints (in `server.go`): `POST /paxos/prepare`
   (`{key, ballot}` → promise + committed `entry NodeResponse`),
   `POST /paxos/propose` (`Mutation` → promise), and `POST /paxos/commit`
   (`Mutation` → 204, apply-then-clear). Phase requests ride `casClient`
   (2× replica timeout), or `crossDCCASClient` (2× the cross-DC replica
   timeout) for a replica in another DC.
3. Coordinator: `coordinateWrite` replaces the `casRoutedElsewhere` branch
   with `paxosCAS(w, key, incoming, wr)`. `GetNode` intercepts
   `?consistency=serial` before `requestedQuorum`, which still rejects
   `serial` on writes.
4. main.go: call `paxos.OpenAcceptor(DATA_DIR/paxos)` when
   persistent, `SetPaxosAcceptor` before `BuildMux`, and `acceptor.Close()`
   after drain. Sim nodes keep the memory default.
5. Removals: `casRoutedElsewhere`, `forwardCAS`, `X-CAS-Forwarded-From`,
   `keyWrite.body`, the CAS branches of `applyLocalWrite`, and
   `store.PutCAS`/`DeleteCAS`/`ErrCASConflict` +
   `internal/store/cas_test.go`. The precondition moves to the coordinator
   and runs against quorum-merged state.
6. Test rework: `api/cas_session_test.go` is rewritten to paxos semantics.
   A single-node RF=1 handler is a majority of one, so the
   insert/overwrite/412/delete flows test the full round in-process. The
   forwarding/mismatch tests are deleted with the code. New unit tests
   cover ballot dueling (two handlers, shared acceptors), resurrection of an
   accepted-uncommitted mutation, and a serial read finishing an in-flight
   round.
7. The payoff flips. Fault workload reads switch from `?consistency=all` to
   `?consistency=serial`. Scenarios 12/13 switch `expectKnownCASGap` →
   `verifyLinearizable`. The sim keeps detector mode only for schedules that
   contain a crash (memory-only amnesia, see the safety notes) and asserts
   otherwise. Watch porcupine runtime on the flipped scenarios, and shrink
   the workloads if the result is Undecided.
8. Docs to update:
   - `client-consistency.md`: rewrite the CAS section to cover the round,
     serial reads, and the narrower remaining window.
   - `fault-injection.md`: finding #7 → *fixed by consensus-backed CAS*.
   - `history-checking.md`: the detector paragraphs.
   - README: the line-16 blurb ("conditional writes serialize through the
     key's primary replica" → paxos round) and the roadmap entry.
   - `api.md`: the new endpoints + `consistency=serial`.
   - This page's Status table.

## See Also

- [Client Consistency](client-consistency.md): the current
  primary-serialized design that this replaces
- [History Checking](history-checking.md): the checker that motivated the
  change and will verify it
- [Fault Injection](fault-injection.md): finding #7
- [Simulation Testing](simulation.md): the fast reproduction loop for churn
  scenarios
