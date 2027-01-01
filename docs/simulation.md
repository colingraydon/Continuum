# Simulation Testing (`tests/sim`)

> A whole cluster in one process, behind a seeded in-memory network. A seed
> generates the fault schedules, the harness checks thousands of operations per
> second, and the race detector finally sees the entire system at once.

## Overview

The fault harness proves that the system survives real process faults. But each
scenario costs tens of seconds (real sockets, real SIGKILLs, real gossip
timers), and its faults are hand-written. The simulation harness inverts the
trade. Every node runs in one test process, wired together by an in-memory
network. That network decides each message's fate (partitions, drops, added
latency) from a single seeded RNG, and production timing intervals are
compressed from seconds to milliseconds. One seeded run packs a fault schedule,
~2,000 verified operations, and full repair convergence into a few seconds of
wall clock. So a `make sim` sweeps more distinct fault interleavings than a full
fault-injection pass, and `SIM_SEEDS=100` before a risky merge is a ten-minute
soak instead of an overnight job.

The same checks run as in the fault harness, at the same strength. No
acknowledged write may be lost (durability). Replicas must converge to identical
sibling sets (convergence). The harness checks convergence by direct store
access, which is free when the store is in-process. CAS histories go through the
porcupine checker from [History Checking](history-checking.md). The
linearizability check is a hard assertion everywhere except in schedules that
crash a node. Simulated nodes are memory-only, so a crash erases the paxos
acceptor's promises along with everything else, and a forgotten promise
legitimately breaks the majority-intersection argument. In production, the
acceptor log in `DATA_DIR/paxos` survives crashes, and the fault harness asserts
that case.

## How it works

### The network is the fault injector

`simNet` owns every edge. Node-to-node HTTP (replica fan-out, CAS forwarding,
hint delivery, anti-entropy sync, migration) rides an injected
`http.RoundTripper`. That transport resolves the target node and serves the
request straight through its mux. Gossip datagrams ride an in-memory
`gossip.Conn`, whose payloads are JSON round-tripped like the real UDP codec.
Each message consults the seeded RNG and the current fault state for its
(from, to) edge:

- Blocked (partition/isolation): the sender waits until its own timeout fires,
  exactly like a real blackhole. Hint buffering, quorum clamping, and CAS
  fail-closed all key off timeouts, not instant errors.
- Dropped (seeded probability): the same, or silently vanished for UDP.
- Delayed: delivered after the configured latency, which also reorders gossip
  between edges.

The harness's own client traffic rides a reserved edge that is never faulted,
because checks must observe cluster state, not get lucky with the fault
schedule.

### Real nodes, compressed time

Each node is the production wiring from `cmd/continuum`: real store, ring,
member list, gossiper, anti-entropy manager, hint store, and HTTP handler. It
has three injected seams (`api.HandlerConfig.Transport`, `gossip.Conn` +
`Gossiper.SetTiming`, `antientropy.SetHTTPTransport`), and its second-scale
intervals are shrunk ~40x. Gossip runs every 25ms, suspicion comes at 250ms, and
anti-entropy runs every 100ms. A full fault cycle fits in under a second. That
cycle is fault, suspect verdict, dead verdict, ring re-route, heal, hint replay,
and Merkle repair.

### Seeded schedules

A run's seed generates its fault plan. The plan is a sequence of episodes drawn
from symmetric partition, asymmetric isolation, message-drop burst, latency
burst, and crash+restart, each with random targets, timing, and duration.
Failures report the seed, and `SIM_SEED=k make sim` replays that schedule. A run
has at most one crash. The store is memory-only in simulation, so a crash is
total state loss. Two overlapping losses could legitimately destroy an
acknowledged W=2 write, and that would blame the schedule, not the system.

### Multi-DC scenarios

Alongside the seeded schedules, a fixed two-DC topology runs targeted scenarios
that the random schedule would not reliably produce. The topology has three
nodes in each of `us-east` and `eu-west`, with a full replica set in each.
`partitionDCs` severs every link across the WAN while leaving each side
internally quorate. That distinction matters, since both DCs remain able to form
a local quorum. These scenarios assert that `local_quorum` keeps serving through
the cut while a cluster-wide quorum cannot. They also assert that writes
accepted during the cut reach the remote DC once it heals.

Each scenario also asserts its own precondition: the remote DC held none of
those writes *while* partitioned. So a leaky cut cannot make the post-heal
assertion pass for the wrong reason. See [multi-DC](multi-dc.md).

One scenario is built specifically so that only the hint-loss escalation can
pass it. `TestSimCrossDCHintOverflow_ResyncRepairs` sets the per-node hint cap
to 5 against 30 writes, so most hints are evicted. It also sets
`crossDCSyncEvery` to 1000, which parks the background WAN cycle far outside the
assertion window. Nothing but the targeted resync can carry the evicted keys
across. The scenario asserts *both* preconditions (that the cut was effective
and that hints were genuinely dropped) before it asserts repair. Unwiring
`SetResyncTrigger` fails it, with 20 of 30 keys never reaching the remote DC.

That second precondition exists because of how the earlier multi-DC scenarios
went wrong. A scenario about overflow that never overflowed would pass while
proving nothing.

### CAS with more nodes than replicas

The seeded schedules run three nodes at RF 3, so every ring walk returns the
whole cluster. That shape cannot show paxos voters moving when failure
detection drops a member. Two targeted scenarios in `cas_seats_test.go` run
five nodes at RF 3 instead (issue #199):

- `TestSimCASPartition_NoForkWhenNExceedsRF` splits the key's replicas 2|1
  with a 2|3 partition and has both sides try a create-if-absent CAS. Only
  the side holding two of the key's three seats may commit.
- `TestSimCASReplicaDeath_NoLostUpdate` commits a CAS value on two replicas
  while the third is cut off, crashes one of the two, and tries a second
  create-if-absent from the node that takes its place in the ring. The
  second create must fail, and the first value must still be there after
  heal.

Both failed every run before voters came from the seat ring (see
[Client Consistency](client-consistency.md)).

### A flapping member

`TestSimFlappingNode_RingsMatchMemberLists` in `flap_test.go` runs four
nodes. For 1.5 seconds two of them keep declaring the fourth suspect and then
dead, while its heartbeats keep arriving by gossip. The third peer stays
steady, so the flapping node keeps hearing the cluster. When the storm
stops, every node's ring must match its own member list (every member that is
not dead is on the ring) and every node must be alive everywhere. The
harness does not re-mesh during the wait, because `POST /nodes` would put a
lost member back on the ring and hide the failure. The scenario guards issue
#211, membership callbacks running out of order. The race window is narrow,
so the deterministic reproduction lives in `internal/gossip`, and this run
checks the fix in the full node wiring.

### A long partition with no re-mesh

`TestSimLongPartitionHealsWithoutRemesh` in `partition_heal_test.go` splits
four nodes 2|2 and waits until each side holds the other side dead. Then it
heals the network and does nothing else: no `mesh()`, which is `POST /nodes`.
Every node must see every node alive again, and every ring must match its
member list. The scenario guards issue #227. Before each gossip round also
probed one suspect or dead member, neither side ever gossiped to the other
again, and the run failed every time.

## Trace conformance

One scenario in this harness exists to serve the TLA+ specification rather than
its own assertions. `TestTraceConformance` drives a cluster through a write, a
replica crash, a delete, hinted handoff on recovery, and a tombstone collection.
It records every event and every store transition, and it emits the run as a
TLA+ module for TLC to replay against the model.

It is deliberately scripted rather than seeded. Trace validation needs every
event to be attributable to a step, and a randomized background workload would
only add events that nothing can explain.

Two limits are worth knowing. First, the recorder learns *that* a replica
reached a version, not *which* mechanism delivered it. Fan-out, hinted handoff,
and anti-entropy are indistinguishable from a store callback, so the replay
accepts any legal explanation. Second, this harness's nodes are memory-only, so
a crash destroys their data. A recovering replica therefore can never carry the
stale value that the downtime gate exists to discard. That path cannot be
trace-checked until the harness grows persistence. See [TLA+
Specification](tla-spec.md#trace-conformance).

## Design Decisions

### Seeded, not bit-deterministic

Choice: the fault schedule, the workload's key and target choices, and the
per-message fault decisions all derive from the seed. The Go scheduler and
wall-clock timing stay real.

Full determinism means FoundationDB-style virtual time under a single-threaded
event loop. It requires every component to take a logical clock and yield
points, and this codebase doesn't need that rewrite to buy its value. What makes
seeds useful is that a seed reproduces the *shape* of a run (which faults,
where, in what order), and runs are cheap enough to retry a flaky reproduction.
In practice, a violating seed re-violates reliably. The porcupine visualization
and node logs (`SIM_LOG=1`) carry the diagnosis from there.

Tradeoff: a race between the schedule and goroutine timing can make a specific
interleaving intermittent under one seed. The harness compensates with volume:
more seeds, not more precision per seed.

### In-process on purpose

Choice: all nodes share one process, and `make sim-race` runs the suite under
the race detector.

The fault harness can never do this. Separate binaries hide cross-component data
races from `-race` forever, and per-package unit tests only see one component at
a time. The simulation's first run under `-race` immediately caught a production
bug that had survived every other layer of the pyramid (finding #8 below).

Tradeoff: with no process boundary, the suite has no coverage of SIGTERM
shutdown ordering, WAL crash recovery, or the downtime gate. That stays the job
of the fault harness and the E2E layer. The two harnesses are complements, not
alternatives.

### Memory-only stores, crash as data loss

Choice: simulated nodes run without a WAL or SSTables. A crash discards the
node's entire dataset, and on restart the node rejoins empty under the same
identity.

That is the harshest recovery scenario replication ever faces. Everything must
come back through quorum intersection, hinted handoff, and anti-entropy, with
SWIM incarnation refutation reclaiming the node's identity. The store's
randomized model test already covers disk recovery paths at high volume, and the
fault harness covers them end-to-end.

## Findings

This list is kept here in the spirit of the [fault harness's findings
list](fault-injection.md#findings-the-harness-surfaced):

8. Member snapshots were shared pointers. *Fixed by copy-on-read.*
   `MemberList.Get/GetAll/GetAlive` returned pointers to the internal member
   structs. Every mutator (heartbeat increments, suspect/dead verdicts, merges)
   writes those structs in place under the list's lock. Readers outside the
   lock raced with every status change: the gossip round marshaling the member
   list, the stale checker, the ring's health filter, and coordinator handlers.
   The simulation harness's first `-race` run caught it, because goroutine
   counts in one process finally let the detector see gossip and the data path
   simultaneously. Process-level tests could never have caught it. The getters
   now return snapshot copies, pinned by a concurrent-hammer regression test.
9. Version collision on retry from a stale base. *Fixed by raising the
   coordinator's counter to its local high-water mark before incrementing.*
   A coordinator derived a write's version purely from the client-supplied
   clocks plus its own increment. So a client that retried from a stale base
   through the same coordinator minted the *exact version of the earlier
   attempt* for a different value. Equal clocks are treated as idempotent
   duplicates everywhere (merge, read repair, anti-entropy). Replicas that held
   the first write therefore dropped the second, while the rest applied it.
   That is a permanent divergence that repair can never fix, and in the
   dominated variant an acknowledged write was silently dropped cluster-wide.
   A seeded convergence check caught it as two values sharing one clock
   (`w03-k02#44` and `#45`, byte-identical versions). Pinned by
   `TestPutKeyRetryFromStaleBaseMintsFreshVersion`.

## Running it

CI runs this suite *twice* with `SIM_SEEDS=5`, rather than once. A single run
says little about a timing-sensitive scenario. Something that fails one run in
five still looks green 80% of the time, which is how a ~20% flake survived three
pull requests of a gating check. See [operations](operations.md#ci-pipeline).

```bash
make sim               # default: 3 seeds per scenario
make sim-race          # same suite under the race detector
SIM_SEEDS=50 make sim  # wider sweep
SIM_SEED=43 make sim   # replay one seed
SIM_LOG=1 SIM_SEED=43 make sim  # replay with node logs
```

## See Also

- [Fault Injection](fault-injection.md): the process-level complement, with
  real binaries, real signals, and real sockets
- [History Checking](history-checking.md): the porcupine checker that both
  harnesses share
- [Testing](testing.md): where simulation sits in the pyramid
