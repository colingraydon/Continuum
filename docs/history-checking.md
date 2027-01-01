# History Checking (`internal/histcheck`, `tests/fault`)

> Formal linearizability verification of recorded operation histories with
> [porcupine](https://github.com/anishathalye/porcupine). It replaces
> spot-checked invariants with a checker that considers every legal
> interleaving.

## Overview

The original invariants of the fault harness sample the final state of the
system. After faults heal, the last acknowledged write per key must be visible
(durability) and replicas must agree (convergence). Those checks say nothing
about what clients *observed while the fault was live*. A history can end
converged and still have served an unserializable interleaving along the way.

History checking closes that gap for the one code path that claims strong
semantics: conditional writes. A workload of racing CAS clients records every
operation, with its input, output, invocation time and response time. A
linearizability checker then searches for a sequential ordering of those
operations that is consistent with real time and that a CAS register could
have executed. If no such ordering exists, the history is a proof of a
consistency violation. Porcupine then renders an interactive visualization
that pinpoints the first operation no ordering can explain.

The default sloppy-quorum path is *not* checked for linearizability. It is
eventually consistent by design, it surfaces concurrent writes as siblings,
and no sequential register models it. Its contract stays covered by the
durability and convergence invariants.

## The sequential model

`internal/histcheck` models each key as an independent CAS register. Porcupine
partitions the history per key, which turns one NP-hard search over thousands
of operations into many small ones. The model has these rules:

- State: the register's current value, or absent.
- `read -> v` is legal iff the state is `v`. `read -> absent` is legal iff the
  state is absent.
- `cas(expected, new) -> 204` is legal iff the state equals `expected`
  (absent when the write sent no clocks), and it sets the state to `new`.
- `cas(expected, new) -> 412` is legal iff the state does *not* equal
  `expected`, and it changes nothing.
- A read that surfaces a sibling conflict is never legal. CAS refuses to
  create siblings, so siblings in a pure-CAS keyspace prove a forked write.

The workload maps the protocol onto that model. Each client loops
`GET ?consistency=serial`, which gives it the current value and its merged
clock from `X-Session-Clock`. It then sends `PUT ?cas=true` with that clock as
the precondition.
Every value written is unique, and each distinct state has a distinct vector
clock. So "the clock I read" and "the value I read" identify each other. This
means that the clock-domination precondition the store actually checks and the
value-equality precondition the model checks coincide.

### Unknown outcomes

A CAS that times out or returns 5xx may still have committed. A 503 for
missed write quorum is returned *after* the primary's local commit.
A request stuck in the kernel buffer of a hung node can also apply seconds
later. The checker handles these with the standard open-interval technique. It
pushes the operation's return time past the end of the history, so the search
may linearize it at any point after its call. That includes a point after
every observed read, which is observationally identical to the operation never
happening. A 412 needs no such treatment, because it guarantees no side
effects.

## Scenarios and finding #7

| Scenario | Faults | Expectation |
| -------- | ------ | ----------- |
| `LinearizableCASHealthy` | none | Hard assertion: the history linearizes |
| `LinearizableCASAcrossPrimaryFailover` | SIGKILL + restart past the GC window (downtime-gate wipe) | Hard assertion since bootstrapping rejoin (finding #10) |
| `LinearizableCASAcrossPartition` | asymmetric partition + heal | Hard assertion since paxos-backed CAS |
| `LinearizableCASAcrossReplicaDeathNExceedsRF` | 5 nodes at RF 3; two replicas dropped by failure detection | Hard assertion since stable CAS seats (issue #199) |

Under the original primary-serialized CAS design, the churn scenarios failed
the moment they existed. The checker made the documented concession concrete
as [finding #7](fault-injection.md#findings-the-harness-surfaced). CAS
serialized against the *current primary's local state*, but churn moved the
primary role without moving the state. A new primary that missed the last
acknowledged write served stale reads and accepted a CAS from the superseded
value, which forked history. The diagnosis pass reports three mechanical
signatures of that root cause alongside the porcupine visualization:

- Forked generations: two acknowledged CAS writes from the same expected
  value.
- Stale reads: a value observed after the CAS that replaced it was
  acknowledged. Values never repeat, so this is unambiguous.
- Conflict reads: the forked siblings later surfacing to a client.

Until [paxos-backed CAS](client-consistency.md) closed the window, the
scenarios ran as detectors. They logged violations instead of failing. Then
the partition scenario became a hard assertion. The failover scenario
immediately surfaced the *next* gap (finding #10: a downtime-gate wipe
under-replicated committed values until repair). It detected that gap while
bootstrapping rejoin was built, and it asserts linearizability again since.

The checker also drove the paxos fix itself. It caught three protocol bugs in
the wiring that final-state checks cannot see:

- The isolated-node "majority of one" fork. Quorum denominators must include
  dead members.
- The false 412 that a retrying coordinator returned after a rival round
  resurrected and committed its own mutation.
- The resurrection of superseded sub-majority debris over a newer commit.
  Acceptors now track and report their highest committed ballot, so
  coordinators can tell an in-flight round from a dead one's leftovers.

## Design Decisions

### Check CAS, not the sloppy-quorum path

The choice is to check only conditional writes for linearizability.

Linearizability is the contract that CAS implies, and it is the strongest
claim the system makes. Checking it there turns "CAS gives lock-like
semantics" into a machine-verified property. The default path deliberately
trades that contract for availability. Checking that path against a register
model would only re-discover that design decision as a "violation".

The tradeoff is that the checker does not yet model session guarantees
(read-your-writes, monotonic reads). These are weaker-than-linearizable
properties, and they remain covered by unit tests only.

### Detectors for known gaps, hard assertions everywhere else

The choice is that a scenario which reproduces a *documented, open* gap
reports the violation and keeps the suite green. Once the gap is closed, one
helper call flips the scenario into the regression test for the fix. The churn
scenarios lived as detectors for finding #7 and are hard assertions now. The
crash schedules of the simulation harness remain the one detector left,
because its memory-only nodes legitimately lose their paxos promises with
everything else.

A permanently red test trains people to ignore the suite, and a skipped test
stops observing the behavior. The detector keeps the reproduction running on
every pass. That is also what makes the flip trustworthy, because the fix is
verified against the exact workload that broke the predecessor.

The tradeoff is that while a gap is open, a *new* regression in the same path
is reported but does not fail CI. The healthy-cluster assertion bounds the
exposure, because any regression visible without churn still fails hard.

### Client-observed histories only

The choice is that the checker sees exactly what clients saw: status codes,
bodies, and wall-clock windows. There is no instrumentation inside the store
or the coordinator.

That is what makes a violation meaningful. It is a client-visible consistency
breach, not an internal-state technicality. It also keeps the recorded
timestamps honest (one monotonic clock in the test process), and it keeps the
checked system identical to the shipped one.

The tradeoff is that diagnosis has to be reconstructed from the outside. For
that reason, the harness pairs every violation with the fork/stale-read scan,
the porcupine visualization, and a raw JSON dump of the history. Then
`go run ./cmd/histbisect <dump.json>` binary-searches the subhistory of each
key for the minimal failing prefix. That is how the false-412 retry bug in the
paxos wiring was isolated.

## See Also

- [Fault Injection](fault-injection.md): the harness these scenarios run on,
  and the findings list this feeds
- [Client Consistency](client-consistency.md): the CAS design being checked,
  including the churn window it concedes
- [Testing](testing.md): where history checking sits in the test pyramid
