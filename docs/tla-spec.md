# TLA+ Specification

> A formal model of the replication and repair path, which TLC checks
> exhaustively. The fault and simulation harnesses *sample* executions of the
> real system. This model enumerates *every* interleaving of a bounded model.

## Why a specification at all

Continuum already has unusually strong dynamic verification. It has a
process-level fault harness, a seeded in-process simulation, and a porcupine
linearizability checker that runs over recorded histories. All three share one
limitation: they observe only the executions they happen to produce. A schedule
that would break an invariant gets caught only if some seed reaches it.

TLC works the other way round, and it runs no Continuum code at all. It takes a
mathematical description of the protocol and explores the entire reachable
state space within configured bounds. That means every interleaving of writes,
crashes, recoveries, hint deliveries, repairs and GC passes. TLC then either
reports that an invariant held in all of them or prints the shortest trace that
breaks it.

This page used to state the trade plainly: the spec verifies the design, not
the implementation, and a correct spec could coexist happily with a buggy Go
function. Trace conformance now closes part of that gap. It replays a recorded
execution of the real cluster against the model, so the spec cannot drift away
from the code unnoticed. See [Trace conformance](#trace-conformance) for what it
does and does not establish.

## What is modelled

`specs/Replication.tla` covers a single key across a replica set:

| Mechanism | Modelled as |
| --------- | ----------- |
| Quorum write | per-replica fan-out (`StartWrite` / `DeliverWrite` / `FinishWrite`), acknowledged the moment `W` legs land |
| Quorum clamp | `ClampQuorum`: settle for fewer than `W` when that is all that is live |
| Crash / partition | node leaves `up` and keeps its data |
| Recovery | node rejoins; the downtime gate may wipe it first |
| Permanent loss | node leaves and its data is destroyed |
| Hinted handoff | writes buffered for unreachable targets, replayed on return |
| Anti-entropy | pairwise reconcile, newest version wins |
| Delete | a write whose value is a tombstone |
| Tombstone GC | purge, subject to two guards (below) |

### Abstractions

Each of these gives up some fidelity on purpose, to keep the state space
finite. Because of them, a passing check is evidence rather than proof:

- Vector clocks become a total order. Writes carry an increasing version, and
  reconciliation is last-writer-wins. This is sound for the two properties
  checked, because both are about whether *some* copy of a value exists, not
  about how concurrent writes are ordered. But it means the model says nothing
  about sibling creation or conflict resolution. A spec for that would need the
  partial order.
- One key. Cross-key interactions (compaction, the shared memtable) are out of
  scope.
- No clock. TTLs cannot be expressed, so the model states their *consequences*
  directly as preconditions. The GC's convergence guard is the clearest case,
  described below.
- The coordinator is implicit. The model has no coordinator state. A write's
  legs are delivered independently, but the decision to start one is not
  modelled as something that can itself fail partway.
- Bounded everything. The run uses three nodes, two values, two operations and
  one permanent failure. Bugs that need a fourth node or a third operation are
  outside what this run explores.

## Fan-out is not atomic

A write is three kinds of step rather than one. `StartWrite` mints the version
and fixes the acknowledgement count. `DeliverWrite(n)` completes one replica's
leg. `FinishWrite` closes the fan-out. The client is acknowledged the moment
enough legs land, while others may still be outstanding.

That matters for two reasons.

The first is fidelity. An atomic write cannot express partial delivery, a
replica crashing between two legs of the same write, or a quorum that is never
reached. The real coordinator does all of these daily. They are the normal shape
of a fan-out under failure, not exotic edge cases.

The second is that it is the precondition for trace conformance. With an atomic
write, a recorded execution of the real system *cannot* be replayed against this
spec. A write that reached two of three replicas has no corresponding single
step, so perfectly legal executions would be reported as conformance
violations. Trace validation was blocked on this before it could start.

The cost is state space, and it is steep: roughly 30x. At three operations, this
configuration passes 24M distinct states without terminating. At two, it is
exhaustive in under a minute. So the bound came down from three operations to
two. Two is enough to reach everything both properties are about. A write then
a delete is the resurrection scenario, and a delete then a write is the
gate-wipe durability scenario. Depth was the right thing to trade, because
partial delivery is a failure mode an atomic write cannot express *at any
depth*.

## The properties

### NoResurrection

> Once a delete's tombstone has been collected, no serving node holds the value
> that delete superseded.

This is the prose safety argument from
[persistence](persistence.md#tombstone-gc-safety), now stated formally. A node
that is *down* may still carry the old value on disk. That is unavoidable and
harmless, because the node must discard the data before it can serve or spread
it.

It holds in the checked configuration: 2,889,856 distinct states, checked
exhaustively.

### Durability

> The newest acknowledged write survives, so long as no more than
> `|Nodes| - W` replicas have lost their data.

It holds under strict quorum: 1,903,991 distinct states, checked exhaustively.

Two things about this property are not obvious, and TLC is what made them
explicit.

## Why both GC guards

Tombstone collection has two preconditions, and the model checker shows that
each one is load-bearing. Removing either one alone reaches a resurrection in
seconds.

**Guard 1: reachable replicas have converged.** A tombstone is collected only
once every reachable node holds it or something newer. The TTL buys this
headroom. With a 24h GC TTL, a 30s sync interval and 150 primary vnodes,
[anti-entropy](antientropy.md) counts about 19 full passes over the keyspace
for the tombstone to reach every live replica.

The first version of this spec left that guard out, on the assumption that the
downtime gate carried the whole argument. TLC produced a six-step
counterexample. A delete lands on two replicas while a third holds the old
value and a pending hint. GC collects the tombstone and drops the now-obsolete
hint. The third node is *up*, so the downtime gate never applies to it, and
anti-entropy then spreads its stale value back outward. The headroom is a
correctness precondition, not a nicety.

**Guard 2: the downtime gate.** Every node that is unreachable at GC time must
discard its data before it serves again. If you delete this conjunct from
`Recover`, TLC immediately finds the trace that the gate was built to prevent.

Neither guard alone is enough. That is a sharper claim than the prose made, and
a sampling harness cannot make that kind of claim at all.

## What the gate costs

Modelling durability surfaced something the documentation understated.

[persistence](persistence.md#tombstone-gc-safety) describes the downtime gate's
price as: *"a node down longer than `gcTTL` loses any writes it accepted that
hadn't reached quorum."* TLC found a trace where a write that *had* reached full
quorum is lost anyway:

1. A delete is acknowledged. `n1` then crashes.
2. `v1` is written to `{n2, n3}` and acknowledged, which is a full `W=2` quorum.
3. `n3` is permanently lost.
4. GC collects the tombstone. `n2` is down at that moment, so it is marked
   stale. The gate does not know that `n2` holds a *newer* write.
5. `n2` returns, the gate wipes it, and the last copy of an acknowledged write
   is gone.

The gate is a blunt instrument. It discards a node's whole dataset, including
acknowledged writes that the rest of the cluster no longer has. So a gate wipe
consumes durability budget exactly as a permanent failure does, and the honest
statement of the guarantee counts both:

```
Lost == failed \cup wiped
Durability == Cardinality(Lost) > |Nodes| - W  \/  <the write survives>
```

With that accounting, the property holds exhaustively. Without it, the trace
above stands. This is not a bug to fix. The gate is preferable to resurrection,
and the [persistence design](persistence.md#alternatives-considered) weighed
both alternatives. But "one gate wipe plus one permanent failure can lose a
quorum-acknowledged write" is a materially different operational statement from
what the docs said. It belongs in the durability story, not only in a model.

## The quorum clamp, as a checked statement

`ClampQuorum` models fault-harness finding #4. The write quorum clamps to the
live replica set, so a cluster that has lost most of its replicas acknowledges
writes with fewer copies than `W` instead of refusing them.

Turning it on makes `Durability` violable, and TLC produces the trace. That is
why it is a constant rather than a comment. The checker now demonstrates the
cost of the availability trade on demand, instead of leaving a caveat that a
reader has to take on trust.

- `Replication.cfg`: clamp on, matching the code. Checks `NoResurrection`.
- `Strict.cfg`: clamp off. Additionally checks `Durability`.

## Running it

```bash
make spec                      # both configurations, ~75s
make spec-trace                # record a real execution and replay it
bash scripts/tlc.sh Replication   # one configuration
bash scripts/tlc.sh Strict
```

`scripts/tlc.sh` fetches `tla2tools.jar` into `.tlc/` on first use, and it
needs JDK 17+. TLC exits non-zero on a violated invariant. That is what lets the
`spec` CI job gate rather than only report.

The script pins both the version of the jar and its SHA-256. It downloads an
archive and then executes it, so the release tag alone is not enough: a re-cut
release or a tampered asset would run unnoticed. On a mismatch, the script
refuses to run and caches nothing. The same reasoning is behind
`--require-hashes` in `requirements-docs.txt`.

Bump `TLA_VERSION` and `TLA_SHA256` together, and only to a stable release.
TLA+ publishes its newer versions as pre-releases and rebuilds their jar under
the same tag. So a hash pinned against a pre-release stops matching without
anything in this repo changing.

To explore further than CI does, raise the bounds in a config, with
`MaxOps = 4` or a fourth node. Expect the state space to grow sharply. That is
why the CI job runs the small configurations and the larger ones stay a manual
exercise.

## Trace conformance

`make spec-trace` records what a real cluster does and makes TLC replay it
against the model. The rest of this document asks whether the design is
correct. This asks the question that connects the design to the code: did the
running system only ever do things the model permits?

`TestTraceConformance` in `tests/sim` drives a cluster through a write, a
replica crash, a delete, hinted handoff on recovery, and a tombstone
collection. It records every event that it and the stores observe. The run is
emitted as a TLA+ module, and `specs/Trace.tla` replays it. The replay requires
each observation to correspond to a legal step.

The trace is regenerated on every run and never committed. The point is to
check the implementation as it is now, not as it was when a fixture was
recorded.

### What it establishes, and what it does not

The check establishes that *some* legal execution of the model explains the
recorded observations. It deliberately makes no claim about which mechanism did
what. A store callback reveals *that* a replica reached a version. It does not
reveal whether fan-out, a hinted handoff, or an anti-entropy repair delivered
it. Those three look the same from the outside, so any of them may satisfy a
delivery observation.

The model's own safety property is evaluated at the same time, against states
the real cluster actually reached. So `NoResurrection` is no longer checked
only over hypothetical states.

The scenario bounds its reach: one key, one topology, one ordering of events.
It is a conformance *check*, not a conformance *proof*. Widening it means more
scenarios, not a deeper search.

### Reading the result

Success looks like failure here, and the inversion is worth understanding
before you trust the check. An observation can have more than one explanation,
so the replay is a search. The question it asks is whether *any* path explains
the whole trace, which is reachability rather than invariance.

`TraceIncomplete` asserts the opposite of what should be true. So when TLC
violates it, that violation is the witness of success. If TLC finds no
violation, no path ever explained the final event.
`scripts/trace-conformance.sh` interprets this in one documented place, instead
of leaving an inverted exit code in a CI step.

### Two unobservable steps, and why the second was missed

The replay lets the model take steps that the recorder cannot see. There are
only two, and both exist for the same concrete reason: they change no replica's
store, so no store callback fires. One closes a fan-out. The other is a leg of
a fan-out aimed at a replica that has since become unreachable. That leg
buffers a hint and touches no store.

The second was missing at first, and CI found it. Locally, every replica
received the write before the crash, so every leg landed and the fan-out always
closed. On a slower runner, one replica crashed mid-fan-out and its leg stayed
outstanding forever. So the model's `pending` never emptied, the next write
could not start, and the replay stalled five events in. The check reported
exactly that, which is the behaviour you want from it. But the cause was a gap
in the replay, not in the implementation.

The scenario now waits for all three replicas before it crashes one. So the
recorded trace has the same shape on every run, instead of depending on timing.

### The scenario had to be made realistic first

The first recorded run was rejected, and correctly so. It collected the
tombstone immediately after the delete, while a hint carrying that tombstone
was still buffered for the crashed replica. The model drops hints at or below a
collected version, because the hint TTL (1h) is far shorter than the GC TTL
(24h). A live hint cannot outlive the tombstone it carries.

So the rejection came from the scenario describing an ordering that the real
system cannot reach, not from the implementation misbehaving. The scenario now
recovers the replica and lets the hint land before collecting. The check caught
an unrealistic ordering on its first run, and that is the clearest evidence it
is doing something.

### Evidence it has teeth

A conformance check that cannot fail is worse than none, so the rejection path
is tested directly. Each of these corrupted traces is rejected, while the
recorded one passes:

| corrupted trace | result |
| --------------- | ------ |
| a replica serves the pre-delete value after collection | rejected |
| a replica reaches a version nobody wrote | rejected |
| the tombstone is collected before any replica holds it | rejected |

## Not covered

These limits are listed so the boundary is explicit rather than implied:

- Broader trace conformance. One scenario is checked, not the seeded
  simulation suite. Recording arbitrary runs needs every event to be
  attributable, and a randomized background workload does not give that.
  Widening this means writing more deterministic scenarios.
- The downtime gate is not trace-checked. The simulation's nodes are
  memory-only, so a crash destroys their data, and a recovering replica can
  never carry the stale value that the gate exists to discard. Exercising that
  path against a real implementation needs persistence in the harness, which
  the simulation docs already list as deferred.
- Paxos CAS. The conditional-write protocol has its own
  [design doc](paxos-cas-design.md) and porcupine coverage, but no spec.
- Sibling semantics. The total-order abstraction above excludes them.
- Membership and gossip. The model treats reachability as an oracle, not as
  something the cluster has to agree on.
- Multi-DC. There is one replica set and no data-center dimension.

## See Also

- [Persistence](persistence.md#tombstone-gc-safety): the prose safety argument
  this formalizes
- [Anti-Entropy](antientropy.md): the TTL headroom guard 1 depends on
- [Fault Injection](fault-injection.md) and [Simulation](simulation.md): the
  sampling counterparts
- [Testing](testing.md): where this sits in the verification stack
