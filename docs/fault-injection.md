# Fault Injection

> How the fault-injection harness works, what invariants it asserts, and what
> it has found. The suite lives in `tests/fault` behind the `fault` build tag.

```bash
make fault    # ~3 minutes; spawns real processes and real sockets
```

## Why process-level

The harness tests the binary, not the packages. It uses real processes, real
HTTP between coordinators and replicas, real UDP gossip, real fsyncs and real
SIGKILL. Everything that the unit and in-process tests cannot see is in scope
here: recovery ordering across restarts, kernel-level connection behavior
against a stopped process, and torn processes mid-flush.

## Architecture

Each node runs behind two proxies that the harness owns, and the node
advertises the proxy addresses instead of its own:

```
peers ──TCP──▶ tcpProxy ──▶ 127.0.0.1:HTTP_BIND_PORT   (HTTP: replication, sync, hints)
peers ──UDP──▶ udpProxy ──▶ 127.0.0.1:GOSSIP_PORT      (gossip datagrams)
harness ─────────────────▶ 127.0.0.1:HTTP_BIND_PORT    (direct: never faulted)
```

This uses two config knobs that were added for exactly this split.
`HTTP_BIND_PORT` binds a different port than the advertised `SELF_ADDRESS`.
`GOSSIP_ADVERTISE_ADDR` advertises a gossip address instead of assuming that
every node shares one gossip port. Peers only know the advertised addresses,
so all inter-node traffic is interceptable. The harness still keeps an
unfaulted side channel to every node, including partitioned ones.

### Fault vocabulary

| Fault | Mechanism | What peers observe |
| ----- | --------- | ------------------ |
| Crash | SIGKILL | Connection refused; no shutdown path ran |
| Graceful leave | SIGTERM | Push-on-leave, hint flush, clean WAL finalize |
| Hang | SIGSTOP / SIGCONT | Connections accepted by the kernel, then time out (distinct from refused) |
| Restart | new process, same identity, ports, and `DATA_DIR` | Recovery from disk |
| Inbound blackhole | TCP proxy severs and refuses; UDP proxy drops | Node unreachable, but its own outbound still flows (asymmetric partition) |
| Link latency | TCP proxy delays each forwarded chunk | Slow replica |
| Gossip loss | UDP proxy drops N‰ of datagrams | Lossy network |

SIGSTOP approximates symmetric total isolation, because the node can neither
send nor receive. The proxies are inbound-only, so the harness cannot express
pairwise partitions between specific nodes. Asymmetric isolation of one node,
plus hangs, cover the interesting single-node cases.

## Workload and invariants

The workload runs concurrent causal read-modify-write clients. Each worker
owns a disjoint key set, so each key has a single writer. A worker GETs to pick
up the current vector clocks, PUTs with them, and records which sequence
numbers were acknowledged with 204. Single-writer keys make verification
exact:

- Durability: after faults heal, a consistent read of every key must return a
  value at or beyond the last acknowledged sequence. An acked write may only
  ever be superseded by a *later* write on that key, and never lost.
- Convergence: after faults heal and anti-entropy has run, every running
  replica of a key must hold an identical, non-empty sibling set. Direct
  replica reads verify this, and they bypass coordinator merging and read
  repair.

A second workload drives racing CAS clients over shared keys. It records every
operation with invocation and response timestamps. After the run, a porcupine
checker verifies that the history is per-key linearizable. See
[History Checking](history-checking.md).

## Scenario catalog

| Test | Fault | What it proves |
| ---- | ----- | -------------- |
| `ReplicaCrashRestartUnderLoad` | SIGKILL + restart past the GC window, mid-workload | Quorum keeps accepting writes; wiped node refills; no acked write lost |
| `CrashRecoveryFromWALAndTables` | clean stop, then SIGKILL | Recovery from SSTables + WAL tail, incl. tombstones and overwrites |
| `HungReplicaTimeoutsAndRecovery` | SIGSTOP 8s | Replica-timeout path buffers hints; suspect→alive transition delivers them |
| `AsymmetricPartitionHeals` | inbound blackhole 14s | Both sides keep writing; membership self-heals; siblings from the split merge everywhere |
| `HintLogSurvivesCoordinatorCrash` | blackhole replica, SIGKILL coordinator, restart past the GC window | Persistent hint log replays after crash and repairs the replica with anti-entropy disabled |
| `DecommissionPushesKeysToSuccessors` | SIGTERM | Push-on-leave moves solely-held keys to successors, no anti-entropy needed |
| `GracefulLeaveStrictConsistency` | SIGTERM under `consistency=all` load; subtests RF=3 of 3, RF=3 of 4, RF=1 of 3 | No strict write or read fails while a node leaves: the `leaving` notice moves writes to the next node before the drain, and reads still reach the leaving node until it is dead. RF=3 subtests also check each read returns the value just written. Regression test for #191, which failed every subtest before the `leaving` state |
| `QuorumLossThenClampedAvailability` | SIGKILL 2 of 3 | Writes 503 while gossip still believes the dead nodes alive, then resume once the healthy set shrinks (suspect verdict) |
| `GossipPacketLossStability` | 40% gossip drop | No false death verdicts; data path unaffected |
| `PeriodicHintDeliveryAcrossAsymmetricPartition` | inbound HTTP blackhole, gossip up, AE off | Periodic sweep delivers buffered hints with no dead→alive edge and no coordinator restart; failed sweeps re-buffer |
| `SloppyQuorumAlwaysWritable` | SIGKILL 1 of 4, RF=3, AE off | Once the victim is suspect, a `consistency=all` write succeeds via the next healthy node; the skipped owner's hint repairs it after restart |
| `LinearizableCASHealthy` | none | Racing CAS clients on shared keys produce a linearizable per-key history: one winner per generation |
| `LinearizableCASAcrossPrimaryFailover` | SIGKILL + restart mid-workload | The paxos round keeps CAS linearizable across the kill and restart; the outage window degrades to retryable 503s, never forks |
| `LinearizableCASAcrossPartition` | inbound blackhole 6s | The isolated node cannot assemble a majority (quorum denominators include dead members), so its rounds fail closed; history stays linearizable through heal |
| `LinearizableCASAcrossReplicaDeathNExceedsRF` | 5 nodes, RF=3: SIGSTOP a replica, then SIGKILL a second and SIGSTOP a third, then resume and restart | The key's voters stay put when failure detection drops two of its replicas, so the one live voter fails closed instead of forming a majority with nodes that never voted on the key; history stays linearizable (issue #199) |
| `RemoteDCOutage_LocalQuorumStaysAvailable` | blackhole a whole DC (3 processes) | `local_quorum` keeps serving from the surviving DC while a cluster-wide quorum 503s; writes accepted during the outage reach the remote DC after heal |
| `RemoteDCOutage_DefaultConsistencyStaysAvailable` | blackhole a whole DC, with `WRITE_QUORUM`/`READ_QUORUM` unset | Writes and reads with no `?consistency=` keep serving (the multi-DC default is `local_quorum`) while an explicit `quorum` 503s |
| `LongPartitionHealsWithoutRemesh` | inbound blackhole on every node until each holds the others dead, then heal with no `POST /nodes` | Every node sees every node alive again and every ring is full, through gossip alone. Regression test for #227: before probes of suspect and dead members, the cluster stayed split |
| `SeedJoin` | a 4th node joins with only `SEED_NODES`; subtests for RF=3, RF=1, the seed blackholed for the first 5s, and `SEED_NODES` with spaces and empty entries | The joiner finds the cluster without re-registration, leaves bootstrapping within the 30s grace, and serves every key it replicates, also at `consistency=one`. Regression test for #183 (seed bootstrap used the joiner's gossip port) and #184 (non-primary ranges under-replicated after a join) |

## Findings the harness surfaced

These are things learned while building and running this suite. They are
kept here because they are system behaviors, not test artifacts:

1. Anti-entropy repaired one random vnode per sync round. Deterministic
   round-robin fixed this. Random sampling gave keyspace coverage a
   coupon-collector expected time with an unbounded tail. `syncRound` now
   cycles through the sorted primary vnode ends, which bounds a full pass at
   exactly `vnodes x interval`. A pass still scales with vnode count (150
   vnodes at the 30s default is 75 minutes). So the harness keeps running
   `REPLICAS=8` with a 2s interval, to make convergence observable within
   test deadlines. See [Anti-Entropy](antientropy.md#one-vnode-per-tick-round-robin).
2. Anti-entropy primary ranges were computed once at startup. Rebuild on
   membership change fixed this. Each sync tick re-derives the primary ranges
   from the ring, which is a cheap comparison. It rebuilds the Merkle trees,
   with one store scan, only when membership actually changed them. A node
   that starts alone no longer considers itself primary for the whole
   keyspace forever.
3. A rejoining node's heartbeat restarts at zero. SWIM-style incarnation
   numbers fixed this. Previously, peers that remembered a node's
   pre-crash heartbeat ignored its gossip until the counter caught up, which
   took roughly its previous uptime in seconds. Now each node carries an
   incarnation epoch that dominates heartbeat when merging. On restart, the
   node refutes its stale entry by advancing its incarnation past what peers
   remember. A seed bootstrap reply guarantees that a node buried as `dead`
   still receives the gossip it needs to refute. See
   [Incarnation Numbers](gossip.md#incarnation-numbers). The harness still
   re-registers restarted nodes via `POST /nodes`, which now only speeds up an
   already-correct convergence.
4. Write quorum clamps to the live replica set (`min(W, len(replicas))`).
   A 3-node cluster that lost two nodes acknowledges single-copy writes. W is
   a consistency knob against the *current* ring, not a hard durability floor.
   `QuorumLossThenClampedAvailability` pins this behavior so that any future
   change to it is a conscious one. Since sloppy quorum, the clamp engages at
   the suspect verdict rather than waiting for the dead verdict to remove the
   node from the ring. This is because the healthy walk excludes suspects
   from the fan-out set.
5. Hints were only delivered on an alive *transition*. A periodic delivery
   sweep fixed this. During an asymmetric partition, the isolated node never
   looks dead to its peers, because its outbound gossip still flows. So hints
   buffered for it were never triggered for delivery, and repair fell to
   anti-entropy. A background sweep (`runHintDelivery`, 30s tick) now also
   delivers buffered hints to any currently-alive target, independent of any
   membership edge. To make retrying against a still-unreachable target safe,
   `DeliverHints` re-buffers any hint that fails to deliver instead of
   dropping it. It preserves the hint's original timestamp, so its TTL keeps
   counting from the original write. Anti-entropy remains the backstop for
   hints that age out before the target becomes reachable.
6. Merkle hashes were clock-blind. Folding vector clocks into entry hashes
   fixed this. Two replicas that held the same value at different clocks
   produced identical Merkle roots, so anti-entropy skipped them. For
   example, one received an earlier write attempt via a hint, and the other
   holds the final acknowledged one. The clock divergence persisted until
   the next write or read repair. `QuorumLossThenClampedAvailability` surfaced
   this once the deterministic sync cadence made convergence timing reliable
   enough to expose it. The entry hash now XORs each sibling's value hash with
   a canonical hash of its vector clock.
7. Primary-serialized CAS was not linearizable across membership churn.
   Paxos-backed CAS fixed this. The problem surfaced the moment porcupine
   checking replaced spot assertions. Under a node kill or an asymmetric
   partition, racing CAS clients produced histories that no sequential CAS
   register could explain. The checker's diagnosis showed three signatures
   with one root cause. CAS serialized against the *current primary's local
   state* only, and membership churn changed which node that was without
   moving the state along. A new primary that never received the last
   acknowledged write served stale reads. It also accepted a CAS from the
   superseded value, which forked the history into siblings that later
   surfaced as conflict reads. The fix is one single-decree paxos round per
   CAS, with serial reads through the prepare phase
   ([Client Consistency](client-consistency.md#paxos-per-key-not-a-primary-and-not-raft)).
   After it, `LinearizableCASAcrossPrimaryFailover` and
   `LinearizableCASAcrossPartition` flipped from detectors to hard
   assertions. Getting them green surfaced three sub-findings, which the
   protocol docs now carry:
   - A partitioned node that declares its peers dead must not shrink the
     paxos quorum to itself (disjoint majority-of-one).
   - A retrying coordinator must recognize its own mutation in the committed
     state after a rival round resurrects it. Otherwise it returns a false 412
     for a write that committed.
   - Accepted debris at or below a committed ballot is a dead round's
     leftover. It must never be "finished" over the newer commit. Acceptors
     track and report their highest committed ballot for exactly this.

   See [History Checking](history-checking.md).
8. Member snapshots were shared pointers. Copy-on-read fixed this, and the
   simulation harness surfaced it. See the
   [simulation findings](simulation.md#findings) for the full account. The
   numbering continues here so that the findings stay one list.
9. Version collision on retry from a stale base. The fix raises the
   coordinator's own counter to its local high-water mark before
   incrementing. The simulation harness surfaced it. Two different values
   could share one vector clock, which is a divergence that anti-entropy can
   never repair. See the [simulation findings](simulation.md#findings).
10. A downtime-gate wipe under-replicated committed CAS values. Bootstrapping
    rejoin fixed this. The history checker surfaced it the moment finding
    #7's fix made the failover scenario a hard assertion. A SIGKILLed node
    rejoined through the downtime gate with an empty store, but it kept
    voting in paxos quorums immediately. Commit acks at majority, so after
    the wipe a committed value could be down to a single surviving store
    copy. A serial read whose prepare majority was {the wiped node, the
    replica that commit never reached} then honestly merged to stale or
    absent state. The next CAS then chained from that state (one forked
    generation, one stale read per occurrence). Ballot safety was
    never the issue. The issue was the replication of the decided *value*.
    Now a node whose gate discard actually threw away data rejoins as
    bootstrapping. It is excluded from read sets and from paxos voting, but
    it still counts in the quorum denominator, like dead members. It waits
    for peers and pulls its entire replica set back
    (`BootstrapReplicaRanges`). Only then does it clear the flag. A wiped node with no peers
    within a grace period serves standalone.
    `LinearizableCASAcrossPrimaryFailover` asserts linearizability again.
    The scenario that surfaced both #7 and #10 is the regression test for
    both fixes.
11. A partition that outlasted the suspect timeout never healed. Probes of
    suspect and dead members fixed this. A node gossiped only to peers it
    held alive or leaving. Once both sides of a partition held each other
    dead, neither sent the other a datagram again, and the cluster stayed
    split until a restart or a `POST /nodes`. The harness hid it, because
    `waitFullRing` re-registers every missing member after a heal. An early
    version of the flapping-member simulation hit it every time. Each round
    now also probes one suspect or dead member
    ([Gossip](gossip.md#probing-suspect-and-dead-members)).
    `LongPartitionHealsWithoutRemesh` and the simulation's
    `TestSimLongPartitionHealsWithoutRemesh` heal with no re-registration,
    using `waitFullRingNoRemesh`.

## Extending the suite

New scenarios compose from the same pieces:

- `newCluster` sets the per-test topology and quorum config.
- Fault primitives on `cluster`/`node` (`kill`, `shutdown`, `pause`, `resume`,
  `restart`, `isolate`, `heal`, proxy latency and drop knobs) inject faults.
  A killed node restarts with its data. Call `outlastGCWindow` between
  `kill` and `restart` to make it come back wiped by the downtime gate, as
  if it had been down past the GC window.
- `waitFullRing` re-registers missing members while it waits, which speeds
  up rejoins. A scenario about whether gossip repairs membership on its own
  uses `waitFullRingNoRemesh`, which only watches.
- `newWorkload` generates load with history.
- `newCASWorkload` + `verifyLinearizable` produce porcupine-checked CAS
  histories.
- `verifyDurability` / `verifyConvergence` check the invariants.

Keep scenarios deterministic where possible, with seeded writes and explicit
fault windows. Lean on the invariant checkers rather than sleeping and
asserting exact states.

Related: the storage engine has a separate randomized model test
(`TestStoreRandomOpsAgainstModel` in `internal/store`). It drives random
put/delete/flush/compact/crash-reopen sequences against an in-memory model.
This covers single-node LSM correctness at much higher operation counts than
process-level tests can.
