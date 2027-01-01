# Client Consistency (`api`, `internal/paxos`, `internal/store`)

> Conditional writes that refuse to create siblings, serial reads that never
> regress, and session clocks that close the read-your-writes gap.

## Overview

The base system is eventually consistent. A sloppy-quorum write can land on replicas that a later quorum read never touches, and a concurrent write always produces siblings for the client to resolve. Three opt-in mechanisms tighten this per request, without changing the default path:

- Conditional writes (CAS). `?cas=true` on PUT/DELETE turns the request's `clocks` field into a precondition. If a write's clock does not dominate the current state, the write is rejected with 412 instead of becoming a sibling. This gives lock-like semantics to clients that want them. Every CAS runs one single-decree Paxos round among the key's replica set (the Cassandra lightweight-transaction shape). So writers racing through *any* coordinators serialize on ballot order and majority intersection instead of forking history.
- Serial reads. `GET ?consistency=serial` runs the Paxos prepare phase. This is a linearizable read that observes every decided CAS write and never regresses. It costs a majority round trip and acceptor writes.
- Session guarantees. Every coordinator write and read returns the resulting vector clock in an `X-Session-Clock` response header. If a client sends that clock back on a later GET, the client is guaranteed a result that dominates it, or a 503 if the cluster cannot currently prove it. This gives read-your-writes, and monotonic reads when the client advances the clock after each read.

Session guarantees ride the existing vector clock machinery. CAS and serial reads add one consensus round per operation, and nothing else.

## How It Works

### The CAS round

A normal write merges into the sibling set. Dominated siblings are replaced, and concurrent ones accumulate. A CAS write instead runs one Paxos round, coordinated by whichever node received the request. The round runs among the key's **seats**: the health-ignoring walk of a ring that keeps every member ever seen, dead ones included. Quorums must come from a stable set. The healthy walk resizes with gossip verdicts, and the placement ring drops dead members, so with more nodes than replicas its walk would move on to a node that never voted on the key. The round's majority is over the replication factor, capped by total known membership *including dead members*. That keeps a partitioned node that has declared its peers dead from shrinking the quorum to itself (see the safety notes below).

1. **Prepare.** The coordinator mints a ballot and asks every replica to promise it. The ballot is a wall-clock-seeded counter that folds in every rejection the coordinator has seen, tie-broken by node id. Each promise carries three things. The first is the replica's committed state for the key, so the prepare doubles as the quorum read. The second is any accepted-but-uncommitted mutation from an earlier round. The third is the highest ballot the replica has seen commit. The phase returns at a majority of promises. A rejection carrying a higher ballot triggers a bounded retry with a fresh ballot.
2. **Finish in-flight rounds.** Suppose a promise carries an accepted mutation whose ballot lies *above every committed ballot the promises report*. Then a previous coordinator vanished between accept and commit. That mutation may already hold a majority of accepts, i.e. be *decided* without having been applied. The coordinator re-proposes it under its own ballot and commits it, then returns a retryable 503, because deciding a new mutation on top of an unfinished decision is how updates get lost. There is one exception. If the in-flight mutation was this request's own earlier attempt, it counts as success instead. Accepted debris at or below a reported commit is the opposite case, the leftover of a round that *lost*. The coordinator ignores it, because re-proposing it would overwrite the newer committed value.
3. **Precondition.** The write's version is the client's `clocks` plus the coordinator's own increment. An absent `clocks` field is *not* bootstrapped. It is the precondition "no current value exists". The version must causally dominate **every** committed sibling in the dominance-merge of the promises' states. That merge is the freshest state any majority can prove, so a replica that missed a write cannot vouch for a stale precondition. Failure returns 412 with no side effects. The exception is a retry. If an earlier attempt of this same request already proposed, no-side-effects can no longer be proven, and the client gets a retryable 503 instead.
4. **Propose.** The mutation goes to every replica, and a majority must accept. It is self-contained (key, value, tombstone flag, full version clock, ballot), so any later coordinator can finish it verbatim. Acceptors reject ballots below their promise, and that is what serializes racing writers.
5. **Commit.** Every replica applies the decided mutation through the normal store path. Its version dominates, so the merge resolves to one sibling. The round's accepted state is then cleared. **A majority of commit acks is required before the 204**, so serial reads can rely on intersection. Stragglers are hinted, and anti-entropy remains the backstop. The write's clock returns in `X-Session-Clock`.

A retry with the same precondition mints the same version. Suppose a rival round resurrected and committed this coordinator's mutation while this coordinator saw only timeouts. The matching version is how the coordinator recognizes its own mutation in that case. The committed sibling carries this request's exact version and value, so the answer is 204, not a false 412.

### Serial reads

`GET ?consistency=serial` runs step 1 and, when needed, step 2. It then dominance-merges the promises' committed states and responds like a normal read: single value, 404 for a tombstone, siblings for a conflict, observed clock in `X-Session-Clock`. Finishing in-flight rounds is not optional. A round accepted by a majority but committed to only one replica is already decided. So a plain quorum read that happens to include that replica shows the new value, while the next read misses it. That is a regression. The prepare intersects the accept majority, so a serial read always learns of the decision and completes it before answering.

### Session Clock Flow

1. `PUT /keys/k` returns `X-Session-Clock: {"node1": 3}`, which is the clock of the write just performed. DELETE returns the tombstone's clock the same way.
2. The client stores that clock (per key) and sends it as an `X-Session-Clock` request header on a later `GET /keys/k`.
3. The coordinator performs the normal quorum read and merges sibling sets. It then folds all surviving clocks into their componentwise maximum. It checks that this covers the session clock, which means every counter in the session clock is less than or equal to the observed one.
4. If the quorum result does not cover the session clock, the coordinator escalates once. It re-reads from **every** replica in the read set and re-merges. This closes the sloppy-quorum window where the initial R responses happened to come from replicas the write never reached.
5. If even the full replica set cannot produce a covering result, the read fails with 503. The client retries. Hinted handoff or anti-entropy will deliver the missing write.

Every coordinator GET response returns the observed merged clock in `X-Session-Clock`, including the 404 served for a tombstone. So a client can advance its session clock after reads as well as writes, and thereby get monotonic reads.

## Design Decisions

### Paxos Per Key, Not a Primary and Not Raft

The choice is that every CAS runs a single-decree Paxos round among the key's replicas. There is no designated primary and no long-lived leader. Acceptor state (promises, accepted mutations) is per-key, and the acceptor persists it to its own append-only log before every reply.

The previous design serialized CAS through the key's primary replica, with one mutex and no consensus protocol. [History checking](history-checking.md) demonstrated exactly why Cassandra didn't stop there (fault-harness finding #7). Membership churn moves the *primary role* without moving the *state*. So a new primary that missed the last acknowledged write served stale reads and accepted a CAS from the superseded value, forking history. Paxos replaces the "everyone agrees on the primary" assumption with majority intersection. No two rounds can both decide without sharing an acceptor, no matter how ring views churn, and the shared acceptor's promise arbitrates. Raft per token range was rejected too. Its leader lifecycles would have to be reconciled with vnode ownership churn, which is the same failover problem again. It would also bring log and snapshot machinery this system doesn't otherwise need. Leaderless per-key rounds have no failover at all.

Three details carry the safety argument through the failure modes the harnesses actually produced:

- Voters never move because nodes are down. A dead replica keeps its seat, so the voters for a key stay the same through a partition or a replica death. If they moved, each side of a partition could find a full replica set of its own and commit its own rounds, and a new majority could miss a committed value (issue #199). A member keeps its seats for good, so a node that never comes back leaves its keys with one failure of CAS headroom until a node with the same ID rejoins.
- Quorum denominators never shrink because nodes are down. The majority is computed over the replication factor capped by total known membership *including dead members*. Without this rule, a node isolated by an asymmetric partition declares its peers dead and drops them from its ring. It then resolves a replica set of one and becomes a disjoint "majority of one". The fault harness forked exactly this way before the rule was added. A dead replica still counts toward the quorum size. It just cannot vote.
- Promises survive crashes. The acceptor fsyncs every state change to `DATA_DIR/paxos` before its reply leaves the node. That log is replayed and compacted to one record per key on open. A promise that a crash can revoke is how two majorities accept conflicting values. In memory-only mode the acceptor is memory-only too, matching the store's durability.
- A wiped store forfeits the vote until repaired. Promises are only half of what a prepare reports. The other half is the replica's committed state. A node whose [downtime gate](persistence.md) discarded its data can no longer vouch for the keys it replicates, even though its promises survived. It rejoins as bootstrapping until it has pulled its entire replica set back. While bootstrapping, it is excluded from voting but still counted in the denominator. Otherwise a prepare majority leaning on its absent state merges to stale history (finding #10).

The tradeoff is that CAS is still CP-flavored in an otherwise-AP system. It now needs a *majority* of the key's replicas rather than one designated primary. That is strictly more available under failover, since a dead replica no longer blocks CAS at all, but it still fails closed under quorum loss. Each CAS costs three fan-out phases instead of one forwarded hop, and each phase returns at majority. Contended rounds duel on ballots and resolve by bounded retry with backoff. So under heavy contention clients see retryable 503s rather than a queue. The linearizability checker that found finding #7 runs as a hard assertion over kill, restart, and partition scenarios. Those ran with as many nodes as replicas, so every ring walk was the whole cluster and could not show voters moving. A five-node, RF 3 replica-death scenario now runs too, and it caught the moving-voter fork (issue #199).

### Fail Closed on Unsatisfiable Session Reads

The choice is that a session read that cannot be covered even by the full replica set returns 503, not the freshest available result.

Returning the freshest available data with a "best effort" flag would make the header advisory. It would also force every client to re-implement the staleness check. Failing closed makes the guarantee real, because a 200 response provably dominates the session clock. The client's recovery is a plain retry. Hint replay (event-driven, seconds) or anti-entropy (30-second cycle) bounds the window.

The tradeoff is that a session clock can outlive the state that proves it. The clearest case is a deleted key whose tombstone has been garbage-collected. A client still carrying the tombstone clock gets 503 until it drops its session state. Session clocks should be treated as short-lived request context, not durable client state. Their useful lifetime is well inside the tombstone GC TTL.

### Escalate Once to All Replicas, Not Incrementally

The choice is that on a session miss the coordinator re-reads the entire read set in one round, rather than widening the quorum one replica at a time.

The miss already cost one round trip. Incremental widening would cost up to RF minus R additional sequential rounds in the worst case. One parallel full-set round bounds the total at two round trips and reuses the existing fan-out machinery. The escalated read also feeds read repair with the most complete picture. So the replica that caused the miss is repaired as a side effect, and the next session read usually succeeds at quorum.

The tradeoff is that a session miss reads RF replicas even when R+1 would have sufficed. Misses are the rare path, because they require the quorum read to dodge every replica the write reached. So the simpler bound wins.

## See Also

- [Replication](replication.md) - vector clocks, quorum, and the sibling model both features build on
- [Read Repair](read-repair.md) - repairs the stale replica that caused a session escalation
- [Hinted Handoff](hinted-handoff.md) - delivers the missed write that a failed session read is waiting for
- [API Reference](api.md) - request and response formats for `?cas=true` and `X-Session-Clock`
