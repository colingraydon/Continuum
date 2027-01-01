# Replication (`api`)

> Fans writes to N replicas and reads from R, resolving conflicts through vector clock causality.

## Overview

The replication layer coordinates writes and reads across multiple nodes. Any node can serve as coordinator for any key. There is no designated primary for a key at the coordinator level. The anti-entropy layer has its own notion of a primary, but that is separate. A coordinator fans the operation to the replica set, waits for quorum, and returns to the client.

## How It Works

### Replica Set Selection (Sloppy Quorum)

`ring.GetHealthyReplicationNodes(key, replicationFactor)` walks clockwise from the key's ring position. It collects the first N distinct nodes that gossip currently considers alive. When nodes advertise a failure-domain zone (`SELF_ZONE`), the walk first spreads the intended owners across distinct zones. As a result, losing one rack or availability zone costs at most one replica of any key (see [Ring](ring.md)). Above the zone sits the data center (`SELF_DC`). With per-DC replica counts configured, the walk places a full replica set in each DC, and `local_quorum` acknowledges from the coordinator's own DC alone; see [multi-DC](multi-dc.md).

When a strict replica is suspect, leaving, or dead-but-still-seated, the walk skips it and pulls in the next healthy node as a substitute. This is Dynamo's sloppy quorum. The walk prefers a substitute from a zone that the healthy set does not already cover. Each skipped node is reported as an intended owner, so the coordinator can buffer a hint for it. With every strict replica healthy, the result is exactly the strict set. Bootstrapping nodes are excluded from the read replica set, but they still accept replica sub-requests.

A `leaving` owner is a node in a graceful shutdown (see [Operations](operations.md#shutdown)). Writes skip it like any unhealthy owner. Reads add it back: a read asks the healthy set plus each leaving owner that is not bootstrapping, and waits for one more answer per leaving owner than the level asks for, capped at the nodes it asked. The leaving owner holds every value it took before the leave, and the substitutes hold what was written since, so the extra answer keeps the read overlapping both. At RF=1, for example, a read of a leaving node's key asks the leaving node and its substitute and waits for both. The leaving node answers replica reads until its dead notice has spread. Scans (`GET /keys`) also include leaving nodes. The paxos voter set is not changed: a leaving node keeps its seat and keeps voting until it is dead.

### Write Path

1. The coordinator increments its own vector clock entry for this key. It stores the value locally and counts as one ack, but only when self is in the key's healthy replica set. A coordinator outside the replica set keeps no copy: deletes go to the replicas alone, so its copy would miss them, outlive the tombstone's GC, and come back in scans and in its leave push (#202). Counting it toward W would also let a write reach W acks with only W-1 replicas holding it, and an R read of the other replicas could miss it (#201).
2. Goroutines fan the write to the healthy replica set simultaneously, with `X-Proxied-From` set to the coordinator's ID.
3. The coordinator waits on a buffered channel for W acks. As soon as it receives W (including self when self is a replica), it returns 204.
4. A background goroutine drains the remaining in-flight goroutines. Any replica that fails gets a hint buffered in the hint store. So does every unhealthy strict replica that the walk skipped.
5. If quorum cannot be reached, the coordinator returns 503.

Replicas that receive a write with `X-Proxied-From` set are in the replica role, not the coordinator role. They store the write without further fan-out and without buffering hints.

### Read Path

1. The coordinator fans a read to the same healthy replica set that the write path uses, so a substitute that absorbed a sloppy write is included.
2. It waits for R responses.
3. It merges all returned sibling sets into a canonical result. Merging means taking the union of all siblings and then applying vector clock dominance. If sibling A's clock happens-before sibling B's clock, A is dropped. Only causally concurrent siblings survive.
4. If a replica's response was a proper subset of the merged result, a background goroutine repairs that replica asynchronously (read repair).
5. The coordinator returns the merged result to the client.
6. If fewer than R replicas respond, the coordinator returns 503.

### Vector Clocks

Each write carries a `VectorClockVersion`, which is a map from node ID to a logical counter. Before it stores and replicates the write, the coordinator raises its own counter to the highest value it has locally issued for the key, then increments it. The raise is a uniqueness guarantee. A client retrying from a stale clock base through the same coordinator must never receive the exact version of an earlier write for a different value. Equal clocks are treated as idempotent duplicates everywhere (merge, repair, anti-entropy). So a collision would leave replicas permanently split on which value the version names (simulation finding #9).

A coordinator that does not own the key cannot use that local high-water mark. It keeps no copy of keys it does not replicate, and a copy it once held may have been evicted after a ring change. If it derived its counter from local state alone, a blind write would mint the same clock as its previous write to the key, and every replica would drop the new value as a duplicate while still acknowledging it (#200). So a non-owner coordinator takes its counter from a node-wide monotonic source instead. The source is seeded from wall time in microseconds, in the same way as paxos ballots, so it also stays above its earlier values across a restart. Its counters are therefore large numbers such as `1767225600000000`. They stay below 2^53, so a client that reads clocks as JSON numbers in a float64 still gets them exactly. Only the coordinator's own entry changes. A blind write through a non-owner still dominates the values that coordinator wrote before, and it is concurrent with values written through other coordinators, exactly as before.

```json
{ "clocks": { "node1": 3, "node2": 1 } }
```

This clock means node1 has coordinated 3 writes to this key and node2 has coordinated 1. Any replica that received all writes coordinated by both nodes would accept this as current.

Conflict detection uses the standard partial order:

- Clock A **happens-before** B if every counter in A is <= the corresponding counter in B and at least one is strictly less. B dominates, and A is dropped.
- **Concurrent** clocks are clocks where neither happens-before the other. Both values are kept as siblings.
- **Equal** clocks are idempotent, so there is no change.

### Siblings

When concurrent writes produce siblings, the read response returns a `siblings` array instead of a single `value`:

```json
{
  "siblings": [
    { "value": "alice", "clocks": { "node1": 2 } },
    { "value": "bob",   "clocks": { "node2": 1 } }
  ]
}
```

A later write that passes a clock dominating all sibling clocks resolves the conflict. The application is responsible for choosing the resolution strategy, such as union, higher counter, CRDT merge, or user prompt.

### Quorum Configuration

| Parameter | Default | Meaning |
| --------- | ------- | ------- |
| `REPLICATION_FACTOR` | 3 | Replicas per key |
| `WRITE_QUORUM` | majority (`RF/2 + 1`) | Acks required before returning 204 |
| `READ_QUORUM` | majority (`RF/2 + 1`) | Responses required before returning result |

With RF=3 and W=R=2, the system tolerates one node failure for both reads and writes. Setting `READ_QUORUM=1` gives the lowest-latency reads, at the cost of potentially stale data. Setting `READ_QUORUM=REPLICATION_FACTOR` gives the strongest read consistency, but reads fail if any replica is down.

### Per-Request Consistency

The process-configured W and R are defaults, not fixed limits. Any key request can override them with `?consistency=one|quorum|all` (`one`=1, `quorum`=RF/2+1, `all`=RF; see [API](api.md)). This lets a single deployment serve mixed workloads, instead of forcing one durability/latency point per process. For example, a session write can demand `all` while a dashboard read takes `one`. An unrecognized level is rejected with 400 before any local write, so a typo cannot half-apply. The resolved quorum is clamped to the available replica set exactly like the configured values. `DEFAULT_CONSISTENCY` sets a named level as the default in place of W and R. A multi-DC node uses `local_quorum` as that default unless W or R is set (see [multi-DC](multi-dc.md#configuring-it)).

In a multi-DC deployment, `local_one` and `local_quorum` narrow *which* replicas may acknowledge. Only replicas that share the coordinator's data center count, and the quorum is sized against that DC's own replica target rather than the cluster-wide RF. The fan-out is unchanged: every DC still receives the write. So the coordinator simply stops waiting once its own DC has answered. See [multi-DC](multi-dc.md).

> **Failure Mode - Quorum Not Met**
>
> If fewer than W replicas acknowledge a write, the coordinator returns 503. The write was not lost. It landed on however many replicas responded before quorum failed, and anti-entropy will propagate it. The client should treat 503 as "unknown state" and implement idempotent retry with the returned or a higher vector clock. With sloppy quorum, this only happens in two cases. Either fewer than W *healthy* nodes exist anywhere on the ring, or a replica that gossip still believes alive fails mid-request (e.g. in the seconds between a crash and the suspect verdict).

> **Failure Mode - Concurrent Writes**
>
> If two clients write to the same key simultaneously and their writes land on different coordinators, the writes will produce siblings. Neither write is lost, and the next read surfaces both values. This is the correct behavior, because surfacing the conflict gives the application the information needed to resolve it correctly.

## Design Decisions

### Vector Clocks over Last-Write-Wins

The choice is per-node logical counters that track causality.

Last-write-wins (LWW) is simpler. On conflict, it keeps the value with the higher wall-clock timestamp and discards the other. Cassandra uses LWW by default. The problem is that LWW silently loses writes. If two clients write concurrently, one update will disappear with no indication to either client or the application.

Vector clocks detect concurrency without requiring synchronized clocks. If two writes are concurrent, both are preserved as siblings, so no write is silently discarded. The conflict is made visible, and the application can resolve it with full information.

The tradeoff is that reads can return multiple values. The application must handle siblings, and it cannot assume a single canonical value. This pushes conflict resolution logic to the client layer. That is where the domain semantics to resolve it correctly live (a shopping cart is merged by union, a counter is merged by max, etc). For applications that cannot handle siblings, LWW is simpler, at the cost of occasional silent data loss.

### Sibling Surfacing over Silent Resolution

The choice is to return all causally concurrent siblings to the reader.

The alternative is server-side conflict resolution. The server picks a winner using a deterministic rule (e.g., lexicographic value, highest clock sum) and returns only the winner. This avoids returning siblings to clients. The problem is that any deterministic rule that does not know the application semantics will sometimes pick the wrong value. A merge of two concurrent counter increments should produce the sum, not the lexicographically larger one.

The tradeoff is that clients must handle `siblings` arrays in responses. This is more complex than a guaranteed single-value response. The API surface is larger, and client code must branch on the presence of siblings.

### Sloppy Quorum over Strict

The choice is that the coordinator walks past unhealthy replicas to the next healthy nodes on the ring. It counts the substitutes toward W and buffers a hint for each skipped intended owner.

Under a strict quorum, ring position fixes the replica set. If W of a key's N home replicas are down, the write is rejected, even when the rest of the cluster is idle and healthy. The fault harness surfaced the practical consequence. A single suspect node made every key it hosted unwritable at W=RF until gossip removed it from the ring. Sloppy quorum restores Dynamo's "always writable" property. A write succeeds as long as *any* W healthy nodes exist, because substitutes fill in for unhealthy home replicas. The write is never silently redirected. Each skipped owner gets a hint carrying the value, so hinted handoff (or anti-entropy as backstop) repairs the intended owner when it returns. Reads use the same healthy walk, so a substitute that absorbed a write serves it until repair completes.

The tradeoff is that W no longer counts only home replicas, which weakens read-your-write further at the margins. A read issued after gossip has re-verdicted a node can hit a different set than the write used, and so miss the substitute's copy until read repair or hint delivery closes the gap. Quorum clamping also engages earlier. The healthy walk excludes suspects immediately, so a shrunken cluster accepts writes at the suspect verdict rather than waiting for ring removal. Both are deliberate. This system consistently chooses availability plus convergence (hints, read repair, anti-entropy) over blocking.

### Background Goroutine for Post-Quorum Replica Failures

The choice is to drain remaining in-flight replica goroutines in a background goroutine after quorum is met.

The coordinator breaks out of the result collection loop as soon as it receives W acks. Goroutines for the remaining replicas are still in-flight. There are three options for handling them:

- Wait for all. This is bad, because it adds up to `REPLICA_TIMEOUT_MS` to latency in the worst case.
- Ignore them. This is bad, because it misses failures that occur after the quorum break and loses the chance to buffer hints.
- Drain them in the background. This is the chosen option.

The client gets 204 at quorum, and hint bookkeeping happens concurrently.

The tradeoff is that the background goroutine adds a small amount of ongoing goroutine overhead per write when replicas are slow. In a healthy cluster where all replicas respond quickly, the goroutine exits almost immediately. The cost is bounded by `REPLICA_TIMEOUT_MS`.

### X-Proxied-From Header for Replica Identification

The choice is a single HTTP header that distinguishes replica sub-requests from coordinator requests.

A replica that receives a write with `X-Proxied-From` set stores the value without fanning out further and without buffering hints. Without this distinction, a replica would treat a write it received as a new coordinator write, which triggers another fan-out and another round of vector clock increments.

The tradeoff is that the header is an informal contract. Any caller that sets it will bypass fan-out and quorum checks. This is intentional, because anti-entropy sync, read repair, and hinted handoff all need to write directly to replicas without triggering coordinator behavior. The header serves as a role signal, not an authorization mechanism.

## See Also

- [Ring](ring.md) - provides the healthy replica set via `GetHealthyReplicationNodes`
- [Hinted Handoff](hinted-handoff.md) - records hints for failed replica writes and skipped intended owners
- [Read Repair](read-repair.md) - repairs stale replicas after quorum reads
- [KV Store](https://github.com/colingraydon/Continuum/blob/main/internal/store/store.go) - implements the vector clock conflict resolution logic
- [Operations](operations.md) - `REPLICATION_FACTOR`, `WRITE_QUORUM`, `READ_QUORUM`, `REPLICA_TIMEOUT_MS`
