# Data Migration (`api`)

> Handles key movement when nodes join or leave the ring.

## Overview

When the cluster topology changes, keys need to move. A new node must acquire the keys in every vnode range it will replicate before it can serve reads. A departing node must transfer its keys to successors before it goes offline. Data flows in opposite directions in these two scenarios: the node pulls on join and pushes on leave.

## How It Works

### Join - Pull-Based Migration

When a new node starts with `SEED_NODES` set, it marks itself as bootstrapping and begins the following sequence:

1. Gossip exchange with seed nodes propagates the bootstrapping flag to the cluster.
2. Existing nodes see the new node as bootstrapping and exclude it from coordinator-role read replica sets.
3. The new node starts accepting replica sub-requests (`X-Proxied-From`), so it can receive writes during migration.
4. The new node waits until it has learned at least one peer. It resends the bootstrap datagram to the seeds every second while it waits, because the first datagram can be lost or answered late. With only itself on the ring, the node would find no one to pull from. If no peer answers within 30 seconds, the node concludes it is the first node and serves standalone.
5. The new node calls `handler.Bootstrap()`, which identifies every vnode range it will replicate from the ring: the ranges where it is primary and the ranges where it is a later replica. At RF>1 it needs both, because the peer that it pushes out of a range evicts its copy when the flag clears, whatever the new node's position in that range. The sources for each range are the nodes that held it before the join: its replica set on a copy of the ring without the new node. That set includes the old owner, which gives the range up. At RF=1 the old owner is the only copy. For each range and bucket, the node issues `GET /sync/bucket-keys` followed by `POST /sync/keys` to each source, to pull all entries in those ranges. A non-200 reply counts as a failure.
6. Pulled entries are merged into the local store through the standard vector clock path. If the local store rejects an entry (for example, the disk is full), the pull of that range counts as a failure.
7. If a pull from any source fails, the node retries that range with backoff (0.5 s, doubling, capped at 10 s) until it succeeds. A source in another DC gets the cross-DC replica timeout, so a WAN round trip does not fail every attempt. It stays bootstrapping while it retries, and also if it shuts down before every range is pulled. Peers evict the handed-over ranges when the flag clears, so clearing it early would lose them.
8. On completion, the node calls `ml.SetBootstrapping(selfID, false)`, and gossip propagates the state change.

### Bootstrapping State Machine

```
start with SEED_NODES
        │
        ▼
[bootstrapping=true] ──► gossip propagates
        │
        │ data pull from replicas
        │
        ▼
[bootstrapping=false] ──► gossip propagates
        │
        ▼
each peer receives transition ──► CleanupStaleKeys()
```

While bootstrapping, the node:
- Rejects coordinator-role reads and writes with 503
- Accepts replica sub-requests (writes with `X-Proxied-From`)
- Is excluded from other nodes' read replica sets
- Is excluded from paxos CAS quorum voting, while still counting toward the quorum denominator, like dead members

When bootstrapping clears, each peer that receives the `MemberBootstrapped` gossip event calls `CleanupStaleKeys`. That call evicts every key whose replica set no longer includes the peer, including keys where the new node is a later replica rather than the primary. This is safe only because the new node pulled all of its replica ranges before it cleared the flag (#184).

### Rejoin After a Downtime-Gate Wipe

The same state machine covers a second entry point: a node whose [downtime gate](persistence.md) discarded non-empty local storage. This node marks itself bootstrapping even without `SEED_NODES` and waits for membership. Peers arrive via seeds, gossip, or re-registration. If the node is still alone after a grace period, it serves standalone. It then pulls its entire replica set with `BootstrapReplicaRanges()`, the same ranges a joiner pulls. Failed ranges are retried the same way as on join. A wiped rejoiner previously vouched for everything it replicates. Letting it vote in read sets or CAS quorums with absent state serves stale history (fault-harness finding #10).

### Leave - Push-Based Migration

On `SIGINT` or `SIGTERM`, the node first gossips that it is `leaving` and then stops taking writes (see [Operations](operations.md#shutdown)). Then it calls `PushKeysToSuccessors`. It iterates the locally-held keys that this node replicates on the current ring, and finds each key's alive successor nodes on a copy of the ring with this node removed. These are the nodes that will own those keys after this node is gone: the replicas that already hold the key, plus the node that inherits this node's slot. At RF=1 that new owner is the only target, so the push is the only copy the key keeps. It then sends one batched `POST /sync/push` request per successor with all relevant entries. A local key that this node does not replicate is left behind. Such a copy is not reached by deletes, so pushing it could bring the key back after its tombstone is collected (#202).

The receiving nodes apply the entries through the standard vector clock merge path. A tombstone carries its original write time (`tomb_at`), as it does in anti-entropy, so the new owner keeps the tombstone's GC window instead of starting a new one. A successor whose store rejects an entry answers 503, and the leaving node logs that push as failed. After the push, gossip broadcasts this node as dead to the cluster, and successors update their rings.

While the push runs, peers see the node as `leaving` ([#191](https://github.com/colingraydon/Continuum/issues/191)). They send new writes to the next healthy node, which is the node the push also goes to, and they still read from the leaving node. The leaving node refuses writes during the push, because a write that arrived after the push scanned its key would not be pushed. It keeps answering replica reads until its dead notice has spread. So requests that need every replica (`consistency=all`, or a quorum equal to the replication factor) keep working while the push runs.

## Design Decisions

### Pull on Join over Push on Join

The joining node pulls its own data from existing replicas.

The alternative is push-on-join. Every existing node detects the join via gossip and proactively pushes all keys that should belong to the new node. Pull is simpler for two reasons.

First, only the joining node knows which ranges it owns, because its position on the ring determines them. Existing nodes would each need to compute which of their keys now belong to the new node. That computation is correct, but it is redundant across all N existing nodes at the same time.

Second, push-on-join leads to redundant data transfer. If a key has 3 replicas and the new node's primary range overlaps with all three, all three existing nodes might push the same key. The joining node would receive 3 copies of the same entry and need to merge them. Pull keeps this under the joining node's control: it chooses which sources to ask for each range. Today it asks every node that held the range, so it does not miss the old owner's copy, and the vector clock merge makes the repeated entries harmless.

The tradeoff is that pull requires the joining node to make N HTTP requests (one per vnode range, potentially one per replica). In request count, this is chattier than a single push from one well-chosen node. For large clusters with many vnode ranges, the bootstrap time is proportional to the number of ranges and the size of their key sets.

### Push on Leave over Wait-for-Anti-Entropy

The departing node actively pushes its keys to successors before shutting down.

The alternative is a graceful drain without data migration. The node stops accepting traffic, lets HTTP requests drain, and relies on anti-entropy to detect the divergence and repair it after the node is gone. The problem is that after the node is removed from all rings, anti-entropy runs only on the remaining nodes. Keys that were exclusively on the departing node (with no replica copies elsewhere) would be lost permanently. Keys with replicas are safe, but a planned departure should not be indistinguishable from a sudden crash.

Push-on-leave also reduces the anti-entropy catch-up window. The successors receive the keys synchronously during shutdown, so they do not wait up to 30 seconds for the next sync cycle to detect missing keys.

The tradeoff is that shutdown is slower. It blocks until `PushKeysToSuccessors` completes, which involves HTTP requests to all alive successors. If a successor is slow or temporarily unreachable, the shutdown holds until the request times out: `REPLICA_TIMEOUT_MS` for a successor in the same DC, the cross-DC replica timeout for one in another DC.

### Bootstrapping Flag over a Separate Coordinator Registry

A `Bootstrapping` field on the member entry in the gossip `MemberList` signals readiness state.

The alternative is a separate in-memory registry in the coordinator that tracks which nodes are bootstrapping. The registry would need to be kept in sync with gossip and consulted on every read fan-out. A field on the member entry is cheaper. Gossip already propagates it to all nodes, and nodes consult it naturally when they read the member list for replica set selection.

The tradeoff is that the bootstrapping flag is part of the gossip protocol surface. Any change to its semantics requires updating all nodes simultaneously. The flag is also a binary state, so there is no way to express partial bootstrap completion (e.g., "50% of ranges migrated"). A more sophisticated migration protocol with progress tracking would need a separate registry.

## See Also

- [Gossip](gossip.md) propagates the bootstrapping flag and the alive/bootstrapped transitions.
- [Ring](ring.md) determines vnode range ownership for both pull and push.
- [Anti-Entropy](antientropy.md) is the background fallback for anything missed during migration.
- [API](api.md) has the sync endpoints used during both join pull and leave push.
