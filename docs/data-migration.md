# Data Migration (`api`)

> Handles key movement when nodes join or leave the ring.

## Overview

When the cluster topology changes, keys need to move. A new node must acquire the keys in its primary vnode ranges before it can serve reads. A departing node must transfer its keys to successors before it goes offline. Data flows in opposite directions in these two scenarios: the node pulls on join and pushes on leave.

## How It Works

### Join - Pull-Based Migration

When a new node starts with `SEED_NODES` set, it marks itself as bootstrapping and begins the following sequence:

1. Gossip exchange with seed nodes propagates the bootstrapping flag to the cluster.
2. Existing nodes see the new node as bootstrapping and exclude it from coordinator-role read replica sets.
3. The new node starts accepting replica sub-requests (`X-Proxied-From`), so it can receive writes during migration.
4. The new node calls `handler.Bootstrap()`, which identifies its primary vnode ranges from the ring. For each range and bucket, it issues `GET /sync/bucket-keys` followed by `POST /sync/keys` to each existing replica, to pull all entries in those ranges.
5. Pulled entries are merged into the local store through the standard vector clock path.
6. On completion, the node calls `ml.SetBootstrapping(selfID, false)`, and gossip propagates the state change.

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

When bootstrapping clears, each peer that receives the `MemberBootstrapped` gossip event calls `CleanupStaleKeys`. That call evicts keys from the local store that now belong to the new node's primary vnode ranges.

### Rejoin After a Downtime-Gate Wipe

The same state machine covers a second entry point: a node whose [downtime gate](persistence.md) discarded non-empty local storage. This node marks itself bootstrapping even without `SEED_NODES` and waits for membership. Peers arrive via seeds, gossip, or re-registration. If the node is still alone after a grace period, it serves standalone. It then pulls with `BootstrapReplicaRanges()` instead of `Bootstrap()`, so it pulls the entire replica set and not just primary ranges. A fresh joiner starts owning nothing. A wiped rejoiner, though, previously vouched for everything it replicates. Letting it vote in read sets or CAS quorums with absent state serves stale history (fault-harness finding #10).

### Leave - Push-Based Migration

On `SIGINT` or `SIGTERM`, before the HTTP server drains, the node calls `PushKeysToSuccessors`. It iterates all locally-held keys and finds each key's alive successor nodes on a copy of the ring with this node removed. These are the nodes that will own those keys after this node is gone: the replicas that already hold the key, plus the node that inherits this node's slot. At RF=1 that new owner is the only target, so the push is the only copy the key keeps. It then sends one batched `POST /sync/push` request per successor with all relevant entries.

The receiving nodes apply the entries through the standard vector clock merge path. After the push, gossip broadcasts this node as dead to the cluster, and successors update their rings.

## Design Decisions

### Pull on Join over Push on Join

The joining node pulls its own data from existing replicas.

The alternative is push-on-join. Every existing node detects the join via gossip and proactively pushes all keys that should belong to the new node. Pull is simpler for two reasons.

First, only the joining node knows which ranges it owns, because its position on the ring determines them. Existing nodes would each need to compute which of their keys now belong to the new node. That computation is correct, but it is redundant across all N existing nodes at the same time.

Second, push-on-join leads to redundant data transfer. If a key has 3 replicas and the new node's primary range overlaps with all three, all three existing nodes might push the same key. The joining node would receive 3 copies of the same entry and need to merge them. Pull eliminates this, because the joining node requests from one replica per range.

The tradeoff is that pull requires the joining node to make N HTTP requests (one per vnode range, potentially one per replica). In request count, this is chattier than a single push from one well-chosen node. For large clusters with many vnode ranges, the bootstrap time is proportional to the number of ranges and the size of their key sets.

### Push on Leave over Wait-for-Anti-Entropy

The departing node actively pushes its keys to successors before shutting down.

The alternative is a graceful drain without data migration. The node stops accepting traffic, lets HTTP requests drain, and relies on anti-entropy to detect the divergence and repair it after the node is gone. The problem is that after the node is removed from all rings, anti-entropy runs only on the remaining nodes. Keys that were exclusively on the departing node (with no replica copies elsewhere) would be lost permanently. Keys with replicas are safe, but a planned departure should not be indistinguishable from a sudden crash.

Push-on-leave also reduces the anti-entropy catch-up window. The successors receive the keys synchronously during shutdown, so they do not wait up to 30 seconds for the next sync cycle to detect missing keys.

The tradeoff is that shutdown is slower. It blocks until `PushKeysToSuccessors` completes, which involves HTTP requests to all alive successors. If a successor is slow or temporarily unreachable, the shutdown holds until the request times out. The 30-second HTTP drain timeout in `main.go` bounds the worst case.

### Bootstrapping Flag over a Separate Coordinator Registry

A `Bootstrapping` field on the member entry in the gossip `MemberList` signals readiness state.

The alternative is a separate in-memory registry in the coordinator that tracks which nodes are bootstrapping. The registry would need to be kept in sync with gossip and consulted on every read fan-out. A field on the member entry is cheaper. Gossip already propagates it to all nodes, and nodes consult it naturally when they read the member list for replica set selection.

The tradeoff is that the bootstrapping flag is part of the gossip protocol surface. Any change to its semantics requires updating all nodes simultaneously. The flag is also a binary state, so there is no way to express partial bootstrap completion (e.g., "50% of ranges migrated"). A more sophisticated migration protocol with progress tracking would need a separate registry.

## See Also

- [Gossip](gossip.md) propagates the bootstrapping flag and the alive/bootstrapped transitions.
- [Ring](ring.md) determines vnode range ownership for both pull and push.
- [Anti-Entropy](antientropy.md) is the background fallback for anything missed during migration.
- [API](api.md) has the sync endpoints used during both join pull and leave push.
