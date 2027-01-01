# Gossip Protocol (`internal/gossip`)

> Cluster membership and failure detection without a central coordinator.

## Overview

The gossip layer owns one thing. It answers the question "which nodes are alive right now?" It maintains a `MemberList`, which is the single source of truth for cluster membership. Everything that depends on membership state reads from the `MemberList` or registers a callback to be notified when it changes. That includes the ring, hinted handoff delivery, and bootstrapping.

The gossip layer does not directly modify the ring, the store, or the hint buffer. When a member's status changes, it fires an `onChange` callback. The caller (`main.go`) wires that callback to the appropriate downstream actions.

## How It Works

### Transport

Gossip messages are sent over UDP. Each message is a JSON-encoded member list. The sender splits a list that does not fit in 8 KiB across several datagrams. That is safe because the receiver merges members one at a time, so any split merges the same as the whole list. The sender's own entry goes in the first datagram, and only that one carries `WantReply`, so a bootstrap still draws a single reply. The limit sits well below the 65,507-byte IPv4 maximum, because a datagram larger than the path MTU travels as IP fragments, and losing one fragment loses the whole datagram. macOS also refuses datagrams over 9,216 bytes by default. The receive buffer stays at 65,536 bytes, so larger datagrams from older nodes still decode.

With `GOSSIP_KEY` set, each datagram is prefixed with a 32-byte HMAC-SHA256 tag, and the 8 KiB budget includes the tag. A datagram whose tag fails is dropped before decoding. See [Security](security.md#gossip-authentication).

The receiver also drops single entries it cannot use, and merges the rest of the datagram. It drops a `null` entry, an entry with no `ID`, and an entry whose `Status` is not `alive`, `suspect`, `dead` or `leaving`. `MemberBootstrapped` is a local callback signal and never goes on the wire, so an entry that claims it is dropped too.

UDP is fire-and-forget, so a gossip message that is lost in transit is not retried. The protocol tolerates this because membership updates propagate redundantly. The same information arrives from multiple peers within a few seconds.

### MemberList

Each member entry carries:
- `ID`: the node's identifier
- `Address`: the node's HTTP address
- `Status`: `alive`, `suspect`, `leaving`, or `dead`
- `Incarnation`: the node's epoch, which only the node itself advances. It is the primary precedence key when merging gossip (see [Incarnation Numbers](#incarnation-numbers))
- `Heartbeat`: a logical counter that the node increments every gossip tick. It breaks ties within an incarnation
- `UpdatedAt`: the local timestamp of the last accepted update
- `Weight`: the node's capacity weight for vnode allocation
- `Bootstrapping`: whether the node is still migrating data on join

The `MemberList` is also the source of the health filter installed on the ring. Before the ring routes to a node, it calls `ml.Get(id)` to check whether that node is alive. Suspect, leaving and dead nodes fail the check, so writes go to the next healthy node instead. Reads still ask a leaving owner (see [Replication](replication.md#replica-set-selection-sloppy-quorum)).

### Membership Lifecycle

```
        join
          │
          ▼
       [alive]  ◄──────────── heartbeat resumes
          │                         │
     5s no heartbeat                │
          │                         │
          ▼                         │
      [suspect]                     │
          │                         │
     5s still no heartbeat          │
          │                         │
          ▼
        [dead] ──────────── removed from ring
          ▲
          │ dead notice, or 5s no heartbeat
          │
      [leaving] ◄─────────── graceful shutdown starts (from alive)
```

- A node is marked alive when it sends its first gossip message, or when a peer reports it alive with a superseding `(incarnation, heartbeat)`
- If no heartbeat update arrives within 5 seconds, a node transitions to suspect
- If a node remains suspect for another 5 seconds, it transitions to dead. It is removed from the ring and stops receiving coordinator-role traffic
- Recovery is automatic. A dead or suspect node that gossips again supersedes its stale entry once its `(incarnation, heartbeat)` outranks it. A crash-restarted node whose heartbeat reset to zero relies on its incarnation for this (see [Incarnation Numbers](#incarnation-numbers))
- A node that shuts down gracefully skips the ladder. First it marks itself `leaving`, bumps its heartbeat so the entry outranks the one peers already hold, and sends it to every alive or leaving peer. It keeps gossiping while it pushes its keys, and peers keep gossiping to it (`selectPeers` picks alive and leaving members). Then it marks itself dead the same way. From the leaving notice on it does not refute its own entry. See [Operations](operations.md#shutdown) for every shutdown step
- A leaving member that goes quiet for 5 seconds goes straight to dead, without the suspect step: it already said it was going
- Only the node itself can set or clear `leaving`. Re-registering a leaving member with `POST /nodes` leaves its entry as it is. A restarted node whose peers still hold it as leaving refutes that like a suspect or dead claim, with a new incarnation

> **Failure Mode: Network Partition**
>
> If a network partition isolates a subset of nodes, both sides will eventually mark the other side's nodes as dead and remove them from their rings. Each partition continues serving traffic for the keys it can reach quorum on. When the partition heals, the rings are repopulated without a restart or a `POST /nodes`. Normal rounds gossip only to alive and leaving peers, so the heal depends on [probes](#probing-suspect-and-dead-members): each round also sends to one suspect or dead member, and the first probe that crosses the healed link brings both sides back within a round or two. Keys that diverged during the partition will be reconciled by anti-entropy and read repair.

> **Failure Mode: Split Brain**
>
> In an even-sized cluster with a symmetric partition (N/2 on each side), neither side can reach write quorum for keys whose replica set spans the partition, so both sides return 503 for those writes rather than accepting divergent writes. This is a deliberate choice. Availability for partitioned writes would require relaxing quorum, and that is a configuration decision left to the operator via `WRITE_QUORUM`.

### Three Gossip Loops

The gossip loop runs at a 1-second interval. Each node increments its own heartbeat, selects up to 3 random alive or leaving peers, and pushes its full member list to each. It also probes one suspect or dead member, if it knows one (see [below](#probing-suspect-and-dead-members)). A membership change propagates to the full cluster in O(log n) gossip rounds, where n is the cluster size. With fanout=3 and a 10-node cluster, any update reaches all nodes within 3-4 rounds (3-4 seconds).

The receive loop handles incoming gossip messages. For each member in the incoming list, it accepts the update only if its `(incarnation, heartbeat)` supersedes what is known locally. Incarnation dominates, and heartbeat breaks ties within the same incarnation. This prevents stale gossip from reverting newer state, while still letting a crash-restarted node reclaim its identity (see [Incarnation Numbers](#incarnation-numbers)).

The stale loop runs at a 1-second interval. It checks the `UpdatedAt` timestamp of every non-self member. Members not heard from in 5 seconds transition alive → suspect → dead. The loop decides from a snapshot of the list, so before each step it checks the member again under the list's lock. If a merge changed the member after the snapshot (a new heartbeat, incarnation or status), the step does not apply. Without that check, a node that had just heartbeated could still be marked suspect or dead, taken off the ring and sent hints until its next gossip round.

### Probing suspect and dead members

Each round, after the normal fanout, a node picks one random member it holds `suspect` or `dead` and sends it the same member list with `WantReply` set. This is the gossip-to-the-dead of SWIM and Serf. Without it, a partition that lasts past the suspect timeout never heals ([#227](https://github.com/colingraydon/Continuum/issues/227)). Each side holds the other side suspect and then dead, normal rounds leave those members out, and neither side sends the other a datagram again.

One probe is enough to end the split. The receiver merges the prober's entry, whose heartbeat outranks the dead entry it holds, so it marks the prober alive and gossips to it from then on. The receiver also sees the stale suspect or dead claim about itself and refutes it with a new incarnation. Because of `WantReply`, the receiver sends its own list straight back, so the prober gets the fresh entry in the same exchange. Gossip then spreads both entries to the rest of each side.

A node probes a member only within 24 hours of the last time it took a new version of that member's entry. After that the member is not probed again. 24 hours is the tombstone GC window. A node that comes back after it has its data discarded by the downtime gate and rejoins through its seeds anyway, and a node that is gone for good does not cost a datagram a round forever. A probe is one datagram a round at most, whatever the number of suspect or dead members, and a healthy cluster sends none.

A node that left gracefully is dead, and it is probed like any other dead member. This is harmless. Once the node has exited, the datagram goes nowhere. While it is still shutting down, it has stopped refuting, so it keeps its own dead entry, and its reply carries that entry back. A node that an operator marked dead with `DELETE /nodes/{id}` while it still runs comes back, but that was already true: its own gossip outranks the local verdict.

### Bootstrapping State

A joining node sets `Bootstrapping=true` on itself before it starts the gossip exchange with seed nodes. This flag propagates via gossip. While the node is bootstrapping:

- Other nodes exclude the bootstrapping node from coordinator-role read replica sets
- The bootstrapping node rejects coordinator-role requests with 503
- The bootstrapping node still accepts replica sub-requests (identified by `X-Proxied-From`), so it can receive writes during migration

When data migration completes, the node sets `Bootstrapping=false`. This propagates via gossip. Each peer that receives the transition fires the `MemberBootstrapped` callback, which triggers key eviction for keys that now belong to the new node.

### Seed Nodes

`SEED_NODES` is a comma-separated list of existing node HTTP addresses. On startup, the joining node pushes its member list to each seed with the `WantReply` flag set. A seed that receives a `WantReply` message pushes its own member list straight back to the sender. Within a few rounds, the joining node's membership has propagated to the full cluster, and the existing cluster's membership has propagated back to the new node.

The reply matters most on rejoin. A brand-new node is unknown to its seeds, so they naturally start gossiping to it. A node that crashed and stayed down long enough to be marked `dead` is different. Normal rounds leave it out (`selectPeers` reads `GetReachable`, which lists only alive and leaving members). Probes reach it within the probe window, but one random dead member a round can take a while in a large cluster, and a node that was down longer than the window is not probed at all. The bootstrap reply closes that gap, because the seed answers even a node it holds `dead`. The reply carries `WantReply=false`, so it never triggers a reply of its own. A bootstrap is one exchange per seed: the request and its reply, each split into as many datagrams as the member list needs.

To find where to send the bootstrap datagram, the joiner asks each seed over HTTP for its gossip address. It reads the `gossip_address` of the entry that the seed's `GET /nodes` marks `self`, which is the seed's `GOSSIP_ADVERTISE_ADDR`. So a seed can use a different `GOSSIP_PORT` from the joiner, as in a local multi-process cluster or behind port mapping. The first datagram goes out before the joiner's HTTP client is ready, and a lookup can fail (the seed is down, or runs an older version). In those cases the joiner sends to the seed's host on its own `GOSSIP_PORT`, which works when every node shares one gossip port. The joiner resends every second until it hears from a peer, and it looks each seed up again on every resend.

### Incarnation Numbers

Each node carries an **incarnation** number. This is an epoch that only the node itself advances. When merging gossip about a member, incarnation is the primary precedence key, and heartbeat only breaks ties within the same incarnation.

This exists to fix crash-rejoin. A restarted node's heartbeat resets to zero, but peers still hold its pre-crash heartbeat (potentially in the hundreds). Under a heartbeat-only rule, peers would reject the restarted node's gossip until its counter climbed back past the stale value, which takes hundreds of seconds. Incarnation decouples "which view is newer" from the reset-prone heartbeat.

The node learns its correct epoch two ways:

- **Persistence** is the primary way when `DATA_DIR` is set. The incarnation is stored on disk, Cassandra-generation style. On restart the node loads the last value, advances past it, and installs it before gossiping. So its very first gossip already dominates any stale entry, with no peer round trip. A refutation-driven advance at runtime is persisted through the same store before it propagates. The write is atomic (temp + fsync + rename) and monotonic: a value at or below the one on disk is not written, so two refutations that persist at the same time cannot leave the older value last. A missing or corrupt file is treated as a fresh start (epoch 0), which falls back to refutation.
- **Refutation** is the fallback, and it is always available. When the node receives gossip carrying its own entry, it advances its incarnation just past the stale value and keeps asserting `alive`. That entry is one of three things. It can be a stale higher incarnation that peers remember. It can be a suspect, dead or leaving claim at its current incarnation. Or it can be an `alive` entry at its current incarnation with a higher heartbeat than its own. Only the node advances its heartbeat, so that last entry comes from an earlier run that restarted without `DATA_DIR`. Peers prefer it to the fresh entry, whose heartbeat started again at zero, so without the refutation they would time the node out and keep it dead until its heartbeat passed the old value. Its next gossip round then supersedes the stale entry everywhere within a round or two. An `alive` echo at the node's current incarnation and at or below its own heartbeat is ignored, so the incarnation does not grow without bound in steady state. If the node's own entry was marked dead locally, refuting also sets it back to `alive`. The one exception is a node that announced a graceful shutdown (its `leaving` notice, then its dead notice): it does not refute at all.

When two views of a member have the same `(incarnation, heartbeat)`, status decides only if the `leaving` state is involved. `leaving` beats `alive` and `suspect`, and `dead` beats `leaving`. So a leaving node never goes back to alive at the same version, and a dead verdict on a leaving node that went quiet spreads. Between `alive`, `suspect` and `dead` the old rule holds: a local suspect or dead verdict at the same version does not spread. The node's own notices always bump the heartbeat, so they win by version, not by this tie-break.

Refutation only fires when the node *receives* gossip about itself. That is why the [seed bootstrap reply](#seed-nodes) is part of the same fix. It guarantees that a rejoining node gets that inbound message even after peers have buried it. Persistence removes the dependency entirely for the common case. A node with `DATA_DIR` never needs a peer to remember it in order to reclaim a fresh epoch. Without `DATA_DIR`, the node runs in refutation-only mode and behaves as before.

### Metrics

The UDP transport counts the datagrams it sends and receives in `continuum_gossip_datagrams_sent_total` and `continuum_gossip_datagrams_received_total`. `continuum_gossip_datagrams_dropped_total` counts received datagrams it discards, by `reason`: `auth` (no valid HMAC tag), `parse` (not a gossip message), `too_large` (filled the 65,536-byte receive buffer, so it was truncated), or `queue_full` (the receive queue was full). A steady `auth` count usually means a node with the wrong `GOSSIP_KEY`.

The member list counts failure-detector transitions: `continuum_gossip_suspicions_total` (alive to suspect) and `continuum_gossip_suspect_to_dead_total` (suspect to dead). `continuum_gossip_refutations_total` counts the times this node advanced its incarnation to refute gossip about itself. Many suspicions followed by refutations on the other side, with few deaths, point to a stale threshold that is too tight for the network. The member counts by status are the `continuum_ring_healthy_nodes`, `continuum_ring_suspect_nodes`, `continuum_ring_leaving_nodes` and `continuum_ring_dead_nodes` gauges. See [Operations](operations.md#prometheus-metrics).

## Design Decisions

### UDP over TCP for Gossip Messages

The choice is UDP with JSON-encoded full member lists.

TCP would add connection setup overhead for every gossip round. Gossip is inherently lossy-tolerant, because the next gossip tick re-sends any dropped message within 1 second. So the reliability guarantees of TCP are unnecessary overhead. UDP is stateless and cheap. A member list larger than one datagram is split across several, so cluster size is not capped by the packet size.

The tradeoff is that lost gossip messages mean membership updates take slightly longer to propagate. In the worst case (consistent packet loss between two nodes), a node could be marked suspect even while healthy. The 5-second stale threshold provides enough headroom for transient packet loss. Sustained packet loss is failure detection working correctly.

### `(Incarnation, Heartbeat)` LWW for Membership over Vector Clocks

The choice is last-write-wins, ordered first by incarnation and then by a monotonically increasing heartbeat counter.

Membership state is simple: alive, suspect, leaving, or dead. The most recent observation of a node's liveness is always the correct one. Vector clocks track concurrent writes to shared values. But membership state is not a shared mutable value. It is an observation, and the most recent observation wins. The `(incarnation, heartbeat)` pair provides a total order over observations of the same node with no coordination.

Heartbeat alone is not enough. A crashed and restarted node starts its heartbeat from 0, and gossip still holds the high pre-crash heartbeat. So under a heartbeat-only rule, the restarted node is ignored until its counter climbs back past the stale value (hundreds of seconds). The node advances its incarnation number via refutation on restart, and the new incarnation supersedes the stale entry immediately. See [Incarnation Numbers](#incarnation-numbers).

As for the tradeoff, with `DATA_DIR` set, the incarnation is persisted (atomic, monotonic), so a restarted node reclaims a fresh epoch from disk with no peer round trip. Without it, the node runs in refutation-only mode. It then depends on receiving gossip that carries its own stale entry, and the [seed bootstrap reply](#seed-nodes) guarantees this on rejoin.

### Event-Driven Ring Updates over Polling

The choice is to update the ring synchronously in the `onChange` callback when gossip fires a membership transition.

The alternative is a polling loop that periodically reads the `MemberList` and syncs the ring to match. Polling adds latency proportional to the poll interval and wastes CPU when nothing has changed. With the callback approach, the ring is updated within the same gossip processing tick that detected the change. That is typically within 1 second of the actual event.

The tradeoff is that the callback is called on the gossip receive goroutine, so a slow callback delays gossip processing. The ring's `AddWeightedNode` and `RemoveNode` operations are fast (O(log n) RBT mutations), so the cost itself is not a concern.

The *lock ordering* is. `MemberList` fires `onChange` only after releasing `ml.mu`, and this is a hard requirement rather than a tidiness preference. The callback takes the ring's lock. The ring's health filter takes `ml.mu` from inside ring methods that already hold the ring lock. So calling out under `ml.mu` closes a cycle (`ml.mu` -> `ring.mu` -> `ml.mu`) and deadlocks the node. A gossip merge blocks forever on the ring lock, while a request path holds the ring lock and blocks on `ml.mu`. Any new `MemberList` mutator that notifies must collect its events under the lock, fire them after unlocking, and pass a copy of the member. Mutators write member structs in place, so a live pointer handed to a callback outside the lock would race.

Firing outside the lock has a cost: events for one member can reach the callback out of order. A stale-checker `dead` verdict releases the lock, a merge of the node's fresh heartbeat sets it back to `alive` and fires, and only then does the `dead` callback run and remove the node from the ring. Later heartbeats are alive-to-alive and fire nothing, so the node would stay off the ring for good. Two metadata updates with different weights or zones could land in the wrong order the same way. So delivery is level-triggered and serialized. The member list delivers one event at a time, under its own delivery mutex, which it never takes while holding `ml.mu`. For each event it reads the member's entry as it is now and passes that entry and its status, not the ones the event was raised with. Every change is followed by a delivery that starts after it, so the last callback for a member always carries its latest state, whatever order the callbacks ran in. A callback can see the same status twice (a `dead` event that finds the member alive again is delivered as `alive`), so it applies the state it is given: `alive` adds or refreshes the node on the ring, `dead` removes it, and `leaving` leaves it where it is. `MemberBootstrapped` is a one-off signal that the list does not store, so it passes through as raised. A callback must not call a `MemberList` mutator on its own goroutine, since that mutator would wait for the delivery the callback is part of. Reads are fine, and work started on a new goroutine (hint delivery, stale-key cleanup) is fine.

### 5-Second Stale Threshold

The choice is to suspect a member after 5 seconds without a heartbeat.

With a 1-second gossip interval and fanout=3, a node that is alive will have its heartbeat delivered to the full cluster within a few rounds. 5 seconds provides headroom for transient packet loss or CPU spikes. A threshold shorter than 5 seconds would produce false positives, with healthy nodes being suspected during brief overload. A threshold longer than 5 seconds would delay failure detection and keep dead nodes in the ring longer, so traffic routes to an address that cannot respond.

The tradeoff is that a node can be unreachable for up to 10 seconds before being removed from the ring (5s suspect + 5s dead). During that window, coordinators that route to it will time out and fail that replica's contribution to quorum. If the node is one of W required replicas, writes will fail until either the node recovers or another replica absorbs the write.

## See Also

- [Ring](ring.md): updated on every alive/dead membership transition
- [Hinted Handoff](hinted-handoff.md): hint delivery is triggered by the alive transition
- [Data Migration](data-migration.md): bootstrapping state is propagated via gossip
- [Operations](operations.md): `SEED_NODES`, `GOSSIP_PORT` env vars
