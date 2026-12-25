# Security Posture

> What Continuum does and does not defend against, stated plainly. This is a
> distributed key-value store built to be read and learned from. The posture
> below is a deliberate scope decision, not a claim of hardening.

## Trust model

By default Continuum assumes a trusted network. It assumes that the same party
operates every node, on a network where an attacker can neither read nor
inject traffic. Concretely:

- Node-to-node traffic is plaintext HTTP unless [TLS](#transport-security) is
  configured. Replica writes, quorum reads, read repair, anti-entropy sync,
  paxos phases, hint delivery, and migration all ride it.
- There is no authentication between nodes. Any host that can reach a node's
  HTTP port can register itself into the ring (`POST /nodes`), read any key, or
  write to any key as a replica sub-write. TLS encrypts this traffic but does
  not yet authenticate the caller.
- The client API is unauthenticated. There are no users, tokens, roles, or
  per-key access control.
- Gossip is unauthenticated UDP. A peer that can reach the gossip port can
  assert membership state, including marking other nodes dead.

Deploy it accordingly. Run it inside a private network or VPC, and never
expose it to the public internet. Use network-level controls (security groups,
service mesh, mTLS sidecars) to provide whatever isolation the deployment needs.

## Transport security

Set `TLS_CERT_FILE` and `TLS_KEY_FILE` to make a node serve HTTPS, on both the
client and the node-to-node API, and dial its peers over HTTPS. `TLS_CA_FILE`
names the CA bundle that peers' certificates are checked against. Without it,
the system roots are used. TLS 1.3 is the minimum.

- Every node in a cluster must agree. A TLS node refuses plaintext requests,
  and a plaintext node cannot answer HTTPS. A mixed cluster fails its replica
  writes rather than quietly falling back to plaintext.
- A peer is dialed by the host in its `SELF_ADDRESS`, so each node's
  certificate must name that host (as an IP or DNS SAN).
- Setting only one of the certificate and key, or a CA without either, is a
  startup error.
- Certificates are read at startup. To rotate one, restart the node.

TLS covers HTTP only. Gossip is still plaintext UDP.

Without TLS, the node-to-node URLs use `http`. SonarQube's `go:S5332` ("Using
HTTP protocol is insecure") used to be suppressed on a `schemeHTTP` constant in
`api` and `internal/antientropy`. Now that the scheme follows the TLS setting,
those constants and their `//NOSONAR` comments are gone.

## Not in scope today

Each of these is a real gap. They are listed so that the boundary is explicit
rather than implied:

- Peer authentication (mTLS). TLS encrypts node-to-node traffic, but a node
  does not yet check that a caller holds a cluster certificate.
- Client authentication and authorization. There are no identities and no
  per-key ACLs.
- Cluster join authorization. `POST /nodes` accepts any caller, so ring
  membership is only as safe as the network.
- Gossip authentication. There is no shared secret or signature over membership
  claims, so a reachable attacker can drive the failure detector.
- Encryption at rest. SSTables, the WAL, and the hint log are written in
  the clear. Use disk-level encryption where that matters.
- Rate limiting and quotas. There is no admission control on the request
  path (see the backpressure item in the README roadmap). Two limits do
  apply: request bodies are capped (`MAX_BODY_BYTES`, `MAX_INTERNAL_BODY_BYTES`),
  and the HTTP server times out slow headers, bodies, writes and idle
  connections, so a single slow or oversized request cannot hold a node's
  memory or sockets indefinitely.

## See Also

- [Operations](operations.md) — deployment and configuration
- [Architecture](architecture.md) — the components these paths run between
