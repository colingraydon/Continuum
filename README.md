# Continuum

[![CI](https://github.com/colingraydon/Continuum/actions/workflows/ci.yml/badge.svg)](https://github.com/colingraydon/Continuum/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/colingraydon/Continuum/branch/main/graph/badge.svg)](https://codecov.io/gh/colingraydon/Continuum)
[![Go Report Card](https://goreportcard.com/badge/github.com/colingraydon/continuum)](https://goreportcard.com/report/github.com/colingraydon/continuum)
[![License](https://img.shields.io/github/license/colingraydon/Continuum)](LICENSE)

A leaderless, Dynamo-style key-value store in Go, built to be read as much as run.

**[Read the docs →](https://colingraydon.github.io/Continuum/)**

## What's inside

- **Routing:** a consistent hash ring with virtual nodes, and gossip for membership and failure detection. No leader to elect.
- **Replication:** sloppy quorums with per-request consistency, vector-clock siblings, and three repair paths (read repair, hinted handoff, Merkle anti-entropy).
- **Storage:** an LSM engine with a group-commit WAL, bloom-filtered SSTables and compaction.
- **Stronger guarantees on request:** Paxos-backed conditional writes, linearizable reads and session clocks.
- **Checked, not assumed:** fault injection on real processes, a seeded simulation, linearizability checking and a TLA+ model.

On one Apple M3 Max: 18M key routings/s, 9.5K quorum writes/s at about 100 µs p50. See [Benchmarks](docs/benchmarks.md).

## Quick start

```bash
make run          # one node on :8080
make docker-run   # three nodes, plus Prometheus and Grafana

curl -X PUT localhost:8080/keys/user:123 -H 'Content-Type: application/json' -d '{"value":"alice"}'
curl localhost:8080/keys/user:123
```

`make test`, `make e2e`, `make fault` and `make sim` run the test suites. See [Operations](docs/operations.md) for configuration and [Testing](docs/testing.md) for what each suite covers.

## Learn more

- [Architecture](docs/architecture.md): how a read and a write move through the system
- [Roadmap](docs/roadmap.md): what's planned and what's a known gap
- [Contributing](CONTRIBUTING.md)
