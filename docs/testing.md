# Testing

> How the full test suite is layered, what each layer proves, and where a new
> test belongs.

## The pyramid

Each layer trades speed for realism. The lower layers run on every `go test`.
The heavier ones are opt-in behind build tags, so the default loop stays fast.

| Layer | Command | Isolation | Runtime |
| ----- | ------- | --------- | ------- |
| Unit + package tests | `make test` | single package, in-process | seconds |
| Randomized store model test | part of `make test` | real files, one process | ~25s (reduced under `-short`) |
| In-process cluster tests | `make e2e` | multiple nodes, one process, real HTTP | seconds |
| Process-based E2E | `make e2e-integration` | real binaries, real signals | ~10s |
| Fault injection | `make fault` | real binaries + fault proxies | ~2-3 min |
| Seeded simulation | `make sim` | whole cluster, one process, in-memory network | ~20s (scales with `SIM_SEEDS`; CI runs it twice) |
| TLA+ model checking | `make spec` | no Continuum code at all | ~75s |
| Trace conformance | `make spec-trace` | real cluster, replayed against the model | ~5s |
| Benchmarks | `make bench` | micro | varies |

Supporting passes are `make test-race` (race detector across all packages),
`make lint` (golangci-lint) and `make coverage` (HTML report).

## Layer 1: unit and package tests

Every package has co-located `_test.go` files that cover its contract and its
failure paths. The failure-path tests are deliberate and injected, not
incidental. The WAL tests corrupt frames and tear tails. The SSTable tests
truncate and bit-flip files. The hint log tests inject append/sync/close
errors through the `logWriter` seam. The store durability tests inject WAL
failures through the `store.WAL` interface to prove durable-before-visible
ordering. If a package has an I/O boundary, there is a seam for making that
boundary fail.

### Fuzz targets

Every decoder that reads bytes Continuum did not just write has a Go fuzz
target. That covers the WAL frame reader, SSTable files, store and hint-log
records, the paxos log, gossip datagrams, and the JSON body of every HTTP
endpoint. Each target asserts what must hold for any input: no panic, no
allocation of a size the input merely claims, and a frame that decodes must
re-encode to the same bytes. Gossip and the HTTP endpoints are reachable by
any host on the network, so for them this is a security property, not only
robustness.

The seed inputs, including every crasher the fuzzer has found (kept under
each package's `testdata/fuzz/`), run as ordinary tests in `go test ./...`.
`make fuzz` runs the fuzzer itself on each target, 60 seconds apiece by
default (`FUZZTIME=5m make fuzz` for longer). Byte mutation rarely invents
JSON tokens such as `null`, so the JSON targets carry structural seeds. That
is how a single `{"members":[null]}` datagram that crashed any node was
found.

## Layer 2: the randomized store model test

`TestStoreRandomOpsAgainstModel` (`internal/store/model_test.go`) drives the
whole LSM stack with random interleavings that no hand-written test would
enumerate. The operations are puts, deletes, forced flushes, compactions, and
crash-reopens. A crash-reopen abandons the store without a final flush, then
recovers from the manifest'd tables plus the WAL tail, exactly like a process
kill.

The workload is single-writer with strictly increasing clocks, so the expected
state is a plain map. After every operation and every recovery, the store's
visible value for a key must equal the model's exactly. Any divergence
pinpoints a bug in merge, flush, compaction, replay, or recovery. Three fixed
seeds run 1,500 operations each (one seed, 400 ops under `-short`), so
failures are reproducible. A failing seed is a bug report.

## Layer 3: in-process cluster tests

`make e2e` runs the `TestE2E*` tests in the `api` package. Each "node" is a
full handler stack (ring, member list, store) behind an `httptest.Server`.
So multiple nodes talk real HTTP to each other inside one process. That covers
quorum fan-out, replica reads, conflict surfacing, membership propagation, and
ring convergence, with none of the process-management overhead. This is the
cheapest place to test coordinator/replica interaction logic. Build test
nodes with `newTestHandler` or `startTestNode` (`api/testhelpers_test.go`) and
its options, such as `withSelf`, `withQuorum` and `withStore`, rather than a new
`HandlerConfig` literal.

## Layer 4: process-based E2E (`tests/e2e`, build tag `e2e`)

`TestMain` compiles the actual binary once. Then scenarios spawn real
processes with real config env vars and talk to them over real sockets. This
layer covers what only a process boundary can prove: graceful shutdown on
SIGTERM (including a graceful leave at W=R=RF that must not fail a request and
must show the node as `leaving`, then `dead`), persistence across restart, WAL-only crash recovery, the downtime
gate, and hinted handoff between separately-started processes.

## Layer 5: fault injection (`tests/fault`, build tag `fault`)

This is the adversarial layer. Clusters run behind harness-owned TCP/UDP
proxies. Scenarios inject crashes, hangs, asymmetric partitions, gossip packet
loss, and coordinator crashes with buffered hints, while a causal workload
records every acknowledged write. The harness asserts two invariants after
every scenario. No acknowledged write is ever lost, and all replicas converge
to identical sibling sets.

A second workload races CAS clients on shared keys. It feeds the recorded
operation history through a porcupine linearizability checker
([History Checking](history-checking.md)). That check both proves the
healthy-path CAS contract and reproduces the churn-window violation as
finding #7. See [Fault Injection](fault-injection.md) for the architecture,
the scenario catalog, and the system findings the harness surfaced.

## Layer 6: seeded simulation (`tests/sim`, build tag `sim`)

This is the volume layer. The whole cluster runs in one process behind a
seeded in-memory network, with production timing compressed ~40x. So one run
packs a generated fault schedule (partitions, isolation, drops, latency, crash
with total state loss) and thousands of checked operations into a few seconds.
It checks the same invariants as the fault harness plus the porcupine check,
and failures replay by seed. Because the simulation is in-process,
`make sim-race` gives the race detector its only whole-system view. That is
how finding #8 (shared member pointers) was caught. See
[Simulation Testing](simulation.md).

## Beside the pyramid: the TLA+ specification (`specs/`)

Every layer above samples executions. They run the system and observe what the
schedule happens to produce. Model checking inverts that. `make spec` runs no
Continuum code. It enumerates *every* interleaving of a mathematical model of
the replication path within bounded constants. If a trace that breaks an
invariant exists, it reports the shortest one.

That makes it complementary rather than higher on the pyramid. It covers
interleavings no seed would reach, and no implementation detail at all.

`make spec-trace` bridges the two. It records a real cluster's execution and
makes TLC replay it against the model. So a specification that drifts away
from the code is caught rather than quietly becoming fiction. See [TLA+
Specification](tla-spec.md#trace-conformance).

## Benchmarks

`benchmarks/` holds microbenchmarks for the hash ring, store, replication,
anti-entropy, gossip and metrics (`make bench`). Results and methodology live
in [Benchmarks](benchmarks.md).

## Build tags and why

`go test ./...` must stay fast and dependency-free, so the two suites that
spawn processes are tagged out of the default build:

```bash
go test ./...                                  # layers 1-3
go test -tags e2e   -timeout 120s ./tests/e2e/...
go test -tags fault -timeout 900s ./tests/fault/...
```

All fault-harness files are `_test.go` files behind the `fault` tag. So
without the tag, they are invisible to normal builds, vet, and lint runs.

## CI mapping

Every push and PR to `main` runs these jobs (see `.github/workflows/ci.yml`):

- test: `go vet` + `go test` with coverage uploaded to Codecov, then `make
  conformance`, which parses `GET /metrics` with Prometheus's own text parser
  and checks it against the golden files in `internal/metrics/testdata`
- e2e-integration: layer 4
- fault-injection: layer 5
- simulation: layer 6, run twice with a wider seed sweep
- spec: TLA+ model checking plus trace conformance
- lint: golangci-lint
- vulncheck: govulncheck over the module and its standard library
- docker: image build and Trivy scan, gated on test, e2e-integration,
  fault-injection and lint

Coverage gates, the benchmark regression guard, and which jobs block a merge
are covered in [Operations](operations.md#ci-pipeline).

CodeQL runs as a separate scheduled workflow. Dependabot keeps dependencies
fresh with auto-merged patch/minor PRs.

## Where does a new test belong?

Work down this list and stop at the first match:

1. Testing one package's logic or an error path it owns: package unit test,
   with an injected fault seam if the path is I/O.
2. Testing a storage-engine interaction across operations (flush vs replay vs
   compaction): extend the model test's operation mix, or add a scenario seed.
3. Testing coordinator/replica protocol behavior: in-process `TestE2E*` test
   in `api`.
4. Testing something only a real process shows (signals, restart, recovery
   ordering, config): `tests/e2e`.
5. Testing behavior under failure (kills, hangs, partitions, loss) or a
   durability/convergence guarantee: a `tests/fault` scenario composed from
   the existing cluster, fault, workload, and verifier pieces.
