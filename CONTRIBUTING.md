# Contributing to Continuum

Continuum is a distributed key-value store built to be **read and learned from**.
Correctness and clarity matter more than velocity here: a change that works but
leaves the docs or the next reader behind is not done.

This guide sets a few lightweight conventions. There is deliberately no heavy
process — but the two things below are firm:

1. **Docs are part of the change, not a follow-up** (see [Documentation](#documentation-is-required)).
2. **Every PR follows the [PR format](#pull-request-format).**

## Development setup

Requires Go (see the version in [`go.mod`](go.mod)).

```bash
git clone https://github.com/colingraydon/Continuum && cd Continuum
make run        # build and run a single node
make test       # unit + integration tests
```

Common targets (full list in [`docs/operations.md`](docs/operations.md)):

| Target | What it runs |
| ------ | ------------ |
| `make test` | Unit + integration tests |
| `make test-race` | Same, under the race detector |
| `make conformance` | Parse `GET /metrics` with Prometheus's text parser and compare it with the golden files (its own module) |
| `make lint` | `golangci-lint` |
| `make vulncheck` | `govulncheck` over the module and the toolchain's standard library |
| `make workflow-lint` | `actionlint` over `.github/workflows` |
| `make spec` | Model-check the TLA+ specification (needs a JDK) |
| `make spec-trace` | Replay a recorded cluster execution against the spec |
| `make patch-coverage` | Diff coverage against the base branch (the CI gate) |
| `make e2e` | In-process cluster tests |
| `make fault` | Process-based fault-injection suite (kills, hangs, partitions, packet loss) |
| `make sim` / `make sim-race` | Seeded in-process cluster simulation |
| `make fuzz` | Run every fuzz target for `FUZZTIME` (default 60s) |
| `make coverage` | HTML coverage report |
| `make bench-ci` | The benchmark subset the CI regression gate uses |

## Before you open a PR

Run these locally and make sure they pass — CI runs the same gates, so catching
them here saves a round trip:

- [ ] `make test` (and `make test-race` if you touched anything concurrent)
- [ ] `make lint` — **zero issues**
- [ ] `make workflow-lint` if you touched `.github/workflows` — a workflow that
      fails to parse does not go red, it silently stops running
- [ ] `gofmt` clean on the files you changed
- [ ] `make fault` and/or `make sim` when the change touches replication,
      consistency, gossip, or membership — the behavior these harnesses exist to
      protect
- [ ] A fuzz target (and `make fuzz`) when you add or change a decoder for
      bytes from disk or the network — see [Testing](docs/testing.md)
- [ ] Tests added for new logic; coverage stays high. CI enforces two floors:
      90% project-wide (`coverage-gate`) and 80% on the diff
      (`patch-coverage`) - run `make patch-coverage` to see the latter locally,
      with the uncovered lines named
- [ ] **Docs updated** (see below)

CI additionally runs `go vet`, the full test suite with coverage, e2e, fault
injection, the seeded cluster simulation (twice, with a wider seed sweep),
CodeQL, `govulncheck`, a Trivy scan of the Docker image, `actionlint` over the
workflow files, diff-coverage and project-coverage
gates, TLA+ model checking plus trace conformance, a benchmark regression guard
(fails on >20% significant regressions), and a `mkdocs --strict` docs build.
SonarCloud flags functions whose **cognitive complexity exceeds 15** — keep new
functions under it. The full job list, and which of them actually gate a merge,
is in [`docs/operations.md`](docs/operations.md#ci-pipeline).

## Documentation is required

**A change that alters behavior or architecture must update the docs in the same
PR.** Code and docs live and move together; a PR that changes what the system
does without touching the docs will be sent back.

These surfaces are all mandatory when relevant:

- **`README.md`** — update it when the change affects what the project *does* or
  *claims*: capabilities, the headline behavior, or benchmark numbers. Keep it brief.
- **`docs/roadmap.md`** — move a shipped item out of the plan, and add
  follow-ups and known gaps you deferred.
- **`docs/*.md`** (the architectural docs) — update the doc for the subsystem you
  touched (`ring.md`, `replication.md`, `gossip.md`, `persistence.md`, …). A new
  subsystem gets a **new doc**. Non-trivial features get a **design doc** under
  `docs/` recording the decisions and any deferred work up front (see
  [`docs/paxos-cas-design.md`](docs/paxos-cas-design.md) for the shape).

**Any new doc must be added to the website.** The site is built from the `nav:`
tree in [`mkdocs.yml`](mkdocs.yml) — a doc file that isn't in `nav:` never
appears on the published site, and `mkdocs build --strict` fails on it. So every
new `docs/*.md` gets a `nav:` entry in the same PR.

If a PR ships something partial (one slice of a larger feature), the docs must
say what is **shipped** versus **planned** so they never overclaim.

`mkdocs build --strict` must pass — it catches broken links and orphaned nav
entries.

## Pull request format

Write the PR description with these five sections. Keep each tight; a reviewer
should understand the shape of the change before reading a line of the diff.

```markdown
## Summary
One or two sentences: what this PR does and why it exists.

## What changed
The concrete changes, as bullets — the code, the config, the docs. Enough that a
reviewer knows where to look.

## Review help
Where to start reading, the subtle or high-risk parts, and anything you're
unsure about or want a second opinion on. Point reviewers at what matters.

## Verification
What you ran and the result — tests, lint, coverage, e2e/fault/sim, any manual
check — and how a reviewer can reproduce it.

## Next steps
Omit for standalone PRs. For a staged series, list the ordered arc and mark where
this PR sits (e.g. "PR 2 of 5"), so reviewers know later PRs build on it and must
land in order.
```

### Staged / multi-PR work

Large features land as an **ordered series of small PRs** rather than one wall of
diff. Each PR in the series should:

- be self-contained and **green on its own** (build, tests, lint all pass);
- keep the docs honest about what it ships versus what is still planned;
- reference the arc in its **Next steps** section and land in order.

Record the whole arc and any deferred optimizations in a design doc under `docs/`
in the first PR, so the plan and its boundaries are visible from the start.

## Dependencies

Continuum runs on a **deliberately small** dependency set — most of it is the
standard library. A new external dependency needs a **strong, stated reason**:
prefer the standard library, then an existing dependency, and only then reach for
something new. If you do add one, justify it in the PR — what it does, why the
stdlib or a current dependency can't, and why this particular package (maturity,
maintenance, license, footprint). "It's convenient" is not enough; pulling in a
dependency to save a few lines usually isn't worth the supply-chain and
maintenance cost. Expect this to be a review discussion.

## Commits

Subjects follow conventional-commit prefixes — `feat:`, `fix:`, `docs:`,
`refactor:`, `test:`, `chore:` — written in the imperative. Keep the subject a
readable summary; put the detail in the body.

## Code style

There is no bespoke style guide: **`gofmt` and `golangci-lint` are the
authority.** Beyond that, match the surrounding code — its naming, comment
density, and error handling. Prefer reusing an existing helper over adding a
parallel one. Keep functions under cognitive complexity 15, and write comments
that explain *why*, not *what*.
