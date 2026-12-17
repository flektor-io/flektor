# Testing, tooling, and governance

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. Evidence labels: **[M]** measured here,
**[V]** verified by reading source, **[D]** documented in the repository, **[J]** judgment.

## Summary

Verification is Flektor's most mature engineering practice. The test code is nearly as large as the
production code, the test pyramid includes unit, integration, contract, conformance, Loom, fuzz,
cluster, and external-consumer tests, and a single entry point (`./scripts/check.sh`) exposes more
than thirty suites. The gaps are in evidence that only real environments can produce (providers,
platforms, networks), in property and mutation testing of the state machines, and in a CI pipeline
whose results for the current commit could not be observed from the repository.

Governance is equally thorough and correspondingly heavy: RFCs with acceptance criteria and
evidence logs, generated inventories, and repository-specific checkers. For one maintainer, the
process and documentation load is itself a risk to sustain.

Update 2026-12-05: TEST-02 closed the property-testing and core-coverage gaps below. The current
inventory has 34 `proptest!` blocks, and the Rust quality workflow blocks when aggregate core-ring
line coverage is below 85%; the full workspace report remains informational. The core coverage
measurement is pending CI for the closing commit.

## Test suite

| Indicator | Value | Evidence |
| --- | ---: | --- |
| Test lines / production lines (Rust) | 343,322 / 388,078 | [M], heuristic split |
| Test attributes in source modules / in `tests/` directories | 5,911 / 735 | [M] |
| `#[ignore]` attributes | 34 | [M] |
| `proptest!` blocks | 24 at the review baseline; 34 after TEST-02 (2026-12-05) | [M] |
| Fuzz targets | 14 | `fuzz/fuzz_targets` [M]; `fuzz.yml` runs a matrix and opens an issue on crash [V] |
| Loom models | membership, volatile entries, core runtime | `apps/tests/runtime-loom-tests` [V] |
| Cluster tests | 23 | `apps/tests/cluster-tests` [M]; three are ignored soak and capacity campaigns [D] |
| Coverage floor | 85% lines globally and per component | `scripts/config/coverage-targets.json` [V] |
| CI coverage job | Workspace report informational; core-ring 85% floor blocking after TEST-02 | `.github/workflows/rust-quality.yml`, `scripts/config/coverage-core-targets.json` [V] |
| Mutation testing | Pilot on domain state; surviving mutants must be accepted with a reason | `./scripts/check.sh mutants`, `scripts/config/mutants-accepted.json` (no accepted survivors) [V] |
| Miri | Nightly FFI buffer and handle job configured; exact-SHA run pending | `.github/workflows/rust-quality.yml` (`ffi-miri`) [V] |

### Strengths

- **Arrange, Act, Assert layout and co-located tests** make intent visible and keep tests close to
  the invariants they protect [V].
- **Conformance kits** for state, promise, activation, receipt, and audit stores let first-party and
  third-party adapters run the same scenarios [V].
- **Contract fixtures and generated-artifact drift checks** protect cross-language serialization
  (`contracts/1.0.0`, `./scripts/check.sh contracts` and `generated`) [V].
- **Gates self-test** injects known API, protobuf, and contract breakages into temporary worktrees to
  prove the gates fail when they should (`./scripts/check.sh gates-selftest`) [V].
- **External-consumer checks** build the quickstarts and documentation examples outside the
  checkout against the packaged SDK [D].
- **Flaky detection** reruns the workspace tests and reports inconsistent outcomes
  (`./scripts/check.sh flaky`) [V].
- **Engine-backed test session** with a manual clock, scripted handlers, and redelivery gives
  workflow authors a realistic test harness [D].

### Gaps

| ID | Gap | Why it matters | Recommendation |
| --- | --- | --- | --- |
| TT-01 | Real-provider, real-platform, and real-network evidence is missing (REL-00 V2, V3, V4, V8, V9) [D] | Connector and recovery claims rest on fakes and local fixtures | Provider CI with scoped credentials; one clean-consumer run per selected platform |
| TT-02 | 24 property-test blocks at review baseline; 34 after TEST-02 [M] | Example tests cover what authors thought of; planners and reducers fail on combinations | Closed by TEST-02 with bounded generator, planner, saga, timeline, history-cap, digest, and replay properties |
| TT-03 | Workspace coverage remains informational; core-ring coverage blocks below 85% after TEST-02 [V] | Regressions below the core floor cannot merge; non-core components remain informational | Closed by TEST-02 using the shared coverage report and a core-ring target |
| TT-04 | No Miri and no unsafe-block lints [M] | 69 unsafe blocks in the C ABI bridge were justified only at function level | Closed by SEC-05: both local unsafe-block lints are enabled for the FFI and Linux sandbox owners; the socket-free FFI subset runs in the configured nightly Miri job. Exact-SHA CI evidence is pending. |
| TT-05 | No hardware-independent performance gate [D] | Super-linear regressions can return unnoticed | Allocation counts per activation and growth slopes as relative gates |
| TT-06 | Published feature profiles are not linted individually [M] | Dead code and warnings in `default` and `authoring` profiles of the assembled crate | `cargo hack` over the declared profiles with `-D warnings` |
| TT-07 | Stack and future-size behavior is untested [V] | Consumers on default stacks may overflow | A test that runs the quickstart test session on a 2 MiB thread; `clippy::large_futures` |
| TT-08 | CI status for the reviewed commit could not be observed [J] | REL-00 notes that no green quality or contracts run existed on the default branch at audit time | Record CI evidence per release candidate SHA, as AGENTS.md already requires |

## Tooling and CI

| Item | Value | Evidence |
| --- | ---: | --- |
| GitHub workflows | 19 files, 4,614 lines | `.github/workflows` [M] |
| `./scripts/check.sh` suites | More than 30 (stable, affected, plan, api, semver, contracts, proto-breaking, gates-selftest, loom, coverage, flaky, mutants, dependencies, msrv, docs, and others) | [V] |
| Repository Python tooling | 212 files, 49,911 lines | [M] |
| Architecture checker | 1,831 lines | `scripts/internal/check_architecture.py` [M] |
| Layer checker / hidden-bridge generator | 345 / 501 lines | [M] |
| SDK assembler (Rust) | about 5,800 lines with tests | `scripts/assemble` [M] |
| Dependency policy | `cargo-deny` with eight documented advisory exceptions; duplicate versions allowed | `deny.toml` [V] |
| Toolchain | Pinned 1.97.1, MSRV 1.95, edition 2024 | `rust-toolchain.toml`, `Cargo.toml` [V] |

The tooling is coherent and documented in [scripts/README.md](../../../scripts/README.md). Its size
is the concern: the custom Python and the assembler together are about 55,000 lines that must be
kept correct, tested, and understood by every contributor. See SI-09 in
[simplification and extension](simplification-and-extension.md) for checks that have standard
replacements.

`deny.toml` sets `multiple-versions = "allow"`. With 835 packages in the workspace lock, duplicate
major versions inflate build time and binary size; a `warn` level with a reviewed skip list would
make new duplicates visible without blocking work [J].

## Governance and process

### What exists [V] [D]

- **AGENTS.md and repository skills** give coding agents an operating manual: owners, validation
  tiers, reporting format. Recent history shows agent-assisted commits (31 commits carry a
  co-author trailer).
- **RFC process.** 72 RFC files with status, owners, dependencies, acceptance criteria, rollback, and
  evidence logs, plus a combined priority table in [docs/RFC/README.md](../../RFC/README.md).
- **Analyses.** 27 earlier review documents and a measurement record format.
- **Conventions.** Conventional Commits, DCO, code owners, commit-message linting, a language check
  that rejects Spanish prose in permanent documentation.

### Observations [M] [J]

| ID | Observation | Consequence |
| --- | --- | --- |
| GV-01 | The visible history starts on 2026-11-09 with an initial commit of about one million inserted lines and contains 170 commits by one author | Earlier design history is not available to contributors; the bus factor is one |
| GV-02 | Documentation is about 2.9 MB of Markdown for about 745,000 lines of Rust | High drift risk; earlier analyses already correct each other's statements |
| GV-03 | Process artifacts favor completeness over brevity (RFCs of 7–30 KB each) | Valuable for agents and audits; slow for a human contributor to absorb |
| GV-04 | Release governance depends on owner actions that are open (REL-00 Part A) | No artifact can be published yet regardless of code quality |
| GV-05 | Feature guides keep Spanish file names with English content | Links are stable but inconsistent with the English-only rule |

### Recommendations

- Publish a short **contributor path**: one page that explains the five commands and three
  documents a new contributor needs, and leaves the rest as reference.
- Keep RFCs for compatibility-sensitive decisions and summarize closed ones as one-page decision
  records.
- Treat the **bus factor** as a product risk: document the release and signing procedures so that a
  second maintainer could execute them, and seek at least one regular reviewer before 1.0.
- Record CI evidence (run URL, SHA, result) for each release candidate, as REL-00 requires, so that
  the quality claims in this review can be checked by someone without a local environment.
