# Comprehensive project review

Reviewed on 2026-11-29 against commit `2834d8f4` plus the uncommitted working-tree changes present
that day. This review assesses the whole repository: architecture, code quality and Rust design
patterns, algorithmic efficiency, testing and tooling, governance, feasibility as a library, what is
missing before publication, and where the project can be simplified or extended. It builds on the
[earlier focused analyses](../README.md) and the [RFC series](../../RFC/README.md), re-checks the
claims it relies on against the source, and adds new measurements and findings.

## Documents

| Document | Question it answers |
| --- | --- |
| [Architecture and boundaries](architecture-and-boundaries.md) | Is the architecture clean, and what does its packaging cost? |
| [Code quality and Rust design patterns](code-quality-and-rust-patterns.md) | How idiomatic and maintainable is the Rust, and which patterns are used well or badly? |
| [Performance and algorithmic efficiency](performance-and-algorithms.md) | Where does the cost grow with workflow size, and what should be measured or changed? |
| [Library adoption and publication readiness](library-adoption-and-publication.md) | Can Flektor be used as a library today, and what is missing before publishing it? |
| [Simplification and extension opportunities](simplification-and-extension.md) | What can be removed or merged, and what would most increase its value? |
| [Testing, tooling, and governance](testing-tooling-and-governance.md) | How strong is verification, and how sustainable is the process? |
| [Prioritized improvement roadmap](roadmap-and-prioritization.md) | In what order should the findings be addressed, and how is progress measured? |

## Evidence labels

Every claim carries one of these labels, following the convention proposed in the
[maturity and evidence assessment](../maturity-and-evidence-assessment.md):

- **[M] Measured:** produced by a command run for this review; the method is stated next to it.
- **[V] Verified:** read in the source at the reviewed commit.
- **[D] Documented:** stated in repository documentation and not re-verified here.
- **[J] Judgment:** the reviewer's opinion.

Line counts come from `git ls-files` or from a heuristic static scan that separates production code
from tests, test-support files, benchmarks, the playground, and test harnesses. They are indicative,
not exact.

## Executive summary

Flektor is an ambitious, carefully engineered durable workflow engine in Rust with a TypeScript SDK.
Its architecture, its treatment of contracts and determinism, and its verification practices are
well above what is usual for a project of its age. Its weaknesses are the cost and rigidity of what
it would ship to library consumers, a set of per-activation costs that grow with workflow size,
weakly typed internal state, and a scope that is very large for a single maintainer.

**Verdict on library use [J]:** usable today from source by early adopters, in particular for
offline authoring and validation, embedded stateless execution, and remote clients. Not ready to be
published as a stable 1.0 library: owner release gates are open, the published manifest has
packaging defects, and the public API is too large, too undocumented, and too rigid to freeze. The
recommended path is a 0.x or preview publication of a curated surface, with the protocol and
persisted contracts kept at their own `1.0.0` version.

### Scale at a glance [M]

| Measure | Value |
| --- | ---: |
| Tracked Rust files / lines | 1,464 / 744,719 (of which 14,871 are the vendored `rdkafka` fork) |
| Production / test Rust lines (heuristic) | 388,078 / 343,322 |
| Workspace members / packages in `Cargo.lock` | 72 / 835 |
| Published crate `flektor-sdk` after assembly | 891 files, 484,029 lines |
| TypeScript SDK tracked lines | 86,774 |
| Repository tooling (Python) | 212 files, 49,911 lines |
| Markdown documentation | about 2.9 MB; 72 RFC files; 27 earlier analyses |
| SDK API baseline (default features) | 10,287 lines |
| Consumer `cargo check` / debug `cargo build` of the published SDK (18-core arm64) | 57.2 s / 84.0 s, peak 4.9 GB / 8.0 GB |
| Visible history | 170 commits since 2026-11-09, one author |

## Strengths

1. **Enforced hexagonal architecture.** Dependencies point inward; scripts check crate and module
   edges; the domain does not reference the ports; connectors are isolated from the core [V].
2. **Deterministic durable execution.** Canonical digests, replay hashes, fencing, leases,
   idempotent starts, compare-and-set receipts, and transactional outboxes [D].
3. **Contracts as first-class artifacts.** `contracts/1.0.0` versions schemas, protobufs, limits, and
   an error catalog of 324 stable codes, and generated SDK output is checked against them [V].
4. **Small, neutral extension points.** `OperatorHandler`, `ConnectorPackage`, role-segregated
   storage ports, and conformance kits that third-party adapters can run [V].
5. **Verification depth.** A test-to-production ratio near 0.9, Loom models, 14 fuzz targets, 23
   cluster tests, contract fixtures, gate self-tests, and external-consumer builds [M] [V].
6. **Security engineering.** Signed plugin packages, Linux sandboxing, egress policy, authenticated
   loopback, scope-bound credentials, redaction, and a documented threat model [D].
7. **Honest limits.** No performance or capacity promise for 1.0, an explicit list of unsupported
   features, and an evidence-first performance process [D].
8. **Breadth.** Graph and Code workflows, schedules, migrations, batch operations, tenancy controls,
   audit, fifteen connectors, two SDKs, and a CLI, under the MIT license [D].

## Weaknesses

1. **Not published, with open owner gates** (registry ownership, signing environments, security
   contact, trust roots, real-artifact evidence) [D].
2. **Heavy library footprint.** One 484,000-line crate on the critical path, 57–84 s builds with
   5–8 GB of compiler memory on a fast machine, heavy default features, and exact dependency pins
   [M] [V].
3. **A public API that cannot evolve safely.** 2 of 50 public enums and 12 of 176 public structs are
   `#[non_exhaustive]`; hidden but reachable modules escape the API baseline; about a quarter of the
   SDK facade's public items are documented and the published crate has no crate-level docs [M] [V].
4. **Packaging complexity.** Source owners compiled through `#[path]` and `include!`, an AST
   assembler, facade crates, and 29 tracked hidden bridges [V].
5. **Per-activation costs proportional to workflow size.** The completion reducer copies every node
   output and the execution context, node lookup is a scan plus clone, and statuses are stored twice
   with a silent default on decode [V].
6. **Weakly typed internals.** `String` identifiers, JSON control metadata read by string key, a
   138-variant `CoreError`, and about 200 functions returning `Result<_, String>` [M] [V].
7. **Embedding constraints.** 8 MiB test stacks and 64 MiB Host thread stacks, a loopback network
   protocol even in-process, environment variables read by library code [V].
8. **Narrow durable and platform options.** PostgreSQL only, a storage port too large for consumers
   to implement, and a TypeScript runtime limited to macOS 15 on Apple Silicon and Linux with glibc
   2.39 or newer [D] [V].
9. **Sustainability.** A bus factor of one, and a process and documentation load sized for a team
   [M] [J].

## Qualitative scorecard [J]

| Area | Rating | Main indicator |
| --- | --- | --- |
| Architecture and boundaries | Strong | Enforced inward dependencies, role-segregated ports |
| Packaging and build model | Weak | Single 484,000-line crate, dual module system, hidden bridges |
| Domain modeling and type safety | Mixed | Public fields, `String` identifiers, JSON side state |
| Readability and maintainability | Mixed | 85 functions over 200 lines; 23 files over 2,500 lines |
| Rust idioms and safety | Strong | Lint discipline, confined unsafe, governed `expect` |
| Error handling | Mixed | Stable code catalog versus a 138-variant enum with string payloads |
| Hot-path efficiency | Mixed | Super-linear per-activation terms; strong measurement process |
| Testing and verification | Strong | Breadth of test kinds; gaps in property, mutation, and real-service evidence |
| Tooling and CI | Strong but heavy | More than 30 suites; about 55,000 lines of custom tooling |
| API documentation for consumers | Weak | About 26% of facade items documented; no crate docs |
| Publication readiness | Weak | Open owner gates and packaging defects |
| Sustainability | Weak | One maintainer; very broad scope |

## Top recommendations

The full register with scores and phases is in the [roadmap](roadmap-and-prioritization.md).

1. Publish the first registry release as 0.x or a labeled preview and keep `contracts/1.0.0` as the
   protocol and persistence version.
2. Make the public surface evolvable: `#[non_exhaustive]` on growing types, sealed internal traits,
   no reachable hidden modules, grouped `HostOptions`.
3. Fix the published manifest and docs: no exact pins, a consumer README, crate-level docs, docs.rs
   metadata, compiled guide samples, zero warnings per profile.
4. Remove the per-activation copies in the completion reducer and the node lookup, and keep one
   typed source of node statuses, under the PERF-10 and PERF-12 measurement plan.
5. Bound future sizes so the SDK works on default thread stacks; move environment reads to
   composition roots.
6. Name a core ring that carries the compatibility promise and move the rest to extended or
   incubating status.
7. Plan the packaging model (three to five crates) and, after the first preview has users, the
   extensions that most increase adoption: typed operators, an in-process transport, and an
   embedded durable backend.

## New findings in this review

These were not recorded in the earlier analyses or RFCs at the time of writing:

- Consumer build cost and compiler memory of the assembled SDK ([adoption](library-adoption-and-publication.md)).
- Exact dependency pins, the contributor README shipped as the crate README, missing crate-level
  docs and docs.rs metadata, and a guide sample that does not compile.
- `#[non_exhaustive]` coverage of the public API and the baseline blind spot for root re-exports
  from hidden modules.
- Three per-activation costs: context and output copies in the completion reducer, node lookup by
  scan and clone (including a clone used only for a metric label), and duplicated status storage with
  a silent default ([performance](performance-and-algorithms.md)).
- The 8 MiB and 64 MiB stack requirements as a library-adoption risk, and environment reads in the
  runtime core.
- Rustdoc coverage by crate and the empty landing page of the published SDK.
- Dead-code warnings in the published `default` and `authoring` profiles.
- The NestJS peer-range mismatch between the SDK and its bundled integration.

## Method and limits

- Static scans used `git ls-files`, `rg`, and a scratch Python script that classifies production and
  test code by path and `#[cfg(test)]` modules; results are indicative.
- The consumer build copied `target/assembled/flektor-sdk` and `target/assembled/flektor-plugin-sdk`
  to a scratch directory and compiled them offline with the pinned toolchain; the exact commands are
  in the [adoption document](library-adoption-and-publication.md#measured-consumer-build-cost).
- No workspace test suite, benchmark, or CI job was run for this review, no network service was
  contacted, and registry state was taken from REL-00 rather than re-checked.
- The review read the repository's own analyses and RFCs and cites them as **[D]** where it did not
  re-verify them.
