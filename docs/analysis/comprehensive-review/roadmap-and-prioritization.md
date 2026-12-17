# Prioritized improvement roadmap

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. The scores are reviewer judgment [J]
applied to the findings documented in the other files of this review.

## Scoring method

Each item is scored from 1 to 5 on three axes:

- **Impact:** how much the item slows development or adoption today.
- **Risk:** what happens if it is not addressed (defects, incompatibility, lost users).
- **Effort:** how hard the fix is (1 is a small change, 5 is a multi-month project).

**Priority = (Impact + Risk) × (6 − Effort).** The maximum is 50. A release gate from
[REL-00](../../RFC/RFC-REL-00-1-0-release-prerequisites.md) is mandatory before publication
regardless of its score.

**Owner scheduling override (2026-12-04):** DUR-03, CONN-10, LANG-02, LANG-03, PERF-13, PERF-14,
PERF-16, and PERF-17 were deferred to the final P4 queue after all other RFC work. This changed
execution order, not the reviewer scores below. The owner cancelled DUR-03 before implementation on
2026-12-14; it is no longer in the queue. The [combined RFC priority table](../../RFC/README.md#combined-priority)
records the current queue and its gates.

## Register

| Rank | ID | Item | Category | I | R | E | Priority |
| ---: | --- | --- | --- | ---: | ---: | ---: | ---: |
| 1 | PUB-04 | Publish the first registry release as 0.x or a labeled preview; keep contracts at `1.0.0` | Product, API | 4 | 4 | 1 | 40 |
| 2 | PUB-05 | `#[non_exhaustive]` on growing public enums and structs, sealed internal traits, no reachable hidden modules | API | 4 | 5 | 2 | 36 |
| 3 | PUB-01 | Replace exact `sqlx-core`, `sqlx-postgres`, and `ethnum` pins in the published manifest | Dependency | 3 | 4 | 1 | 35 |
| 4 | PA-01 | Stop deep-copying event, context, config, variables, and all node outputs in the completion reducer | Performance | 4 | 3 | 2 | 28 |
| 5 | SI-01 | Define core, extended, and incubating rings with different compatibility promises | Product | 5 | 4 | 3 | 27 |
| 6 | AR-04 | Move environment reads out of library crates | Architecture | 2 | 3 | 1 | 25 |
| 7 | TT-03 | Make the coverage gate blocking for the core ring | Test | 2 | 3 | 1 | 25 |
| 8 | PUB-02 | Consumer README, crate-level docs, docs.rs metadata, discovery metadata | Documentation | 4 | 2 | 2 | 24 |
| 9 | CQ-06 | Bound future sizes and remove the 8 MiB stack requirement | Code | 4 | 4 | 3 | 24 |
| 10 | CQ-10 | `undocumented_unsafe_blocks`, `multiple_unsafe_ops_per_block`, and a Miri job for the FFI tests | Code, Test | 2 | 4 | 2 | 24 |
| 11 | TT-05 | Hardware-independent performance gates (allocations per activation, growth slope) | Test | 3 | 3 | 2 | 24 |
| 12 | PA-03 | One typed source of node statuses; reject unknown statuses instead of defaulting to `Pending` | Code, Correctness | 3 | 4 | 3 | 21 |
| 13 | CQ-01 | Decompose `handle_run` and `handle_workflow_extension_activation` into stages and per-kind handlers | Code | 4 | 3 | 3 | 21 |
| 14 | CQ-09 | Rustdoc coverage target for the published surface, with `missing_docs` on facade modules | Documentation | 4 | 3 | 3 | 21 |
| 15 | PUB-08 | Reconcile the glibc 2.39 floor and musl with the target audience; consider per-platform npm packages | Infrastructure | 4 | 3 | 3 | 21 |
| 16 | PA-02 | Index node definitions and share them as `Arc<NodeDefinition>` | Performance | 3 | 2 | 2 | 20 |
| 17 | PUB-03 | Fix and compile the SDK guide samples | Documentation | 2 | 2 | 1 | 20 |
| 18 | PUB-06 | Lint each published profile of the assembled crate with `-D warnings` | Test | 2 | 2 | 1 | 20 |
| 19 | SI-03 | Coarser feature profiles and a lighter default (`authoring` or a slimmer `graph`) | Dependency | 3 | 2 | 2 | 20 |
| 20 | PA-R7 | Review `fasteval` maintenance before freezing the formula language | Dependency | 2 | 3 | 2 | 20 |
| 21 | TT-02 | Property tests for planner readiness, saga transitions, timeline append, canonical digests | Test | 3 | 3 | 3 | 18 |
| 22 | CQ-02 | Split `CoreError` per subsystem; structured payloads instead of `String` | Code | 3 | 3 | 3 | 18 |
| 23 | CQ-04 | Typed engine-owned control payloads and execution state keys | Code | 3 | 3 | 3 | 18 |
| 24 | AR-R6 | Group `HostOptions` into validated option structs behind a builder | API | 3 | 3 | 3 | 18 |
| 25 | TT-01 | Real provider, platform, and network evidence (REL-00 V2–V4, V8, V9) | Infrastructure | 4 | 4 | 4 | 16 (gate) |
| 26 | SI-09 | Replace custom checks that have standard tools | Infrastructure | 3 | 2 | 3 | 15 |
| 27 | SI-10 | Consolidate documentation; generate references; English file names | Documentation | 2 | 3 | 3 | 15 |
| 28 | PUB-09 | Align the NestJS peer range with the bundled integration | Dependency | 1 | 2 | 1 | 15 |
| 29 | AR-R1 | Decide and execute the packaging model (three to five crates) | Architecture | 4 | 3 | 4 | 14 |
| 30 | CQ-03 | Validated identifier newtypes with `#[serde(transparent)]` | Code | 3 | 3 | 4 | 12 |
| 31 | EX-02 | In-process transport for embedded Hosts | Architecture | 3 | 2 | 4 | 10 |
| 32 | GV-01 | Second maintainer and documented release procedure (strategic) | Process | 5 | 5 | 5 | 10 (strategic) |
| 33 | AR-01 | Retire source owners, `include!` roots, and hidden bridges | Architecture | 3 | 3 | 5 | 6 |
| 34 | CQ-07 | Native `async fn` in traits where `dyn` is not needed | Code | 1 | 1 | 3 | 6 |

GV-01 scores low only because its effort is high; it is the largest strategic risk to anyone who
depends on the library and should be tracked outside the formula.

## Phased plan

The phases can overlap with feature work. Each phase lists exit criteria that can be checked. The
owner's final P4 queue above overrides the suggested phase for its RFCs.

### Phase 0: Publication readiness

Scope: PUB-04, PUB-01, PUB-02, PUB-03, PUB-06, PUB-09, AR-04, TT-03, plus the owner actions and
repository blockers of REL-00 Parts A and B in parallel.

Exit criteria:

- Version decision recorded; contracts version documented separately from crate and package versions.
- Published manifests have no exact pins except lockstep sibling crates.
- `cargo package` and `npm pack` artifacts build in a clean consumer on each selected platform
  (REL-00 V2), with zero warnings in the `default`, `authoring`, and `no-default` profiles.
- The crate README, crate-level docs, and the SDK guide samples compile as doctests or in the
  documentation verifier.
- No `env::var` in library crates outside the documented sidecar bootstrap.

### Phase 1: API curation and runtime safety

Scope: PUB-05, AR-R6, CQ-02 for public error types, CQ-09, CQ-06, CQ-10, PUB-08, SI-03.

Exit criteria:

- Every public status, state, and option type that is expected to grow is `#[non_exhaustive]`;
  hidden reachable modules are removed or crate-private; traits that are not extension points are
  sealed.
- The API baseline is reviewed and its size reduced; the facade reaches the documentation target
  the team sets (for example 90% of public items).
- The quickstart test session passes on a 2 MiB thread stack; `clippy::large_futures` is enabled.
- The first preview is published to crates.io and npm.

### Phase 2: Hot-path efficiency and structure

Scope: PA-03, CQ-01, CQ-04, TT-02. PA-01 and PA-02 ([PERF-13](../../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md))
and TT-05 ([PERF-14](../../RFC/RFC-PERF-14-hardware-independent-regression-gates.md)) are deferred
to the final P4 queue. Remaining phase work is gated by the PERF-10 large-workflow lanes as
[PERF-12](../../RFC/RFC-PERF-12-large-workflow-commit-costs.md) requires.

Exit criteria:

- Stage attribution recorded at 40, 80, 120, and 160 nodes.
- p50 growth slope below 1.2 between 40 and 160 nodes (the PERF-12 goal).
- A recorded allocation budget per activation enforced by a test.
- Differential tests show identical planner decisions, traces, and results before and after.

### Phase 3: Structural simplification

Scope: SI-01, AR-R1, CQ-03, SI-09, SI-10, AR-01, CQ-07.

Exit criteria:

- Packaging decision recorded as an architecture decision; hidden bridges reduced below ten.
- Consumers compile the SDK through several crates in parallel; the authoring profile does not
  compile the Host.
- Incubating packages carry an explicit no-compatibility label or live outside the core release.

### Phase 4: Extensions

Scope, in suggested order: EX-03 typed operators, EX-02 in-process transport, EX-06 console, EX-04
one remote client language, EX-05 Wasm components. The EX-01 storage-kernel and embedded-backend
proposal ([DUR-03](../../RFC/RFC-DUR-03-storage-kernel-and-sqlite-backend.md)) was cancelled by the
owner on 2026-12-14 before implementation. Start Phase 4 after the first preview has real users, and
let their feedback reorder the remaining work.

## Quick wins

Items that take hours to a few days and need no compatibility review:

- Remove the exact pins from the published manifest (PUB-01).
- Fix the three compile errors in the SDK guide sample and add it to the documentation verifier
  (PUB-03).
- Stop cloning a full node definition to label the `node_finished` metric (part of PA-02).
- Move the `FLEKTOR_ENGINE_*` reads to the Host composition root (AR-04).
- Enable the two unsafe-block lints for the two unsafe owners (CQ-10).
- Turn on blocking coverage for the core components (TT-03).
- Align the NestJS peer range (PUB-09).

## Health indicators to track

| Indicator | Today | Suggested target |
| --- | --- | --- |
| Consumer `cargo check`, default features, reference machine | 57.2 s | Under 30 s |
| Peak compiler memory, debug build of the SDK | 8.0 GB | Under 4 GB |
| Dependency packages in the default profile | 199 | 123 or fewer (current `authoring`) |
| Growing public enums marked `#[non_exhaustive]` | 2 of 50 enums in total | All status and state enums |
| Documented public items in the SDK facade | about 26% | 90% |
| Exact pins in published manifests (non-lockstep) | 3 | 0 |
| Warnings per published profile | 2 (`default`), 9 (`authoring`) | 0 |
| Thread stack required by the test session | 8 MiB | Platform default |
| Production functions over 200 lines | 85 | Under 30 |
| Production files at or above 2,500 lines | 23 | Under 10 |
| Large-workflow slope, 40 to 160 nodes | Not measured | Below 1.2 |
| Hidden re-export bridges | 29 | Under 10 |

## Implementation RFCs

The findings are implemented by the
[comprehensive review series](../../RFC/README.md#comprehensive-review-series), which also records the
owner decisions taken on 2026-11-29.

| Findings | RFC |
| --- | --- |
| PUB-01, PUB-04, PUB-06, PUB-10 | [REL-01](../../RFC/RFC-REL-01-first-registry-publication.md) |
| PUB-05, AR-R6, CQ-12 | [API-00](../../RFC/RFC-API-00-evolvable-public-surface.md) |
| PUB-02, PUB-03, CQ-09 | [DOC-00](../../RFC/RFC-DOC-00-consumer-api-documentation.md) |
| AR-04, CQ-11 | [ARCH-03](../../RFC/RFC-ARCH-03-configuration-boundary.md) |
| SI-03, AR-08 | [SDK-07](../../RFC/RFC-SDK-07-feature-profiles-and-authoring-default.md) |
| SI-01 | [ARCH-02](../../RFC/RFC-ARCH-02-support-rings.md) |
| PA-03 | [DUR-02](../../RFC/RFC-DUR-02-typed-node-status-source.md) |
| CQ-06, PUB-07, TT-07 | [CONC-02](../../RFC/RFC-CONC-02-future-size-and-default-stacks.md) |
| PUB-08, PUB-09 | [SDK-08](../../RFC/RFC-SDK-08-typescript-native-runtime-packages.md) |
| PA-01, PA-02 | [PERF-13](../../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md) |
| CQ-02, AR-07, SI-06 | [ERR-00](../../RFC/RFC-ERR-00-layered-error-model.md) |
| CQ-01, CQ-05, CQ-07, SI-07 | [ARCH-04](../../RFC/RFC-ARCH-04-runtime-stage-decomposition.md) |
| CQ-03, CQ-04, SI-04, SI-05, AR-06 | [TYPE-00](../../RFC/RFC-TYPE-00-typed-identifiers-and-engine-payloads.md) |
| PA-07, TT-05 | [PERF-14](../../RFC/RFC-PERF-14-hardware-independent-regression-gates.md) |
| TT-02, TT-03, EX-07 | [TEST-02](../../RFC/RFC-TEST-02-property-tests-and-blocking-coverage.md) |
| CQ-10, TT-04 | [SEC-05](../../RFC/RFC-SEC-05-unsafe-block-justification-and-miri.md) |
| PA-06 | [EXPR-04](../../RFC/RFC-EXPR-04-formula-evaluator-dependency.md) |
| AR-01, AR-02, AR-R7, SI-02 | [ARCH-01](../../RFC/RFC-ARCH-01-cargo-package-model.md) |
| SI-09 | [DEV-06](../../RFC/RFC-DEV-06-standard-tooling-consolidation.md) |
| SI-10, GV-02, GV-03, GV-05 | [DOC-01](../../RFC/RFC-DOC-01-documentation-consolidation.md) |
| EX-03 | [SDK-09](../../RFC/RFC-SDK-09-typed-operator-authoring.md) |
| AR-05, EX-02 | [EMB-01](../../RFC/RFC-EMB-01-in-process-transport.md) |
| EX-01 | [DUR-03](../../RFC/RFC-DUR-03-storage-kernel-and-sqlite-backend.md) (cancelled 2026-12-14) |
| EX-06 | [UI-00](../../RFC/RFC-UI-00-execution-console.md) |
| EX-05 | [PLUG-00](../../RFC/RFC-PLUG-00-wasm-component-operators.md) |
| GV-01, GV-04, TT-08 | [GOV-00](../../RFC/RFC-GOV-00-maintainer-continuity-and-release-evidence.md) |
| TT-01 | [REL-00](../../RFC/RFC-REL-00-1-0-release-prerequisites.md) Part C (existing) |
| EX-04 | Deferred by the owner on 2026-11-29; no RFC |
