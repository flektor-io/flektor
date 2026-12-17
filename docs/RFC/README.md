# Implementation RFCs

These RFCs turn the reviews in [`docs/analysis`](../analysis/README.md) into implementable work across
performance, reliability, capacity, testing, concurrency, operations, development, and security. They
replace the Flektor 1.0 audit RFCs (`RFC-1.0-01` to `RFC-1.0-15`) and their audit tracker, which were
closed as implemented and removed from the tree. The removed files remain in git history, for example
`git show bac5b384:docs/RFC/v1-audit-tracker.md`. What the audit left open (owner actions, release
validation evidence and the runtime baseline item) is carried by one release RFC,
[REL-00](RFC-REL-00-1-0-release-prerequisites.md). The implementation series do not use the `H##`
finding register.

- **PERF series** implements the [algorithmic performance review](../analysis/algorithmic-performance.md) and
  the [distribution footprint review](../analysis/distribution-footprint.md).
- **DEV series** implements the
  [compilation and validation latency review](../analysis/compilation-and-validation-latency.md).
- **DUR series** closes durability-test gaps without changing the at-least-once contract:
  [DUR-00](RFC-DUR-00-durable-failure-boundaries.md). [DUR-01](RFC-DUR-01-connector-effect-safety.md)
  adds the provider-side contract DUR-00 left open: a declared effect class per operation.
- **CAP series** turns resource findings into owner-approved limits and backlog policy:
  [CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md).
- **CONC series** characterizes runtime lock scope and extends shared concurrency models:
  [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md).
- **TEST series** adds scheduled PostgreSQL output-parser fuzzing and a focused mutation pilot:
  [TEST-00](RFC-TEST-00-fuzz-and-mutation-coverage.md).
- **OPS series** adds read-first recovery procedures and clarifies diagnostic surfaces:
  [OPS-00](RFC-OPS-00-recovery-diagnostics-and-runbooks.md).
  [OPS-01](RFC-OPS-01-operational-signals.md) adds the signals OPS-00 excluded: a worker credit-stall
  metric, completed alert rules, snapshot observation times, and an approved tracing attribute list.
- **SEC series** implements the [security review](../analysis/security-review.md). Its scheduling
  position and vulnerability handling are described [below](#security-series-and-patching-deadlines).
  [SEC-06](RFC-SEC-06-static-analysis-and-secret-scanning.md) adds repository secret scanning,
  workflow analysis, action SHA pinning, and complete lockfile coverage as local checks with no new CI
  workflow or job. WPs 0–4 are implemented; the 2026-12-13 scan reported 20 Gitleaks and 164 zizmor
  findings. Nine exact path-and-rule exceptions cover the 12 owner-reviewed Gitleaks matches and
  expire 2027-03-13; the blocking-mode check passed with zero blocking failures while retaining the
  findings. No clean-scan claim is made.
  [SEC-07](RFC-SEC-07-workflow-authoring-guardrails.md) implements opt-in workflow guardrails,
  static classification flow checks, and digest-pinned DataFrame reference data. Its effect budget
  remains deferred and its WP5 performance benchmark remains pending in the performance lane.
- **Product series** (EVO, UTK, LANG, DBG, EMB, TEN, SDK) implements the eight product reviews
  added on 2026-11-16: workflow evolution, competitive gaps, SDK experience, user testing, language
  expressiveness, execution debugging, embedded isolation, and multi-tenancy. See
  [Product series](#product-series).
- **Stateless runtime series** (PERF-08, PERF-09, AUD-00, CONC-01) implements the
  [stateless runtime](../analysis/stateless-runtime-performance-and-memory.md) and
  [memory usage](../analysis/memory-usage-review.md) reviews. See
  [Stateless runtime series](#stateless-runtime-series).
- **REL series** tracks the 1.0 release prerequisites left by the closed audit RFCs. REL-00 is a
  release gate, not a work wave.
- **Evidence and code-health series** follows the
  [maturity and evidence assessment](../analysis/maturity-and-evidence-assessment.md):
  [TEST-01](RFC-TEST-01-cluster-evidence-record.md) records results from the existing cluster
  harness, and [ARCH-00](RFC-ARCH-00-panic-site-and-file-concentration-plans.md) reviews
  runtime-path `unwrap`/`expect` allowances and gives concentrated files a plan. Footprint budget
  tightening stays with [PERF-07](RFC-PERF-07-distribution-footprint.md) WP0d, and benchmark results
  stay ungated under [PERF-00](RFC-PERF-00-measurement-baseline.md).
  Gaps for embedding the TypeScript SDK in a Node service are tracked by [SDK-01](RFC-SDK-01-musl-native-runtime.md),
  [SDK-02](RFC-SDK-02-code-workflow-as-host-node.md), [SDK-03](RFC-SDK-03-typescript-host-operators.md),
  [SDK-04](RFC-SDK-04-managed-host-operations.md), and
  [CONN-00](RFC-CONN-00-redis-cluster-cache-provider.md). [MATH-00](RFC-MATH-00-decimal-math-engine.md)
  adds a deterministic decimal formula operator beside `$math`.
- **Operators and connectors series** follows the
  [operator and connector extension review](../analysis/operator-and-connector-extension-review.md):
  [EXPR-00](RFC-EXPR-00-evaluator-correctness-and-architecture.md) fixes evaluator defects first, then
  [EXPR-01](RFC-EXPR-01-pure-operator-library-tier-1.md), [EXPR-02](RFC-EXPR-02-date-and-time-operators.md),
  and [EXPR-03](RFC-EXPR-03-pure-operator-library-tier-2-and-3.md) add pure operators;
  [CONN-01](RFC-CONN-01-http-contract-completion.md), [CONN-02](RFC-CONN-02-cache-operations.md),
  [CONN-03](RFC-CONN-03-messaging-extensions.md), and [CONN-04](RFC-CONN-04-sql-extensions.md) extend the
  HTTP, Cache, Messaging, and SQL connectors.
- **Authoring series** follows the
  [LLM workflow authoring review](../analysis/llm-workflow-authoring.md):
  [AUTH-00](RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md) packages library functions and
  measures a baseline, [AUTH-01](RFC-AUTH-01-generated-operation-catalog.md) generates the operation catalog,
  [AUTH-02](RFC-AUTH-02-per-operation-authoring-schema.md) derives a per-operation schema,
  [AUTH-03](RFC-AUTH-03-offline-semantic-validation.md) adds offline semantic validation, and
  [AUTH-04](RFC-AUTH-04-authoring-profile-value.md) defines a names-only profile value. None adds an
  endpoint, control operation, or server.

- **Credit decision adoption series** follows the
  [credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md): measurements
  ([PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md),
  [PERF-11](RFC-PERF-11-host-operator-cost-under-load.md)), large-workflow costs
  ([PERF-12](RFC-PERF-12-large-workflow-commit-costs.md)), I/O-aware admission and fair scheduling
  ([PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md)), a gated single-task
  stateless execution path ([PERF-16](RFC-PERF-16-single-task-stateless-execution.md)), durable
  PostgreSQL commit shape ([PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md)), per-invocation
  setup in connectors, plugins, and brokering ([PERF-19](RFC-PERF-19-per-invocation-setup-costs.md)), tenant
  flow-control state layout ([PERF-20](RFC-PERF-20-tenant-flow-control-record-layout.md)), scaling
  with workflow size and concurrent executions ([PERF-21](RFC-PERF-21-scaling-curves.md) to
  [PERF-24](RFC-PERF-24-inline-pure-successors.md)), graph
  compaction diagnostics
  ([AUTH-05](RFC-AUTH-05-graph-compaction-diagnostics.md)), per-node trace capture
  ([AUD-01](RFC-AUD-01-per-node-trace-capture.md)), a `service` native runtime profile
  ([SDK-05](RFC-SDK-05-service-runtime-profile.md)), a reference container deployment
  ([SDK-06](RFC-SDK-06-reference-container-deployment.md)), connector extensions
  ([CONN-05](RFC-CONN-05-validation-profile-formats.md), [CONN-06](RFC-CONN-06-decision-table-conditions.md),
  cancelled [CONN-07](RFC-CONN-07-msk-iam-and-aws-workload-credentials.md),
  [CONN-08](RFC-CONN-08-message-claim-check.md),
  [CONN-09](RFC-CONN-09-http-token-exchange-authentication.md)), a node result cache policy
  ([LANG-01](RFC-LANG-01-node-result-cache-policy.md)), a semantic definition diff
  ([AUTH-06](RFC-AUTH-06-semantic-definition-diff.md)), and a bounded definition registry
  ([CAP-01](RFC-CAP-01-bounded-definition-registry.md)), challenger executions
  ([LANG-02](RFC-LANG-02-challenger-executions.md)), and a workflow circuit breaker
  ([LANG-03](RFC-LANG-03-workflow-circuit-breaker.md)).
  See [Credit decision adoption series](#credit-decision-adoption-series).
- **Telemetry and storage volume series** follows the
  [telemetry and storage volume review](../analysis/telemetry-and-storage-volume.md):
  [DUR-04](RFC-DUR-04-execution-outbox-lifecycle.md) fixes execution outbox rows that are never
  delivered and block purge and archive, [OPS-02](RFC-OPS-02-telemetry-record-volume.md) exports fewer
  telemetry records that carry the same facts, and [PERF-25](RFC-PERF-25-durable-storage-footprint.md)
  measures and reduces durable storage per execution. See
  [Telemetry and storage volume series](#telemetry-and-storage-volume-series).
- **Configurable metrics series** follows the
  [configurable metrics review](../analysis/configurable-metrics.md):
  [OPS-03](RFC-OPS-03-metric-pipeline-and-host-views.md) makes the shipped Host export its catalogued
  metrics, fixes node and HTTP metrics, and adds Host views, and
  [OPS-04](RFC-OPS-04-workflow-and-node-metrics.md) lets workflows and nodes define their own
  metrics, with dimensions from workflow data, within generic Host budgets. See [Configurable metrics series](#configurable-metrics-series).

- **Comprehensive review series** implements the
  [comprehensive project review](../analysis/comprehensive-review/README.md): publication as 0.1.0,
  an evolvable and documented public surface, real Cargo packages, support rings, typed internals,
  per-activation costs, embedding safety, and extensions. See
  [Comprehensive review series](#comprehensive-review-series).

## Implementation progress

- [DEV-01](RFC-DEV-01-selector-source-sharing.md) is implemented; inline-module source resolution
  was corrected on 2026-12-04 and its focused selector suite passes 20 tests. The seeded-failure
  selection and direct Host API failure are recorded in the RFC. Repository-wide scripts, full
  check, and exact-SHA CI evidence remain pending because the existing architecture guard stops
  before those tests.
- [ARCH-01](RFC-ARCH-01-cargo-package-model.md) is complete (2026-12-06): six publishable owners
  replaced the package-level facades, source-inclusion roots, and SDK assembler. The comparable
  consumer-build measurement in WP6 is explicitly deferred; no performance claim is made.
- [DEV-00](RFC-DEV-00-dev-loop-measurement.md) is implemented (2026-11-16) in commit
  `5f043add090a`; its Windows D17 rerun passed in 147.732 s at `9fe9bac1`. API/full validation in
  WSL2, the Linux script suite, and existing CI timing evidence remain pending in the RFC status.
  Native Windows full check stops in architecture validation on existing working-tree findings;
  the Windows scripts suite ran 671 tests with 15 failures and 18 errors.
- [PERF-03](RFC-PERF-03-replay-model.md) is implemented (2026-11-17) in code commit `a7cc23a`;
  Windows B08-B11 met their measured targets, including the new linear `append_from` lane. API
  snapshot generation, API and full checks remain pending on Linux because Windows stops at D17;
  the Windows generated-artifact suite also reports the `listeners.engine.maxConnections` registry
  mismatch.
- [PERF-08](RFC-PERF-08-stateless-execution-path.md) WP1–WP6 are implemented. The final cumulative
  six-case load and DHAT measurements are recorded on macOS: versus WP1, p50 improved 39.2–66.5%,
  throughput rose 38.1–139.1%, and peak RSS ranged from 82.3% lower to 27.2% higher. The load is
  saturated and does not attribute results to WPs 3–6; current focused and full-check outcomes are
  recorded in the RFC.
- [EVO-00](RFC-EVO-00-execution-pins-and-engine-upgrades.md) WPs 1–8 are implemented across
  `5c066ab` and `731ab24` (2026-11-18). Windows focused tests, contract generation, and D17 passed. API snapshots
  and generated-manifest, proto-breaking, worker, and full-suite checks remain pending on Linux/CI;
  the measured pin-validation cost rose by 0.906 μs per call. See the RFC implementation record.
- [EVO-01](RFC-EVO-01-fleet-evolution-operations.md) WPs 1–5 are implemented in code commit
  `e28379b` (2026-11-18). Rust API snapshots and both SDK session surfaces were regenerated and
  validated 2026-11-21; `./scripts/check.sh api` and both SDK session-surface tests pass. The
  generated authoring digest, protobuf breaking check, and full repository suite remain pending
  with blockers and rerun commands recorded in the RFC.
- [DBG-00](RFC-DBG-00-execution-diagnosis.md) WP1-WP8 are implemented in `1c41178`. Focused Host,
  trace, readiness, capture, retention, CLI, SDK, and docs checks pass. API snapshots and the full
  suite stop at Windows D17; protobuf compatibility passed locally with Buf 1.76.0 on 2026-12-16.
  The generated suite reports the existing `listeners.engine.maxConnections` registry mismatch, and
  TypeScript WASM checks need
  `wasm-bindgen-cli 0.2.130` plus Binaryen 133. The failed-attempt payload measurement is recorded
  as pending because Windows Docker Desktop's Linux engine pipe denies access; exact commands and
  results are in the RFC.
- [AUD-00](RFC-AUD-00-stateless-execution-audit.md) WP1–WP5 are implemented (2026-11-24):
  Host-injected begin/completion records, bounded fail-closed admission and result gates, lifecycle
  status, SDK configuration, local adapters, and redacted trace/digest records. Focused adapter,
  runtime, Host, SDK, CLI, and embedded-result tests pass. Documentation, API snapshots, and
  contract fixtures are updated. Generated, API, SemVer, docs, and nine package fast checks pass.
  Contracts stops at the existing 521-line TypeScript authoring harness; the full check stops at
  architecture inventory/source findings, and MSRV stops at three status-type comparisons in its
  installed consumer. Proto-breaking passed locally with Buf 1.76.0 on 2026-12-16. Process-crash
  automation and exact-SHA CI evidence remain pending; see the RFC for command results.
- [AUD-01](RFC-AUD-01-per-node-trace-capture.md) WPs 1–5 are implemented (2026-12-03): typed
  workflow/node policies, succeeded-attempt input capture, redaction-before-mask-before-projection,
  deterministic policy priority within the shared trace budget, Rust/TypeScript builders, and
  versioned schema updates. Focused Rust policy, trace, runtime, authoring and embedded Host tests
  pass; API, contracts, generated output and docs were refreshed. The 120-node memory campaign,
  complete differential fixture sweep, PERF-12 incremental-accounting optimization, full suite, and
  exact-SHA CI are recorded as pending in the RFC.
- [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md) WP1–WP5 are implemented
  (2026-11-24): managed concurrency defaults, dependency bulkheads, static queue policy, runtime
  signals, and reload classification are in place. Focused Rust tests, API baselines, generated
  files, and docs pass. The contracts suite stops at the existing 521-line authoring harness;
  TypeScript typecheck, configuration-inventory, and observability guards report existing unrelated
  findings. Benchmark and loopback targets compile; playground bins are blocked by existing SDK
  authoring API mismatches. The full check stops at existing architecture inventory/source findings;
  the advisory database check is blocked by sandbox permissions. WP6 remains gated on a measured
  load campaign, and exact-SHA CI evidence is pending.
- [CONN-01](RFC-CONN-01-http-contract-completion.md) WPs 1–10 are implemented (2026-11-24): the
  HTTP contract now covers request/response bodies, authentication, redirects, pagination, limits,
  and observability. B32–B34 clean macOS after-characterization is recorded; it makes no before/after
  claim, and comparative HTTP/2 measurement remains pending. Focused and generated checks pass;
  contracts, MSRV, dependencies, formatting, and full-check results are recorded in the RFC.
- [CONN-09](RFC-CONN-09-http-token-exchange-authentication.md) WPs 1–4 are implemented
  (2026-12-03): static JSON/form token exchange, JWT/JSON Pointer expiry, bounded OAuth2-shared LRU,
  single-flight refresh, redacted token headers, and 401 invalidation. Focused configuration,
  contract, cache, and loopback fault tests pass; the service-profile E2E passes 9 cases and skips
  its 2 Redis cases without the TLS fixture. The contracts suite reaches all contract and Rust
  checks, then hits the unchanged 300-line TypeScript ratchet on `core/src/types/document.ts`.
  Program-level full-suite and exact-SHA CI evidence remain pending.
- [CONN-02](RFC-CONN-02-cache-operations.md) WPs 1–8 are implemented (2026-11-24): atomic counters,
  conditional writes, bounded slot-grouped batches, TTL operations, namespace generations,
  negative caching, and stale-while-refresh are available through the cache connector. Standalone
  Redis and Redis Cluster promotion tests pass, and clean B35–B37 measurements are recorded. The
  contracts file-size gate and dependency audit stop on existing findings; exact-SHA CI remains
  pending. Rust 1.95 package compilation reaches Cache, while workspace tests and the installed
  consumer stop on existing Host/SDK findings.
- [CONN-04](RFC-CONN-04-sql-extensions.md) WP1–WP8 are implemented (2026-11-24): PostgreSQL and
  MySQL TLS identity, transactions, bounded row-returning writes, expanded type mappings, read
  routing, egress policy, and bounded statement caching are covered by 27/27 real-service tests.
  API snapshots, generated surfaces, and docs pass. B31 remains a dirty-tree local observation,
  not a clean PERF-00 record. Contracts stops at the existing 521-line TypeScript authoring
  harness; the full check stops on architecture findings outside this change. MSRV stops on
  unrelated Host tests and the installed-consumer smoke configuration. The dependency database
  cannot refresh because network DNS is unavailable. Exact-SHA CI evidence is pending.
- [PERF-09](RFC-PERF-09-persisted-payload-ownership.md) WP1–WP4 are implemented
  (2026-11-24): immutable view payloads, typed append-only Code journals, copy-on-write mutation,
  and before/after measurements. Focused tests, API snapshots, docs, and the PostgreSQL library
  compile pass. Contracts stop at the existing TypeScript harness size guard; generated checks
  report a stale checked-in bundle; the full suite stops at pre-existing architecture findings.
  PostgreSQL service tests are blocked by sandbox networking, dependencies by the advisory DB lock,
  and proto-breaking by the installed Buf version. MSRV compilation reaches unrelated SQL connector
  errors; the installed consumer compiles but exits on an unrelated queue configuration error.
  Exact-SHA CI evidence remains pending.
- [TEN-00](RFC-TEN-00-tenant-scope-credentials-and-quotas.md) is complete (2026-12-12): WPs 1–9
  deliver scope-bound credentials, authorization, quotas and usage, secret allowlists,
  host-per-tenant measurements, and audited resumable offboarding. Fifty-six focused tenant tests
  and API snapshots pass. The contract suite's local SDK tests pass when loopback access is enabled;
  proto-breaking passed locally with Buf 1.76.0 on 2026-12-16, and exact-SHA CI evidence remains
  pending. The clean Linux release measurement remains a production-sizing reference. No SEC RFC was
  changed.
- [TEN-01](RFC-TEN-01-tenant-egress-and-operator-activation.md) WPs 1–5 are implemented
  (2026-11-29): organization operator allow-sets and egress policies use Host-injected revisioned
  state, audited Host Admin commands, Rust/TypeScript SDK methods, and CLI commands. Focused tests,
  API snapshots, generated outputs, and docs pass. The contracts gate stops at the existing
  521-line TypeScript authoring harness; TypeScript typecheck has existing authoring/core errors,
  and proto-breaking passed locally with Buf 1.76.0 on 2026-12-16. The runtime campaign
  measured 4.426 μs/call with an in-memory allow-set snapshot; durable StateStore read cost remains
  unmeasured. CLI loopback integration tests are blocked by sandbox socket permissions. Exact
  full-suite and CI results are recorded after this implementation's validation run.
- [EMB-00](RFC-EMB-00-embedded-host-isolation.md) WPs 1–6 were implemented on 2026-11-25:
  retained-payload admission, panic-strategy reporting, managed process isolation, release archive
  entries, updated feature guides, and the in-process native-code inventory. Focused tests and docs,
  API, and generated checks passed; the TypeScript size guard, all-feature registry dependency, and
  unrelated architecture and script-suite findings are recorded in the RFC.
- [OPS-01](RFC-OPS-01-operational-signals.md) WPs 1–5 are implemented in `f9c2fbc` and revalidated
  2026-11-20. Host status observation sources and cached tag update times are reconciled; the
  focused Host metadata and registry-cache tests pass. Linux/WSL2 API and full-check validation
  remain pending as recorded in the RFC.
- [SEC-00](RFC-SEC-00-security-verification-harness.md) WPs 1–6 are implemented (2026-12-14): the
  Linux capability probe, path-filtered/scheduled/manual sandbox lane, opt-in multiuser fixture, replay
  helpers, reproduction-first guidance, and refreshed cross-ecosystem lockfile advisory counts are in
  place. The first hosted-runner measurement and Linux test evidence await CI; the scanner does not
  expose a database snapshot timestamp.
- [SEC-01](RFC-SEC-01-private-sidecar-lifecycle.md) is implemented (2026-11-22): sidecars use a
  verified private root, separate instance IDs, private staged files, and bounded owner-checked
  recovery records. Focused Host tests and API/docs checks pass; Linux multiuser tests await the
  security lane, and the full check stops at pre-existing architecture findings outside SEC-01.
- [SEC-02](RFC-SEC-02-native-sidecar-network-boundary.md) Phases 1 and 2 are implemented
  (2026-12-16): isolated Linux sidecars use a fresh user/network namespace and authenticated Unix
  sockets, with no TCP Landlock ports or fallback. Linux kernel and end-to-end socket evidence await
  the SEC-00 security lane; trusted-native TCP behavior remains unchanged.
- [SEC-03](RFC-SEC-03-github-ingress-replay-and-event-binding.md) is implemented (2026-11-23):
  verified-body identity and required payload shapes are the defaults; `DeliveryGuid` is per-event,
  the mismatch code and metric are pinned, and the opt-in SDK package/API snapshot now includes
  HTTP ingress. Focused Rust, API, generated, and docs checks pass; the contracts check hits an
  unrelated TypeScript file-size limit and the full check stops on existing architecture findings.
- [SEC-04](RFC-SEC-04-embedded-control-authorization-inventory.md) is implemented (2026-11-23):
  the inventory records all 55 current `ControlHost` operations and three inherent control entry
  points; a repository guard checks source, inventory, permission strings, and the behavioral test.
  The focused credential test passes for every trait operation; validation and exact-SHA CI status
  are recorded in the RFC.
- [UTK-00](RFC-UTK-00-user-testing-toolkit.md) WPs 1–7 are implemented (2026-11-22): Rust and
  TypeScript use the engine-backed session, manual clock, replay checks, redelivery helpers, quickstart
  tests, and Code workflow bridge. Focused tests, API snapshots, and docs pass. Full-suite, TypeScript
  contract, and generated-artifact gates stop on existing findings outside UTK-00; exact results are
  in its implementation record.
- [DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md) Phases 1 and 2 are implemented
  (2026-12-14). The registry, preview-first cleanup, DEV-00 lifecycle, and PERF-10/PERF-11 report
  hooks are covered by 31 passing focused tests; the Windows-only junction test was skipped on
  macOS. The actual checkout preview made no changes. The full check's cluster harness passed 20
  tests after an unsandboxed rerun; the scripts suite still reports existing inventory/source drift
  and missing local PyYAML. A full rerun with those findings resolved and Windows junction CI
  evidence remain pending. See the RFC for exact command outcomes.
- [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md) is implemented (2026-11-16) in
  `2b4ad70`: effective-config and replay capture owned handles before awaiting, and the Windows
  Loom suite passed 6/6 models. Hosting/broker tests remain pending because `protoc.exe` fails with
  OS error 623; the full check ran and stopped at DEV-00's D17 assembler error.
- [TEST-00](RFC-TEST-00-fuzz-and-mutation-coverage.md) is complete (2026-12-11): the current
  `pgoutput_decoder` campaign passed 47,315 runs in 31 seconds, and the incident mutation pilot
  reports 49 caught, five unviable, and zero surviving mutants. The isolated fuzz workspace and
  post-ARCH-01 mutation-source selector are repaired. The scripts suite ran 658 tests (11 failures,
  11 errors, 1 skipped) in existing repository checks. Full check passed compile, Clippy, docs, and
  other static steps, then cluster tests were blocked by sandbox process denial (4 passed, 16 failed,
  3 ignored); full-check and exact-SHA CI limits are recorded in the RFC.
- [TEST-02](RFC-TEST-02-property-tests-and-blocking-coverage.md) is complete (2026-12-05): seven
  bounded properties cover the PERF-10 generator, planner readiness, saga failures, timeline
  append, history limits, canonical digests, and replay; an external replay regression and a blocking
  core-ring coverage step are in place. The planner and incident mutation pilots passed with zero
  surviving mutants. The core coverage measurement remains pending CI.
- [SEC-05](RFC-SEC-05-unsafe-block-justification-and-miri.md) is complete (2026-12-05): both
  unsafe owners require local `SAFETY` comments and deny multi-operation unsafe blocks; the FFI
  buffer/handle subset is wired to nightly Miri. macOS denied local loopback tests and could not
  install Miri, so those runs remain pending CI.
- [EXPR-04](RFC-EXPR-04-formula-evaluator-dependency.md) is implemented (2026-12-05): `fasteval`
  is pinned to 0.2.4, the accepted `$math` profile is documented, and bit-pattern regression cases
  cover finite results and non-finite/safe-integer rejection. PERF-01 measurement and full-check
  documentation validation remain pending by owner direction.
- [TEST-01](RFC-TEST-01-cluster-evidence-record.md) is complete (2026-12-11): the containerized
  Linux run recorded 17 passing, three failing, and three ignored ordinary tests. All three ignored
  campaigns ran once; the capacity comparison exposed unexpected timer node reclaims, the open-load
  smoke had insufficient latency samples, and the 121-second Host/PostgreSQL/Kafka recovery soak
  passed. Feature 28 and the session record describe the limits; exact-SHA CI remains pending.
- [AUTH-00](RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md) is implemented (WP0–WP8,
  2026-12-11). The experimental TypeScript package includes the catalog, validation ladder, session
  policy, 100-task corpus, and adapter harness. The local `qwen3:8b` and `qwen3:30b` baseline covers
  all 100 tasks per model; the record reports validity, behavior, policy, failure classes, and
  diagnostic codes with no pass-rate gate. Focused validation passes (25 tests, 684 assertions);
  exact-SHA CI remains pending.
- [SDK-03](RFC-SDK-03-typescript-host-operators.md) is implemented (2026-12-11): trusted TypeScript
  host operators use the existing authenticated PortBridge and execution pins, with schemas, bounds,
  cancellation, secret-handle resolution, redaction, and diagnostics. Focused Rust and TypeScript
  tests, stateless and PostgreSQL durable restart E2E, API snapshots, generated artifacts, SemVer,
  SDK feature profiles, and docs pass; the TypeScript package suite passes 164 tests with 13 expected
  environment-gated skips, and PostgreSQL replay passes 1/1. PostgreSQL-safe tenant activation keys
  preserve legacy-key release behavior. Contracts, conformance corpus, MSRV workspace/consumer, and full-suite
  architecture checks stop on unrelated existing findings documented in the RFC. Clean B30 evidence
  is deferred by this session's exclusion of performance RFC work; exact-SHA CI remains pending.
- [SDK-04](RFC-SDK-04-managed-host-operations.md) is implemented (2026-11-24): TypeScript `registerMany`
  returns bounded, input-ordered per-workflow outcomes; shared lifecycle fixtures cover duplicate,
  conflict, and disabled-version behavior; registration and disabled-start errors retain their stable
  codes through the runtime and embedded Host. Cache capacity and offline container startup are
  documented. Focused TypeScript tests and the runtime registry regression pass; repository-wide
  findings, generated declarations, and exact-SHA CI results are recorded in the RFC.
- [SDK-05](RFC-SDK-05-service-runtime-profile.md) implementation WPs 1–7 are complete with the WP7
  target miss recorded. Its 1,800-second run fails RSS (51.93% range), throughput (76.50% retention),
  and generator (19.695/25 offers/s) gates; the profile is not release-ready. The six-target release
  matrix, size evidence, and exact-SHA validation remain pending.
- [SDK-01](RFC-SDK-01-musl-native-runtime.md) implementation is complete (2026-12-04): x86-64 and
  ARM64 Alpine builds, 8/8 lifecycle tests per target, and installed-SDK consumer smokes passed.
  Exact-SHA release evidence remains pending. WP5's PERF-00 comparison is deferred; no performance,
  capacity, or production-load claim is made.
- [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) is completed as an evidence-only
  characterization with the adoption target unmet. The 50-node WP10 reference has three clean Rust
  runs per allocator and rate, plus the B41 `service` profile cell. No measured cell meets the
  target above 100 nodes and 50 successful evaluations/s with p99 overhead below 200 ms. The full
  manual matrix and native x86_64 performance characterization were not run; the RFC makes no
  capacity claim and records those evidence limits.
- [CAP-01](RFC-CAP-01-bounded-definition-registry.md) WPs 1–7 are implemented (2026-12-11):
  bounded Rust Host and durable registries, Rust and TypeScript loaders and unregister surfaces,
  protobuf control support, metrics, and synchronized documentation are covered by focused tests.
  Host product tests pass 51/51, Runtime registry tests 8/8, Rust SDK registry-option tests 2/2,
  TypeScript client tests 110/110, SDK tests 164/164 with 13 environment-gated skips, and NestJS
  tests 30/30. The refreshed observability snapshot passes all 1,633 `flektor-contracts` library
  tests and the source guard (228 emissions, 202 metric names). API, generated artifacts, docs
  (3,699 links and 11 compiled snippets), five owner fast checks, and the Rust 1.95 MSRV suite pass.
  The SDK feature guard reports a runtime/plugin-manager graph mismatch despite unchanged Cargo
  feature manifests. The repository-baseline protobuf check reports older transport breaks in
  schedule targets, `Scope`, and `BatchSelector`; Buf 1.73.0 confirms CAP-01's additions are
  compatible against the parent commit. The 1,000-version B39 variant is implemented but the local
  benchmark cannot pass Host composition (`FLEKTOR.CAPABILITY.MISSING` before registration); it
  makes no performance claim. Full-suite and exact-SHA CI evidence remain pending.

- [SDK-09](RFC-SDK-09-typed-operator-authoring.md) is complete (2026-12-14; WPs 1–3): typed
  invocation and stable serialization errors, optional Schemars schemas validated against the
  Flektor profile, and the Rust SDK facade/example are in place. The Plugin SDK all-features suite
  passes 114 tests; API, docs, package checks, and the complete SDK feature matrix pass locally with
  `cargo-hack` 0.6.46. The offline packaged quickstart stops before execution because the registry
  lacks the local plugin SDK package; an external source consumer compiles and runs the example.
  `./scripts/check.sh` stops at existing architecture sleep-inventory findings in
  `connectors/shell/provider/src/runner.rs` and unrelated stale allowlist entries. Exact-SHA CI
  evidence remains pending.
- [LANG-02](RFC-LANG-02-challenger-executions.md) is complete (2026-12-13): stable weighted
  version routing, detached best-effort shadow calls, and same-Host completion notification are
  implemented with generated contracts and SDK data synchronized. Focused Rust and TypeScript tests,
  API, and documentation checks pass; the generated contract bundle matches, while `check contracts`
  stops before its test lanes on the existing support-ring `bytes` inventory finding. Its short
  saturated B39 run is calibration only and makes no performance claim; cross-platform and exact-SHA
  CI evidence remain pending.

Code baselines: PERF RFCs were verified at commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`
(2026-11-14); DEV and SEC RFCs at `cab8fae1` (2026-11-15). DUR, CAP, CONC, TEST and OPS RFCs use
source analyses reviewed against `bac5b3847360` (2026-11-15). Recheck file and symbol names before
editing.

## Combined priority

Priority is decided by four questions, in this order: (1) does it protect the correctness of the
validation every other change relies on; (2) is it measurement or tooling that the other work needs;
(3) is the expected return high and the risk low; (4) is it gated by data, a policy decision or an
administrator action. Items marked **gated** do not start before their gate.

On 2026-12-04 the owner deferred DUR-03, CONN-10, LANG-02, LANG-03, PERF-13, PERF-14, PERF-16,
and PERF-17 to the final priority tier (**P4**, the lowest), after all other discretionary RFC work,
including the normal SEC series. This owner decision overrides their earlier series-specific P1–P3
rankings. LANG-02 resumed on 2026-12-13 after its dependencies completed. DUR-03 was cancelled by
the owner on 2026-12-14 before implementation and is no longer in the final queue. The remaining
RFCs retain their existing dependencies, release obligations, and security response requirements.

| Wave | RFC | Priority | Why here | Depends on |
| --- | --- | --- | --- | --- |
| 0 | [DEV-01](RFC-DEV-01-selector-source-sharing.md) selector sees shared source | **Complete (P0, 2026-12-04)** | Cross-package Rust `#[path]` source sharing selects the owner, compiler, and reverse dependents; unresolved discovery fails closed. | none |
| 0 | [DEV-00](RFC-DEV-00-dev-loop-measurement.md) dev-loop baseline | **Complete (P0, 2026-12-04)** | Windows D01-D13 and passing D17 are recorded; seven focused tool tests pass. Linux D16 and repository-wide validation remain pending for the final program SHA and CI. | PERF-00 convention |
| 0 | [PERF-00](RFC-PERF-00-measurement-baseline.md) benchmark lanes | **P0** | Windows D6 records 67 timing rows, nine PostgreSQL measurements, and 23 allocation profiles. B12/4,096 uses a documented 16 × 256-node segmented workload and Bun B27 is recorded. B28 remains pending on the release CI runner without blocking the next RFC. | none |
| 1 | [DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md) Phase 1 inventory and budget | **Complete (P1, 2026-12-11)** | Windows and macOS inventory comparisons passed; Linux `test_disk_inventory` passed 12 tests with one Windows-only skip, and the disk CLI completed without scan errors. The Linux scripts suite ran 698 tests with 74 failures and 11 errors in existing repository-wide checks; the full check passed disk guard and stopped at three unrelated architecture inventory findings. Details are recorded in the RFC. A required low-space cleanup refreshed the snapshot at 2026-12-14 11:57:33Z. Phase 2 completed on 2026-12-14; see its row. | none |
| 1 | [DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md) Phase 1 reporting | **Complete (P1, 2026-12-11)** | Reporting and evidence identity are committed, and DEV-02 planner wiring is validated. On macOS, focused reporting/planner tests pass 21/21 and docs validation passes; the scripts suite ran 658 tests (11 failures, 11 errors, 1 skipped) in unrelated repository checks, while the full check remains blocked by existing architecture findings. Phase 2 was cancelled by the owner on 2026-12-17; no validation obligation was relaxed. | DEV-01, DEV-02 |
| 1 | [DEV-02](RFC-DEV-02-change-planner-and-component-loops.md) change planner | **Complete (P1, 2026-12-04)** | Planner and component loops cover workspace packages, compiling owners, risk, and validation tiers; recall and seeded-failure evidence are recorded. On 2026-12-11, package ownership and current change-class prefixes were reconciled; focused planner/component-loop/change-class/evidence tests pass 29/29. Repository-wide scripts, full-check, and Linux evidence remain pending due to documented unrelated blockers. | DEV-01 |
| 1 | [PERF-01](RFC-PERF-01-expression-hot-paths.md) expressions | **P1** | Implemented 2026-11-16 in `2159e86`; B02, B04, B05 and B06 meet their measured targets. B03 was rejected from its before slope; B01 allocation reduction was 62.27%, below target. Windows API/full-check and generated-digest blockers plus Linux follow-up are recorded in the RFC. | PERF-00 (lanes B01-B06), DEV-01 |
| 1 | [PERF-02](RFC-PERF-02-durable-history-and-commit.md) durable history | **P1** | Implemented 2026-11-16 in 604e82a; B14, B15 event bytes, and B16 meet target. B12 misses p50/allocation criteria and its segmented working set is unchanged; B13 WP4b misses 40% at 10,000 entries. Windows API/full check stop at D17; generated artifacts have authoring digest drift; two queue tests fail. | PERF-00 (B12-B16), DEV-01 |
| 1 | [PERF-04](RFC-PERF-04-worker-and-per-attempt-paths.md) worker and attempts | **P1** | Implemented 2026-11-16 in `2526384`: B18 met its target; B17's process-wide allocation target was missed, and WP3 was rejected because B19 does not exercise OTLP. API/full validation remains pending. | PERF-00 (B12, B17-B19), DEV-01 |
| 1 | [DUR-00](RFC-DUR-00-durable-failure-boundaries.md) durable failure boundaries | **Complete (P1, 2026-12-11)** | Implemented in `83e41e7`. macOS service tests passed: 2 PostgreSQL tests cover four transaction cuts and lost COMMIT response; 1 PostgreSQL/LocalStack test covers both blob relay cuts. Docs and dependency policy passed. Affected/full checks stop at existing architecture inventory findings, and the plain playground package check lacks `host-support`; exact-SHA CI remains pending. | PERF-02 (completed first) |
| 2 | [PERF-05](RFC-PERF-05-streams-flow-control-outbox-entities.md) streams and queues | **P2** | Implemented 2026-11-16 in `054fc0a`; focused Windows tests pass, including 5,000 Redis keys and 10,000 timers. B23 p50 improves 6.80x/4.42x at 64/1,000 jobs. B20/B22 meet their targets in a matched macOS session (2026-12-04); B21's matched 1 ms comparison remains pending; `./scripts/check.sh` stops at DEV-00's D17 assembler failure and `./scripts/check.sh api` needs `cargo-public-api 0.52.0`. | PERF-00 (B20-B23) |
| 2 | [PERF-06](RFC-PERF-06-plugins-connectors-and-payload-buffers.md) plugins and connectors | **P2** | Implemented 2026-11-16 in `d58bba2`; WP1 rejected at `k=1.68`. Manager/decision-table/reconcile suites pass (120/21/23). B27 encodes zero bytes for rejected UTF-8/JSON. B25/B26 meet their targets in a matched macOS session (2026-12-04); Windows HTTP/DataFrame builds stop at `protoc` error 623; TypeScript checks lack dependencies; API tool is absent; contracts have existing digest drift; full check stops at D17. | PERF-00 (B24-B27) |
| 2 | [CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md) resource limits | **Complete (P2, 2026-12-11)** | Implementation `93d1726` is covered by 39 focused macOS tests across current owners, including backlog readiness recovery; Windows capacity workloads remain recorded. `affected --docs` passed repository guards and product-feature checks; all-features compilation hits incompatible benchmark allocators outside CAP-00. Docs passed; final full-check and exact-SHA CI evidence remain pending. | feature 24 for new limits, errors, status, and protobuf fields |
| 2 | [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md) runtime locks and models | **Complete (P2, 2026-12-11)** | Config/replay writer-release tests passed with selected-snapshot assertions; six broker/session and six worker drain/cancel tests passed. Loom passed 9/9 in 22 s at preemption bound 3. Affected guards and product-feature checks passed; all-features compilation hits incompatible benchmark allocators. Tokio-only broker/worker paths remain deterministic-test boundaries; no race or delay magnitude is claimed. Final full-check and exact-SHA CI evidence remain pending. | DEV-01 for reliable affected selection |
| 2 | [TEST-00](RFC-TEST-00-fuzz-and-mutation-coverage.md) parser fuzz and mutation pilot | **Complete (P2, 2026-12-11)** | Current macOS `pgoutput_decoder` campaign passed 47,315 runs in 31 s with no crash. The clean incident mutation pilot caught 49/54 mutants (5 unviable, 0 surviving). The isolated fuzz workspace and post-ARCH-01 mutation-source selector are repaired. The scripts suite ran 658 tests (11 failures, 11 errors, 1 skipped) in existing repository checks. Full check passed builds, Clippy, docs, and static gates, then cluster tests were blocked by sandbox process denial (4 passed, 16 failed, 3 ignored); exact-SHA CI remains pending as recorded in the RFC. | none |
| 2 | [OPS-00](RFC-OPS-00-recovery-diagnostics-and-runbooks.md) recovery diagnostics | **P2, complete with owner exception (2026-12-12)** | Implemented in `ee95a61`; failed PUT, lost response, and PostgreSQL completion recovery cases passed. The full S3 artifact suite ran 14/15 with an unrelated archive-export seed failure (`pinned_workflow_version` null). The staging-like operator walkthrough was not performed and is expressly excepted by the owner; no evidence is claimed. | CAP-00 for backlog policy |
| 2 | [DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md) Phase 2 scratch cleanup | **Complete (P2, 2026-12-14)** | WP6/WP7 add an atomic, locked registry, expiry and active-process checks, exact preview fingerprints, `--clean-apply --yes`, append-only cleanup log, and lifecycle hooks for DEV-00/PERF-10/PERF-11. Focused tests pass; repository-wide scripts and sandbox limitations plus Windows junction evidence are recorded in the RFC. | DEV-05 Phase 1 |
| 2 | [DEV-04](RFC-DEV-04-build-and-test-speed-experiments.md) speed experiments | **P2** | Implemented 2026-11-17 in `2a32059`: X5 adopts four Host API test threads; X1-X4, X6, X8, and X9 were rejected. X7 local sccache was rejected; CI D16 comparison remains pending. Windows full check stops at D17; Linux scripts, SDK features, and full-suite validation remain pending. | DEV-00, DEV-01 |
| — | [DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md) Phase 2 risk-based obligations | **Cancelled by the owner (2026-12-17)** | WP4 was not applied. The proposed tier-based exception to the full local suite is withdrawn; current validation obligations remain unchanged. The former administrator enablement gate is retained in the RFC for historical context. | DEV-01, DEV-02 |
| 3 | [PERF-07](RFC-PERF-07-distribution-footprint.md) footprint | **P3, complete 2026-12-06 with evidence gaps recorded** (WP1 `authoring` feature **P2**) | The Windows `authoring` profile meets its dependency target: 123 packages vs 199 for `graph` (38.19% fewer); both parity tests pass. The `wasm/kernel` hard ceiling feeds SDK-10, but its artifact has not been measured. A clean cross-target baseline and Plugin SDK remeasurement are absent; WP2's Windows `.text` trigger remains unevaluated and no CLI split is claimed. Linux release and repository-wide validation remain pending. | PERF-00 (B28) |
| 3 | [PERF-03](RFC-PERF-03-replay-model.md) replay | **P3** | The event-by-event replay path has no production caller; improves a public API's constants. | PERF-00 (B08-B11) |
| 3 | [TEST-01](RFC-TEST-01-cluster-evidence-record.md) cluster evidence | **P2, complete 2026-12-11** | Containerized Linux aarch64 run: 17 ordinary tests passed, three failed, and three campaigns were ignored by default. All campaigns ran once; the comparison failed its timer-reclaim assertion, open-load smoke lacked representative latency samples, and the 121-second soak passed Host/PostgreSQL/Kafka restart recovery. Feature 28 records the limits; exact-SHA CI and a dedicated Linux-host run remain pending. | PERF-00 session format |
| 3 | [ARCH-00](RFC-ARCH-00-panic-site-and-file-concentration-plans.md) panic sites and large files | **Complete (P3, 2026-12-11)** | WP1–WP3 are complete: runtime panic sites remain justified by their invariants, the expect inventory is reconciled, and the source-concentration inventory records 29 current files with reasoned dispositions. The full check passed locally; exact-SHA CI remains pending. | none |
| 3 | [SDK-01](RFC-SDK-01-musl-native-runtime.md) musl native runtime | **Complete (2026-12-04; PERF-00 comparison deferred)** (**P1** for credit decision adoption) | x86-64 and ARM64 Alpine builds, dynamic dependencies, 8/8 lifecycle tests per target, and installed-SDK smokes passed. Exact-SHA release evidence remains pending; no performance, capacity, or production-load claim. | SDK-08 packaging |
| 3 | [CONN-00](RFC-CONN-00-redis-cluster-cache-provider.md) Redis Cluster cache | **P2** | Implemented 2026-11-18 (WP1-WP5): opt-in cluster topology, bounded retries and nodes, and per-node egress authorization with address pinning. Clean Windows PERF-00 measurement remains pending; aggregate validation failures are recorded in the RFC. | CAP-00 bounds |
| 3 | [SDK-02](RFC-SDK-02-code-workflow-as-host-node.md) Code workflow as host step | **P2, implemented 2026-11-25** | WPs 1–5 are complete. Clean WP4 measures a Code child at 262.628/268.594 ms p50/p95 and an added 248.786 ms p50 over Graph mapping; WP5 recommends SDK-03 host operators for a single application-owned side effect. | PERF-00 lane convention |
| 3 | [SDK-03](RFC-SDK-03-typescript-host-operators.md) TypeScript host operators | **P2, implemented 2026-12-11** | WP0–WP6: trusted in-process TypeScript handlers use authenticated PortBridge, descriptor pins, schemas, effect classes, bounds, cancellation, secret handles, redaction, and diagnostics. PostgreSQL replay recovery passes locally; the discovered JSONB NUL-key failure is fixed with legacy activation-key release compatibility. Repository-wide existing blockers and exact-SHA CI remain recorded in the RFC. Clean B30 is deferred by this session's exclusion of performance RFC work. | DUR-01, EVO-00 |
| 3 | [MATH-00](RFC-MATH-00-decimal-math-engine.md) decimal math engine | **Complete (P2, 2026-12-12)** | WPs 0–5 are implemented. The generated decimal-formula corpus and scheduled fuzz lane are in place; a macOS ARM64 campaign completed 256,732 inputs in 61 seconds without a crash. API generation and snapshot checks pass; exact-SHA CI remains pending. | PERF-00, PERF-01 |
| 3 | [SDK-04](RFC-SDK-04-managed-host-operations.md) managed Host operations | **P3, implemented 2026-11-24** | Bounded `Workflows.registerMany`, typed registration and disabled-start error preservation, shared version lifecycle conformance, cache sizing, and offline container startup guidance. | SDK-00 names |
| 3 | [EXPR-00](RFC-EXPR-00-evaluator-correctness-and-architecture.md) evaluator correctness | **P1, complete (2026-12-12; WP8 performance measurements deferred by session scope)** | WP0–WP7 remain implemented in `7803e11`; current Rust expression tests pass 401/401, TypeScript builder/catalog parity passes 3 tests with 214 assertions, and the catalog generator check passes. WP8 after timings and allocations are out of scope; no performance claim is made. Repository-wide API/full validation remains recorded for final program checks and exact-SHA CI. | PERF-00 |
| 3 | [EXPR-01](RFC-EXPR-01-pure-operator-library-tier-1.md) pure operators, tier 1 | **P1** | Implemented 2026-11-22 (WP1–WP10): logic and types, scalar decimal arithmetic, text, linear-time regex, encoding, hashing and HMAC, identifiers, sorting, collections, and objects, each with stated cost and bounds. | EXPR-00, MATH-00 |
| 3 | [EXPR-02](RFC-EXPR-02-date-and-time-operators.md) date and time | **P1** | Implemented 2026-11-22 (WPs 0–6): RFC 3339 instants, ISO 8601 calendar and elapsed duration arithmetic, TZDB 2025b, DST rejection, calendar/business-day queries, epoch conversion, generated catalog, fuzz target, and measured benchmark lanes. Local expressions and benchmark checks pass; exact repository-wide findings are in the RFC and commit report. | EXPR-00, EXPR-01 |
| 3 | [CONN-04](RFC-CONN-04-sql-extensions.md) SQL extensions | **P1** (WP1), **P2, implemented 2026-11-24** | PostgreSQL/MySQL hostname-preserving TLS pinning, transactions, bounded PostgreSQL `RETURNING`, expanded types, read routing, egress, and bounded statement caching. Combined PostgreSQL/MySQL real-service suite: 27/27. B31 clean-tree PERF-00 evidence and CI for the closing SHA remain pending. | DUR-01 |
| 3 | [CONN-01](RFC-CONN-01-http-contract-completion.md) HTTP contract completion | **P1** (WP1), **P2, implemented 2026-11-24** | Request/response bodies, auth, per-hop authorized redirects, retry hints, pagination, binding limits, and metrics are implemented. B32–B34 clean after-characterization is recorded; no before/after improvement claim, and comparative HTTP/2 latency measurement remains pending. | DUR-01 |
| 3 | [CONN-02](RFC-CONN-02-cache-operations.md) cache operations | **P2, implemented 2026-11-24** | Atomic counters, conditional writes, bounded batches, TTL/touch, namespaces, negative caching, and stale refresh; standalone and Cluster promotion tests pass, and B35–B37 are measured. Contracts stops at the existing 521-line TypeScript authoring harness; dependencies and MSRV report existing findings. Exact-SHA CI is pending. | DUR-01, CONN-00 |
| 3 | [CONN-03](RFC-CONN-03-messaging-extensions.md) messaging extensions | **P2, implementation complete 2026-12-14** | Adds bounded headers, DNS/TLS Kafka with egress pinning, partition selection, ordered partial batch results, AMQP and SQS providers, and service promotion tests. Docker-backed Kafka, RabbitMQ, and ElasticMQ promotion passed 3/3 cases (the complete suite, including CONN-08, passed 4/4). B38 performance measurement is deferred under session scope; no performance claim is made. Exact-SHA CI remains pending. | DUR-01, CONN-01 WP4 |
| 3 | [EXPR-03](RFC-EXPR-03-pure-operator-library-tier-2-and-3.md) pure operators, tiers 2 and 3 | **P3** | Implemented 2026-11-22 (WP1–WP10): set, aggregate, statistics, template, text, numeric, object, encoding, fold, and table operators; benchmark and parser fuzz lanes added. | EXPR-00, EXPR-01, EXPR-02 |
| 3 | [AUTH-00](RFC-AUTH-00-authoring-functions-and-evaluation-baseline.md) authoring functions and baseline | **P1, implemented 2026-12-11** | WP0–WP8 implemented in experimental `@flektor-io/authoring`: catalog, examples, validation ladder, sanitized explain/diff/simulation, policy bounds, 100-task corpus, metrics harness, and recorded local two-model baseline. Results and limits are in the session record; no pass-rate gate. | PERF-00 |
| 3 | [AUTH-01](RFC-AUTH-01-generated-operation-catalog.md) generated operation catalog | **P1** | Implemented 2026-11-22 (WPs 0–6): one generated catalog serves 22 core and 24 connector operations, with schemas, limits, effects, stable errors, 46 validated input examples, and 12 V3-checked patterns. Rust and TypeScript load the same versioned artifact. | DUR-01, EXPR-00 WP7 |
| 3 | [AUTH-03](RFC-AUTH-03-offline-semantic-validation.md) offline semantic validation | **P1** | Implemented 2026-11-22 (WPs 0–6): one Rust semantic implementation serves the Rust SDK, Wasm/TypeScript SDK, and CLI; diagnostics include paths, suggestions, stable docs topics, and profile checks. B29 records 4,096 nodes at p50 4.100 ms / p95 4.388 ms with 8,880,913 bytes in 92,747 allocations; repository-wide and contracts checks retain the blockers documented in the RFC. | AUTH-01, EXPR-00 |
| 3 | [AUTH-02](RFC-AUTH-02-per-operation-authoring-schema.md) per-operation authoring schema | **P2** | Implemented 2026-11-22: generated schema for all 46 operations, deterministic subset builder, bounded inlined profile, and agreement tests. Provider acceptance remains unmeasured. | AUTH-01 |
| 3 | [AUTH-04](RFC-AUTH-04-authoring-profile-value.md) authoring profile value | **P2** | Implemented 2026-11-22 (WPs 0–5): Rust and TypeScript builders project only names and limits; profile diagnostics are scoped to approved areas, secrets use app-selected aliases, and exact egress origins require opt-in. No endpoint. Independent security-owner sign-off remains pending. | AUTH-03 |
| 4 | [SEC-00](RFC-SEC-00-security-verification-harness.md) security harness | **P4** | Implemented WPs 1–6 (2026-12-14): kernel probe and Linux lane, multiuser fixture, replay helpers, reproduction-first guidance, and refreshed cross-ecosystem lockfile audit. First hosted-runner measurement and Linux test evidence await CI; OSV snapshot timestamp is not exposed. Product-neutral. | none |
| 4 | [SEC-01](RFC-SEC-01-private-sidecar-lifecycle.md) private sidecar lifecycle | **P4** | Implemented 2026-11-22: private verified roots, token-free launch paths, bounded owner-checked recovery records, and Linux multiuser regression tests. Focused tests pass; Linux lane pending. | SEC-00 |
| 4 | [SEC-02](RFC-SEC-02-native-sidecar-network-boundary.md) Phase 1 network boundary | **P4** | Implemented 2026-11-22: stream-only seccomp policy for sidecars, x32 syscall denial, Landlock abstract-socket/signal scopes, and the port-based callback-connect/endpoint-bind residual. Linux kernel evidence awaits CI. | SEC-00 |
| 4 | [SEC-03](RFC-SEC-03-github-ingress-replay-and-event-binding.md) GitHub replay | **P4** | Implemented 2026-11-23: verified-body identity, required event shapes, per-event GUID exceptions, redacted mismatch response, and opt-in published SDK API. | SEC-00 |
| 4 | [SEC-04](RFC-SEC-04-embedded-control-authorization-inventory.md) control authorization inventory | **P4** | Implemented 2026-11-23: inventories all 55 current trait operations plus three inherent entry points, guards drift, and verifies missing/invalid credentials for every trait method. No product behavior changes; the inventory is ready for TEN-00. | none |
| 4 | [SEC-02](RFC-SEC-02-native-sidecar-network-boundary.md) Phase 2 network namespace | **P4, implemented 2026-12-16** | WP5 records protocol-owner approval; the additive transport handshake preserves TCP-only legacy peers. Isolated Linux sidecars fail closed without user/network namespaces and use private UID-checked Unix sockets. Linux kernel and end-to-end socket evidence await the SEC-00 lane. | SEC-02 Phase 1, protocol owner agreement and addendum |
| 4 | [SEC-06](RFC-SEC-06-static-analysis-and-secret-scanning.md) secret scanning and workflow analysis | **P2, implementation complete for WPs 0–5 (2026-12-14); WP6 gated at P4** | Pinned Gitleaks, actionlint, zizmor and Trivy checks pass with all required local categories: seven maintained Dockerfiles and eleven images (one conformance, ten benchmark). Trivy reports 6,016 findings, all report-only; the 20 Gitleaks and 164 zizmor findings remain visible under their recorded exception and advisory policies. No clean-scan claim; exact-SHA CI evidence remains pending. | none |
| 4 | [SEC-07](RFC-SEC-07-workflow-authoring-guardrails.md) workflow authoring guardrails | **WP0–WP7 implemented; WP4 effect budget deferred by owner decision (2026-12-13); WP5 performance benchmark pending** | WP6 adds static classified-data diagnostics; WP7 adds digest-pinned DataFrame assets and decimal CSV columns. On 2026-12-17, source regeneration and shared-core Wasm checks passed: 22 semantic and 3 decision-table coverage fixtures; the dedicated authoring Wasm check also passed 13 definition-diff fixtures. The analysis-at-limit benchmark remains assigned to the performance lane. | AUTH-03, AUTH-05 |
| Gate | [REL-00](RFC-REL-00-1-0-release-prerequisites.md) 1.0 release prerequisites | **Release gate** | Owner actions, repository-verification blockers, coverage gates and the runtime baseline item left by the closed audit RFCs. No product change; decides when 1.0 may be published. | none (uses SEC-00, PERF-00, DEV-00 results) |

**Release gate (outside the waves).** [REL-00](RFC-REL-00-1-0-release-prerequisites.md) lists the owner
actions, repository-verification blockers and validation gates that must be evidenced before 1.0 is
published. It does not consume wave capacity and is not ordered against PERF, DEV or SEC; it is ready
whenever the release owner decides to publish. Some gates use SEC-00, PERF-00 and DEV-00 results.

Wave 4 is the security series. Its position is a scheduling statement about engineering capacity, not
a severity statement: see the next section before using it to defer a confirmed vulnerability.

Implementation order inside a wave is free unless a dependency says otherwise. Two RFCs in the same
wave that edit the same files must be sequenced by their owners.

### How the DEV series changes the PERF series

- DEV-01 is a **prerequisite for trusting the validation of** PERF-01, PERF-02 and PERF-04. Those
  RFCs originally targeted the now-retired `engine/domain/src` and `engine/ports/src` trees; their
  canonical owner is `flektor-contracts` at `engine/host-api`.
- Every PERF RFC now carries a "Validation notes (DEV series)" section: non-zero test counts,
  dedicated `CARGO_TARGET_DIR` for benchmark campaigns, and the DEV-03 report format.
- PERF-00 and DEV-00 share one recording convention
  (`docs/analysis/measurements/README.md`); whichever lands first creates it.
- PERF-07's `authoring` profile removes `sysinfo` (and with it the Windows `windows` crate unit the
  latency review measured at 21.6 s); DEV-00 scenarios D08/D09 are where that effect gets measured.

## Product series

These RFCs come from product reviews rather than from an audit. They share three rules. Flektor 1.0
is unpublished, so they change public APIs, wire contracts, and persisted formats in place and keep
no alias, dual-read, or legacy path. Their owner decisions were recorded on 2026-11-16 and are
listed in each RFC. Their code baseline is `e863c4db`; most findings come from reading source, so
each RFC starts with a work package that reproduces the behavior before changing it.

| Order | RFC | Priority | Why here | Depends on |
| --- | --- | --- | --- | --- |
| 1 | [TEN-00](RFC-TEN-00-tenant-scope-credentials-and-quotas.md) WP1 explicit scope | **P0** | Replaces the control `Scope` message; every other protobuf edit in this series must follow it. | none |
| 1 | [SDK-00](RFC-SDK-00-sdk-surface-and-first-run.md) SDK surface and first run | **P0** (names and result shapes) | Implemented 2026-11-21 (WPs 1–7): shared SDK names/results, actionable errors, protoc-free Rust packaging, and runtime preparation. Both external quickstarts, API snapshots, SDK feature matrix, and focused SDK tests pass; remaining repository-wide validation findings are recorded in the RFC. | TEN-00 WP1 for session construction; PERF-07 feature coordination |
| 1 | [EVO-00](RFC-EVO-00-execution-pins-and-engine-upgrades.md) pins and engine upgrades | **P0** | Implemented 2026-11-18; WP2–WP3 in `5c066ab`, remaining WPs in `731ab24`. The work delivers semantic pins, audited re-pin, migration pin updates, compatible digest negotiation, and installed-plugin pins. Windows focused tests and D17 pass; API snapshots, generated-manifest drift, proto-breaking, worker, and full-suite validation remain pending on Linux/CI. Pin validation adds 0.906 μs/call on average. | none |
| 2 | [UTK-00](RFC-UTK-00-user-testing-toolkit.md) user testing toolkit | **P1** | Implemented 2026-11-22 (WPs 1–7): one engine-backed session in both SDKs, replay/migration checks, redelivery helpers, tested quickstarts, and Code activation bridging. Local full-suite and artifact-gate findings are recorded in the RFC. | SDK-00 names; EVO-00 WP5 |
| 2 | [DBG-00](RFC-DBG-00-execution-diagnosis.md) execution diagnosis | **Complete (P1, 2026-12-12)** | WPs 1–8 are implemented. The current macOS diagnosis and readiness protocol tests pass 2/2; the PostgreSQL failed-input lane passes one test with six capture-on/off measurements. On its compressible repeated-`x` fixture, stored view/event JSON increases by 22/27 bytes at 1 KiB, 1,031/1,079 bytes at 64 KiB, and 3,287/3,305 bytes at 262 KiB; no latency claim is made. Exact-SHA API, protobuf, full-suite, and TypeScript-Wasm evidence remains pending CI. | CAP-00 capture budget |
| 2 | [LANG-00](RFC-LANG-00-workflow-language-extensions.md) language extensions | **Complete (P1/P2, 2026-12-12; performance validation deferred)** | WPs 1–7 are implemented. Eight focused commands pass 15 tests across failure-edge routing, bounded `while`, timeouts, timer ceilings, managed-Host registration, and a 30-day PostgreSQL timer deadline surviving reconnect. The many-edge regression benchmark is omitted under this session's performance scope; no performance claim is made. Proto-breaking passed locally with Buf 1.76.0 on 2026-12-16; exact-SHA CI remains pending. | UTK-00 clock; CAP-00 history policy |
| 2 | [TEN-00](RFC-TEN-00-tenant-scope-credentials-and-quotas.md) WP2 to WP9 | **P1, complete 2026-12-12** | Implemented after SEC-04: scoped authorization, quotas and usage, secret allowlists, host-per-tenant measurements, and audited offboarding. Fifty-six focused tenant tests and API snapshots pass; proto-breaking passed locally with Buf 1.76.0 on 2026-12-16, and exact-SHA CI evidence remains pending. | TEN-00 WP1; SEC-04 |
| 2 | [EVO-01](RFC-EVO-01-fleet-evolution-operations.md) fleet evolution operations | **P1** | Implemented 2026-11-18 in code commit `e28379b`: batch migrate/cancel/terminate by pinned version and tag-following schedules. Both SDK session-surface tests and `./scripts/check.sh api` revalidated 2026-11-21; remaining generated and CI checks are recorded in the implementation log. | EVO-00 WP5; TEN-00 WP1 |
| 2 | [EMB-00](RFC-EMB-00-embedded-host-isolation.md) WP1, WP2, WP5 | **P1, implemented 2026-11-25** | Retained-payload admission, panic-strategy status, and the embedded isolation guide are complete. Focused admission and documentation evidence passed; broader validation findings remain recorded in the RFC. | CAP-00 register |
| 2 | [DUR-01](RFC-DUR-01-connector-effect-safety.md) connector effect safety | **P1** | Implemented 2026-11-22: effect declarations, engine-owned retry-stable keys, registration and SDK preflight diagnostics, connector redelivery coverage, and the generated table. Full-check validation remains blocked by existing architecture and TypeScript file-size findings. | EVO-00 identity digest; UTK-00 WP5 |
| 3 | [OPS-01](RFC-OPS-01-operational-signals.md) operational signals | **P2** | Implemented 2026-11-18 in `f9c2fbc` (WPs 1–5): worker credit-stall signal, starting alerts, status observations, approved tracing attributes, and durable drain outcome. Linux/WSL2 API and full-check validation remain pending. | OPS-00; PERF-05 for the flow-control path |
| 3 | [EMB-00](RFC-EMB-00-embedded-host-isolation.md) WP3, WP4, WP6 process isolation | **P2, implemented 2026-11-25** | Opt-in child-process managed Hosts and target release archive entries are implemented; the in-process native-code inventory is recorded. Exact local validation limitations are in the RFC. | PERF-07 size budget |
| 3 | [EVO-02](RFC-EVO-02-code-workflow-versioning.md) Code workflow versioning | **P2** (WP1 before 1.0) | Implemented 2026-11-23: replay-safe Code version decisions, protocol v3, SDK methods, pausable retirement error, and pinned-build rollout guidance. Validation limits are recorded in the RFC. | UTK-00 replay check |
| 3 | [TEN-01](RFC-TEN-01-tenant-egress-and-operator-activation.md) tenant egress and operators | **P2** | Implemented 2026-11-29 (WPs 1–5): revisioned organization allow-sets and egress, audited admin commands, SDKs, CLI, and documentation. API, generated-file, and docs checks pass. Contracts stops at the existing TypeScript harness file-size gate; proto-breaking passed locally with Buf 1.76.0 on 2026-12-16; the full check stops at architecture findings in unchanged files. Focused integration limits are recorded in the RFC. | TEN-00 WP1 to WP3; EVO-00 |

The product series is not ordered against the waves above. Its P0 items change contracts that
[REL-00](RFC-REL-00-1-0-release-prerequisites.md) will freeze, so they belong before the release
gate. Several product RFCs edit the control protobuf, HostOptions, and both SDK session surfaces;
their owners must sequence those edits, starting with TEN-00 WP1.

DUR-01 and OPS-01 come from open owner decisions in the durability and operability reviews rather
than from the product reviews; they are listed here because they share the no-legacy rule and the
2026-11-16 decisions.

Findings from the product reviews that no RFC owns, by decision: a web execution inspector
(CMP-04; the Console stays outside 1.0) and a third SDK language (CMP-05, DX-01).

## Stateless runtime series

These RFCs come from the 2026-11-17 reviews of running Flektor as a stateless decision engine under
sustained load. They share the no-legacy rule of the product series. Their owner decisions: a
stateless Host keeps only the current view and returns the trace; audit is a synchronous,
fail-closed host record; the managed default concurrency is derived from the machine; and the
automatic concurrency controller is specified but gated on measurements.

| Order | RFC | Priority | Why here | Depends on |
| --- | --- | --- | --- | --- |
| 1 | [PERF-08](RFC-PERF-08-stateless-execution-path.md) WP1–WP6 | **P0** | Implemented 2026-11-23: stateless store, bounded notification queue, terminal result signaling, registry-fingerprint digest memoization, and copy reductions. Final cumulative six-case load and DHAT results are recorded; gains are not isolated per WP. | PERF-00 convention; CAP-00; EVO-00 for the pin digest |
| 2 | [AUD-00](RFC-AUD-00-stateless-execution-audit.md) | **P1, implemented 2026-11-24** | Replaces the retained history PERF-08 drops with a fail-closed per-execution record. | PERF-08; DBG-00 |
| 2 | [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md) WP1–WP5 | **P1, implemented 2026-11-24** | Derived default concurrency, per-dependency limits, signals, removal of the observe-only controller. WP6 remains gated. | PERF-08 WP1; OPS-01 |
| 2 | [PERF-09](RFC-PERF-09-persisted-payload-ownership.md) | **P1, implemented 2026-11-24** | Shared immutable payloads and typed Code journal; before/after measurements recorded. | PERF-08; EVO-02 |
| 3 | [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md) WP6 controller | **P3, gated** | Specified; opens only if a load campaign shows static limits are insufficient. | CONC-01 WP4; measurements |

PERF-08 supersedes PERF-02's decision to keep `before` views in the in-memory store, for the
stateless profile only.

## Credit decision adoption series

These RFCs come from the 2026-11-29 review of Flektor as the engine of an existing real-time credit
decision service. Flektor reaches the same business outcomes with its own semantics; it does not
reproduce the existing engine. The review found APM trace propagation covered by W3C propagation
with OTLP in SDK-05, so it has no RFC. The review first left version protection to the
application and did not pursue a shared stateless circuit breaker; LANG-03 reverses that.

The 2026-12-01 follow-up corrected two earlier conclusions and added Flektor-only items; an
application API that composes these features is out of scope for this series:

- Service tokens come from a non-OAuth2 token service, which the HTTP provider's OAuth2 support does
  not cover (CONN-09).
- Result reuse with the Cache connector needs extra nodes and does not keep a retried execution from
  repeating external calls; the accepted but inactive `policies.cache` covers both (LANG-01).
- Production traffic is already spread over many pods. The reference workload is about 83
  evaluations per second for each of the synchronous and asynchronous paths, with policies of about
  50 nodes after compaction (PERF-10 WP10).
- Decision events go to Kafka on Amazon MSK with IAM authentication, and workflows publish to it
  directly. The proposal to add that authentication was cancelled in CONN-07; SQS and EventBridge
  are no longer the adopter's transport.
- The adopter's service image is Alpine-based and cannot change, so the musl native runtime
  ([SDK-01](RFC-SDK-01-musl-native-runtime.md)) is required to embed the TypeScript SDK.
- Challengers are a weighted split where the selected version answers, stable per key, with
  optional shadow executions (LANG-02). Version circuit breakers reproduce the adopter's state
  machine (LANG-03). Both are expressed in the workflow definition, and evaluation results are
  stored and published by workflow nodes (S3, Cache, Kafka).

| Order | RFC | Priority | Why here | Depends on |
| --- | --- | --- | --- | --- |
| 1 | [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) large-workflow benchmark | **P0, completed 2026-12-03 with adoption target unmet** | The measured lanes and reference cells do not meet the >100-node, >50-successes/s, <200-ms p99 target. The full manual matrix and native x86_64 characterization were not run; closure is evidence-only and makes no capacity claim. | PERF-00 |
| 1 | [SDK-05](RFC-SDK-05-service-runtime-profile.md) `service` runtime profile | **Complete with target miss (2026-12-06)** | Service runtime implementation and 11-test E2E are complete. The 1,800-second WP7 run misses RSS, throughput, and generator gates; six-target release matrix, size evidence, and exact-SHA artifact validation remain pending, so publication is not recommended. | PERF-07, MATH-00, CONN-00, CONN-02 |
| 1 | [SDK-01](RFC-SDK-01-musl-native-runtime.md) musl native runtime | **Complete (2026-12-04; PERF-00 comparison deferred)** | Local Host startup works from the installed SDK on Alpine for x86-64 and ARM64. Exact-SHA release evidence remains pending; performance parity and production-load use are not claimed. | SDK-08 packaging |
| 2 | [PERF-11](RFC-PERF-11-host-operator-cost-under-load.md) TypeScript run floor and host operators | **P1, completed 2026-12-03 with target miss recorded** | B42/B43 measurements cover macOS and a reduced 2-vCPU Linux matrix; c256 records failed starts, no repeated full matrix exists, and timeline status 3 prevents node-stage attribution. No capacity or SLA claim. | SDK-03; PERF-10 runner |
| 2 | [AUTH-05](RFC-AUTH-05-graph-compaction-diagnostics.md) compaction diagnostics | **P1, implemented 2026-12-03** | Adds advisory lints for mappings, chains, and predicate conditions across the Rust, TypeScript, and CLI surfaces. Rust execution equivalence and focused surface tests pass; pinned Wasm generation and its 14 semantic fixture/public SDK parity gate pass after narrowing Tokio `process` to the native protocol owner. B29's latency gate is deferred by user direction, with no latency claim. | AUTH-03; AUD-01 exemption |
| 2 | [AUD-01](RFC-AUD-01-per-node-trace-capture.md) per-node trace capture | **P1, implemented 2026-12-03** | Succeeded-attempt inputs, field projection, masking, and deterministic node-policy priority within the existing budget. The memory campaign and PERF-12 incremental-accounting optimization remain pending and make no performance claim. | DBG-00, AUD-00, CAP-00 |
| 3 | [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md) large-workflow commit costs | **P1, complete 2026-12-14 with adoption target unmet** | WP7 and WP13 reduce per-activation work; WP9's jemalloc qualification improves CPU and p99 in six PERF-08 cells. WP2 and WP5 step 2 were rejected after interleaved comparisons showed no performance benefit. WP10's in-memory monitor has at most one terminal wakeup. WP11 adds a bounded aarch64 B39 CPU regression guard and a per-pod sizing rule, while Host-only CPU and exact-SHA CI evidence remain pending. WP12 reduces allocated bytes 2.5% at 40 nodes and 6.0% at 120 nodes, with no CPU gain beyond run variation. The last measured post-WP7 B39 CPU slope was 1.32, above the 1.2 goal; the 120-node adoption cell misses its sustained-rate/p99 gates. Closure is evidence-only and makes no capacity or adoption claim. | PERF-10 |
| 3 | [PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md) I/O-aware admission and fair scheduling | **P1, completed 2026-12-03 with target miss recorded** | WP1–WP8 are implemented. WP2 (release worker permits during I/O) matches a 64-worker Host with 16 workers on B39, and WP7 declares all 14 first-party external capabilities. WP8's 1,800-second 10/s candidate cell passes: RSS range 2.35%, first-to-last-third throughput 99.983%, no generator/client-pool limit, and no errors. The original 25/s target did not meet throughput or generator gates; this is documented as an unmet target, not a pass. Clean committed-source rerun remains pending in CI. WP6's ready/delayed split stays gated pending workload evidence. | PERF-10 WP8, CONC-01, CAP-00 |
| 3 | [CONN-05](RFC-CONN-05-validation-profile-formats.md) validation formats | **P2, implemented 2026-12-05** | Adds `date`, `uuid`, `email`, `ipv4`, and `ipv6`; conversion stays explicit. Focused suites pass; the contract error-count assertion and SDK assembly metadata failure remain recorded for CI. | feature 24 |
| 3 | [CONN-06](RFC-CONN-06-decision-table-conditions.md) decision table conditions | **P2, implemented 2026-12-05; B44 deferred** | Adds multi-operator cells, negation, alternatives, and typed array columns within v1 before publication. Functional tests and generated catalog checks pass; the benchmark lane and assembled-SDK promotion evidence remain pending. | feature 24, PERF-00 |
| 4 | [SDK-06](RFC-SDK-06-reference-container-deployment.md) reference container deployment | **P2, implementation complete 2026-12-06 (exact-SHA x86-64/ARM64 Docker CI pending)** | A multi-stage offline TypeScript service image, application readiness and bounded SIGTERM drain, Kubernetes manifests, and a no-egress image smoke are implemented. Local service 4/4 and SDK native-runtime 13/13 tests pass with TypeScript typecheck; Docker image evidence remains pending CI. PERF-10 sizing is explicitly a starting point because its adoption target was missed. | SDK-04, SDK-05, PERF-10 sizing, EMB-00 |
| 2 | [CONN-09](RFC-CONN-09-http-token-exchange-authentication.md) HTTP token exchange authentication | **P1, implemented 2026-12-03** | Adds static JSON/form token requests, JWT/JSON Pointer expiry, a bounded OAuth2-shared LRU and single-flight refresh, custom redacted headers, and 401 invalidation. Connector, contract, cache, loopback, and 9 service-profile E2E tests pass; 2 Redis cases skip without the TLS fixture. The contract suite hits an unchanged TypeScript file-size ratchet. | CONN-01, AUD-01 |
| 2 | [LANG-01](RFC-LANG-01-node-result-cache-policy.md) node result cache policy | **P1, implemented 2026-12-03** | Activates `policies.cache` for result reuse and the per-execution effect cache, with `storeWhen`, output-driven expiry, hit metadata, replay journaling, and per-profile envelope encoding. SDK profile, generated, API, documentation, and focused runtime checks pass; existing global guard failures, the Redis integration, and the B39 campaign are recorded in the RFC. No performance claim is made. | CONN-00, CONN-02, AUD-01 |
| — | [CONN-07](RFC-CONN-07-msk-iam-and-aws-workload-credentials.md) MSK IAM and AWS workload credentials | **Cancelled 2026-12-03** | Cancelled at the owner's request before implementation; retained for historical context. | CONN-03 |
| 4 | [CONN-08](RFC-CONN-08-message-claim-check.md) message claim-check | **P3, complete 2026-12-14** | Kafka, AMQP, and SQS support opt-in claim-check publish/consume with bounded S3-compatible access, Host-resolved credentials and egress pinning, digest checks, stable errors, and the SQS AWS extended-client format. Unit coverage passes; the Docker-backed LocalStack SQS claim-check promotion passed 1/1, within the complete 4/4 messaging promotion suite. Exact-SHA CI remains pending. | CONN-03; feature 24 |
| 3 | [AUTH-06](RFC-AUTH-06-semantic-definition-diff.md) semantic definition diff | **P2, complete 2026-12-14** | Publishes the domain comparison with compatibility classes and default value redaction to Rust, private Wasm authoring utilities, TypeScript, and the CLI. The public API baseline matches; the generated Wasm artifact runs the shared 13-case comparison corpus and the packaged TypeScript API. Rust unit coverage, TypeScript authoring tests/typecheck, CLI cases, and schema validation are recorded in the RFC. Exact-SHA CI remains pending. | AUTH-03, AUTH-04, EVO-00 |
| 4 | [CAP-01](RFC-CAP-01-bounded-definition-registry.md) bounded definition registry | **P2, implementation complete 2026-12-11; B39 run blocked before measurement** | Adds count and byte bounds, LRU eviction, unregister, on-demand loading, and durable cache eviction. Focused Host, Runtime, Rust SDK, TypeScript and NestJS suites pass. The 1,000-version B39 attempt fails during Host composition with `FLEKTOR.CAPABILITY.MISSING`, before registration; no performance claim. Repository-wide and exact-SHA CI evidence remain pending. | PERF-12 WP10, CAP-00 |
| 4 | [SDK-10](RFC-SDK-10-flektor-kernel.md) flektor-kernel | **P2, implementation complete (2026-12-13); Windows and exact-SHA release evidence pending** | Packaged Wasm conformance passes 73 cases on Bun/macOS ARM64 and Node on Linux glibc and Alpine; Chromium passes a packaged-workflow smoke. An external consumer builds from packaged `flektor-core`. Six TypeScript conformance tests (40 assertions) cover matching Host/kernel `APP.*` failure codes, including the versioned unknown-code envelope fixture, and adapter parity for secrets, limits, concurrency, timeout, cancellation, and late results. All 26 non-default Rust SDK feature checks pass. The full contract lane stops on the missing `json-schema-derive` support-ring entry; focused schema, fixture, Rust, and TypeScript checks pass. The MSRV workspace lanes hit an unrelated ambiguity at `engine/host-api/src/domain/workflow/migration.rs:1390`; independent package checks pass. Full-corpus Windows and exact-SHA CI remain pending. Size and latency gates are excluded under this session's direction to omit performance RFC work. | AUTH-03, AUTH-04, SDK-07, PERF-07, EXPR-05 |
| 4 | [EXPR-05](RFC-EXPR-05-application-expression-functions.md) application expression functions | **P2, implementation complete (2026-12-12; Windows and exact-SHA release evidence pending)** | The shared `$call` case passes in the Rust Host/kernel corpus and the TypeScript managed Host in both isolation modes (2 tests, 8 assertions). Fixed the remote PortBridge argument envelope. Benchmark evidence is omitted under the session direction to skip performance work. | EXPR-00, AUTH-04, SDK-10 |
| 5 | [LANG-03](RFC-LANG-03-workflow-circuit-breaker.md) workflow circuit breaker | **P4, implementation complete 2026-12-14; exact-SHA CI evidence pending** | Adds the version-level closed/recovering/open machine, journaled admission and replay, Redis standalone/Cluster store, Host controls with required principal-bearing runtime events, and Rust/TypeScript APIs. Ten Runtime tests pass; standalone and Cluster service conformance pass 2/2, with two Redis INFO parser unit tests passing. | CONN-00, ARCH-03, feature 24 |
| 5 | [LANG-02](RFC-LANG-02-challenger-executions.md) weighted version routing and shadow executions | **Complete (P4, 2026-12-13)** | Adds stable-per-key `$weightedPick`, expression-valued `WORKFLOW_CALL.version`, detached best-effort shadow calls, and same-Host completion notification. Focused Rust and TypeScript evidence, API, and docs checks pass; the generated contract bundle matches, while `check contracts` stops before test lanes on the existing support-ring `bytes` inventory finding. The full local check passed its guards and compilation but stopped on an unrelated `campaign_metrics` timing assertion; its isolated all-features rerun passed 1/1. Cross-platform and exact-SHA CI remain pending. The short B39 smoke is calibration only and makes no performance claim. | PERF-15, CAP-01, LANG-03 |
| 5 | [PERF-16](RFC-PERF-16-single-task-stateless-execution.md) single-task stateless execution | **P4, closed 2026-12-16 at the WP1 gate (CPU ratio 0.98 against a 0.25 bound)** | Bounds a one-task-per-execution path with the existing in-process runner; product work only if PERF-12, PERF-13, and PERF-15 leave a gap above 2×. | PERF-12, PERF-13, PERF-15, AUD-00 |
| 4 | [PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md) durable PostgreSQL commit shape | **P2** | Measures statements and bytes per durable transition, then removes the pre-lock duplicate check and per-commit definition parsing; heartbeat renewal and delta events need owner decisions. Off the stateless release path. | PERF-02, PERF-00 B15/B16, DUR-00 |
| 4 | [PERF-19](RFC-PERF-19-per-invocation-setup-costs.md) per-invocation setup costs | **P2, gated** | Wasm pre-linking, SQL pool lookup, decision table digest, schema fingerprint, broker task re-encoding, and small runtime lookups; each WP waits for its own microbenchmark. | PERF-06, PERF-04 B18, PERF-00 |
| 4 | [PERF-20](RFC-PERF-20-tenant-flow-control-record-layout.md) tenant flow-control record layout | **P2** | Every start and terminal of an organization compare-and-sets one record holding all in-flight executions and usage buckets; under saturation this exhausts retries as `EXECUTION_CONFLICT`. Splits it into per-execution markers and usage shards, keeps a shared count only for configured quotas, and needs an owner decision on existing records. | feature 23, feature 24, PERF-12 |
| 3 | [PERF-21](RFC-PERF-21-scaling-curves.md) scaling curves and stress baseline | **P1, in progress 2026-12-15 (WP1, WP2, WP4 and WP5 done; WP3, WP6–WP8 and WP10 done for the volatile store; the PostgreSQL leg and durable profiles open)** | No measurement exists above 160 nodes, for joins wider than the fixtures, or end to end with thousands of executions in flight, and no breaking point is recorded. Adds those curves, an allocation-slope guard, and a stress suite (ramp, soak, spike, durable, faults) whose recorded baseline later performance work is compared against. | PERF-10, PERF-14, PERF-20 WP1 |
| 3 | [PERF-22](RFC-PERF-22-state-store-mutation-cost.md) state-store mutation cost | **P1, complete with limitations (2026-12-15; WP5 remote adapter not implemented)** | Each state mutation reads or copies the whole scope, so tenant admission slows in proportion to in-flight executions (volatile updates/s fall from about 99,000 to 1,079 between 0 and 10,000 in flight). Adds a mutation result with only the touched entries. | PERF-20, PERF-18, CONC-00, feature 24 |
| 4 | [PERF-23](RFC-PERF-23-readiness-and-queue-algorithms-at-scale.md) readiness and queue algorithms at scale | **P2, closed 2026-12-16: WP5 done; WP1–WP4 and WP6 rejected by measurement (0.0–0.3% of CPU)** | Join counters (O(k) instead of O(k²) per join), input-plan identity, compiled preconditions, a due-time index for delayed jobs (done: receive latency is flat in the number of delayed jobs), and an indexed schema cache; each WP waits for its PERF-21 curve. | PERF-21, PERF-13, PERF-19 |
| 4 | [PERF-24](RFC-PERF-24-inline-pure-successors.md) inline pure successors | **P2, implemented as an opt-in (2026-12-17): gate cleared (CPU per execution −43% at 120 nodes on PostgreSQL), 1,800 differential comparisons with no mismatch; default off until the 1,000-seed journal-level suite, in-chain cancellation and crash tests, and the replay and audit review** | Runs eligible pure successors inside the activation that made them ready, with one claim and one commit per chain; gated on a measured saving above 20% of CPU per execution and a differential suite. | PERF-21, PERF-16, AUD-01, feature 24 |
| 5 | [PERF-17](RFC-PERF-17-flektor-kernel-performance.md) independent kernel performance | **P4, in progress 2026-12-16 (Rust short suite and one 20–28% run-time optimization; TypeScript/Wasm lanes open)** | Isolated Rust and TypeScript/Wasm builds, short verified benchmarks, complexity and resource analysis, and evidence-driven optimization; waits for the SDK-10 prototype. | SDK-10, PERF-00, PERF-14, PERF-07 |
| 5 | [CONN-10](RFC-CONN-10-javascript-workflow-operator.md) JavaScript workflow operator | **P4, gated final queue** | Inline JavaScript in workflow JSON through a neutral operator and optional qualified provider, shared across Host and Kernel; untrusted-code isolation and portability require evidence. | SDK-10, PERF-17, SEC-00, DUR-01, EVO-00 |

## Telemetry and storage volume series

These RFCs come from the 2026-12-14 [telemetry and storage volume review](../analysis/telemetry-and-storage-volume.md).
DUR-04 comes first: until it lands, purge and archive cannot remove executions whose start or
transitions emitted jobs, so PERF-25's retention guidance has no effect on them. OPS-02 is independent.
The journal format change stays with [PERF-18](RFC-PERF-18-postgresql-durable-commit-shape.md) WP5;
PERF-25 WP2 supplies the sizing evidence its gate requires.

| Order | RFC | Priority | Summary | Depends on |
| --- | --- | --- | --- | --- |
| 1 | [DUR-04](RFC-DUR-04-execution-outbox-lifecycle.md) execution outbox lifecycle | **P1, complete 2026-12-14** | Stops duplicate writes to `flektor_execution_outbox`, reconciles rows with per-kind counts, and makes purge, archive, and backlog statistics follow deliverable stores. | DUR-00, CAP-00, feature 24 |
| 2 | [OPS-02](RFC-OPS-02-telemetry-record-volume.md) telemetry record volume | **P2, implemented 2026-12-15** | Measures exported records per scenario, adds retry and timing facts to `NodeFinished`, leaves identifier exposure to an owner decision, and adds opt-in `Lifecycle` and `Summary` export profiles, a workflow log minimum level, and gzip. | OPS-01, feature 22, feature 24 |
| 2 | [PERF-25](RFC-PERF-25-durable-storage-footprint.md) durable storage footprint | **P2, proposed 2026-12-14** | Measures bytes per execution by table, feeds the PERF-18 WP5 decision, decides duplicated view fields, sweeps processed rows, and documents retention. | DUR-04, PERF-02, PERF-18, feature 24 |

## Configurable metrics series

These RFCs come from the 2026-12-15 [configurable metrics review](../analysis/configurable-metrics.md).
The owner decided the model: each workflow or node defines what it measures in the workflow
document and ships it with a new workflow version, while the Host sets only generic budgets and
safety rules, with defaults that can be changed at runtime.
OPS-03 comes first because OPS-04's per-node metrics need an installed recorder, correct node timing
facts, a shared completion function, and Host views. Both are independent of OPS-02 and reuse its
WP3 timing facts.

| Order | RFC | Priority | Summary | Depends on |
| --- | --- | --- | --- | --- |
| 1 | [OPS-03](RFC-OPS-03-metric-pipeline-and-host-views.md) metric pipeline and Host views | **P2, functional implementation complete; performance evidence pending** | Installs the catalog recorder in the engine-host binary, fixes node labels and timing and HTTP failure metrics, adds stateless node metrics, resolves the uncalled helpers, and adds Host views. Emission cost and the conditional optimization remain subject to WP1 and WP8. | OPS-01, OPS-02 WP3, PERF-04, feature 22, feature 24 |
| 2 | [OPS-04](RFC-OPS-04-workflow-and-node-metrics.md) workflow-defined metrics | **P2, functional implementation complete; WP7 performance evidence pending** | Types `workflow.metricsPolicy`, adds `nodes[].metrics` with built-in node families and custom metrics whose dimensions come from bounded expressions over workflow data, checks each definition's worst-case series against dynamic Host budgets at admission, and records after commit and never during replay. | OPS-03, OPS-02 WP3, features 21, 22, and 24 |

## Comprehensive review series

These RFCs come from the 2026-11-29 [comprehensive project review](../analysis/comprehensive-review/README.md),
whose [roadmap](../analysis/comprehensive-review/roadmap-and-prioritization.md) scores each finding.
Owner decisions recorded on 2026-11-29:

- The first publication version remains **0.1.0** for `flektor-sdk`, `flektor-plugin-sdk`, and the
  TypeScript SDK; contracts stay at `contracts/1.0.0` (REL-01). SDK-11 defers Cargo publication from
  the initial TypeScript npm release without changing the intended first crate version.
- The Rust SDK moves to **real Cargo packages**; the assembler and source owners are retired (ARCH-01).
- **Core ring:** Graph, expressions, stateless runtime, PostgreSQL, plugin SDK, both SDKs, remote
  workers, schedules, batch, migrations, tenancy, audit, and the HTTP and SQL connectors. **Extended:**
  Code. **Incubating:** the other connectors (including Shell), HTTP ingress, console, authoring tools,
  and Wasm components (ARCH-02).
- `authoring` becomes the default Rust feature (SDK-07).
- TypeScript native runtime was initially scoped as **per-platform npm packages with a glibc 2.28
  floor** (SDK-08); SDK-11 replaces the package layout before the first publication and retains the
  platform floor.
- SQLite was accepted as an embedded backend only if a single-writer, group-commit design reached at
  least **50% of PostgreSQL's** durable commit throughput; otherwise only the storage kernel would
  be delivered (DUR-03). The owner cancelled DUR-03 before implementation on 2026-12-14; neither
  deliverable is currently scheduled.
- No additional remote client language in this series; the proposal stays in the analysis (EX-04).

**Owner decision (2026-12-11; SDK-11):** the first TypeScript npm publication contains only
`@flektor-io/sdk` and `@flektor-io/kernel`; Cargo publication is deferred to a separate owner
decision. SDK embeds the seven released native targets and the `runtime`, `service`, and `testing`
profiles. If the measured universal tarball is rejected by npm, publication stops and the package
strategy is reopened.

| Phase | RFC | Priority | Why here | Depends on |
| --- | --- | --- | --- | --- |
| 0 | [REL-01](RFC-REL-01-first-registry-publication.md) 0.1.0 and manifest hygiene | **P0** | Version decision, exact pins, per-profile lint, minimal versions | REL-00 owner actions to publish |
| 0 | [API-00](RFC-API-00-evolvable-public-surface.md) evolvable public surface | **Complete** (P0, 2026-12-03) | Curated SDK surface, non-exhaustive data types, sealed runtime traits, owner-expanded API baselines, private-path guard, and grouped `HostOptions`; local validation caveats are recorded in the RFC. | feature 24, ERR-00 WP1 |
| 0 | [DOC-00](RFC-DOC-00-consumer-api-documentation.md) consumer API documentation | **Complete** (P0, 2026-12-04) | Consumer crate guides, docs.rs metadata, 99.2%/100% rustdoc coverage, warning-free builds, and compiled examples | API-00 WP1 |
| 0 | [ARCH-03](RFC-ARCH-03-configuration-boundary.md) configuration boundary | **Complete (P1, 2026-12-04)** | Typed configuration at SDK roots; per-Host identity options; environment-read guard and inventory | API-00 WP5 |
| 1 | [SDK-07](RFC-SDK-07-feature-profiles-and-authoring-default.md) feature profiles | **Complete (P1, 2026-12-04)** | `authoring` default with opt-in Host profiles; compiled profile matrix and dependency inventory; local MSRV native-build and loopback limitations are recorded | PERF-07, REL-01 |
| 1 | [ARCH-02](RFC-ARCH-02-support-rings.md) support rings | **Complete (P1, 2026-12-04)** | Canonical ring inventory and consistency check across connectors, features, exports, operator kinds, and contract files; generated status, naming, versioning policy, and release rules. | SDK-07, REL-01 |
| 1 | [DUR-02](RFC-DUR-02-typed-node-status-source.md) typed node statuses | **Complete (P1, 2026-12-04)** | Typed status authority, derived persisted projection, and strict snapshot decoding | feature 24 |
| 1 | [CONC-02](RFC-CONC-02-future-size-and-default-stacks.md) future size and stacks | **Complete with limitations (2026-12-06)** | Runtime futures bounded below 100,000 bytes; TestSession build/start passes at 2 MiB but full debug smoke needs 4 MiB; Host stack, packaged quickstart, 2 MiB release, PERF-14 allocation, and exact-SHA CI evidence remain pending | ARCH-04 for the largest futures |
| 1 | [SDK-08](RFC-SDK-08-typescript-native-runtime-packages.md) TypeScript runtime packages | **Complete (2026-12-04); per-platform distribution superseded by SDK-11** | Records the seven target packages, verified fallback, and glibc 2.28 floor; SDK-11 retains the compatibility floor and replaces the distribution design before publication. | REL-00 H30, SDK-01 |
| 1 | [SDK-11](RFC-SDK-11-universal-typescript-runtime-package.md) universal TypeScript SDK package | **Implementation complete 2026-12-12; exact-SHA cross-target CI and publication gates pending** | Embed all seven targets and three native profiles in `@flektor-io/sdk`; depend on standalone `@flektor-io/kernel`; defer Cargo publication and runtime downloads. WP0 sets a 512 MiB hard ceiling for the complete compressed tarball; the local one-target universal prototype is 49,315,825 bytes, and the exact seven-target candidate and registry acceptance remain pending. | SDK-05, SDK-08, SDK-10, PERF-07, REL-00, REL-01 |
| 2 | [ERR-00](RFC-ERR-00-layered-error-model.md) layered errors | **Complete** (P2; WP1 P1) | Typed internal errors; remaining string boundaries inventoried | API-00 owns the CoreError facade removal |
| 2 | [ARCH-04](RFC-ARCH-04-runtime-stage-decomposition.md) runtime stages | **Complete (P2, 2026-12-04)** | Node, wake, hook, start, and admin stages decomposed; production functions in the node owner are <=150 lines. Future-size evidence is deferred to CONC-02 WP1; one pre-existing init-hook/run status mismatch and repository guard drift are documented. | ARCH-00, CONC-00 |
| 2 | [TYPE-00](RFC-TYPE-00-typed-identifiers-and-engine-payloads.md) typed identifiers and payloads | **Complete (P2, 2026-12-05)** | Validated identifiers, typed wake metadata and state projection; durable JSON shape preserved. API baseline is synchronized; checker and Bun version limitations are recorded in the RFC. | DUR-02, ARCH-04 |
| 2 | [TEST-02](RFC-TEST-02-property-tests-and-blocking-coverage.md) property tests and coverage | **Complete** (P2, 2026-12-05) | 34 property blocks; core-ring coverage blocks below 85%, workspace coverage remains informational; exported replay regression; planner and incident mutation pilots have zero survivors. Core coverage measurement awaits CI. | PERF-10, ARCH-02, TEST-00 |
| 2 | [SEC-05](RFC-SEC-05-unsafe-block-justification-and-miri.md) unsafe justification and Miri | **Complete** (P2, 2026-12-05) | Local unsafe-block lints; socket-free FFI subset wired to nightly Miri; exact-SHA CI evidence pending | none |
| 2 | [EXPR-04](RFC-EXPR-04-formula-evaluator-dependency.md) formula evaluator | **Complete (P2, 2026-12-05)** | Keep and pin `fasteval` 0.2.4; document the `$math` contract and guard replay results with a bit-pattern corpus. PERF-01 comparison and full-check documentation validation remain pending by owner direction. | MATH-00, EXPR-00 |
| 3 | [ARCH-01](RFC-ARCH-01-cargo-package-model.md) real Cargo packages | **Complete with deferred measurement (P2, 2026-12-06)** | Six publishable owner packages; package facades and assembler retired; WP6 comparable build measurement deferred without a performance claim | API-00, SDK-07 |
| 3 | [DEV-06](RFC-DEV-06-standard-tooling-consolidation.md) standard tooling | **Complete (P3, 2026-12-13)** | Workspace-wide absolute-path imports migrated; Clippy enforces them for workspace and compatible benchmark targets; original tooling decisions and validation limits remain recorded in the RFC | ARCH-01, ARCH-03, SEC-05, CONC-02 |
| 3 | [DOC-01](RFC-DOC-01-documentation-consolidation.md) documentation consolidation | **Complete (P3, 2026-12-12)** | One-page contributor path; 73 terminal decision records with legacy RFC anchors; generated configuration, error, metrics, operations, CLI, and status references; 24 English-slug feature guides with compatibility aliases | none |
| 4 | [SDK-09](RFC-SDK-09-typed-operator-authoring.md) typed operators | **P3, complete (2026-12-14)** | Typed invocation adapter and opt-in Schemars schemas checked against the Flektor profile; exact-SHA CI evidence remains pending | API-00, DUR-01 |
| 4 | [EMB-01](RFC-EMB-01-in-process-transport.md) in-process transport | **P3, implemented 2026-12-13** | Rust `in_process` sessions serve the Host in memory by default; `SessionTransport::Loopback` keeps the listeners. About 0.27 ms and 29 KB to 35 KB saved per call. | EMB-00, SEC-04 |
| — | [UI-00](RFC-UI-00-execution-console.md) execution console | **Cancelled (2026-12-04)** | Cancelled at the user's request before implementation; no work package was started. | — |
| 4 | [PLUG-00](RFC-PLUG-00-wasm-component-operators.md) Wasm component operators | **P4** | Incubating portable sandbox | ARCH-02, SEC-00 |
| Gate | [GOV-00](RFC-GOV-00-maintainer-continuity-and-release-evidence.md) maintainer continuity | **Strategic; single-maintainer risk accepted 2026-12-16** | The versioning policy records one maintainer, no backup reviewer or release signer, and the support response expectations. Runbook rehearsal, a verified monitored security contact, and per-candidate CI evidence remain open. | REL-00 |
| 5 | [PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md) reducer sharing and node index | **P4, WP1 and part of WP5 done (2026-12-15); WP2–WP4 below the gate** | Per-activation copies; the gate profile put the terms at 7.4% of CPU at 1,000 nodes | PERF-10, DUR-02 WP2 |
| 5 | [PERF-14](RFC-PERF-14-hardware-independent-regression-gates.md) regression gates | **P4, implemented 2026-12-16 (WP1, WP2 and a local-suite WP3: `check.sh perf-gates`)** | Allocation and slope gates; the local gate runs at 40, 80, 160 and 320 nodes | PERF-00, PERF-10 |
| — | [DUR-03](RFC-DUR-03-storage-kernel-and-sqlite-backend.md) storage kernel and SQLite | **Cancelled (2026-12-14)** | Cancelled by the owner before implementation; retained for historical context | — |

Real-provider, real-platform, and real-network evidence (review finding TT-01) stays with REL-00
Part C. Phase numbers retain their review-roadmap grouping; the owner's final P4 queue above takes
precedence for these RFCs. Declared dependencies and gates still apply.

## Security series and patching deadlines

The SEC RFCs are generally ordered after PERF and DEV work by the repository owner's decision. The
owner's final P4 queue at the end of this guide follows that normal security work. This order does not
change how a **confirmed vulnerability** is handled:

- A SEC finding that reproduces on the baseline (SEC-00 requires the reproduction first) and that the
  Security maintainer treats as a vulnerability follows [SECURITY.md](../../SECURITY.md) and the
  response windows in [docs/security/patching.md](../security/patching.md). Those windows start at
  the maintainer's triage, not at this table, so the fix may have to be done **before** Wave 0 items.
- The security review's priorities (High, Medium, Design limit) are the reviewer's impact estimates when
  the stated prerequisites hold. They are not assigned severities. The review also states that nothing
  was exercised; SEC-00 is what turns a source reading into evidence.
- Deployments that accept untrusted native plugins or host several local users should move SEC-01 and
  SEC-02 Phase 1 earlier; single-user, trusted-plugin deployments can keep the order above.
- If SEC-04's inventory finds a control operation with no authentication at all, that is a
  vulnerability and is reported immediately, not scheduled.

SEC-01 and DEV-05 both create per-user directories but have different owners and purposes: DEV-05
governs build artifacts under the repository, SEC-01 governs runtime sidecar files. They share no code.

## What the PERF RFCs decided differently from the analysis

Checking the analysis against the source changed several conclusions. Each RFC records its own
"Decided exclusions"; the most consequential are:

- `ExprPlanCache` has no in-repository caller, so its key allocation is not changed (PERF-01).
- The compiled-expression re-resolution is a semantic question, not an optimization; only
  characterization tests are added (PERF-01).
- The readiness `spec.clone()` is an `Arc` clone, not a deep copy (PERF-04).
- Persisted event deltas and `Timeline` structural sharing are rejected for this series because the
  readers of `event.after` need a full view and `Timeline` is a public `Deref<Target = [..]>` type
  (PERF-02).
- Stream pending windows are capped at 64 by `STREAM_MAX_IN_FLIGHT_WINDOWS`; incremental credit
  counters are not worth a persisted-state invariant (PERF-05).
- S3 part concurrency is not expressible with `write_part` (no part index) (PERF-06).
- Additional native Host profiles contradict the recorded single-profile contracts, and `koffi`
  measures 1.9 MiB (PERF-07).

## What the DEV RFCs decided

- The selector fix is derived from the source (`#[path]` discovery) with a guard test, not a
  hand-maintained table (DEV-01).
- The planner is advisory and fails closed; per-component loops are a tested document, not folklore
  (DEV-02).
- Reporting and evidence identity ship first and relax nothing; DEV-03 Phase 2 was cancelled by the
  owner on 2026-12-17, so the full local suite remains mandatory.
- Every build or test speed idea is an experiment with a 15% adoption threshold and a recorded verdict;
  structural Host API changes are out of scope (DEV-04).
- Disk governance starts read-only; deletion is limited to registered scratch directories after a
  preview (DEV-05).

## What the SEC RFCs decided

- Reproduction comes first: a security fix without a test that fails on the baseline is rejected, and a
  finding that does not reproduce is recorded as such instead of fixed (SEC-00).
- One private, verified root fixes both the credential disclosure and the forged recovery record; the
  credential never appears in a name, path, record or argument (SEC-01).
- Landlock and a static seccomp filter cannot filter by destination address, so Phase 1 closes what they
  can (UDP, other families, abstract sockets, signals) and documents the TCP residual. SEC-02 Phase 2
  removes that residual for isolated sidecars with a network namespace and Unix-socket transport; the
  protocol owner approved the versioned handshake addendum on 2026-12-16.
- GitHub does not sign the delivery GUID or the event name. SEC-03 replaces the unpublished default
  with verified-body identity and required event shapes before publication; the GUID exception is
  per event and the replay window is bounded by receipt retention.
- The control surface uses three distinct mechanisms, not one bearer check. The first step is an
  inventory, a guard and a per-operation test; roles and tenant isolation inside one Host are a product
  decision outside `SECURITY.md`'s model (SEC-04).

## What the new analysis RFCs decided

- DUR-00 adds tests for two uncovered durable failure boundaries; it does not alter the PostgreSQL
  transaction, persisted format, or at-least-once external-effect guarantee.
- CAP-00 records the owner-selected 64 KiB default file-secret limit, 50,000-entry timeline cap,
  age-based backlog warning/admission pause, per-listener ceiling, and four-Host startup bound. It
  rejects silent history truncation and leaves PID-registry security bounds to SEC-01.
- CONC-00 captures owned config/replay handles and releases the runtime read guard before awaiting.
  Its broker/worker paths remain outside Loom because their Tokio synchronization is not shared by
  the Loom shim; deterministic tests remain the coverage for those paths. No race is claimed and no
  unsafe boundary changed.
- TEST-00 adds only the currently omitted `pgoutput_decoder` scheduled target and a focused mutation
  pilot. DEV-01, DEV-03, and SEC-00 retain ownership of zero-test selection, coverage reporting, and
  ignored Linux enforcement tests.
- OPS-00 updates read-first runbooks and diagnostic scope; alert thresholds and any new API or metric
  remain owner decisions.

## Final priority queue

The owner placed the remaining RFCs in this queue at the lowest priority, after all other discretionary
RFC work. Keep them deferred until that work is complete. Their prerequisites and gates determine
sequencing within the queue; release obligations and confirmed-vulnerability response still follow
their required timing.

| RFC | Priority | Existing dependencies and gates |
| --- | --- | --- |
| [PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md) completion reducer sharing | **P4** | PERF-10, PERF-12 WP1 and WP11, DUR-02 WP2 |
| [PERF-14](RFC-PERF-14-hardware-independent-regression-gates.md) hardware-independent regression gates | **P4** | PERF-00, PERF-10 |
| [PERF-16](RFC-PERF-16-single-task-stateless-execution.md) single-task stateless execution | **P4, gated** | PERF-10, PERF-12 WP1, PERF-13, PERF-15, AUD-00, AUD-01, CONC-01, feature 24; product work only if its gate is met |
| [PERF-17](RFC-PERF-17-flektor-kernel-performance.md) Flektor kernel performance | **P4** | SDK-10, PERF-00, PERF-14, PERF-07 |
| [CONN-10](RFC-CONN-10-javascript-workflow-operator.md) JavaScript workflow operator | **P4, gated** | SDK-10, PERF-17, SEC-00, DUR-01, EVO-00, PLUG-00, feature 24; security and compatibility evidence |

## Rules for every implementer

1. Read [AGENTS.md](../../AGENTS.md) and the RFC's "How to use this RFC" section first; check
   `git status --short` and preserve existing changes.
2. Implement one work package per commit, with its tests, in the order the RFC gives.
3. Never change canonical bytes, hashes, persisted state, wire contracts or public API without the
   gates in [feature 24](../features/24-versioning-compatibility-and-contracts.md). Where an RFC
   adds a public item, regenerate the snapshots with `./scripts/sync_generated.sh --write --only api`
   and review the diff.
4. A finding whose recorded "before" measurement does not show the behavior the RFC claims is
   rejected: edit that RFC's status to say so instead of implementing it.
5. Run the RFC's commands and `./scripts/check.sh` before finishing, and report the commands actually
   run, the test counts, and any command that could not run (for example PostgreSQL or Redis tests
   without Docker).
6. Publishing, release configuration, registry settings and repository administration are out of
   scope for every RFC here. Owner-controlled prerequisites are documented in the relevant RFC.
