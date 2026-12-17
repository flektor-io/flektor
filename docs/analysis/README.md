# Analysis

This directory contains focused reviews of Flektor's security, performance-sensitive paths,
durability, test coverage, resource limits, concurrency, operability, and distribution footprint.

- [Comprehensive project review](comprehensive-review/README.md) — whole-repository assessment of
  architecture, Rust patterns and code quality, algorithmic efficiency, testing and governance,
  feasibility as a library, publication blockers, simplification and extension options, and a
  scored improvement roadmap.
- [Algorithmic performance review](algorithmic-performance.md) — accepted findings, qualifications,
  corrections, workload-based priorities, and a measurement plan.
- [Performance limits on the path to release](release-performance-bottlenecks.md) — source-verified
  per-activation costs, the current CPU-bound B39 cell, release decisions, and short A/B loops.
- [Workflow and concurrency scaling](workflow-and-concurrency-scaling.md) — how execution cost grows
  with nodes, join width, in-flight executions, and delayed jobs, and the RFCs that measure and
  reduce each term.
- [Distribution footprint review](distribution-footprint.md) — current package boundaries, measured
  size evidence, likely reduction opportunities, and a staged plan to preserve capabilities.
- [Failure correctness and durability review](failure-correctness-and-durability.md) — transaction
  atomicity, recovery cuts, idempotency, relays, leases, and stream recovery.
- [Test suite quality review](test-suite-quality.md) — CI execution, ignored tests, coverage, fuzzing,
  sensitive-area protection, and targeted mutation-testing opportunities.
- [Resource limits and exhaustion review](resource-limits-and-exhaustion.md) — input and state bounds,
  allocation order, local operator files, queues, and durable backlog capacity.
- [Concurrency and unsafe review](concurrency-and-unsafe-review.md) — shared lock scopes, Loom model
  coverage, cancellation, task lifetime, and allowed unsafe boundaries.
- [Operability and diagnosability review](operability-and-diagnosability.md) — incident signals,
  recovery procedures, health surfaces, metrics, errors, and runbook gaps.
- [Implementation RFCs](../RFC/README.md) — PERF, DEV, SEC, DUR, CAP, CONC, TEST, OPS, REL, and
  product-series (EVO, UTK, LANG, DBG, EMB, TEN, SDK) proposals, existing-work overlap, combined
  priorities, tests, acceptance criteria, and compatibility gates.
- [Compilation and validation latency review](compilation-and-validation-latency.md) — development
  feedback, Cargo graph, validation policy, cache and test options, and a measurement plan.
- [Security review](security-review.md) — prioritized findings, deployment assumptions, source
  evidence, and a validation plan for the reviewed security boundaries.
- [Workflow evolution and upgrade review](workflow-evolution-and-upgrades.md) — version pinning,
  replay against changed documents, execution migration, engine upgrades, and schedule bindings.
- [Competitive capability gaps review](competitive-capability-gaps.md) — sourced capability matrix
  against seven workflow engines, differentiators, expected features, and what not to copy.
- [SDK developer experience review](sdk-developer-experience.md) — install, session, failure, and
  test path in each shipped SDK, naming differences, error actionability, and surprising defaults.
- [User testing toolkit review](user-testing-toolkit.md) — time control, mocks, fault injection,
  replay as a regression test, trace assertions, and simulator fidelity in each SDK.
- [Workflow language expressiveness review](workflow-language-expressiveness.md) — what the Graph
  document expresses well, awkwardly, or not at all, with checked examples and the Code boundary.
- [Execution debugging experience review](execution-debugging-experience.md) — steps and surfaces
  needed to explain one failed or stuck execution across result, timeline, trace, and CLI.
- [Embedded mode isolation review](embedded-mode-isolation.md) — which faults reach the consumer
  process, who is exposed, and process-isolation options the code already supports.
- [Multi-tenancy requirements review](multi-tenancy-requirements.md) — SaaS requirements against
  the one-Host-per-tenant model, its operating cost, and a per-tenant control subset for 1.x.
- [Stateless runtime performance and memory review](stateless-runtime-performance-and-memory.md) —
  end-to-end cost of a stateless execution, memory retention, concurrency and reload behavior,
  event reliability for audit, and an automatic-adjustment design.
- [Memory usage review](memory-usage-review.md) — copies of execution data per node activation,
  which are avoidable without behavior change, and what is retained by design.
- [Maturity and evidence assessment](maturity-and-evidence-assessment.md) — which claims about
  scale, design, safety, and limits the source confirms, which outrun measured evidence, and a
  prioritized improvement list.
- [Advanced mechanisms verification](advanced-mechanisms-verification.md) — membership, migration,
  ingress, audit, redaction, outboxes, telemetry, canary pins, compensation, and supply-chain
  controls checked against source, with the points where descriptions outrun the code.
- [Operator and connector extension review](operator-and-connector-extension-review.md) — the pure
  operator library by family with cost models, four evaluator defects found by reading and running the
  code, and the gaps in the HTTP, Cache, Messaging, and SQL connectors.
- [LLM workflow authoring review](llm-workflow-authoring.md) — what validation and introspection
  Flektor offers an LLM that writes workflows, what the cheap validators miss, gaps in the operation
  catalog and schemas, and a tool-based design with an evaluation plan.
- [Credit decision engine adoption review](credit-decision-engine-adoption.md) — whether Flektor can
  replace an existing real-time credit decision engine with its own semantics, a capability map,
  blockers for 100+ node policies, three proposed first-party capabilities, and an adoption plan.
- [Telemetry and storage volume review](telemetry-and-storage-volume.md) — where exported telemetry
  records and PostgreSQL rows come from per execution, a write-only execution outbox that blocks purge
  and archive, export profiles that carry the same facts in fewer records, and an assessment of two
  external reports.
- [Configurable metrics review](configurable-metrics.md) — the metrics Flektor emits and exports
  today, defects in node and HTTP metrics, a catalog recorder the shipped Host never installs, an
  inventory of possible metrics with their data sources and cost, and a layered design in which each
  workflow or node defines its own metrics within generic Host budgets.
- [Performance measurement records](measurements/README.md) — reproducible before/after session
  format and recorded benchmark evidence.
- [CONN-01 HTTP measurements](measurements/2026-11-24-conn-01-http.md) — clean B32–B34
  after-characterization for request round trip, streamed responses, and pinned-pool reuse; no
  before comparison or HTTP/2 latency claim.
- [PERF-05 Windows after session](measurements/2026-11-16-perf-05-windows.md) — B23's measured
  set-based lease timings and pending stream, flow-control, and entity measurements.
- [PERF-06 Windows measurement session](measurements/2026-11-16-perf-06-windows.md) — B24's
  WP1 rejection, B27's UTF-8/JSON early rejection, and pending B25/B26 and connector measurements.
- [PERF-03 Windows measurement session](measurements/2026-11-17-perf-03-windows.md) — B08/B10
  timing and B08 allocation targets, B09 `append` and `append_from` slopes, and B11 state-size results.

The algorithmic performance review combines six independent code-reading reports with follow-up
checks against the repository source. Duplicate observations have been merged. Unverified
performance assumptions are marked as conditional or excluded; measured RFC results are recorded
in the linked measurement sessions.
