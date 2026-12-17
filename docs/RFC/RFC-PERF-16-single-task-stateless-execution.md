# RFC PERF-16: Single-task execution path for stateless Hosts

**Status:** Closed 2026-12-16 at the WP1 gate. The in-process runner used 0.98 of the Host path's CPU
per execution at 120 nodes (gate: at most 0.25) and was 50% slower end to end
([measurement](../analysis/measurements/2026-12-16-perf-16-wp1-gate.md)). WP2 to WP5 are not
started and make no product change; the feature-gap inventory is partial (connector dispatch
only, see the 2026-12-07 record).

**WP1 status (2026-12-07):** not started; a source check found the wiring B45 needs. B39 builds a
full Host (connector package pins, a capability binding, an egress policy and an asset registry in
`apps/benchmarks/benches/decision_workflow_benchmark.rs`, `build_host`). `ExecutionKernel::in_process`
takes only a `Registry`, `RuntimePorts`, cache, clock and id generator
(`engine/runtime/src/kernel/engine.rs`, `InProcessOptions`), so the lane would install the HTTP,
data-validation and decision-table packages with `install_connector_package`
(`engine/runtime/src/adapters/plugin/connector.rs`) and supply the capability, egress and asset
ports by hand. No existing benchmark or test in the repository runs a connector node through the
in-process runner, so whether every B39 node kind can run there is unknown and is the first thing
the lane has to record.

**Priority:** **P4 (lowest), gated** for the credit decision adoption series. The owner deferred
this RFC on 2026-12-04 until all other RFC work is complete.

**Owners:** `engine/runtime` (kernel backends, local runner, stateless dispatch), `hosting` (Host
start path, result delivery, audit), `engine/application/src/plan` (planner and transition kernel),
`apps/benchmarks` (lanes). The runtime owner reviews it; the architecture owner approves WP2 because
it adds an execution path to the stateless Host.

**Source analysis:** PERF-10 B39 results (2026-11-30), the
[stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
("One execution, end to end"), and the [credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
(AD-01).

**Code baseline:** `e9716a87` (2026-11-30). Recheck symbols before implementation.

**Dependencies:** [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) lanes;
[PERF-12](RFC-PERF-12-large-workflow-commit-costs.md) WP1 attribution and
[PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md) and
[PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md) results for the gate;
[AUD-00](RFC-AUD-00-stateless-execution-audit.md) and [AUD-01](RFC-AUD-01-per-node-trace-capture.md)
for audit and trace parity; [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md) for dependency
bulkheads; [feature 24](../features/24-versioning-compatibility-and-contracts.md) for any observable
change.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), PERF-08, PERF-12, and
features 09, 14, 16, and 22. This RFC proposes a second way to run an eligible stateless execution,
not a change to workflow semantics. Results, traces, timelines, errors, effect classes, audit
records, and runtime events must be identical to the current path for every eligible workflow; a
differential suite is the acceptance criterion. Durable Hosts are out of scope.

## Summary

A stateless execution today runs as a sequence of independent node activations. Each activation is
a job on the volatile queue that loads the execution view, rebuilds a planner from it, runs the node,
reduces the completion with a second planner, and commits a delta to the volatile store
([stateless review](../analysis/stateless-runtime-performance-and-memory.md), PERF-12). This shape
exists so that durable Hosts can recover any activation from storage. A stateless execution cannot
be recovered after a process failure, yet it pays the same per-activation load, rebuild, and commit
cost, and every cost that is O(N) per activation becomes O(N²) per execution.

PERF-12, PERF-13, and PERF-15 remove the largest terms inside that shape. PERF-10 showed a gap of
about 20 times between the 120-node CPU cost and the adoption budget. After PERF-12 WP7, jemalloc,
and PERF-15, the B39 cell uses 0.268–0.281 CPU-s per admitted execution including the fixture
([PERF-15 WP2 record](../analysis/measurements/2026-12-01-perf-15-wp2-worker-permit-release.md));
PERF-12 WP11 separates the Host's share. Since 2026-12-05 the release target is per pod: the 50/s
adoption peak is a horizontally scaled total, so the release declares a sustained rate per 4-vCPU
pod and publishes CPU per evaluation, which sets the pod count. The remaining terms may still not be enough. This RFC measures the bound of a different shape and, if justified, adds it: run an eligible
stateless execution in one task that keeps one planner for the whole execution, schedules ready
nodes directly, runs independent nodes concurrently, and materializes the execution view, trace, and
result once at the end, or at a suspension point.

The engine already has an in-process backend of this shape: `ExecutionKernel::in_process` runs a
workflow through the local `Runner` ([`engine/runtime/src/local/runner.rs`](../../engine/runtime/src/local/runner.rs))
with a single `TransitionKernel`, a pending queue, and a concurrency setting, and reports
`supports_suspension() == false`
([`engine/runtime/src/kernel/engine.rs`](../../engine/runtime/src/kernel/engine.rs)). The Host does
not use it for stateless executions. WP1 measures it against the Host path and inventories what it
lacks.

## Evidence

- CPU per execution on B39 grows from at most 0.167 s at 40 nodes to at most 1.887 s at 160 nodes
  (`k = 1.75`). The PERF-10 status derived a budget of about 56 ms per execution from 50/s on one
  4-vCPU Host; under the per-pod target the same CPU cost instead sets the number of pods.
- Each activation builds a planner from the view in `Engine::new_planner_for_view`
  ([`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs)) and again in
  `apply_pure_transition` ([`engine/runtime/src/engine/transition.rs`](../../engine/runtime/src/engine/transition.rs));
  see PERF-13.
- Each commit serializes the whole view twice for retained-payload accounting and clones it
  ([`engine/runtime/src/local/volatile/execution/journal.rs`](../../engine/runtime/src/local/volatile/execution/journal.rs));
  see PERF-12 WP5.
- Each activation is a queue round trip with a claim, fencing token, and lease
  ([`engine/runtime/src/worker/loop.rs`](../../engine/runtime/src/worker/loop.rs)); for a stateless
  execution these protect against concurrent owners inside one process.
- The [release performance analysis](../analysis/release-performance-bottlenecks.md) lists the
  source-verified sequence per activation (2026-12-05): two `load_for_delivery` view clones around
  `handle_job`, a job clone, a linear node lookup and definition clone, a walk of the node input for
  references, a heartbeat task with an immediate claim renewal, a lane acquisition with a third view
  load and a `transition_base` clone, two planner rebuilds, up to two timeline copies, and two
  retained-payload serializations. This RFC's shape removes all of them for nodes that do not
  suspend.
- The compact B40 graph (55 nodes for the same 120-node logic) lowered p99 overhead by 2.1–2.5
  times against the reduced B39 cell (120 nodes, 50 KiB, 50/s, 100 clients) at 1, 2, and 4 vCPU,
  which is consistent with a cost per activation rather than per unit of logic.

## Goals and non-goals

Goals:

- Measure the throughput and overhead bound of a single-task path on the PERF-10 workload before
  any product change.
- If adopted, meet the per-pod release gates for 100+ nodes on a 4-vCPU pod (p99 engine overhead
  below 200 ms, RSS plateau over 30 minutes, no Host errors) at a higher sustained rate and lower
  CPU per evaluation than the Host path, or record the remaining gap with attribution.
- Per-execution CPU linear in node count and response size (slope below 1.2 between 40 and 160
  nodes).
- Byte-identical results, traces, timelines, error envelopes, audit records, and events for every
  eligible workflow.

Non-goals:

- Durable Hosts or the durable activation path.
- Replacing the job-based stateless path; it remains the path for ineligible workflows and the
  fallback for suspension.
- New workflow language features or changed semantics for retries, timeouts, cancellation, or
  effects.

## Gate

WP2 starts only if both hold:

1. WP1 shows that the in-process runner, on the B39 workload with the same operators and simulated
   external latency, uses at most one quarter of the Host path's CPU per execution at 120 nodes.
2. After the PERF-12 and PERF-13 work packages that WP1 and WP11 of PERF-12 selected, and PERF-15
   WP2, the 120-node B39 cell on the 4-vCPU reference pod still fails the per-pod gates of the
   [release performance analysis](../analysis/release-performance-bottlenecks.md) at the rate the
   owner declares for release, or the Host CPU per evaluation from PERF-12 WP11 implies at least
   twice the pod count the owner accepts for the expected peak.

If either fails, this RFC closes with the WP1 record and no product change.

## Decided design

### WP1. Bound measurement and feature-gap inventory

Add a benchmark lane, B45 `decision_load_inline`, that runs the B39 generated graph through
`ExecutionKernel::in_process` with the same operators, fault server, latency model, admission model,
and overhead metric. Record it beside B39 at 40, 80, 120, and 160 nodes, 10 and 100 KiB, at 4 vCPU,
three runs per cell. If the in-process runner cannot run a B39 node kind, the lane records the gap
and runs the largest subset it can, stating the difference.

In the same WP, inventory what the Host stateless path provides and the in-process runner does not,
with source evidence for each item. The inventory covers at least: connector and capability
dispatch through the Host capability registry and egress policy; dependency bulkheads; secret
scopes and redaction; stateless execution audit (AUD-00) and per-node trace capture (AUD-01);
runtime events and their outbox; result sessions and terminal retention; control operations on a
running execution (cancel, snapshot, diagnosis); idempotent start; timeline cap; and suspension
(timers, `WAIT_EVENT`, human tasks, child workflows). Each item is classified as present, adaptable,
or requiring the job-based path.

### WP2. Eligibility and dispatch (gated)

A stateless Host decides at start whether an execution is eligible for the single-task path. The
decision is a pure function of the compiled workflow and Host configuration, computed once per
compiled workflow and cached with it: every node kind must be classified "present" or "adaptable" by
WP1, and the workflow must not use a feature that requires the job-based path. Eligibility and the
path taken are reported in the execution's diagnosis and as a metric label with two values.

An eligible execution is owned by one task for its lifetime. It keeps one planner and transition
kernel, schedules ready nodes directly with a per-execution concurrency bound, and runs them through
the same operator execution and resilience code as the job-based path. The task acquires CONC-01
dependency permits for provider calls and counts against PERF-15's activation bounds, so Host
limits keep applying.

### WP3. Observable parity

The single-task path produces the execution view, timeline, trace, result, audit records, and
runtime events through the same builders the job-based path uses, at the end of the execution or at
a suspension hand-off. Control operations that read a running execution (snapshot, diagnosis) read a
view the task publishes at a bounded interval and at each layer boundary; the interval and its effect
on freshness are documented in feature 22. Cancellation reaches the task through its cancellation
token, as for activations today.

### WP4. Suspension hand-off

When a node of an eligible workflow suspends at run time (a timer or wait that eligibility could not
exclude statically), the task materializes the view once, commits it to the volatile store, enqueues
the pending jobs, and ends. The execution continues on the job-based path. A test covers a hand-off
at every node position of a fixture workflow.

### WP5. Differential suite and measurement

Run every Graph fixture workflow, the PERF-10 generator for 1,000 seeds, and the failure, retry,
timeout, cancellation, and skip fixtures through both paths, comparing results, traces, timelines,
error envelopes, audit records, and event sequences. Record B39 and B40 before and after at the full
PERF-10 node-count sweep and at 1, 2, and 4 vCPU.

## Validation

- WP1: the new lane's determinism and overhead-metric tests, as for B39, and a measurement session.
- WP2–WP5: the differential suite; Loom models for the task's publication of running views and for
  hand-off; cancellation and shutdown-drain tests; `./scripts/check.sh affected flektor-runtime
  flektor-hosting flektor-sdk`; the `api` suite if a public type changes; `./scripts/check.sh docs`
  and the full `./scripts/check.sh`.

## Compatibility and performance impact

WP1 is benchmark-only. WP2–WP5 add an internal execution path; the public API, contracts, persisted
formats, and error codes do not change. The observable difference is the freshness of snapshots of
a running stateless execution, which WP3 bounds and documents. Expected effect: per-activation load,
rebuild, queue, and commit costs disappear for eligible executions; the size of the effect is what
WP1 measures.

## Risks and mitigations

- **Two paths diverge over time.** Both paths share operator execution, planner, transition kernel,
  and result builders; the differential suite runs in CI on every change to `engine/runtime` and
  `engine/application/src/plan`.
- **Eligibility is wrong.** Eligibility is computed from the compiled workflow and Host
  configuration only; an unexpected suspension falls back through WP4 rather than failing.
- **One large execution monopolizes CPU.** The per-execution concurrency bound and PERF-15 activation
  bounds apply; the task yields between layers.
- **The in-process runner lacks Host features.** WP1's inventory makes the gap explicit before any
  product work; items that cannot be adapted make the workflow ineligible.

## Rollback

A Host option disables the single-task path and forces the job-based path for all executions; it
stays available until the path has been stable for one release. WP1's lane and records remain as
history.

## References

- [`engine/runtime/src/kernel/engine.rs`](../../engine/runtime/src/kernel/engine.rs)
- [`engine/runtime/src/local/runner.rs`](../../engine/runtime/src/local/runner.rs)
- [`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs)
- [`engine/runtime/src/local/volatile/execution/journal.rs`](../../engine/runtime/src/local/volatile/execution/journal.rs)
- [PERF-08](RFC-PERF-08-stateless-execution-path.md), [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md),
  [PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md),
  [PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md)
