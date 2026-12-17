# RFC PERF-12: Per-activation costs that grow with workflow size

**Status:** **Complete with the adoption target unmet (2026-12-14).** The 2026-11-30 gate required
[PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) to record the 80–160 node lanes and
close this RFC if they met the adoption budget with a slope below 1.2. The repeated B39 node-count
sweep (10 KiB, 25/s, 25 clients, 4 vCPU) misses the budget at every size: p99 overhead rises from
2.29 s at 40 nodes to 22.12 s at 160 nodes, and CPU per execution rises from at most 0.167 s to at
most 1.887 s (`k = 1.75`). A source review on 2026-11-30 adds the retained-payload accounting
candidate (WP5). WP1 attribution was recorded on 2026-11-30
([measurement](../analysis/measurements/2026-11-30-perf-12-wp1-stage-attribution.md)): redaction
plan building is the largest share and becomes WP7; WP2, WP3, and WP5 were selected for evaluation.
WP2 and WP5 step 2 have since been rejected on 2026-12-14; WP3 was not promoted because its
measured share is below the candidate threshold. WP7
landed on 2026-11-30 ([measurement](../analysis/measurements/2026-11-30-perf-12-wp7-redaction-plan-cache.md)):
CPU per execution fell 43% at 120 nodes and 50% at 160, and the CPU slope fell from 1.60 to 1.32.
In the 4-vCPU container cell the gain is smaller: success throughput rose 10% and CPU per execution
fell 19%. On 2026-12-05 the [release performance analysis](../analysis/release-performance-bottlenecks.md)
was rechecked against source after PERF-15: the B39 cell is CPU-bound at 0.268–0.281 CPU-s per
admitted execution including the fixture. The same review re-frames the release target per pod:
the 50/s adoption peak is a horizontally scaled total, so the release publishes CPU-seconds per
evaluation and a sustained rate per 4-vCPU pod rather than a single-Host 50/s budget. That review
adds WP11 (Host CPU per evaluation) and WP12 (timeline copy per commit), and updates
WP8 and WP10. WP13 (delivery reads without the full view) landed on 2026-12-12. WP2's shared commit
handle and WP5 step 2 were evaluated and rejected on 2026-12-14 after interleaved B39 comparisons
showed no performance gain; both temporary implementations were removed. Their records are
[WP2](../analysis/measurements/2026-12-14-perf-12-wp2-shared-commit-handle.md) and
[WP5](../analysis/measurements/2026-12-14-perf-12-wp5-incremental-payload-accounting.md). WP5 step 1
remains landed and no gain is claimed for either rejected candidate. WP10's normal in-memory
terminal path has at most one monitor wakeup per execution. WP11's measured process split supports
only an upper bound and a sizing calculation. Its optional aarch64 B39 guard passed one dirty-tree
reference run at 0.1739 CPU-s/success against a 0.23496 limit
([measurement](../analysis/measurements/2026-12-14-perf-12-wp11-cpu-guard.md)); cross-architecture
and exact-SHA CI evidence remain pending.
WP12 reduces allocation by construction, but its CPU effect remains within run
variation. The last measured B39 CPU slope after WP7 was 1.32; no later 40–160-node sweep establishes
the 1.2 goal. The 120-node adoption workload has not passed its sustained-rate and p99 gates. This
RFC closes as an evidence-first record with no capacity or adoption claim; exact-SHA CI evidence
remains pending.

**Priority:** **P1, complete with the adoption gate unmet** for the credit decision adoption series.

**Owners:** `engine/runtime` (commit path, stateless store, trace accumulation),
`engine/host-api` (`TransitionCommit`, `ExecutionJournalStore`, `ExecutionView`, trace), and
`engine/core` (planner and readiness). The Runtime owner reviews it.

**Source analysis:** [Credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
(AD-01), [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
(SP-01, SP-02, SP-12), [Memory usage review](../analysis/memory-usage-review.md).

**Code baseline:** `d06dd1a0` (2026-11-29). Recheck symbols after PERF-10 lands.

**Dependencies:** PERF-10 lanes B39–B41 for before and after pairs.
[PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md) (2026-11-29) names three further
per-activation terms (completion-reducer copies, linear node lookup and clone, status re-parsing via
[DUR-02](RFC-DUR-02-typed-node-status-source.md)); WP1 attributes them alongside the stages listed here.
[feature 24](../features/24-versioning-compatibility-and-contracts.md) if a port or persisted type
changes. [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md) Loom models for any lock change.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), PERF-08, and PERF-09.
This RFC is evidence-first: WP1 attributes per-activation cost by stage for large workflows; only
candidates whose measured share justifies the change proceed. Replay, fencing, idempotency,
cancellation, and terminal semantics must not change.

## Summary

A stateless execution of a workflow with N nodes performs about N activations; each activation
loads, plans, runs, and commits. Any per-activation cost proportional to N makes the execution
quadratic. PERF-08 removed the largest such costs (whole-view clones under global locks, retained
per-transition history, polling), and PERF-09 made node outputs shared immutable payloads. The
PERF-08 final session, measured before PERF-09, still showed super-linear growth in node count. The
adoption workload has more than 100 nodes, so a remaining O(N) term per activation dominates at that
size even if it is negligible at 10 nodes.

## Evidence

- PERF-08 WP2 keeps one clone of the materialized view per commit because
  `TransitionCommit { view: ExecutionView, committed }` (`engine/host-api/src/ports/execution/effects.rs`)
  returns an owned view while the store retains its own copy. With PERF-09, that clone copies node
  state entries and shared payload handles, which is O(N) per commit rather than O(bytes).
- PERF-08 WP6 removed several projections from the node run path, but the planner, expression
  environment, redaction, and trace parsing still touch execution-wide structures per activation;
  their cost at 100+ nodes has not been measured.
- Trace capture accounting iterates every node and attempt of the view when a failed attempt input
  is captured (`attach_failed_attempt_inputs` in `engine/runtime/src/engine/execution/node/run.rs`).
- PERF-08 final slope across 10, 20, and 40 nodes remained super-linear at a 500 requests/s
  overload.
- PERF-10 B39 at 40–160 nodes (2026-11-30): CPU per execution grows with slope `k = 1.75`, and the
  cgroup was not CPU-throttled at 4 vCPU, so the slope comes from work per execution rather than
  from CPU contention. The derived table is in the PERF-10 status.
- The volatile store serializes the whole execution view twice on every commit to account retained
  payload bytes: `execution_payload_bytes(before)` and `execution_payload_bytes(&view)` in
  `commit_delta` ([`engine/runtime/src/local/volatile/execution/journal.rs`](../../engine/runtime/src/local/volatile/execution/journal.rs)),
  through a counting writer in
  [`retained_payload.rs`](../../engine/runtime/src/local/volatile/retained_payload.rs). The
  serialization covers event, context, config, variables, state, and every node state including its
  output, and it runs while the execution's view entry is held. The cost per commit is O(retained
  bytes of the execution), so it grows with both node count and response size. A full `view.clone()`
  for the returned `TransitionCommit` follows in the same section. `restore_view` and retention
  release repeat the full serialization.

## Goals and non-goals

Goals:

- Attribute per-activation time and allocation to stages for 40, 80, 120, and 160 node workflows.
- Remove per-activation work proportional to N where it is not required by semantics.
- Reach a p50 slope below 1.2 between 40 and 160 nodes on B39 at a fixed payload size, and record
  the effect on the PERF-10 overhead budget.

Non-goals:

- Changes to durable PostgreSQL persistence formats.
- Changes to observable trace, timeline, or result content.
- New dependencies without a measured reason (for example, persistent collections).

## Decided design

### WP1. Stage attribution at scale

Using PERF-10 lanes B39 and B40 and an allocation count per size, attribute time and allocations per
activation to: job receive, view load, claim and fencing, planner readiness, input resolution,
operator run, redaction, commit (materialize, retained-payload accounting, and clone), trace
accumulation, event emission, and result build. Report each stage's growth slope in N. Stages with
slope at or above 1.0 per activation and a share above 10% at 120 nodes are candidates. Record a CPU
profile (for example `perf record` with frame pointers, or `cargo flamegraph`) of the 120-node,
10-KiB cell beside the stage timers so that time outside the instrumented stages is visible.

#### WP1 result (2026-11-30)

Sequential `decision_stages` runs on the macOS host at 40–160 nodes (10-KiB responses, 1-ms
external latency) give CPU per execution of 64.5, 186.1, 374.7, and 625.3 ms (`k = 1.64`) and
1.29 GiB allocated in 10.3 M blocks per 120-node execution (`k = 1.68` for bytes). Attributed
shares of on-CPU samples at 120 nodes and their slopes:

| Stage | Share at 120 | Slope k | Outcome |
| --- | ---: | ---: | --- |
| Redaction plan built per call | 34.4% | 1.98 | Candidate: WP7 |
| View clone on load | 10.1% | 1.39 | Candidate: WP2 together with PERF-13 |
| Planner build and restore | 8.4% | 1.72 | Below 10%; kept with WP3 and PERF-13 WP4 |
| Store commit (other) | 6.3% | 1.60 | Covered by WP2 |
| Retained-payload accounting | 3.0% | 2.08 | Below 10% at 10 KiB; WP5 kept for 50–100 KiB |

Every category grows faster than linearly. The per-execution lane wait grows fastest
(`laneWaitNanos`, `k = 2.54`); it costs wall time, not CPU, and follows from the per-activation
work above. DHAT did not finish one 40-node execution on macOS in more than two hours, so
allocation counts come from the `alloc-count` build. These are single runs on the host, not under
the PERF-10 cgroup.

### WP2. Commit without the extra view clone (candidate)

If the commit clone is a candidate, change the internal commit contract so the caller receives a
shared handle or a revision token instead of an owned `ExecutionView`. Remote and PostgreSQL stores
keep returning an owned view converted at the adapter boundary, so their behavior and formats do not
change. The change is internal to `engine/host-api` and `engine/runtime` and needs its own
architecture note because it touches a port.

Status, 2026-12-14: the additive shared-handle candidate passed the focused pointer-sharing and
snapshot-isolation test, while preserving the public `Txn` shape and API snapshot. Two interleaved
B39 repetitions at 120 nodes/50 KiB then measured throughput 9.35% lower, CPU per success 10.87%
higher, and p95/p99 engine overhead 19.3%/17.9% higher. The candidate was rejected and the
temporary port method, shared-view storage, and copy-on-write paths were removed. See the
[measurement](../analysis/measurements/2026-12-14-perf-12-wp2-shared-commit-handle.md).

### WP3. Incremental readiness (candidate)

If planner readiness is a candidate, evaluate readiness only for the successors of the nodes that
changed in the commit, using the compiled edge index, instead of scanning all nodes. Readiness order
and tie-breaking must match the current planner; a differential test runs both strategies on every
fixture workflow and on the PERF-10 generator for 1,000 seeds.

Status, 2026-12-14: not promoted. WP1 attributes 8.4% of 120-node on-CPU samples to planner build
and restore, below the RFC's strict greater-than-10% candidate threshold. No readiness behavior or
ordering change is justified by the recorded profile.

### WP4. Bounded trace accounting (candidate)

If trace capture accounting is a candidate, keep a running byte total in the view metadata, updated
when an input or output is captured, instead of recomputing it from all nodes on each capture. The
budget behavior and capture status values stay identical.

Status, 2026-12-14: not promoted. WP1 did not attribute trace accounting above the greater-than-10%
candidate threshold, so the running-total change is not justified by the recorded profile.

### WP5. Incremental retained-payload accounting (candidate)

Step 1, added 2026-11-30 from the [release performance analysis](../analysis/release-performance-bottlenecks.md):
the volatile `commit_delta` serializes the stored view with `execution_payload_bytes(before)` and
the new view with `execution_payload_bytes(&view)`. The first value equals the second value of the
previous commit on the same stored view. Store the accounted total beside the view when it is
inserted or committed and reuse it as the previous value, which removes one of the two full
traversals per commit without changing what is counted. Likewise, `VolatileJobQueue` computes
`job_payload_bytes` when a job is pushed and again for each selected job inside `receive_batch`
while holding the queue and due-time locks; store the size with the queued job so dequeue, retry,
acknowledgement, drop, and purge release the same value. Measure step 1 alone before the running
total below.

Step 1 landed on 2026-12-12 ([measurement](../analysis/measurements/2026-12-12-perf-12-wp5-accounted-payload-bytes.md)).
Views and queued jobs carry the bytes they were charged, so the budget equals the sum of the stored
values; claims and pending gate changes no longer cause drift between charged and released bytes. In
interleaved B39 cells at 10 KiB responses, the store commit stage is 10–21% shorter, while CPU per
execution does not change beyond noise. The store commit stage is about 1% of job handling time at
120 nodes (25 ms of 2.9 s per execution), so step 2 is not justified at 10 KiB; it stays a candidate
for 50–100 KiB responses.

Step 2. If the retained-payload serialization is a candidate, which the source review expects at 10–100 KiB
responses, keep a per-execution running total of the accounted bytes beside the stored view. A
commit then adds the serialized size of what the delta inserts or replaces (node outputs, state
entries, variables, and extension state) and subtracts what it removes, instead of serializing the
whole view before and after. The size of each inserted payload is computed once, outside the view
entry's critical section, and can be cached on the shared payload so that a payload referenced by
several nodes is not reserialized. Start admission, `restore_view`, and retention release use the
stored total.

The admission contract in [CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md) is unchanged:
the budget still counts compact JSON bytes of active views and queued jobs, and the same starts are
rejected with `HOST_MEMORY_PRESSURE`. A differential test compares the running total with a full
recomputation after every commit for every fixture workflow and for the PERF-10 generator at 1,000
seeds; a debug assertion performs the same comparison in test builds.

Status, 2026-12-14: the incremental step-2 candidate was temporarily implemented and passed a
1,000-seed retained-byte differential test, the focused volatile suite (42 tests), and the Runtime
library suite (1,211 passed, 1 ignored). Native stage measurements at 120 and 160 nodes and
50–100-KiB responses were diagnostic only. A paired 4-vCPU B39 comparison at 120 nodes and 50 KiB
then showed candidate throughput 1.3% lower and CPU per success 1.2% higher across two repetitions,
within run-to-run variation. The candidate was therefore rejected and its implementation removed;
WP5 step 1 remains landed. See the
[step-2 measurement](../analysis/measurements/2026-12-14-perf-12-wp5-incremental-payload-accounting.md).

### WP7. Redaction plan per definition

WP1 attributes 34% of CPU at 120 nodes and 39% at 160 to redaction: `definition_map` serializes the
whole workflow definition and `sensitive_field_names` clones it to build a `RedactionPlan` on each
call ([`engine/runtime/src/policy/redaction.rs`](../../engine/runtime/src/policy/redaction.rs)).
The call sites in node run and event emission run per activation and per event, so the cost is
O(N × definition size) per execution. The LRU cache in `engine/runtime/src/engine/redaction.rs`
stores the definition map, not the plan, and these paths do not use it.

Build the `RedactionPlan` once per registered definition, keyed by the definition digest, and share
it with the run and event call sites. The redacted output must stay byte-identical: a differential
test compares redacted results, traces, timelines, and events from the cached plan and from a plan
built per call for every fixture workflow and for the PERF-10 generator at 1,000 seeds. Secret
references that depend on runtime values, if any, stay outside the cache. Measure B39 at 40–160
nodes before and after with the `decision_stages` lane and the CPU profile.

**Status (2026-11-30): done** in `8254ea63`. `CompiledRedaction::for_view` in
`engine/runtime/src/engine/redaction.rs` caches the compiled plan per definition digest (legacy
views without a digest key on the serialized definition, as the existing map cache does), and node
run, completion, wake, human-task, and runtime-event redaction use it. A plan depends only on its
definition, so the differential test compares the cached plan with a plan built per call on
definitions that exercise sensitive names, dotted paths, case-insensitive matches, and secret
references; the full `flektor-runtime` suite covers the call sites. The suite-wide differential
over every fixture workflow and 1,000 generator seeds was not added. No secret references depend on
runtime values: the plan reads only the definition. Node tests that read the wake of a 1-ms delay
immediately after `handle_run` raced the timer once activations became faster; they now wait for
the due job with `receive_batch_wait`.

Measured result: CPU per execution 387.4 → 219.4 ms at 120 nodes and 641.0 → 323.5 ms at 160;
redaction falls from 34.4% to 0.1% of on-CPU samples. View clone on load (17.3%), planner build and
restore (16.0%), and store commit (11.1%) are now the largest shares at 120 nodes.

In the PERF-10 B39 container cell at 120 nodes and 4 vCPU (single run,
[record](../analysis/measurements/2026-11-30-perf-12-wp7-b39-120n-container.md)), success throughput
rose from 2.480/s to 2.734/s and CPU per admitted execution fell 19% (1.209 s to 0.981 s), with 2.74
of 4 cores used. Under 16 concurrent executions an execution still costs about 0.98 s of CPU,
against 0.22 s alone on the host, and the cell does not saturate its cores. Before WP2 or WP3,
profile CPU and lock waits in this cell under load to attribute the cost that grows with
concurrency.

A host profile of the same load ([record](../analysis/measurements/2026-11-30-perf-12-b39-120n-load-profile.md))
shows latency dominated by waits on process-wide shared state rather than CPU; it adds WP8. A
profile inside the container ([record](../analysis/measurements/2026-11-30-perf-12-b39-120n-container-profile.md))
attributes most of the container's CPU to glibc malloc: preloading jemalloc cut CPU per execution
from 0.883 s to 0.334 s and raised throughput by 34%, after which the cell is bound by the same
shared-state waits. It adds WP9 and WP10.

### WP8. Shared-state contention under concurrent executions (candidate)

With 25 executions in flight, a host run of the B39 120-node load uses 1.7–2.1 of 18 cores, and
raising workers from 16 to 72 does not raise throughput. Blocked time concentrates on the single
`VolatileStateStore` mutex (`engine/runtime/src/local/volatile/state.rs`) and on the per-tenant
quota record (`engine/runtime/src/adapters/flow_control.rs`). `apply_mutation` iterates and clones state
entries across the whole store under that lock, and every activation's admit and release rewrites
one JSON record holding all of the tenant's in-flight executions and activations through a retried
compare-and-set. Candidates, each to be measured on its own:

- Return only the mutated scope from `apply_mutation` with a range lookup on the scope prefix of the
  ordered map, instead of iterating and cloning every entry, and shard the store's lock by scope.
- Keep tenant activation accounting in a typed in-memory structure with per-tenant counters, so
  admit and release do not deserialize and serialize the whole record; persist the snapshot form
  only where the durable adapter needs it. Quota limits, usage buckets, and the
  `TenantQuotaExceeded` results stay identical, checked by a differential test against the current
  record.
- Apply the delta's state mutation in `commit_delta` without holding the global state lock for the
  whole scope scan, so shared-state waits do not extend the execution's lane.

Confirm the share inside the PERF-10 container cell before implementing; the host runs show more
adapter failures and higher RSS than the container, so they are diagnostic only.

Status, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp8-scoped-state-and-bound-search.md)):
the first candidate landed in `1ed9294b` (state entries grouped by scope). With the jemalloc
allocator it lowered CPU per execution by 5% but left throughput (3.742/s against 3.866/s) and p99
unchanged. In the same cell, 16, 32, and 64 workers give 3.78–4.04 successes/s, the process uses
about one of four cores with no saturated thread, and the HTTP destination limit is not reached;
one 120-node execution alone takes 0.39 s against about 6 s with 25 in flight. The wait is not yet
attributed. The next step is an off-CPU profile of the loaded cell before the tenant-record and
commit-lock candidates are implemented.

Off-CPU profile, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp8-offcpu-profile.md)):
the Tokio workers spend 91% of their time parked with no ready task and 9% on contended
synchronous mutexes, and the cell gives the same 4.0 successes/s and 5.9-s end-to-end latency with
1-ms external latency. Throughput matches one execution completing at a time, so the bound is an
asynchronous wait that lets about one execution progress at a time. The tenant-record and
commit-lock candidates above do not address it; the next step records campaign stage timers and
queue wait under load to find that wait.

Stage timers under load, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp8-stage-timers-under-load.md)):
with 25 executions in flight, the time each execution spends in job handling, lane waits, and store
commits is within 15% of a sequential run, while end-to-end latency rises from 0.40 s to 6.1 s. The
added latency lies outside the instrumented stages (queue delivery, worker dispatch, or result
delivery). Even alone, an activation spends about 28 ms in node execution against about 2 ms of
CPU. Earlier `decision_stages` and host load runs were built with the SDK `testing` feature, which
records full views on every commit; WP1 and WP7 absolute figures may be inflated, and the B39
harness now uses `stage-metrics` without `testing`.

HTTP destination spacing, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp8-http-destination-spacing.md)):
under load each activation waits about one second in the queue while workers are held about 33 ms
per activation, almost all in the HTTP operator. Each HTTP call waits about 90 ms in
`DestinationLimit::acquire`: the HTTP provider spaces request starts to one origin by 10 ms (about
100 per second) under a per-origin async mutex, and B39 sends every call to one origin. The Host
builds its HTTP provider without destination settings, so the limit cannot be configured; a WP8
candidate is to make it configurable through HTTP provider settings in the connector profile (a
configuration contract change under feature 24) or to measure B39 with several origins. The
shared-state candidates above do not address this bound.

Configurable destination limits, 2026-12-01 ([record](../analysis/measurements/2026-12-01-perf-12-wp8-http-destination-limits-b39-120n.md)):
`3474af43` adds `providerSettings["flektor-http"].destination` (`maxConcurrent`,
`requestsPerSecond`) to the connector profile, and the B39 harness sets it in `313f1f23`. With
jemalloc in the 4-vCPU container, removing only the spacing (`requestsPerSecond: 0`, 16
concurrent) raises the 120-node cell from 3.866 to 6.372 successes/s and cuts p99 end-to-end
latency from 7.62 s to 4.45 s; 64 concurrent adds 1%. The cell is then bound by its 25-client
closed loop, with under two of four cores used and end-to-end latency still about nine times a
sequential execution. Open points: whether the provider default of 10-ms spacing per origin should
change, verifying the spacing from observed sends, and attributing the remaining queue wait.

Worker slots, 2026-12-01 ([record](../analysis/measurements/2026-12-01-perf-12-wp8-worker-slots-b39-120n.md)):
without the spacing, the remaining queue wait (468 ms per activation) comes from the 16 worker
slots, which are 97% busy because a delivery holds its slot while the HTTP operator waits on the
external latency. With 64 workers the cell reaches 13.537 successes/s (3.5 times the default cell),
queue wait falls to 83 ms per activation, p99 end-to-end latency to 2.26 s, and the container uses
3.64 of 4 cores, so CPU and the 25-client closed loop become the bound. Candidates: release or
widen the worker slot while an operator awaits external I/O, or size the default worker concurrency
for I/O-bound workflows, measured against CPU-bound lanes; then revisit the commit and lane
contention that rises at 64 workers (persist 12.8 ms and lane wait 11.4 ms per activation).

Status, 2026-12-05: [PERF-15](RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md) WP2
releases the executor permit while an operator awaits an external capability
(`engine/runtime/src/worker/slot.rs`), so the worker-slot bound is resolved
([record](../analysis/measurements/2026-12-01-perf-15-wp2-worker-permit-release.md)). With WP2 and
16 workers, persist and lane wait are 5.6 ms and 4.5 ms per activation, against 4.0 ms and 2.7 ms
before WP2; CPU per admitted execution does not rise with them, so the increase is waiting. The
three shared-state candidates above are still open in source: `VolatileStateStore::apply_mutation`
clones the whole mutated scope under the store's single mutex to return it,
`StateBackedFlowControlStore::update_tenant_record` decodes and re-encodes the tenant record through
`serde_json::Value` on every attempt, and the volatile `commit_delta` applies the state mutation while
holding the execution entry. Next step: record lock wait for the state-store mutex, the tenant record
retries, and the execution lane separately in the 16-worker WP2 cell, then implement only the
candidate whose wait is material.

Status, 2026-12-05, compact cell ([record](../analysis/measurements/2026-12-05-perf-12-wp8-http-destination-compact-knee.md)):
on the compact 50-node cell at `cfd55b27`, disabling destination spacing alone raised 25/s from
the WP10 collapse to 14.4 successes/s, with 6,232 `DEPENDENCY_SATURATED` errors from the Host's
1-second capability acquire timeout. Adding 64 concurrent requests per destination completed every
request at 25/s and at 50/s with p99 overhead of 26 ms and 23 ms and 0.030 and 0.027 CPU-s per
success including the fixture. At a 100/s target the cell is CPU-bound at 83.5 successes/s.
Per-destination admission, not shared-state contention, bounded the compact cell below 50/s; the
lock-wait measurement above still applies to the 120-node cell. A later clean run on 2026-12-05
([record](../analysis/measurements/2026-12-05-perf-12-per-pod-gate-and-120n.md)) passed the
per-pod gate with the compact cell at 50/s for 1,800 seconds; the 120-node cell with the same limits
stays CPU-bound at about 12.5 successes/s and 0.304–0.309 CPU-s per success, about ten times the
compact cell's CPU for 5.2 times the nodes. At 10/s for 1,800 seconds the 120-node cell passes the
memory and stability gates but has p99 overhead of 1.69 s
([record](../analysis/measurements/2026-12-05-perf-12-tenant-record-conflicts-and-120n-gate.md)).

### WP9. Allocation volume and the native allocator (candidate)

The container profile spends at least 70% of samples in glibc `malloc` and `free`, and a jemalloc
preload cuts CPU per execution by 62% with the same binary. Two independent changes follow:

- Choose the allocator for native Linux Host builds. A global allocator in the published binaries
  is a dependency and packaging decision ([feature 24](../features/24-versioning-compatibility-and-contracts.md),
  `deny.toml`); compare jemalloc and mimalloc on B39 at 40–160 nodes and on the existing PERF-08
  lanes, including RSS, before choosing.
- Reduce allocation volume, which stays at 1.3 GiB and 10.3 M blocks per 120-node execution: the
  largest allocating callers are deep clones of `ExecutionView` on load (WP2 and PERF-13) and of
  the registered workflow maps (WP10).

Allocator comparison, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp9-allocator-comparison.md)):
with the same binary preloading Debian 12's allocators in the 4-vCPU container, jemalloc 5.3.0 cut
CPU per execution by 58%, 60%, and 65% at 40, 120, and 160 nodes, and mimalloc 2.0.9 by 51%, 46%,
and 52%. jemalloc also gave the highest throughput and lowest p99 at 120 and 160 nodes, with peak RSS
within 8% of glibc. Jemalloc was selected for the native Linux service profile; the 2026-12-14
qualification records the release profile decision, the completed 1,800-second RSS plateau, and
six PERF-08 cells at 10/s
([measurement](../analysis/measurements/2026-12-14-perf-12-wp9-allocator-perf08-lanes.md)). The
Linux `universal` release profile includes `service` and installs jemalloc in both its bridge
library and `flektor-engine-host` process; runtime-only and non-Linux profiles retain the system
allocator. The PERF-08 cells show lower CPU per success and p99 in all six cases, with no more than
50 MiB higher process peak RSS. The cells are single runs and make no capacity claim.

Global allocator build, 2026-11-30 ([record](../analysis/measurements/2026-11-30-perf-12-wp9-jemalloc-b39-120n.md)):
the B39 harness's off-by-default `alloc-jemalloc` feature installs `tikv-jemallocator` 0.7.0
(jemalloc 5.3.1) on Linux. In the standard 600-second 120-node container cell, success throughput
rose 41% (2.734/s to 3.866/s), CPU per execution fell 69% (0.981 s to 0.309 s), p99 engine overhead
fell from 13.2 s to 7.4 s, and peak RSS rose 11%. `cargo deny` accepts the new crates' licenses and
sources. The release scripts build the Linux `universal` profile for both the bridge library and
`flektor-engine-host`; both therefore use jemalloc. The release-profile choice is recorded above.

### WP10. Terminal result monitor and Host read handles (candidate)

`TerminalResultMonitor::run` (`hosting/src/embedded_host/terminal_monitor.rs`) reaches at least 23%
of container samples. Each loop iteration calls `FlektorRuntime::read_handle`
(`hosting/src/host/product/mod.rs`), which clones the Host's `workflows` and `versioned_workflows`
maps of `WorkflowDocument`, and loads a full execution view. Count the monitor's wakeups per
execution first; then share the workflow maps behind `Arc` in the read handle and avoid full view
loads until the execution is terminal. Terminal results, retention, and cleanup must not change.

Source recheck, 2026-12-05: the monitor loads the execution once before its first wait, when the
execution cannot yet be terminal. On the terminal iteration it takes the runtime read lock twice
more (span export flag and audit connector). With audit configured, it builds `trace_for_view` once
in `terminal_response` and again for `ExecutionAuditCompletion`, then converts the second trace with
`serde_json::to_value`. Build the trace once and reuse it for the audit record; the audit record's
content must not change.

Status, 2026-12-06: the single-trace part is done. `TerminalResultMonitor::run` builds `trace_for_view`
once and shares it between the terminal response and the audit record; the serialized trace and the
audit content are unchanged (`terminal_monitor` unit tests, 3 passed). `FlektorRuntime::read_handle` now clones `Arc` handles to the `workflows` and
`versioned_workflows` maps instead of the maps; registration uses `Arc::make_mut`, so a registration
only copies a map while a read handle is alive. Registered workflow tests: 21 passed. The monitor
wakeup count and the deferred full view load remain candidates that need the wakeup measurement
first, and no throughput gain is claimed without a before and after B39 cell.

Status, 2026-12-12: the deferred full view load is done under WP13 step 2. The monitor reads only
the status until the execution is terminal and loads the full view once.

Status, 2026-12-14 ([source recheck](../analysis/measurements/2026-12-14-perf-12-wp10-wp11-closure.md)):
the normal in-memory path has at most one wakeup. `process_delivery` calls the terminal callback
only for a newly terminal execution, and `TerminalNotifications::notify` removes the sender before
publishing the watch change. The monitor's initial status read handles completion before
subscription; otherwise one signal wakes it, after which it reads terminal status and loads the full
view once. A focused Host test covers matching and one-shot notification. Durable-store polling and
failed-read retries remain separate paths.

### WP11. Host CPU per evaluation

Every B39 container figure is cgroup CPU, which includes the in-process HTTP fault server and the
load generator; the B39 client also reaches the Host through loopback HTTP and Connect-JSON, because
`Flektor::builder` starts the Host listener and connects a `Worker` to it
(`sdk/rust/src/client/builder.rs`). The release publishes the Host's CPU per evaluation, because it
sets the pod count for a given peak. Before choosing further
CPU work, split CPU per successful execution into Host runtime, client transport, and fixture:

- Run the fault server in a separate process or container with its own cgroup and record its CPU
  separately, keeping latency settings and the workload digest identical.
- Record thread CPU time for the Host's Tokio workers apart from the client and generator tasks, or
  sample on-CPU stacks and attribute them by crate.
- Time the per-execution start and result calls on the client side, so transport cost is known per
  execution rather than inferred.

The outcome is a Host-only CPU per execution for the 120-node B39 cell and the compact 50-node WP10
cell, published in the release analysis with the sizing rule it implies. If the Host's share of the
per-activation work listed in that analysis (view loads, planner restore, output copies) is the
largest attributed component, PERF-13 is the next CPU change; if the fixture or transport
dominates, that cost is recorded as benchmark cost, not release cost. The result also becomes the
baseline for a CPU-per-evaluation regression guard. This WP changes benchmark harness and
measurement only.

Status, 2026-12-14 ([WP11 record](../analysis/measurements/2026-12-06-perf-12-wp11-host-cpu-split.md),
[sizing and closure](../analysis/measurements/2026-12-14-perf-12-wp10-wp11-closure.md)):
thread CPU separates the client call layer and the fault server runs in a child process. The
client-adjusted Host-runtime upper bounds are 0.1958 CPU-s per success at 120 nodes and 0.0247 in
the compact cell. They still include the in-process Worker and loopback transport, and each cell
was run once on Docker Desktop LinuxKit. The release analysis applies the 4-vCPU, 70%-utilization
formula and the measured per-pod rate floor: for a 50/s peak, five pods at 120 nodes (`R = 10/s`)
and one for the compact workload (`R = 50/s`). The 120-node rate, p99, and below-1.2 slope goals
remain unmet. The optional B39 guard covers only the aarch64 reference cell at a 20% tolerance.
This does not establish an isolated Host CPU baseline or a cross-machine baseline. Its exact-SHA CI
invocation and other architecture baselines remain pending.

### WP12. Timeline copy per commit (candidate)

`Timeline` stores entries in `Arc<Vec<TimelineEntry>>`; `push` and `extend` call `Arc::make_mut`
(`engine/host-api/src/domain/state/snapshot/durable.rs`). A volatile commit can copy the whole vector twice:

- In `commit_with_lane` (`engine/runtime/src/engine/commit.rs`) the view passed to the mutation
  shares the `Arc` with the stored view, because `ShardedExecutionViews::get` returns a clone, and
  with `transition_base`. The transition helpers in `engine/runtime/src/engine/transition.rs` append
  to that working copy, so its first append copies the vector.
- `commit_mutation` diffs the working copy against `transition_base`
  (`snapshot.timeline[transition_base.timeline.len()..].to_vec()`) and keeps `transition_base` alive
  while the store commits. `TransitionDelta::materialize_owned_recoverable_move`
  (`engine/host-api/src/ports/execution/effects.rs`) then extends the stored view's timeline, whose
  `Arc` is still shared with `transition_base`, so it copies again.

Cumulative copying is therefore O(T²) for T timeline entries per execution, and T grows by at least
one per activation.

[PERF-02](RFC-PERF-02-durable-history-and-commit.md) excluded changing `Timeline` because it derefs to
`[TimelineEntry]` and is public; in the current baseline it is reachable through
`flektor_sdk::testing::ExecutionView::timeline` (all-features API baseline). Proceed only if a
measurement justifies revisiting that exclusion:

1. Count timeline bytes copied per execution at 40 and 120 nodes with `alloc-count`, and the share of
   on-CPU samples under `Arc::make_mut` in `Timeline::push`/`extend`.
2. If the share exceeds 5% of Host-only CPU (WP11), evaluate first changes that keep the public
   type. Finish everything that reads `transition_base` (the timeline diff, incident derivation, and
   delta construction) before the store commit and drop it before `commit_delta`, so the stored
   view's `Arc` is unique when `materialize_owned_recoverable_move` extends it unless a concurrent
   reader holds a clone. That removes the second copy in the common case; measure it alone. Only if the first copy remains material, propose a
   representation change under [feature 24](../features/24-versioning-compatibility-and-contracts.md)
   that preserves `Deref` behavior, serialized order, and `TimelineBoundary` digests.

A differential test compares timelines, boundaries, and incident derivations from the old and new
paths on every fixture workflow and the PERF-10 generator at 1,000 seeds.

Status, 2026-12-06 ([record](../analysis/measurements/2026-12-06-perf-12-wp11-wp12-attribution-and-base-drop.md)):
the gate is met. A healthy native 120-node cell attributes 8.5% of on-CPU samples to
`Timeline::push` and `extend`, above the 5% threshold. The first change is implemented:
`commit_mutation` takes `transition_base` by value and drops it before `commit_delta`. Its CPU
effect is not demonstrated: four interleaved container cells (baseline, candidate, baseline, candidate;
120 nodes, 10/s) give 0.2416 and 0.2386 CPU-s per success on average, 1.2% apart against a 3% to 7%
spread between runs of one revision; an earlier 5.6% to 9.2% gap came from non-interleaved runs and
was machine drift. The change stays because it removes a copy by construction; the WP12 step counts as
unproven for CPU. A stage-level counter now shows the effect on allocation: bytes allocated per
execution fall 2.5% at 40 nodes and 6.0% at 120 nodes ([record](../analysis/measurements/2026-12-06-perf-12-wp12-allocated-bytes.md)). The runtime
unit tests that passed before still pass (974; the same 56 fail on the unchanged checkout). A seeded unit test now covers delta
materialization with shared and unique timeline handles (1,000 seeds), and a second chains up to 12 transitions with live readers (1,000 seeds). A `decision_differential` lane compared the change against its absence over 720 PERF-10 executions, healthy and with HTTP 500 routes, with no mismatch and a stored-view differential (timeline entries, incidents, node results, revision; 360 more comparisons, no mismatch, control also clean). On 2026-12-13 three engine-level differential tests in
`engine/runtime/src/engine/execution/node/tests.rs` ran each workflow twice on a fixed clock and id
generator, once with a reader holding every stored view after each job (the shared-handle copy
path that the old `transition_base` caused) and once without. A four-way fan-out with a join, 64
seeded layered graphs of 1 to 5 layers and 1 to 3 concurrent nodes per layer, and two concurrent
failing nodes all match on timeline entries in order, timeline boundary length and digest,
incidents, node states, status, and revision; the only differing field, an attempt's measured
`executionDurationMs`, is excluded. Concurrent nodes keep their scheduling batch and order, the
failing run derives incidents, and no held reader's timeline changes. The repository's fixture
workflows were not used: those in `contracts/1.0.0/fixtures` and `engine/core/resources/fixtures`
need connectors or have at most one mapping node, so generated graphs stand in for them. Resolution,
2026-12-14: no additional quiet-machine CPU result is claimed. The four interleaved 4-vCPU runs
showed only a 1.2% mean CPU difference against 3–7% within-revision variation, so the change is
credited with the measured 2.5%/6.0% allocation reduction and no demonstrated CPU gain. No timeline
representation change is proposed: the remaining first-copy share was not measured, and such a
public-type change would require feature 24 review.

### WP13. Delivery reads without the full view

A `sample` profile of the B39 120-node `decision_load` cell at `96e8d252f` attributes 25% of on-CPU
samples to `ExecutionView::clone` inside the volatile store's `load`, and 12% to the shard mutex
held during that clone. The worker's `process_delivery` loaded the complete view before each job,
for placement and the terminal check, and after it, for the status. PERF-13's targets (transition,
planner setup, node outputs, and index rebuild) take under 0.5% of the same samples.

Architecture note: `ExecutionJournalStore` gains the doc-hidden, additive method
`load_delivery_view`, which returns `ExecutionDeliveryView` (status, `Arc` definition, and deployment
pin). The default derives it from `load` and validates incidents as before, so remote and PostgreSQL
adapters keep their reads and formats. The volatile store overrides it with a read under the entry
lock that copies no history. No persisted type, protocol field, or published API baseline changes.

Status, 2026-12-12: landed. The worker uses the delivery view before and after each job and loads the
full view only when the execution is terminal. In interleaved B39 stage cells the store load stage
is 33–41% shorter and CPU per execution is 11–15% lower at 120 nodes
([measurement](../analysis/measurements/2026-12-12-perf-12-wp13-delivery-view-read.md)). The loads
inside `handle_job` and in the Host terminal monitor remain.

Status, 2026-12-12, step 2: landed. `handle_job` passes the view it has just loaded and validated to
`Engine::claim_from`, whose revision check reloads it if another commit happened since; a `Wake` job
looks up its hook in the same view. The Host terminal monitor reads only the status until the
execution is terminal, through the doc-hidden `Orchestrator::load_status`, and loads and validates
the full view once. The store load stage is 45% shorter and the claim stage about 40% shorter at 120
nodes; CPU per execution does not change beyond noise
([measurement](../analysis/measurements/2026-12-12-perf-12-wp13-claim-and-monitor-reads.md)).

### WP6. Other attributed stages

Any other stage that WP1 identifies gets a sub-item with a stated cause, proposal, and differential
test before implementation.

## Validation

- Differential tests for every changed stage against the previous implementation.
- Existing runtime suites, the stateless store Loom model, and replay equivalence tests.
- PERF-10 B39/B40 before and after at 40, 80, 120, and 160 nodes, and the DHAT allocation profile.
- `./scripts/check.sh fast flektor-runtime`, `./scripts/check.sh affected flektor-runtime
  flektor-contracts flektor-core`, and the full `./scripts/check.sh` before closing. Run the `api`
  suite if any public type changes.

## Compatibility and performance impact

Intended to be invisible to users: no change to results, traces, timelines, errors, or persisted
formats. A port signature change in WP2 is internal; adapters keep their external behavior.

## Risks and mitigations

- **Readiness order changes.** WP3's differential test compares full ready sequences, not just sets.
- **Shared view handle outlives a commit.** WP2 must keep the per-execution lane serialization that
  makes move-based commits safe; the Loom model covers the handoff.
- **Gains at 120 nodes do not reach the budget.** The RFC reports the remaining gap; the adoption
  plan then relies on graph compaction ([AUTH-05](RFC-AUTH-05-graph-compaction-diagnostics.md)),
  more replicas, or the single-task stateless execution path in
  [PERF-16](RFC-PERF-16-single-task-stateless-execution.md), whose gate uses this RFC's result.

## Rollback

Each WP is independent and revertible; differential tests and measurements are kept per WP.

## References

- [PERF-08](RFC-PERF-08-stateless-execution-path.md), [PERF-09](RFC-PERF-09-persisted-payload-ownership.md)
- [`engine/host-api/src/ports/execution/effects.rs`](../../engine/host-api/src/ports/execution/effects.rs)
- [`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs)
