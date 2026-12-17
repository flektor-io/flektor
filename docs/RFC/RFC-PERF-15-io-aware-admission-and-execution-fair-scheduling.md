# RFC PERF-15: I/O-aware worker admission and execution-fair scheduling

**Status:** Completed 2026-12-03 (WP1–WP8; the 25/s target miss is recorded below). WP2's B39 120-node cell
reaches 11.578 successes/s with 16 workers and no failed start, matching a 64-worker Host
([record](../analysis/measurements/2026-12-01-perf-15-wp2-worker-permit-release.md)). WP3's fair
volatile queue, WP4's optional stateless start limit, WP5's managed memory-derived retained-payload
default, WP6's bounded ready-prefix receive, and WP7's external-capability declarations, optional
protobuf field, and keyless cleanup identity preview are implemented with focused coverage. The
WP5 gate is met by the 1-GiB PERF-10 sweep. WP6's ready/delayed split remains gated because there is
no production evidence that delayed-job scans dominate. WP8's opt-in per-structure sampler and
256-execution cleanup test are implemented. A 1,800-second B39 candidate cell at 10/s passes all
gates: RSS range 2.35%, last-to-first-third throughput 99.983%, no generator or client-pool
limitation, and zero errors ([record](../analysis/measurements/2026-12-02-perf-15-wp8-sustained-load.md)).
The original 25/s cell did not meet the throughput or generator gates and is explicitly recorded as
an unmet target; completion is qualified at 10/s, not 25/s. A clean committed-source rerun remains
pending in CI.

**Priority:** **P1** for the credit decision adoption series.

**Owners:** `engine/runtime` (worker loop, admission, volatile job queue, retained-payload budget),
`hosting` (Host composition and start admission), `sdk/rust` (managed Host defaults), and
`docs/features/14`, `21`, and `22`. The runtime owner reviews it.

**Source analysis:** PERF-10 B39 results (2026-11-30), the
[stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
(SP-09, SP-10), and the [credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
(AD-01).

**Code baseline:** `e9716a87` (2026-11-30). Recheck symbols before implementation.

**Dependencies:** [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) WP8 for the gates and
the before and after cells; [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md) for the worker
and dependency signals and the per-dependency bulkhead; [CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md)
for the retained-payload limit policy; [CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md)
for Loom models of any permit or queue change. [feature 24](../features/24-versioning-compatibility-and-contracts.md)
applies to new configuration keys.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), CONC-01, CAP-00, and
features 14 and 21. This RFC changes how the stateless Host admits and orders work. It does not
change what a node does, retry policy, effect classes, or the order of jobs inside one execution.
Each work package has a measured gate or a differential test; WP2 and WP5 do not start until their
PERF-10 WP8 sweep has been recorded.

## Summary

The PERF-10 B39 cells reject most offered work. At 4 vCPU the cgroup was rarely throttled, and CPU
use ranged from about 2.0 cores at 40 nodes to 3.1 cores at 160 nodes. Tail latency also rises when
more clients are admitted, and successful throughput falls. Three admission and scheduling
properties of the stateless Host contribute to these results; per-activation cost, which explains
the CPU slope and is the main bound at 120 nodes (WP8), belongs to
[PERF-12](RFC-PERF-12-large-workflow-commit-costs.md) and [PERF-13](RFC-PERF-13-completion-reducer-sharing-and-node-index.md):

1. A worker admission permit is held while a node awaits an external call, so worker slots sized
   to the CPU count are spent waiting on the network.
2. The volatile job queue is one FIFO shared by all executions, so each new execution slows every
   execution already in flight.
3. Nothing bounds in-flight executions below the point where that slowdown begins, and the retained
   payload budget that does reject starts has a fixed default unrelated to the container's memory.

This RFC separates I/O waits from worker admission, orders work so that admitted executions finish
first, adds a bounded start admission for stateless Hosts, and derives the retained-payload default
from the memory limit.

## Evidence

- **CPU use.** The repeated B39 node-count sweep (10 KiB, 25/s, 25 clients, 4 vCPU / 8 GiB)
  records 0–6 throttled periods and 1.97–3.13 cores used over the steady-state window. The derived
  table is in the PERF-10 status.
- **Permit held during I/O.** `WorkerLoop` acquires one admission permit per delivery and moves it
  into the spawned task, which holds it for the whole `process_delivery` call, including the
  operator's await on a provider
  ([`engine/runtime/src/worker/loop.rs`](../../engine/runtime/src/worker/loop.rs)). The CONC-01 WP2
  dependency bulkhead acquires a second permit around the provider call, but the worker permit is
  not released.
- **Admission sized to CPU.** Managed Hosts resolve `worker.concurrency` to
  `clamp(available_parallelism × 4, 4, 256)` ([`engine/runtime/src/config.rs`](../../engine/runtime/src/config.rs)),
  16 at 4 vCPU. CONC-01 WP1 recorded the factor as a starting value to be adjusted from load
  measurements; PERF-10 is the first such measurement at 100+ nodes.
- **Estimated I/O occupancy (not measured).** B39 places about 15% of nodes on
  `FLEKTOR.HTTP:REQUEST` with a seeded latency of p50 80 ms and p95 200 ms. At 120 nodes that is
  about 18 calls and roughly 1.8 slot-seconds of waiting per execution, which alone would limit 16
  slots to about 9 executions/s before any CPU work. The measured rate was 2.6/s.
- **WP8 result (2026-11-30).** At 120 nodes and 10 KiB, concurrency 16, 32, 64, and 128 gave 2.480,
  2.411, 2.107, and 0.900 successes/s with 3.04–3.19 cores used. At 128, 578 executions failed with
  `DEPENDENCY_SATURATED` because concurrent HTTP calls exceeded the HTTP capability's dependency
  limit of 64. At this node count, held worker slots are therefore not the binding constraint;
  the estimate above overstates their effect. A setting above the derived default also requires
  raising `queue.capacity` above `worker.concurrency × 1,024`, which the managed default does not
  do (see [`2026-11-30-perf-10-wp8-host-tuning-sweeps.md`](../analysis/measurements/2026-11-30-perf-10-wp8-host-tuning-sweeps.md)).
- **Shared FIFO.** `VolatileJobQueue` stores jobs in one `VecDeque` and receives them with
  `pop_front` ([`engine/runtime/src/local/volatile/job_queue.rs`](../../engine/runtime/src/local/volatile/job_queue.rs)).
  Jobs from all executions interleave, so the CPU is shared across every admitted execution.
- **Receive cost grows with the backlog.** `receive_batch` holds the job and due-time locks and
  pops and re-pushes every queued job, even after the batch is full. With Q ready jobs, batch size b,
  and no arrivals, draining the queue examines Q + (Q − b) + … entries. B39 leaves
  `worker.receiveBatchSize` at its default of 1, which the worker also applies as a floor, so a
  drain of 4,096 jobs examines Q(Q + 1)/2 = 8,390,656 entries (526,336 with b = 16). At depth 64 it
  examines 2,080. `earliest_due_at` takes the minimum over the whole due-time map. The queue depth
  at receive was not recorded, so this term's share of the one-second queue wait is unmeasured
  ([release performance analysis](../analysis/release-performance-bottlenecks.md)).
- **Uncounted arrivals.** `try_push_at` increments the enqueue counter, but
  `VolatileStartQueueReservation::commit_with_budget` pushes reserved start jobs without it. B39
  reports 63 enqueues and 118 dequeues per execution, so the counters cannot be subtracted to infer
  backlog.
- **More clients, worse outcomes.** At 120 nodes and 25/s, raising the B39 client pool from 25 to
  100 raised p99 overhead from 13.5 s to 79.6 s with 10-KiB responses and from 13.7 s to 98.0 s with
  50-KiB responses, and both cells admitted and completed fewer executions.
- **No bound on in-flight executions.** A stateless Host admits starts until
  `sessions.maxResultSessions` (default 4,096) or the retained-payload budget is reached. Feature 14
  documents no global ordering guarantee across executions.
- **Fixed retained-payload default.** Managed Hosts default `limits.retainedPayloadBytes` to
  256 MiB of compact JSON bytes ([`engine/runtime/src/config.rs`](../../engine/runtime/src/config.rs)).
  The 120-node, 100-KiB cells failed with `HOST_MEMORY_PRESSURE` (median 12,548 per run) while
  process RSS stayed near 1.1 GiB under an 8-GiB cgroup limit. In WP8, budgets of 1 GiB and 2 GiB
  removed every such failure, with peak RSS near 2.1 GiB.

## Goals and non-goals

Goals:

- On B39 at 4 vCPU, CPU use reaches at least 90% of the quota before success throughput stops
  increasing with offered load.
- Under overload, admitted executions keep a bounded p99 overhead, and excess starts are rejected
  quickly and retryably instead of slowing every admitted execution.
- Success throughput does not decrease when the client pool grows beyond capacity.
- The managed retained-payload default scales with the memory available to the Host.

Non-goals:

- The automatic admission controller. It stays specified and gated in CONC-01 WP6; this RFC
  provides static mechanisms that the controller could later tune.
- Ordering or semantics of jobs within one execution, retries, timers, or delayed jobs.
- Durable PostgreSQL queue ordering. WP3 changes the volatile queue only; a durable equivalent needs
  its own design.
- Reducing per-activation CPU cost, which belongs to PERF-12, PERF-13, and
  [PERF-16](RFC-PERF-16-single-task-stateless-execution.md).

## Decided design

### WP1. Occupancy attribution

Extend the B39 harness to sample the CONC-01 signals during each window
(`flektor_worker_inflight`, `flektor_worker_admission_wait_seconds`,
`flektor_worker_queue_oldest_age_seconds`, `flektor_dependency_inflight`, and
`flektor_dependency_request_duration_seconds`) and to report, per run, the share of worker-slot time
spent awaiting a provider versus running on the executor. The split uses the existing dependency
duration histogram; no new runtime metric is needed unless the histogram cannot separate the two.
WP1 is a measurement and changes no runtime behavior.

### WP2. Release the worker permit during provider waits

Gate (met 2026-12-01): with jemalloc and without the HTTP destination spacing, the 120-node B39 cell
gives 6.591 successes/s with 16 workers and 13.537/s with 64, at the same 0.260 s of CPU per
admitted execution; with 16 workers the slots are 97% busy, mostly awaiting HTTP responses
([record](../analysis/measurements/2026-12-01-perf-12-wp8-worker-slots-b39-120n.md)). The
2026-11-30 sweep did not meet the gate because glibc malloc and the HTTP destination spacing bound
that cell.

Split the delivery permit into two bounds:

- `worker.concurrency` keeps its name and bounds activations that are running on the executor.
- A new `worker.maxInFlightActivations` bounds all admitted activations, including those suspended
  on a provider call, so memory stays bounded. Its managed default is proposed as
  `worker.concurrency × 8`, to be confirmed by measurement before it ships.

Which calls release the permit is declared by the capability, where the wait happens:

- `CapabilityDescriptor` gains `awaitsExternal: bool`, default `false`, serialized only when `true`.
  A capability sets it when its calls spend their time waiting on something outside the Host
  process (a network peer, a database, a broker, a child process) rather than computing in it. It is
  separate from `egress`, which classifies network policy. Capabilities that compute in-process,
  such as DataFrame operations, keep the default and hold the permit.
- First-party providers declare their class with the change; the HTTP capability is the first.
  Each other first-party capability is classified in its connector fiche.
- The field does not change what a call does, so it stays outside operator execution identity and
  replay. Existing capability digests must not change for capabilities that keep the default.

Mechanism:

- The worker loop attaches a handle to the delivery's executor permit to the activation's
  `NodeContext`.
- When `engine/adapters` builds a connector invocation, it wraps the services' capability invoker in
  a per-invocation decorator. For a capability whose descriptor declares `awaitsExternal`, the
  decorator releases the executor permit before calling the inner invoker and reacquires it when the
  call returns, so a wait for a saturated CONC-01 dependency permit does not hold an executor slot
  either. Capabilities without the declaration, unknown capabilities, and contexts without a handle
  call through unchanged.
- Reacquisition takes priority over new deliveries, ignores the emergency brake, and is not
  abandoned on cancellation, so cancellation handling also runs with a permit; the wait is bounded
  because suspended activations hold no lane. If an operator timeout or cancellation drops a call
  while the permit is released, the executor reacquires it before commit (`ensure_held`).
- The claim lease, renewals, cancellation token, and fencing stay attached to the activation for its
  whole lifetime, as today. The execution lane is taken only inside the commit transaction, so a
  suspended activation never holds a lane.
- Signals: the number of suspended activations and the reacquire wait are reported next to the
  CONC-01 worker signals.

The new configuration key is registered in the configuration registry with its range, change class,
and origin, and appears in effective configuration. `awaitsExternal` is an additive field in the
plugin API and the SDK's public API under feature 24. Operators keep their current interface.

Implementation status, 2026-12-02: implemented with the measured slot-release mechanism and three
additions found in review and measurement.

- Parallel `for_each` and `batch` bodies on one delivery share its permit, so they hold it for the
  whole parallel body; only sequential execution releases it during an `awaitsExternal` call.
- The worker releases the permit when the delivery task ends (`DeliverySlot::finish`), not when the
  last clone of the node context drops.
- The embedded in-memory Host rejected every start while any terminal purge was in progress, which
  rejected 7–11% of B39 starts once WP2 raised throughput. It now blocks all starts only while a
  cleanup has failed, and otherwise rejects only a start that reuses the execution id or the
  idempotency key of an execution being purged. For keyless starts, the Host requests a preview from
  the runtime's shared input-validation and identity-derivation path, so unrelated keyless starts
  remain admissible while a purge is pending.

WP7 declares all 14 first-party I/O capabilities in the canonical catalog. The adapter test loads
that catalog and verifies each declaration suspends the executor slot during invocation and resumes
it afterward. Remote descriptor round trips preserve `true`; older peers that omit the optional
protobuf field decode it as `false`. The HTTP B39 measurement is end-to-end throughput evidence;
other connectors are covered by the common adapter probe, without provider-specific load claims.

### WP3. Execution-fair job ordering in the volatile queue

Replace the single FIFO with ordering by execution: each ready job is keyed by its execution's
admission time, and within one execution jobs keep their current FIFO order. A receive takes the
next job of the oldest execution that has ready work. An aging bound (proposed: a job waiting longer
than `worker.maxJobWaitMs`, default 1,000 ms, is taken next regardless of its execution's age)
prevents starvation of newer executions. Delayed jobs and `due_at` handling are unchanged.

This changes no documented guarantee: feature 14 states that no global ordering exists. A
deterministic test verifies that, for interleaved executions, jobs of one execution are received in
their enqueue order and that no job waits beyond the aging bound under a synthetic load. A Loom
model covers concurrent enqueue and receive.

### WP4. Bounded start admission for stateless Hosts

Add `executions.maxInFlight` for managed stateless Hosts. A start that would exceed it is rejected
before any job is enqueued with the existing retryable `HOST_BACKLOG_PRESSURE` code, with the
current count and limit in its details. Running executions are not affected. The default stays
unbounded (the current behavior) until a PERF-10 campaign records a per-profile capacity; the RFC
records the recommended value per CPU limit as guidance in feature 21, not as a default.

### WP5. Retained-payload default derived from the memory limit

Gate (met 2026-11-30): the PERF-10 WP8 retained-payload sweep shows `HOST_MEMORY_PRESSURE`
rejections that disappear at a larger limit without RSS approaching the cgroup limit. At 1 GiB the
100-KiB cell had no such rejection and peak RSS near 2.1 GiB of 8 GiB.

When `limits.retainedPayloadBytes` is unset on a managed Host, derive it from the effective memory
limit (cgroup v2 `memory.max` on Linux, otherwise physical memory) as a fixed fraction, clamped to
at least the current 256 MiB. The fraction is an owner decision recorded in the CAP-00 resource
register; the proposal is 25%, which the WP8 sweep supports for the measured cell (2 GiB of
8 GiB, above the 1 GiB that removed the rejections). The origin is reported as
`default-derived`. Explicit settings are unchanged, and the admission behavior and error code stay
those defined by CAP-00.

### WP6. Bounded receive selection in the volatile queue

Added 2026-11-30. WP6 precedes WP3 because both change how `receive_batch` selects jobs, and WP3's
ordering by execution needs a selection whose cost does not grow with the whole backlog.

1. **Attribution.** Count `commit_with_budget` arrivals in the enqueue counter. Record queue depth at
   receive, entries examined per delivered job, and the time both locks are held. Probe with 64,
   512, and 4,096 prefilled jobs, batch sizes 1 and 16, first with all jobs ready and then with 90%
   delayed and the first ready job late in the queue, on a manual clock.
2. **Ready prefix.** Take due jobs from the front until the batch is full. If a delayed job is reached
   first, fall back to the current stable pass over the remaining jobs. A plain `break` after
   rotating delayed jobs would change their position relative to jobs not yet visited, so the
   fallback is required. Selected jobs and residual order must equal the current algorithm for every
   input; a model check over 0–9 jobs, every readiness mask, and batch limits 1–8 found no
   difference, and this WP adds the same comparison as a Rust test.
3. **Ready and delayed split (gated).** Only if the step 1 probe shows delayed scans dominating real
   traffic, keep ready jobs in a FIFO and delayed jobs in a deadline index with a deterministic tie
   order. Preserve reservations, cancellation and purge, notification when a new job has an earlier
   deadline, and retry timestamps.

Delayed-job semantics and `due_at` handling are unchanged; only the selection cost changes.

### WP7. Remaining `awaitsExternal` declarations and the remote capability protocol

Added 2026-12-01. WP2 declares `awaitsExternal` only on `flektor.http.request.v1` and
`flektor.http.graphql.v1`.

1. **First-party declarations.** Classify every first-party capability in
   `contracts/1.0.0/capability-descriptors.json` (SQL, cache, messaging, S3 transfer, audit, artifact)
   and record the class in each connector fiche. A capability declares `awaitsExternal` when its calls
   spend their time waiting on a database, broker, object store, or other peer, and not when it
   computes in the Host process. Each declaration lands with a B39-style or connector benchmark
   showing that worker slots are no longer held during the wait.
2. **Remote providers.** The `flektor.capability.v1` protobuf descriptor has no `awaits_external`
   field, so `descriptor_from_wire` (`transport/src/capability_client.rs`) decodes it as `false` and
   remote capabilities always hold the permit. Add the field as an optional protobuf field, map it in
   both directions (`capability_client.rs`, `capability_service.rs`), and keep `false` when an older
   peer omits it. This is a contract change under feature 24: update the protobuf, the contract bundle,
   and the compatibility baseline.
3. **Keyless and idempotent starts.** The cleanup gate holds starts that send neither an execution id
   nor an idempotency key while any purge is pending, because their id is derived from the input
   inside the runtime. Expose the derived execution id to the Host before admission (without
   duplicating the derivation) so the gate can match it like an explicit id. Implemented through the
   shared input-validation and identity helper; a focused Host test verifies only the matching id is
   held.

### WP8. Memory growth under sustained load

Added 2026-12-01. In every 600-second B39 cell at 120 nodes, peak RSS grows through the window in
proportion to completed executions: from about 1.5 GiB to 3.7–3.9 GiB at 11.5–12 executions per
second, with or without WP2 ([record](../analysis/measurements/2026-12-01-perf-15-wp2-worker-permit-release.md)).
Throughput also falls over the window (about 14/s in 180-second runs against 11.6/s over 600 seconds).

Implementation update (2026-12-02): the opt-in `memory-diagnostics` build feature now records
`process.memoryStructureSamples` every 30 seconds alongside RSS. Samples include volatile execution
views, idempotency and control receipts, cleanup indexes, event deliveries, retained-payload bytes,
workflow-compiler and redaction cache entries, Host terminal retention and result sessions, Host
control receipts, pending cleanup state, and worker-broker sessions, activations, and credit stalls.
The separate `jemalloc-stats` feature adds allocator allocated, active, resident, mapped, and retained
bytes when that allocator is selected. The feature avoids enabling SDK `testing`, whose full
transition journal would distort the memory profile. A focused runtime test drove 256 terminal
executions through cleanup and verified that the execution-owned counts and retained-payload bytes
returned to their baseline. The 1,800-second 10/s candidate run passed the RSS, throughput, and
generator gates; its structure samples stayed bounded, and the unbounded-growth test returned
execution-owned counts and retained-payload bytes to baseline. The 25/s attempt failed because the
25-client generator rejected 46.4% of scheduled starts and throughput fell across the window. A
clean committed-source rerun remains pending in CI.

1. **Attribution.** Run the cell for at least 1,800 seconds with periodic samples of RSS and of the
   size of each stateless structure that can grow per execution: terminal retention and result
   sessions (`sessions.maxResultSessions`), control receipts, worker-broker activations, idempotency
   receipts and the cleanup gate's key map, retained-payload accounting, the compiled-workflow and
   redaction caches, and allocator retention (jemalloc stats where enabled). Report whether RSS
   plateaus and which structure accounts for the growth.
2. **Bound or fix.** For a structure that grows without a bound, add the bound or release path with a
   test that drives many executions and asserts the size returns to its baseline. For allocator
   retention, record the allocator setting that returns memory (for example jemalloc decay) as a
   WP9 (PERF-12) input rather than changing it here.
3. **Gate.** A 1,800-second cell whose RSS plateaus within 10% over the last half of the window and
   whose success throughput does not fall by more than 5% between the first and last thirds.

## Validation

- WP6: the old and new selection produce identical selected jobs and residual queue for generated
  sequences of push, delayed push, receive, retry, cancel, and purge; a Loom model covers concurrent
  push and receive; the step 1 probe reports entries examined per delivered job before and after.
- PERF-10 B39 before and after for each WP at 40 and 120 nodes, 10 and 100 KiB, 25 and 100 clients,
  and 1, 2, and 4 vCPU; three runs per cell.
- WP2: Loom model for release and reacquire of the executor permit with cancellation; tests for
  cancellation, claim-lease renewal, and shutdown drain while an activation is suspended on a
  provider; a test that `worker.maxInFlightActivations` is never exceeded; a test that a capability
  without `awaitsExternal` holds the permit; descriptor serialization and digest tests showing that
  the default is omitted and existing digests are unchanged; the `api` suite for the public API
  baseline.
- WP3: deterministic ordering and aging tests and a Loom model for the queue.
- WP7: the adapter test iterates all 14 canonical declarations and checks slot suspension/resume;
  service and client tests cover the `true` round trip and the omitted-field default; the `contracts`
  and `api` suites.
- WP8: the long-run B39 cell and the per-structure size tests described in WP8.
- WP4 and WP5: configuration registry tests, effective-configuration origin tests, and an admission
  test that running executions continue when new starts are rejected.
- `./scripts/check.sh affected flektor-runtime flektor-hosting flektor-sdk`, the `generated` suite
  for configuration reference output, `./scripts/check.sh docs`, and the full `./scripts/check.sh`.

## Compatibility and performance impact

New configuration keys (`worker.maxInFlightActivations`, `worker.maxJobWaitMs`,
`executions.maxInFlight`) follow feature 24 and the generated configuration reference. WP2 adds the
optional `awaitsExternal` field to `CapabilityDescriptor`, an additive plugin API change. The meaning of
`worker.concurrency` narrows from "in-flight deliveries" to "deliveries running on the executor"; the
feature 21 and 22 descriptions and the CONC-01 signal descriptions change accordingly. WP5 changes a
managed default and is documented as such. WP7 adds an optional field to the `flektor.capability.v1`
capability descriptor; older peers omit it and keep the current behavior. No persisted format changes.
Expected effect: higher success throughput at the same CPU limit for I/O-bound workflows and a
bounded tail under overload; per-activation CPU is unchanged.

## Risks and mitigations

- **More activations in memory.** Releasing executor permits admits more concurrent activations;
  `worker.maxInFlightActivations` and the retained-payload budget bound them.
- **Starvation of new executions.** WP3's aging bound and its test.
- **A resumed activation waits for an executor permit.** Resuming activations have priority; WP1
  data shows whether the wait is material.
- **Static `executions.maxInFlight` is wrong for a workload.** It stays unset by default and is
  documented as guidance; the CONC-01 controller remains the adaptive option.

## Rollback

Each WP is independent. WP2 reverts to holding one permit per delivery; WP3 to the FIFO queue; WP4
and WP5 to their previous defaults by removing the keys. WP7 declarations revert per capability;
the protobuf field stays and is ignored when unset.

## References

- [`engine/runtime/src/worker/loop.rs`](../../engine/runtime/src/worker/loop.rs)
- [`engine/runtime/src/local/volatile/job_queue.rs`](../../engine/runtime/src/local/volatile/job_queue.rs)
- [`engine/runtime/src/local/volatile/retained_payload.rs`](../../engine/runtime/src/local/volatile/retained_payload.rs)
- [`engine/runtime/src/config.rs`](../../engine/runtime/src/config.rs)
- [CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md), [CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md),
  [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md)
