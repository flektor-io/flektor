# Stateless runtime performance and memory review

Reviewed against `4464cc4c` on 2026-11-16, with a clean working tree. This is a source review of
the stateless (non-durable) Host under sustained request load, with two short measurements from
existing benchmark binaries. Priorities are reviewer estimates, not measured capacity limits.

## Scope and intended use

The review evaluates Flektor as the engine of a credit-risk decision service:

- about 10,000 requests per minute (167 per second on average), which is not assumed to be the peak;
- one workflow executed repeatedly with a different input;
- workflows that call databases, Redis, and HTTP APIs and evaluate expressions and conditions;
- a stateless runtime that does not persist executions, or delegates persistence to the host;
- a record of what every node of every execution did;
- one process, and several horizontal replicas.

It follows one execution end to end: request admission, workflow reuse, planning and node
selection, connector invocation, events and logs, result delivery, and cleanup of temporary state.
It then covers concurrency control and configuration reload.

Hot paths already analyzed are in the [algorithmic performance review](algorithmic-performance.md)
and the PERF RFC series; resource bounds are in the
[resource limits review](resource-limits-and-exhaustion.md) and
[CAP-00](../RFC/RFC-CAP-00-resource-limits-and-backlog-policy.md); per-execution diagnosis is in the
[execution debugging review](execution-debugging-experience.md). This review does not repeat them.
It finds that those documents treat the volatile store and queue as test fixtures, while the
default SDK Host runs on them.

## Method

- **Read:** the SDK session and client (`sdk/rust/src/client/`), the embedded control Host and its
  terminal result monitor (`hosting/src/embedded_host*`), the in-memory Host composition
  (`hosting/src/host/builder.rs`), the volatile execution store, queue, and cleanup
  (`engine/runtime/src/local/`), the worker loop, admission, and adaptive controller
  (`engine/runtime/src/worker/loop.rs`, `engine/runtime/src/policy/adaptive_concurrency.rs`), the
  commit path and pin validation (`engine/runtime/src/engine/`), event emission and dispatch, the
  runtime configuration registry and feature 21's key table, the connector limit policy and the
  SQL, Redis, and HTTP providers, PERF-00 to PERF-07, and the measurement records.
- **Executed:** two existing benchmark binaries, built in release mode into a separate target
  directory, on an Apple M5 Pro (18 cores, 48 GiB): `host_public_benchmark` lane
  `public_execution` (warmup 3, 20 iterations) and `activation_cost_benchmark` lane
  `chain_execution` (warmup 3, 5 iterations, sizes 1 to 128, feature `campaign-metrics`). A
  concurrent load test was prepared and then stopped at the owner's request before it produced
  results; none of its output is used. The build directories were deleted afterwards.
- **Web research:** none.

Results marked **measured** come from those two runs. Everything else is read from source and is
marked verified (code read) or inferred (deduced from code, not observed).

## Verdict

With the current stateless composition, the reviewed code does not support a claim that one
process sustains 167 requests per second for a multi-node workflow. The limiting factors are not
operators or expressions. They are the store, queue, and result delivery that the stateless Host is
built from: process-wide locks held while cloning whole execution views, in-memory history that
grows quadratically with workflow size, two fixed 10 ms polling loops, and per-delivery hashing of
the workflow document. None of them is covered by PERF-00 to PERF-07. Runtime events cannot serve
as a reliable audit trail at this rate with the default configuration.

This is a risk statement, not a capacity number. The code alone cannot give a maximum throughput,
and no concurrent measurement exists.

## One execution, end to end

| Step | What happens | Evidence |
| --- | --- | --- |
| Client call | `run` generates three UUIDs, spawns a task that long-polls `TakeExecutionResult`, then posts `StartExecution`; two HTTP/JSON requests over loopback per execution | `sdk/rust/src/client/worker.rs`, `sdk/rust/src/client/mod.rs` (`call_result`) |
| Start | The Host resolves the registered version, checks the registration under a read lock, starts the execution, and spawns one monitor task per execution | [`hosting/src/embedded_host/control/execution.rs`](../../hosting/src/embedded_host/control/execution.rs), `spawn_terminal_result_monitor` |
| Workflow reuse | Validation and compilation are cached with single-flight; the cache key is recomputed from the document on every lookup | `ValidatedDocumentCache::get_or_validate`, `WorkflowCompiler::global` |
| Delivery | The worker polls the queue; each node activation is one job; each job loads the view, validates pins, and commits one or more transitions | [`engine/runtime/src/worker/loop.rs`](../../engine/runtime/src/worker/loop.rs), `Engine::handle_job` |
| Commit | Load, clone, mutate, then `commit_delta` under the store's global locks; an event with full `before` and `after` views is appended | [`engine/runtime/src/local/volatile/execution/journal.rs`](../../engine/runtime/src/local/volatile/execution/journal.rs) |
| Events | Runtime events are enqueued in the store outbox and dispatched by a periodic sweep | `emit_event_with_definition`, `dispatch_event_deliveries` |
| Result | The monitor polls the store every 10 ms until the view is terminal, builds the response and trace, and completes the reservation | [`hosting/src/embedded_host/terminal_monitor.rs`](../../hosting/src/embedded_host/terminal_monitor.rs) |
| Cleanup | The monitor purges the execution; purge scans global maps | `VolatileExecutionCleanup`, `purge_execution` |

## Measurements

Both runs execute one workflow at a time. They are latencies of a single sequential caller, not
capacity, and they must not be read as the speed of a workflow with real operators.

| Workload | Boundary | p50 | Notes |
| --- | --- | --- | --- |
| One `core.end` node | Public Rust SDK `start` + `result` over loopback | 15.1 ms (p95 16.0 ms) | 67 calls per second for one sequential caller |
| Chain of 1 `mapping` node + end | `FlektorRuntime::in_memory`, no HTTP | 13.4 ms | `persist` phase 0.66 ms |
| Chain of 4 | same | 15.1 ms | `persist` 1.6 ms |
| Chain of 8 | same | 18.1 ms | `persist` 2.9 ms |
| Chain of 16 | same | 27.0 ms | `persist` 7.1 ms |
| Chain of 32 | same | 43.9 ms | `persist` 15.1 ms |
| Chain of 64 | same | 127.2 ms | `persist` 56.9 ms |
| Chain of 128 | same | 348.5 ms | `persist` 155.8 ms |

Observations:

- The floor of 13 to 15 ms for a trivial workflow matches the two 10 ms polling loops (SP-03,
  SP-04); it is wait time, not CPU.
- Marginal cost per added node is about 0.9 ms between 1 and 16 nodes and about 3.5 ms between 64
  and 128, so cost per node grows with workflow size (SP-01, SP-02, SP-05).
- `persist` is the largest instrumented phase; planner restore, node spec, and state projection are
  negligible in comparison.
- The chain benchmark waits for completion with a `yield_now` loop that calls `load_execution`,
  which clones the view each time. That loop contends on the store lock and inflates both time and
  allocations, so these figures overstate engine cost. The benchmark also runs with the default
  worker concurrency of 1.

## Memory: what each figure means

| Metric | What it is | Known value | Source |
| --- | --- | --- | --- |
| Cumulative allocated bytes | Sum of every allocation during a run; not memory in use | 89,089,590,551 bytes for the 256-node chain over three warmups and five iterations | [PERF-04 record](measurements/2026-11-16-perf-04-windows.md) |
| Allocation blocks | Count of allocations in the same run | 507,267,674 | same |
| Peak live memory or working set | Maximum memory held at one time | 1,388,261,376 bytes for one 256-node chain; a single 4,096-node chain reached 14.96 GiB | PERF-04 and [PERF-00 records](measurements/2026-11-16-perf-00-windows.md) |
| Process RSS under concurrent load | Resident memory of a serving process | Not measured anywhere | — |
| Retained memory | Caches, queues, in-flight tasks, logs, outputs | See the table below | source |

The "90 GB" figure is cumulative. Spread over eight runs of 257 activations it is roughly 43 MB
allocated per activation for that workload, which is churn, not resident memory. The 1.39 GB peak
is resident, and SP-02 explains it.

What is retained, and what makes it grow:

| Structure | Grows with | Bound | Released |
| --- | --- | --- | --- |
| Execution views (`views`) | In-flight executions × view size (nodes, outputs, timeline, variables) | None | At purge |
| Volatile event history (`events`), two full views per transition | In-flight executions × transitions × view size, so quadratic in node count | None | At purge |
| Job queue | Bursts and fan-out | 1,024 jobs, then enqueue fails | On receive |
| Result reservations | In-flight `run` calls | 4,096 (`sessions.maxResultSessions`, startup-only) | On result or expiry |
| Terminal monitor tasks | In-flight executions | None | On completion |
| Runtime event outbox (`deliveries`) | Events produced minus events dispatched | None | After delivery and purge |
| Validated and compiled workflow caches | Distinct workflows | 64 each by default (dynamic) | LRU |
| Node outputs in the trace | `include_node_outputs` | 256 KiB per execution | With the result |
| Loopback connections | In-flight executions (one long-poll each) | Listener limits | On response |

## Prioritized findings

| ID | Priority | Finding | Covered by a PERF RFC? |
| --- | --- | --- | --- |
| SP-01 | P0 | Every transition clones the whole execution view about seven times, five of them while holding two process-wide mutexes | No |
| SP-02 | P0 | The volatile store keeps full `before` and `after` views for every transition until purge | Kept deliberately by PERF-02 |
| SP-03 | P1 | Result delivery polls the store every 10 ms per execution | No |
| SP-04 | P1 | The worker polls an in-memory queue and sleeps 10 ms when it is empty | No |
| SP-05 | P1 | Each delivery canonicalizes and hashes the whole workflow document and every node's operator descriptor | No |
| SP-06 | P1 | The stateless job queue is a 1,024-entry test queue that fails when full and ignores delays | No |
| SP-07 | P1 | Runtime events are best-effort and dispatched at about 128 per second by default | No |
| SP-08 | P2 | Purge and event leasing scan process-wide maps | No |
| SP-09 | P1 | Default worker concurrency is 1, and the adaptive controller never changes admission | No |
| SP-10 | P2 | No per-dependency concurrency limit exists; connector limits are configuration ceilings | No |
| SP-11 | P2 | The signals an automatic controller would need are not exported | No |
| SP-12 | P2 | Small per-start costs and global serialization points | No |

### SP-01 — Whole-view clones under global locks

**Evidence:** `Engine::commit_with_lane` in
[`engine/runtime/src/engine/commit.rs`](../../engine/runtime/src/engine/commit.rs) loads the view
(`VolatileExecutionStore::load` returns `views.get().cloned()`), then clones it again as
`transition_base`. `commit_delta` in the volatile journal then takes the `views` and `events`
mutexes and, while holding both, clones the stored view as `before`, materializes the next view,
inserts `view.clone()`, and pushes an event containing `before.clone()` and `view.clone()`. Both
mutexes are `std::sync::Mutex` fields of one `VolatileExecutionStore` shared by every execution in
the process. `Engine::handle_job` also loads the view once per delivery before any commit.

A view clone deep-copies the input, variables, and every node output, but not the workflow
definition or the timeline entries, which are behind `Arc`; the
[memory usage review](memory-usage-review.md) details what each clone costs.

**Confidence:** verified for the clones and locks; inferred that the locks become the throughput
ceiling, because no concurrent run was measured.

**Impact:** Every stateless deployment. Commit work for unrelated executions is serialized on two
locks, so adding cores or worker concurrency does not add commit throughput. View size grows with
node count, outputs, and timeline, so per-commit cost grows during an execution.

**What grows it:** requests per second × commits per execution × view size.

**Proposal:** Give the stateless Host a store designed for it: per-execution state behind
per-execution locks or sharding, `materialize_owned` so the stored view is moved rather than
cloned, and one retained view per execution. Effort L. Internal to `engine/runtime`; the
`ExecutionStore` port and persisted formats are unchanged.

### SP-02 — Quadratic in-memory history

**Evidence:** The event pushed by `commit_delta` holds `before: Some(Arc::new(before.clone()))` and
`after: Arc::new(view.clone())`, stored in `events: Mutex<BTreeMap<ExecutionRef,
Vec<ExecutionEvent>>>` until `purge_execution`. PERF-02 WP4 removed `before` from persisted events
and states that in-memory stores "keep `before: Some(..)`".

**Confidence:** verified.

**Impact:** Resident memory per in-flight execution is proportional to transitions × view size.
For one execution this is quadratic in node count, which matches the recorded 1.39 GB working set
for a 256-node chain. For the target use, memory scales with concurrent executions × nodes².

**Proposal:** In the stateless profile, do not retain per-transition views at all; keep what the
result trace needs. If a consumer needs history, make it an explicit option with a byte budget.
Effort M, part of the SP-01 work. Changes what `ExportReplay` and timeline reads return on a
stateless Host, which is observable behavior to document.

### SP-03 — Result delivery by polling

**Evidence:** `TerminalResultMonitor::run` loops on `load_execution_with_invocation` and pauses
`TERMINAL_RESULT_POLL_INTERVAL`, a constant of 10 ms in
[`hosting/src/embedded_host.rs`](../../hosting/src/embedded_host.rs). One monitor task is spawned
per execution. Each poll clones the view under the store lock.

**Confidence:** verified; the 15.1 ms single-node latency is measured and consistent with it.

**Impact:** A latency floor and an average of about 5 ms added to every execution; polls per
second equal in-flight executions × 100, each a view clone under the global lock, so slow
dependencies multiply the polling load.

**Proposal:** Complete the result from the commit that makes the execution terminal (the
orchestrator already has an `on_terminal` callback) and keep polling only as a fallback for remote
stores. Effort M. No contract change.

### SP-04 — Polling worker queue

**Evidence:** `VolatileJobQueue::receive_batch` returns immediately with whatever is queued. On an
empty batch the worker drops its permits and sleeps `idle_receive_wait`
(`worker.idleReceiveWaitMs`, default 10 ms, startup-only, change class `after_drain`).
`worker.receiveBatchSize` defaults to 1.

**Confidence:** verified for the code; inferred that with concurrency above 1 and moderate load
each hop between nodes can wait up to 10 ms, because the loop can be asleep when the next job is
enqueued. Not measured.

**Impact:** Sequential workflows at low and medium load: added latency proportional to node count.

**Proposal:** Give the in-memory queue a notification so `receive_batch` waits until work exists
or the wait elapses. Effort S. Internal.

### SP-05 — Document hashing on every delivery

**Evidence:** `Engine::validate_execution_pins` in
[`engine/runtime/src/engine/wiring.rs`](../../engine/runtime/src/engine/wiring.rs) runs before each
delivery. It calls `DocumentHash::canonical_definition_bytes(&view.definition)` and hashes the
result, then `ExecutionPinPlanner::for_definition`, which serializes each non-control node's
`OperatorDescriptor` to JSON, canonicalizes it, and hashes it. `ValidatedDocumentCache::get_or_validate`
builds its key with `DocumentHash::definition_hash(document)`, so a cache hit also canonicalizes and
hashes the document. `DocumentHash` has no memoization.

**Confidence:** verified.

**Impact:** CPU per activation proportional to document size plus node count × descriptor size, so
per-execution cost is quadratic in node count. It is paid for the same unchanged workflow on every
node of every request.

**Proposal:** Memoize the definition digest and the expected pin set per registration and registry
fingerprint, and key the caches by the stored digest. Coordinate with
[EVO-00](../RFC/RFC-EVO-00-execution-pins-and-engine-upgrades.md), which redefines the pin digest.
Effort M. No contract change if the digests are byte-identical; canonical hashing is
compatibility-sensitive.

### SP-06 — The stateless queue is a test queue

**Evidence:** `HostBuilder::in_memory_profile` creates `VolatileJobQueue::new(1024)`
([`hosting/src/host/builder.rs`](../../hosting/src/host/builder.rs)). `push` returns
`CoreError::Queue("test queue capacity exceeded")` when the queue holds 1,024 jobs.
`enqueue_after` ignores its delay and pushes immediately. `Engine::handle_run` uses
`enqueue_after` when flow control rejects or defers a job.

**Confidence:** verified for the code; inferred that a burst or fan-out above 1,024 pending jobs
fails transitions instead of applying backpressure, and that a flow-control rejection re-enqueues
immediately and spins.

**Impact:** Bursts above the mean rate, wide `for_each` fan-out, and any use of `flowControl` as a
per-dependency limiter on a stateless Host.

**Proposal:** A bounded queue with a configurable capacity, backpressure toward admission instead
of a failed enqueue, and honored delays through the existing in-memory scheduler. Effort M. Adds a
runtime configuration key and a stable admission error (feature 24).

### SP-07 — Events are best-effort and rate-capped

**Evidence:** `emit_event_with_definition` enqueues to the store outbox when the store supports
event delivery, otherwise calls the sink, and on failure only increments
`flektor_runtime_event_delivery_failure_total`. `dispatch_event_deliveries` runs from the sweeper
every `worker.outboxSweepIntervalMs` (default 500 ms) with `worker.eventDispatchLimit` (default 64)
and awaits the sink once per event; an exhausted delivery is dead-lettered. With a sink configured,
undelivered events survive purge and stay in the global `deliveries` map; without one, cleanup
discards them. `emit_event` without a known definition loads the whole view to redact attributes;
43 of 52 call sites use that form. Workflow logs are discarded without a `LogSink`, and spans are
disabled by default (feature 22).

**Confidence:** verified. Event volume is inferred: `NodeStarted` and `NodeFinished` per node plus
workflow events gives at least 2n + 2 per execution.

**Impact:** A 20-node workflow at 167 requests per second produces about 7,000 events per second
against a default dispatch ceiling of about 128 per second. The outbox then grows without bound,
or events are discarded. Either way events are not a reliable record of what each node did.

**What exists instead:** `ExecutionTrace` is computed from the view and returned with the terminal
result (node status, attempts, timings; outputs by opt-in up to 256 KiB), so the host application
can persist it synchronously. The business audit capability `flektor.audit.append.v1` is explicit
and idempotent, but "Flektor 1.0 does not ship a durable business-audit adapter"
([feature 32](../features/32-append-only-business-audit.md)). `DecisionTracePort` exists and
is off by default; its content was not reviewed. None records node input today
([DBG-00](../RFC/RFC-DBG-00-execution-diagnosis.md) proposes failed-attempt input).

**Proposal:** Decide the audit contract for stateless Hosts: either a synchronous, fail-closed
per-execution record handed to a host port before the result is released, or event dispatch with
batching, backpressure, and a bounded outbox. Effort M–L. New port or changed delivery semantics
(feature 24).

### SP-08 — Process-wide scans

**Evidence:** `purge_execution` calls `retain` over the global `control_receipts`, `deliveries`,
and `claims` maps for each purged execution. `lease_event_deliveries` iterates every stored
delivery on each sweep. `has_active_root_consumers` scans every view.

**Confidence:** verified.

**Impact:** Cleanup cost per execution proportional to everything in flight, under global locks;
quadratic under load.

**Proposal:** Index by execution. Part of the SP-01 store work. Effort S within that work.

### SP-09 — Concurrency defaults and the adaptive controller

**Evidence:** `DEFAULT_WORKER_CONCURRENCY` is 1 (`engine/runtime/src/config.rs`); the registry
range is 1 to 4,096. It bounds in-flight deliveries, that is node activations, not executions.
`AdaptiveConcurrency::observe` is called from the commit path with commit latency and a conflict
flag, adjusts an internal value, and emits a gauge; the test
`adaptive_concurrency_observations_never_resize_worker_admission` states that it never resizes the
admission controller. Without an `adaptiveConcurrency` section the controller is disabled.

**Confidence:** verified.

**Impact:** A default managed Host executes one node activation at a time. Operators who enable
`adaptiveConcurrency` get a metric, not a control loop.

**Proposal:** See "Automatic adjustment" below. Choose a default concurrency for managed Hosts
derived from available parallelism. Effort S for the default (a behavior change to document).

### SP-10 — No per-dependency limit

**Evidence:** `ConnectorLimitPolicy::admit` in
[`sdk/rust/src/host/connector_limits.rs`](../../sdk/rust/src/host/connector_limits.rs) compares an
operation's requested configuration with `connectors.<id>.*` ceilings and rejects it; it limits
values, not concurrency. Real limits live in providers and are fixed at binding time: the SQL
provider's `PgPoolOptions` (default 8 connections, maximum 64, acquire timeout 5 s), the Redis
provider's in-flight semaphore (default 32, maximum 256) over a multiplexed connection, and a
pinned client pool in the HTTP provider.

**Confidence:** verified for SQL, Redis, and the limit policy; the HTTP pool was identified but its
settings were not read.

**Impact:** Raising worker concurrency past a pool size turns into acquire-timeout failures after
up to 5 s, each holding a worker slot. Replicas multiply pools against the same database.

**Proposal:** A Host-level bulkhead per dependency binding, sized no larger than its pool, with a
bounded wait and a stable retryable error. Effort M. Runtime configuration keys and an error code.

### SP-11 — Missing signals

**Evidence:** Existing metrics cover admission limit and saturation, lane wait, store load, commit
and transition time, CAS retries, batch size, and the adaptive gauge. Not found: job queue depth
and age for the in-memory queue, admission wait time, in-flight count per dependency, pool
acquisition wait, latency and error rate per dependency, event outbox depth for the stateless
store, result-reservation occupancy, and process memory.

**Confidence:** inferred from the metric calls read; the telemetry catalog was not enumerated.

**Impact:** Neither an in-process controller nor an external autoscaler has the inputs to act
safely.

**Proposal:** Add these as bounded, low-cardinality metrics. Coordinate with
[OPS-01](../RFC/RFC-OPS-01-operational-signals.md). Effort M. Telemetry catalog.

### SP-12 — Smaller per-request costs

**Evidence:** Each `run` issues two loopback HTTP requests and three UUIDs.
`spawn_terminal_result_monitor` takes a process-wide async mutex over the monitor `JoinSet`;
`dispatch_take_execution_result` takes a process-wide mutex over node-test sessions;
`ResultReservations::reserve` calls `notify_waiters` for every reservation. The pin set is planned
once more at start. `VolatileJobQueue::receive_batch` clones each job.

**Confidence:** verified; cost not measured.

**Impact:** Small individually. They matter once SP-01 to SP-05 are fixed.

**Proposal:** Revisit after the larger items with measurements. Effort S each.

## Concurrency and configuration

### What `worker.concurrency` controls

It is the limit of the worker's `AdmissionController`: the number of deliveries (node activations)
in flight in that process. Default 1, range 1 to 4,096, also settable with
`FLEKTOR_WORKER_CONCURRENCY` when the Host option is omitted. It is dynamic:
`Orchestrator::apply_runtime_config` calls `admission_controller.set_limit` on the running worker.
It does not bound executions; those are bounded indirectly by `sessions.maxResultSessions` (4,096)
for callers that wait for a result.

### Whether reloads reach the active worker

| Path | Reaches the running worker? | Condition |
| --- | --- | --- |
| Host Admin `ApplyConfig` and `RollbackConfig` | Yes | Admin plane enabled; applies through `apply_admin_config` to the active worker |
| `RuntimeConfigProvider` watch or poll | Yes | Only when the runtime was built with `applies = true`: an explicit engine configuration, an origin override, or an explicit worker concurrency (`sdk/rust/src/runtime/builder.rs`), and a provider is installed |
| Stateless `Flektor::create(scope)` | No provider reload | `applies` is false; Admin still works if enabled |

### Which keys can change, and when

From the generated table in [feature 21](../features/21-configuration-and-deployment.md) and the
registry test `runtime_config_change_classes_match_the_live_reload_contract`:

| Class | Keys |
| --- | --- |
| Dynamic, immediate | `worker.concurrency`, `adaptiveConcurrency`, `workflowCompilerCapacity`, `validatedDocumentCapacity`, `redactionPlanCapacity`, `casRetryPolicy.*`, `telemetry.spans.*` |
| Startup-only, after the active work drains | `worker.claimLeaseMs`, `worker.deliveryRetryDelayMs`, `worker.shutdownGraceMs`, `worker.idleReceiveWaitMs`, `worker.receiveBatchSize`, `worker.eventDispatchLimit`, `worker.outboxSweepIntervalMs`, `schedules.*`, `promises.*` |
| Startup-only, rolling replacement | `placement.*`, `limits`, `retention.*` (except archive), `blobOffload`, `decisionTrace`, several `server.*` timeouts |
| Startup-only, restart | `worker.ownerId`, `worker.labels`, `worker.capabilities`, `worker.scopes`, `visibility.*`, `recovery.*`, `retention.archive.*` |
| Startup-only, applied to new starts | `allowNodeTerminate`, `decisionBudget` |
| Startup-only, listed as immediate | `server.max*`, `sessions.maxResultSessions`, `sessions.maxControlReceipts`, `observability.*` |

### What `adaptiveConcurrency` does

- **Inputs:** commit latency and a conflict flag per commit. Nothing about queueing, CPU, or
  dependencies.
- **Logic:** a sliding window (default 64 samples, at least 8), 32 power-of-two latency buckets,
  a p95 estimate; decrease by one step when the conflict rate reaches 5% or p95 exceeds 1.25× the
  100 ms target; increase by one when p95 is below 0.8× the target with no conflicts; a cooldown of
  16 samples; bounds 1 to 64 by default.
- **Default state:** disabled when no section is configured; enabled when a section is present.
- **Output:** the `adaptive_concurrency` gauge and an `AdaptiveDecision` value.
- **Effect on admission:** none.

## Automatic adjustment: a prudent design (not implemented)

**Inside one process**

- **Inputs:** end-to-end p95, job queue age, admission wait, CPU saturation, and per dependency:
  latency, error rate, in-flight count, and pool acquisition wait.
- **Two levels:** one global admission limit, and one limit per dependency binding that never
  exceeds that binding's pool or in-flight ceiling.
- **Rule:** additive increase of one bounded step only when every signal has been healthy for a
  full window; multiplicative decrease (for example 25%) on latency or errors.
- **Stability:** hysteresis bands as today (0.8× and 1.25×), a cooldown measured in time as well as
  samples, and configured minimum and maximum.
- **Bursts:** a bounded queue with early, retryable rejection. A burst never raises concurrency.
- **Failures:** a breaker per dependency freezes increases and sheds that dependency's work;
  recovery probes at the minimum.
- **Rollback:** if signals are missing or the controller errs, return to the configured static
  limit and report it.
- **Reporting:** every change is a bounded metric and an entry in Host status with its reason.

**Across replicas**

- An external orchestrator scales replicas on queue age and CPU, not on dependency latency.
- A process never compensates for a saturated dependency by raising concurrency.
- Total pool size is replicas × per-replica pool; the per-dependency limit must be set with the
  replica count in mind, or coordinated through a shared limiter.
- Stateless replicas share nothing, so an execution lives and dies with its replica; a caller
  retry needs the idempotency key to avoid duplicate external effects
  ([DUR-01](../RFC/RFC-DUR-01-connector-effect-safety.md)).

## Effect of dependency latency, retries, and errors

Not measured; these follow from the code read.

- A slow dependency holds a worker slot for the operation's duration, so required concurrency is
  about request rate × nodes that call dependencies × their latency. It also multiplies result
  polling (SP-03).
- A pool smaller than worker concurrency converts to acquire waits of up to 5 s for SQL (SP-10).
- Flow-control rejections re-enqueue immediately on a stateless Host (SP-06).
- Node retry backoff on a stateless Host was not verified.
- Longer executions hold views and history longer, so resident memory rises with latency (SP-02).

## Correct behavior verified in source

- Validation and compilation are cached per workflow with single-flight; a repeated workflow is
  not revalidated or recompiled.
- Admission is bounded and resizable at run time; worker drain is deadline-bounded.
- Executions are serialized per execution by lanes, so one execution's transitions do not race.
- A failed workflow is returned as an outcome with its trace before stateless state is purged.
- Event and log failures never change a workflow's result.
- Provider limits (SQL pool, Redis in-flight) are real and bounded.

## Not established

- Throughput, latency distribution, CPU, and RSS of one process under concurrent load. This is the
  most important gap.
- Whether the store locks are the first bottleneck in practice, and at what rate.
- Commits and events per node for a representative workflow.
- Size of an `ExecutionView` for a realistic credit workflow.
- Sidecar invocation overhead per operator call, and which first-party operators run in-process.
- Node retry backoff and timer behavior on a stateless Host.
- HTTP provider pool settings; `DecisionTracePort` content and failure semantics.
- Behavior of the TypeScript SDK path, which adds the native bridge and a second runtime.

Data needed from the owner before sizing: cores and memory per replica, node count and input and
output sizes of the real workflow, latency and limits of the database, Redis, and APIs, burst
profile, and the latency objective.

## Measurement plan

Run before and after any change, on a recorded machine, following the
[measurement record convention](measurements/README.md):

1. A closed-loop and an open-loop load test through the public SDK against one managed Host, with
   a 10-, 20-, and 40-node workflow, worker concurrency 1, 16, 64, and 256, and client
   concurrency up to 512; record throughput, p50, p95, p99, CPU time, and RSS at start, peak, and
   two seconds after load stops.
2. The same with an operator that sleeps 5, 20, and 100 ms to stand in for a dependency.
3. The same with an event sink installed, recording produced, delivered, dead-lettered, and
   pending events.
4. A 30-minute soak at the target rate to detect retained growth.
5. An allocation profile of one execution, with the benchmark's polling loop replaced by a
   notification so it does not inflate the figures.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | RFC |
| --- | --- | --- | --- | --- | --- |
| P0 | Concurrent load baseline (measurement plan) | all | M | None | Extend PERF-00 |
| P0 | Stateless execution store without global locks, view clones, or retained history | SP-01, SP-02, SP-08 | L | Stateless timeline and replay behavior | New PERF RFC |
| P1 | Notification-based result delivery and queue | SP-03, SP-04 | M | None | Same RFC |
| P1 | Memoized definition digest and pin set | SP-05 | M | None if digests are unchanged | Same RFC, with EVO-00 |
| P1 | Production in-memory queue with backpressure and honored delays | SP-06 | M | Config key, error code | Same RFC |
| P1 | Audit contract for stateless Hosts | SP-07 | M–L | New port or delivery semantics | Separate RFC |
| P1 | Managed Host default concurrency | SP-09 | S | Default behavior | Same PERF RFC |
| P2 | Per-dependency bulkheads | SP-10 | M | Config keys, error code | Concurrency RFC |
| P2 | Controller signals | SP-11 | M | Telemetry catalog | With OPS-01 |
| P2 | Admission controller that acts | SP-09, SP-10, SP-11 | L | Config section semantics | Concurrency RFC |
| P3 | Per-request overheads | SP-12 | S each | None | After measurements |

## Open owner decisions

- Is the stateless Host a production profile? Today it is assembled from test fixtures.
- Must a stateless Host support timeline, journal, and replay export for a finished or running
  execution, or is the returned trace enough?
- For audit: is a lost event acceptable, or must an execution fail if its record cannot be
  written?
- Should the result of an execution be withheld until its audit record is accepted?
- What is the default worker concurrency of a managed Host?
- Is the in-process controller in scope for 1.0, or only the signals and static per-dependency
  limits?
