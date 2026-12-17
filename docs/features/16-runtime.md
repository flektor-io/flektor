# Runtime

<a id="resumen"></a>
## Summary

`flektor-runtime` coordinates lifecycle, admission, transitions, node execution, suspension,
queues, durable registry, retries, replay/restart, and telemetry. It owns coordination, not
document rules or infrastructure providers.

The stateless Host queue is bounded by `queue.capacity` (16,384 by default). New starts wait for
capacity for up to 250 ms and then return retryable `HOST_QUEUE_FULL`; transitions for executions
already running continue to wait for queue space. Workers wait on queue notifications instead of
polling, and in-memory scheduled jobs are delivered at their due time.

Timezone-aware durable schedules use the opt-in `schedules-tz` feature, which enables `chrono-tz`.
Without it, UTC aliases remain valid and any other timezone fails validation with the existing
typed schedule error. The Rust SDK `authoring` profile enables `schedules-tz`; DST gap/fold behavior is
covered by the feature-enabled tests in `engine/runtime/src/durable/schedule.rs` and
`engine/runtime/src/scheduling.rs`.

<a id="ciclo-de-vida-y-composición"></a>
## Lifecycle and composition

The runtime receives `EngineRuntimeConfig`, `RuntimePorts`, `ExecutionStore`, a registry, and
operators. The private facade provides `HostBuilder`, `HostConfig`, and `FlektorRuntime` for
composition. `local::Runner` is available for local use and can be configured with a registry,
cache, clock, ID generator, concurrency, ports, and planner options; `run` is async. The test kit is
behind the runtime/facade `testing` feature.

Host adapters are grouped by function in `AdapterBundle`: persistence, queues, observability,
other typed ports, connector packages, and resources. `PersistenceBundle` connects the execution
store and state store; `QueueBundle` connects the producer and consumer. The host installs these
families before validating admission, without moving execution semantics into the adapters.

The opt-in Rust component startup path verifies and starts locked native connector sidecars before
building the runtime, stages every verified factory before Host readiness, and registers the process
supervisor as a `ResourceLifecycle` for drain and shutdown. It does not change workflow replay or
install providers in the default SDK profile.

## Durable stream controls

Focused evidence includes the stream contract tests in `engine/host-api/src/ports/stream.rs`, the
coordinator slot test in `engine/runtime/src/engine/control/stream.rs`, the ArtifactStore adapter
replay/digest/idempotency tests in `engine/runtime/src/adapters/stream.rs`, and PostgreSQL blob-reference tests in
`infrastructure/storage/postgres/tests/postgres_blob_refs.rs`. The PostgreSQL adapter is the only durable execution backend.
The synthetic bounded-window workload is runnable with the `stream_runtime_benchmark` binary;
`scripts/README.md` documents its input parameters and measurement limitations.

`PostgresStorage::readiness_resource` returns a `ResourceLifecycle`. A Host using PostgreSQL
registers it with `HostBuilder::resource`; the first health check after each start verifies the
schema version and checksums, required role privileges, database capabilities, and restore
reconciliation barrier before readiness. Later checks ping the pool. This is explicit resource
registration and does not create a complete durable-production profile.

The PostgreSQL scheduling conformance also restarts with a due timer and an expired schedule lease:
the timer resumes from its persisted deadline, and the dispatcher reclaims the occurrence with a
new fencing token. Activation recovery runs when a newly connected dispatcher claims or recovers
expired activations.

After startup, an unhealthy required provider rejects only starts whose declared runtime ports depend
on that provider. Independent workflows remain admissible, and the host does not widen quotas when
a provider fails. The admission checks are in `engine/host-api/src/ports/runtime/port_set/` and the
runtime policy; focused tests cover dependent and independent starts and quota preservation.

```rust
use flektor_runtime::local::Runner;

let runner = Runner::new.with_concurrency(4);
assert!(std::mem::size_of_val(&runner) > 0);
```

The example can be compiled, but the crate is private and `Runner::run` requires a valid definition
and input. Without the SDK, it is not a supported external Host API.

`Flektor::create.await` uses volatile in-memory stores unless PostgreSQL durability is explicitly
configured. The managed session owns its private Host for its lifetime. Stateless mode retains an
execution's current view, timers, waits, and retries while the process is alive; a restart loses
active executions and does not support replay or recovery across processes. The only durable backend
is PostgreSQL, selected with `HostOptions.durability` and the opt-in `postgres` feature. Remote
PortBridge providers remain a separate explicit configuration with health and capability preflight.
The ephemeral scheduler keeps timers in memory and enqueues wake jobs when they expire; pending
timers are cancelled when the Host closes. Terminal results are delivered once with the execution
trace and then purged; if no client is subscribed, the result is discarded. The stateless store does
not retain transition events, so timeline pages, replay export, reset-to-point, and restart from a
boundary return `HISTORY_NOT_RETAINED`.

The in-memory scheduler indexes timers by schedule ID and execution, so execution cancellation
visits only that execution's timer bucket. The in-memory entity inbox keeps an active-command index
and outbox-to-entity indexes while retaining terminal commands and receipt history. A differential
test compares entity operations with the baseline implementation; scheduler coverage exercises
10,000 timers across two executions.

<a id="comportamiento"></a>
## Behavior

Engine admission creates or recovers an execution through keys and claims; the planner selects
ready nodes; the executor applies outcomes and retry policy; suspension emits wake/timer/event;
commit persists the delta and jobs; the worker/queue delivers work. The durable worker waits 10 ms
after an empty `receive_batch` instead of spinning and re-querying, to avoid saturating the writer.
The PostgreSQL job outbox uses database leases and fencing; accepted jobs in a lease batch are
updated with one set-based statement, while invalid and attempt-limited rows keep their quarantine
updates. Service-backed recovery tests require a running PostgreSQL service. The durable registry
resolves version/tag selectors before startup.
Runtime config can be loaded or reloaded from the private `RuntimeConfigProvider` seam with a
fingerprint and schema version. Its precedence is `Default < HostOptions < provider < runtime
profile < node policy`; Host values carry `ConfigOrigin`, while execution profile values retain
their profile/version provenance in `ExecutionPins`.
Deserializing a partial snapshot uses the same defaults as `EngineRuntimeConfig`; an omitted
`limits` section retains the enforced default.

### Node result cache and replay

The executor applies `policies.cache` after resolving node input and before invoking the operator.
A hit returns the validated cached output, records `source: "cache"` and cache metadata in the
attempt journal, and exposes `@node.<id>.cache` to later nodes. Replay and restart consume that
journaled attempt without accessing the cache provider. Misses run the operator and store successful
schema-valid results when the TTL and store conditions permit. Secret-scoped outputs are skipped.

The managed stateless SDK installs a process-local volatile provider unless a cache provider is
configured. Redis is required for reuse across processes. `HostOptions.nodeCachePolicy: "off"`
temporarily disables the behavior for compatibility. Default cache writes run in the background so
they do not delay node completion; when `onError: "fail"` or `singleFlight: true` is selected, the
write is awaited so failures or coalesced callers can receive the correct result. Best-effort
background write failures emit a bounded cache metric and a sanitized warning; the already journaled
attempt retains its lookup result.

The Host applies a reload through the same `RuntimeConfigApplier` used by administrative commands.
Failed reapplication records `APPLY_FAILED`, key paths, and a separate counter without changing the
applied revision or storing rejected values. The manager retains up to eight applied revisions in
memory for `RollbackConfig`; remote `ApplyConfig` and `RollbackConfig` are available through the
authenticated admin plane, CLI, and the Rust and TypeScript SDKs.

### Application expression functions and replay

The runtime resolves asynchronous `$call` functions in batches outside the persistence lane, then
reruns the expression with successful calls memoized. Initial preconditions and readiness predicates
use the same resolver path. Durable results are stored as `expressionFunctionResults` on the
`WorkflowStarted`, `NodeStarted`, or `NodeFinished` journal entry that consumed them. Results that a
running node resolves while it computes its input are appended as a separate
`expression_function_results_recorded` entry after that node's `NodeStarted` entry, so the journal
stays append-only; repeating the same results is a no-op and different results for the same start
are an execution conflict. Recovery answers from those entries and never invokes the current Host
implementation; a replay that needs an unrecorded call fails as a divergence. Older events deserialize a missing result array as empty, and
new entries omit empty arrays. Stateless results are not journaled.

Source and focused coverage: `engine/runtime/src/adapters/remote/expression_functions.rs`,
`engine/runtime/src/engine/lifecycle/start/receipt.rs`,
`engine/runtime/src/engine/completion/policy.rs`,
`engine/runtime/src/engine/execution/node/wake.rs`,
`engine/runtime/src/engine/execution/node/tests.rs`, and
`sdk/typescript/packages/sdk/src/__tests__/application-functions.conformance.test.ts`.

### Workflow circuit breaker and replay

An optional `workflow.policies.circuitBreaker` protects a workflow version across Hosts. The
reference state machine has `closed`, `recovering`, and `open` states: closed executions count
failures, recovery executions count successes while admitting all traffic, and an expired open
state begins recovery. Counter thresholds are strict-greater-than and counter TTLs refresh on each
increment. A manual open state without an expiry remains open until an operator changes it.

The runtime journals the admission decision before scheduling entry nodes. Replay consumes that
decision and does not query the breaker store. Terminal outcomes are recorded asynchronously after
the execution transition, so store latency does not delay the terminal callback. `failureWhen`
classifies the lifecycle outcome and response output. An open admission returns
`FLEKTOR.WORKFLOW.CIRCUIT_OPEN`, or completes with the configured output and `short_circuited`
status. Synchronous `WORKFLOW_CALL` preserves the stable open error code for existing failure
edges.

`InMemoryWorkflowCircuitBreakerStore` supports a single Host. The opt-in Redis provider shares
state through atomic Lua scripts on standalone Redis or Redis Cluster and uses Redis server time;
this workflow breaker does not require PostgreSQL. The existing node-level circuit breaker and its
storage behavior are unchanged. Host control methods emit a runtime event containing the supplied
principal for every mutation, and reject the mutation when no event sink is configured. Sources:
`engine/runtime/src/workflow_circuit_breaker.rs`,
`infrastructure/control/redis/src/workflow_circuit_breaker.rs`, and
`hosting/src/host/product/circuit_breaker.rs`.

The Rust SDK exposes these operations through `Flektor::workflow_circuit_breaker()`; the TypeScript
managed session exposes `session.circuitBreakers`. Both scope controls to the session's organization,
project, and environment, then select a workflow ID, version, and optional key. `get` reads the
snapshot. `enable`, `partially_enable`, `disable`, `reset_failures`, and `reset_successes` require a
principal. If the Host has no runtime event sink, it rejects a mutation before changing breaker
state. Remote sessions do not expose this control endpoint.

### Workflow version lifecycle

`DurableWorkflowRegistry` resolves exact, `latest`, and tag selectors when a new execution starts.
Each SDK exposes latest through `WorkflowRef.latest` or a reference with no version or tag; the
request omits both selector fields. The registry then stores the selected version and definition
digest in its execution pins. Host Admin promotion
moves a tag with a compare-and-set revision and retains the latest 100 history entries per tag.
Disabling a version rejects new exact, tag, and `latest` starts with `WORKFLOW_VERSION_DISABLED`;
it does not change existing executions or their recovery. Promotion validates against the live Host
catalog and requires a definition at least `Validated`. PostgreSQL stores tags, history, and disabled
state through the workflow-registry migration; the in-memory registry loses this state on
process restart. A remote `ExecutionStore` must implement the `registerWorkflow`, `lookupWorkflow`,
`lookupWorkflowForStart`, `updateWorkflowTag`, `setWorkflowVersionDisabled`,
`workflowTagHistory`, and `listWorkflowVersions` PortBridge operations to provide the same durable
behavior. Missing lifecycle operations return an error; starts never bypass the disabled-version
check. A registry-only adapter may delegate start lookup to `lookupWorkflow`; an adapter that
supports tag or disabled-state mutations must implement the lifecycle-aware start lookup too.
Evidence is in `engine/host-api/src/domain/workflow/registry/state.rs`,
`engine/runtime/src/workflow_registry.rs`, `engine/runtime/src/adapters/remote/execution.rs`, and the
typed adapter contracts in `sdk/typescript/packages/contracts/src/execution.ts`, plus the PostgreSQL
and PortBridge registry tests.

Shutdown, cancellation, fences, CAS, and backpressure are preserved across async boundaries.
`testing` does not turn mocks or the local runner into a distributed deployment guarantee.

### Execution dependency pins

`ExecutionPinPlanner` in `engine/runtime/src/engine/wiring.rs` records native operators with an
explicit `native` origin and no synthetic package identity. `OperatorRegistry` can retain validated
package metadata from a verified registration; the planner copies its real version, lane, artifact
and descriptor digests, target, protocol, permissions hash, and provenance into durable package and
operator pins. A native operator's execution identity covers its kind, schema version, requirements,
capabilities, and config/output schema digests; labels, descriptions, categories, icons, and graph
rules do not affect it. Before a worker executes a delivery, the runtime recomputes the pin set and
compares it with the saved pins.

Equal pins continue unchanged. A schema change is compatible only when the live schemas accept every
value accepted by the saved schemas. The runtime updates compatible pins in the same transition and
records `pins.refreshed` with the old and new digests. This check uses a conservative structural
comparison: unsupported or uncertain schema differences are incompatible, and schemas are not
recompiled for each delivery. The saved schema shapes and requirements let the runtime make this
comparison after restart.

The worker validates pins before executing a delivery. A missing or changed pin returns the stable
`PINNED_DEPENDENCY_UNAVAILABLE` or `PINNED_DEPENDENCY_MISMATCH` error, pauses the execution, and
allows the delivery to be acknowledged without resolving a replacement from the live registry. A
semantic mismatch includes the operator kind and pinned/live versions in the error details.
An operator can resolve that pause with `ControlService.RepinExecution` or
`flektorctl execution repin`. The request requires the `execution.repin` permission, an expected
revision, and a command ID. The Host recomputes pins from its live registry and commits them with the
control receipt atomically; the execution remains paused until a separate resume command is issued.
The verified component activation path composes installed packages into the Host registry with their
verified package metadata. The planner records package version, artifact and descriptor digests,
target, permissions, and provenance. A package version change with the same operator identity is
compatible; a changed operator identity pauses the execution and requires a re-pin or restoration of
the earlier package. The activation and pin paths are covered by
`sdk/rust/src/client/builder.rs`, `hosting/src/host/builder/materialize.rs`, and
`engine/runtime/src/engine/wiring/tests/package_pins.rs`.

### Worker deployment selection

When a deployment registry is installed, the start path selects a build from the rollout policy and
stores the decision in the same initial `ExecutionView` as the other pins. This affects new starts;
an execution already in the store keeps its build across retries and policy updates. If workers for
the selected build are temporarily unavailable, delivery stays pending and retries with the typed
`NO_COMPATIBLE_BUILD` reason; the runtime does not substitute another build. Evidence includes
`deduplicated_start_returns_its_original_pinned_deployment_after_reselection` in
`engine/runtime/src/engine/wiring/tests.rs` and
`process_delivery_observes_placement_and_retries_incompatible_workers` in
`engine/runtime/src/worker/loop/tests.rs`.

Build `draining` is not a worker-stream drain: it removes that build from new placement while its
already assigned leases may complete, cancel, or expire. A replacement is accepted only for the
immutable build identity advertised at registration, including contract digest, capabilities,
workflow manifests, and protocol range. If no exact worker is available, delivery remains pending
with `NO_COMPATIBLE_BUILD`; the runtime does not switch the pinned build. The operator can roll
back by moving the rollout policy to a ready build with compare-and-set. This changes later starts;
replay keeps the saved pins and active executions require the separate migration flow.

### Reversible Host admission and drain

`AdmissionGate` in `engine/runtime/src/policy/admission_gate.rs` tracks pause state for the Host, a
tenant scope, or a workflow. It uses a bounded ledger of 256 selectors and a monotonic revision. The
engine checks the gate before creating a new execution, including trigger admission; recovery,
retries of existing executions, and already queued work bypass it. A rejected start returns the
retryable `HOST_ADMISSION_PAUSED` error without creating execution state. Pausing closes starts while
leaving the worker loop available to finish queued work. An optional maximum duration expires the
pause on the next gate operation or status read.

Rust `FlektorRuntime` exposes local `pause_admission`, `resume_admission`, `admission_state`, and
`drain` methods. Mutations require a started Host with current engine membership. `drain` closes
admission, quiesces resources, waits for in-flight work until its deadline, and then cancels the
worker if needed. The worker completes its shutdown cleanup, releases active claims on forced abort,
and terminates its membership before Host resources close. A completed drain is irreversible.
Admission state is volatile by default. A Host can install `HostAdminStorePort` through
`HostAdminStoreConnectorKey` to load and compare-and-set an `AdmissionSnapshot`; the next Host
instance restores that snapshot. The PostgreSQL storage package does not currently implement this port, so selecting PostgreSQL
does not by itself make an admission pause survive Host recreation. A consumer can provide an explicit
`HostAdminStorePort`; it remains independent from execution storage. The serialized snapshot is a compatibility contract; see feature 24 for its versioning
guidance.

The gate changes no execution status, journal, pins, or domain events. A paused Host is not ready and
reports `admission_paused`; Host-level pause also reports `maintenance`. Liveness remains healthy
through a drain and fails after shutdown. Focused evidence is in
`engine/runtime/src/policy/admission_gate.rs`,
`engine/host-api/src/ports/admin.rs`,
`engine/runtime/src/policy/admission_gate/tests.rs::a_durable_pause_is_restored_by_a_new_gate`,
`engine/runtime/src/worker/loop/tests.rs::paused_gate_keeps_the_worker_loop_consuming_inflight_work`,
`engine/runtime/src/worker/loop/tests/concurrency.rs::forced_worker_shutdown_releases_claims_after_aborting_in_flight_work`,
`hosting/src/host/tests.rs::runtime_serves_durably_and_shuts_down_through_the_public_lifecycle`,
`hosting/src/host/tests/lifecycle.rs::ready_replacement_recovers_work_before_the_old_host_terminates`,
and `hosting/src/host/tests/lifecycle.rs::durable_gate_stays_paused_after_runtime_recreation_with_admin_authority`.

The Host lifecycle uses the `ChangeClass` policy from `engine/host-api/src/domain/runtime/change_class.rs`:
`Immediate` is reserved for bounded capacity and observability; semantic changes apply to new
starts; resource release waits for drain; endpoints, listeners, adapters, and stores roll; worker
identity and scopes require restart. The runtime configuration registry assigns every exported key
a required class in [configuration and deployment](21-configuration-and-deployment.md). Process-scoped
cache and CAS entries are shared by Hosts in one process. Applying one of these keys through a Host
changes the singleton used by every Host in that process; Host status reports the process-scoped
paths.

<a id="execution-view-output-retention"></a>
## Execution view ownership and output retention

The execution view shares its immutable `event`, `context`, `config`, and completed node `output`
maps between snapshots. Their serialized JSON is unchanged. A Code execution keeps its common
command and notification journal in the typed `workflowExtensionState` field; each committed
transition appends only new journal entries. Its opaque bytes are base64 in persisted JSON. Source:
`engine/host-api/src/domain/state/snapshot/durable.rs`, `engine/host-api/src/domain/extension.rs`, and
`engine/runtime/src/engine/execution/node/run.rs`.

PERF-09 measured a 20-node linear execution view with 1 KiB and 64 KiB output payloads. At
completion, 19 of its 20 outputs (95%) have no future node consumer; the final output supplies the
workflow response. Outputs remain available until execution completion because `execution get` and
the trace expose them while a workflow is still running. The owner decided on 2026-11-29 to release
an output after its last consumer when output capture is off. This is a pending follow-up; current
behavior still retains the outputs and the change requires a design and validation.
The measurement and its limits are recorded in the
[PERF-09 after session](../analysis/measurements/2026-11-24-perf-09-payload-ownership-after.md).

## Lock acquisition order

The runtime lock inventory below records the protected state and the only nested acquisition path.
Synchronous locks are always released before an `.await`; the two async critical sections that span
I/O are intentional and serialize operations that would otherwise race.

| Owner and lock | Protected state | Acquisition and await behavior |
| --- | --- | --- |
| `engine/sharded_map.rs`: one `sync::Mutex` per shard | Active claims, cancellation registrations, and lane entries | A key operation holds only its hashed shard. `drain_all` and `len` visit shards in vector order and release each before taking the next. No operation holds two shards or awaits while a shard is locked. The normal build uses `std`; the Loom harness substitutes Loom primitives. |
| `engine/wiring.rs`: `engine_membership_start` (`tokio::sync::Mutex`) | Single-flight engine recovery, registration, and activation | Held across the membership port's `recover_stale`, `register`, and optional `activate` awaits so startup is single-flight. While held, startup briefly acquires `engine_membership_lease` to store the active lease: the sole lock order is `start → lease`. |
| `engine/wiring.rs`: `engine_membership_lease` and `engine_drain_started` (`tokio::sync::Mutex`) | Current engine lease and the local start time of draining | Lease guards only clone or replace a lease; they are released before port calls. Drain timing is read or written separately. Neither lock nests with the other. |
| `policy/admission_gate.rs`: `ledger` (`std::sync::Mutex`), `active_starts` (`AtomicUsize`), and `starts_changed` (`Notify`) | Bounded pause selectors, monotonic revision, and admitted start count | The ledger lock serializes gate checks with pause/resume; the active-start increment occurs under that same lock. No ledger guard crosses an await. Permit drop decrements the counter and notifies drain waiters. |
| `tools.rs`: `install_lock` (`tokio::sync::Mutex`) | Installation of tool files sharing a digest | Held across asynchronous filesystem reads, writes, flush, and rename to prevent concurrent installs from exposing partial files. No other runtime lock is acquired inside this section. |
| `runtime_config.rs`: `state` (`tokio::sync::RwLock`) | Current snapshot, resolved config, and reload status | Read for snapshots/config/status. Provider loading happens before a write guard is acquired. Write sections update memory and publish to the watch channel without awaiting. |
| `source_ingress.rs`: `cache` (`std::sync::RwLock`), `partitions` and `completed` (`std::sync::Mutex`) | Cached source bindings, per-partition lock handles, and completed ingress identities | Cache and registry guards cover map operations only. The partition registry guard is dropped before awaiting its per-partition Tokio mutex. No synchronous guard crosses an await, and registry/cache locks are not nested. |
| `durable/router.rs`: `definitions` and `execution_redaction_plans` (`std::sync::RwLock`) | Workflow definitions and per-execution redaction plans | Guards cover cache lookup/update only and are released before storage, handler, or blob-port awaits. The maps are independent and are not acquired together. |
| `policy/admission.rs`: `state` (`std::sync::Mutex`) | Resizable-admission counters | Each guard updates or reads one bounded state value and is released synchronously; no path awaits while holding it. The admission limit, emergency brake, and released-permit count are atomic values. |
| `circuit_breaker.rs`: `states` (`std::sync::Mutex`) | In-memory circuit state by key | Serializes map reads and updates; each operation releases the guard before returning and does not await. |
| `entity/in_memory.rs`: `states`, `outbox_index`, and `outbox_entities`; registry `cache` maps (`std::sync::Mutex`) | Volatile entity state, active-command IDs, outbox lookup indexes, and registry caches | Entity mutations acquire `states → outbox_index → outbox_entities` when they must update multiple maps. Guards are released before awaits; registry locks are independent. |
| `in_memory_scheduler.rs`: `pending` (`std::sync::Mutex<Timers>`) | Timers indexed by schedule ID and execution | Schedule and fire update both indexes under the same lock. Execution cancellation removes only its indexed IDs, then signals their tasks after releasing the lock. |
| `telemetry/sampling.rs`: per-shard `std::sync::Mutex` | Sampling cache entries | A sample touches one shard at a time; guards cover cache access only and never cross an await. |
| `engine/commit.rs`: `CAS_RETRY_POLICY` (`OnceLock<std::sync::RwLock<_>>`) | Process-wide CAS retry policy | Synchronous policy reads/updates only; no other lock is nested and no await occurs. |
| `engine/redaction.rs`: `REDACTION_PLANS` (`OnceLock<std::sync::Mutex<_>>`) | Bounded compiled redaction-plan cache | Synchronous cache lookup/insertion only; no await or nested lock. |
| `worker/batching_model.rs`: `batch_sizes`, `jobs`, and `revoked` (`std::sync::Mutex`) | Model counters and test consumer queue/revocation observations | Guards cover only counter or queue mutations and are released before asynchronous consumer operations. |
| `local/fault_injection.rs`: `armed` (`std::sync::Mutex`, testing support) | Remaining test fault barriers and their actions | The map is updated under a short synchronous guard, which is explicitly dropped before a barrier parks or returns an error. It is not used by normal production configuration. |

The other mutexes in runtime unit-test modules and `local/volatile/` protect process-local port
state used by tests and stateless protocol Hosts, not durable coordination. The stateless execution
view map uses 64 lookup shards and one mutation mutex per execution; auxiliary claims, receipts,
deliveries, flow-control releases, and restart links are grouped by execution for bounded purge.
Unit-test configuration retains the fixture event log. Other volatile state includes
`VolatileClock.now`, `VolatileJobQueue.jobs`, `VolatileExecutionStore` maps (`events`,
`deliveries`, `claims`, `restart_links`, `capabilities`, `event_ingress`, `source_bindings`,
`workflow_registry`, `entity_registry`, `idempotency`, `control_receipts`, `flow_control_releases`,
`fault_injector`, and `injected_load_failures`), `VolatileBlobStore.blobs`,
`VolatileEventBus.waits`, `VolatilePromiseStore.promises`/`composition`/`awakeable_escrow`,
`VolatileHumanTaskStore.tasks`, `VolatileLockPort.locks`, `VolatileStateStore.entries`, and
`VolatileCache.values`. Test-only fakes in
`durable/router.rs` (`record`, `closed_children`, `scheduled`, `completion_status`, `migrations`),
`durable/schedule.rs` (`reservations`, `starts`), `source_ingress.rs` (request/seen/sequence/batch/
command records), `tools.rs` (fake blob values and counters), `entity/invoke.rs`, `engine/events.rs`,
and `execute/panic.rs` protect their corresponding fixtures and recorders. Their guards cover
synchronous snapshots or mutations and are released before async port calls; they do not impose a
runtime lock order. The runtime's production lock behavior is exercised by the multi-threaded lane
and cancellation-registration tests; the `sync` and sharded-map interleavings are modeled by
`./scripts/check.sh loom`.

## Durable execution migrations

`PlanMigration` resolves the exact registered target and computes pins from the live Host registry.
It reports missing target operators, inconsistent verified package metadata, or missing and invalid
asset pins as blockers with stable codes. The plan digest binds the target pins and the pin digests
before and after migration, so an operator or package change between planning and apply makes the
plan stale.

`ApplyMigration` rebuilds the plan, checks its expiry, execution revision, target, and digest, then
commits the migrated definition and target pins with the migration receipt in one state-migration
transaction. The receipt includes `pinDigestBefore` and `pinDigestAfter`. The execution retains its
protocol, runtime profile, and deployment bindings. Embedded-host migration tests cover the
transition; see the [engine upgrade runbook](../operations/engine-upgrades.md) for planning, applying,
receipt recovery, and worker rollout steps.

<a id="código-fuente-y-tests-relacionados"></a>
## Source code and related tests

- `engine/runtime/src/{engine,execute,kernel,local,worker,queue,durable,in_memory_scheduler}.rs`.
- `engine/runtime/src/execute/cache_policy.rs` (node result cache),
  `engine/runtime/src/local/volatile/cache.rs` (process-local TTL provider).
- `engine/runtime/src/{workflow_registry,event_ingress,restart,runtime_config}.rs`.
- `engine/runtime/src/adapters/remote/execution.rs` (remote workflow-registry operations).
- `sdk/typescript/packages/runtime/src/rust-port-adapters.ts` (typed PortBridge dispatch).
- `hosting/src/host/{builder,config,product}.rs`.
- `hosting/src/host/{persistence,queue,observability}.rs`.
- `sdk/rust/src/test_session.rs` (engine-backed volatile session for SDK workflow tests).
- `sdk/rust/src/runtime/internal.rs`.

## Archive export configuration

The exporter enforces global and per-scope concurrency, per-scope rate, total bytes, and retention
delay. It requires an injected `AuthorizationPort` and checks `WorkflowRead` for the execution
scope using the principal carried by `NodeContext`. Pending graph-node activations are filtered by
the execution id in their correlation id; unlinked activations still block exports globally.
PostgreSQL-backed archive claims and the S3-compatible exporter pass service tests. The
local export integration test covers the manifest digest, retry, and live visibility in
`hosting/tests/local_archive.rs`.
