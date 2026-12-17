# PERF-15 WP2 Worker Permit Release Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An activation releases its executor permit while it awaits a capability that declares
`awaitsExternal`, so worker slots bound CPU work instead of external latency.

**Architecture:** The worker loop wraps each delivery's admission permit in a `DeliverySlot` and
attaches it to the activation's `NodeContext` through a domain trait, `ExecutorSlot`.
`engine/adapters` wraps the connector's capability invoker in a per-invocation decorator that
releases the slot around calls to capabilities declaring `awaitsExternal`. The executor calls
`ensure_held` after every operator run, so commit and completion always hold a permit. A new
`worker.maxInFlightActivations` bounds admitted activations, suspended ones included.

**Tech Stack:** Rust 1.95 (workspace MSRV), Tokio, `async-trait`, serde, Loom; Python contract
generators under `scripts/internal/`.

**Spec:** [RFC-PERF-15 WP2](../../RFC/RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md)

## Global Constraints

- `worker.concurrency` bounds activations running on the executor; `worker.maxInFlightActivations`
  bounds all admitted activations. Managed default of the new key: `worker.concurrency × 8`.
- `CapabilityDescriptor` gains `awaitsExternal: bool`, default `false`, serialized only when `true`.
- `awaitsExternal` is excluded from the capability `digest` (`CAPABILITY_DESCRIPTOR_KEYS` in
  `scripts/internal/generate_contract_bundle.py` is unchanged), so no existing digest changes.
- `awaitsExternal` is excluded from operator execution identity and replay.
- Resumed activations take priority over new deliveries; resumption ignores the emergency brake and
  is not abandoned on cancellation (the RFC states this; see Task 1).
- The claim lease, renewals, cancellation token, and fencing are unchanged.
- Repository rules: `use` imports at module top, no inline `crate::`/`super::` paths, AAA tests,
  English docs and messages, no new `unsafe`, no dependency added.

## Review Focus

1. **Operator timeout or cancellation drops the call future while the slot is released.** The
   decorator never reacquires; the executor's `ensure_held` must. Test in Task 6:
   `timed_out_capability_call_reacquires_before_commit`.
2. **One activation makes concurrent capability calls.** The permit is released when the first call
   starts and reacquired once when the last call ends. Test in Task 3:
   `nested_suspensions_release_once_and_reacquire_once`.
3. **Shutdown drain with a suspended activation.** The activation reacquires, finishes, and the
   drain completes. Test in Task 6: `drain_completes_with_a_suspended_activation`.
4. **Emergency brake while activations are suspended.** Resumption still succeeds; new deliveries
   stop. Test in Task 2: `resume_acquire_ignores_emergency_brake`.
5. **Capability without a descriptor** (unknown name, external provider returning `None`). The
   permit is held. Test in Task 5: `capability_without_descriptor_keeps_the_slot`.

---

### Task 1: Align the RFC with the cancellation and timeout rules

**Files:**
- Modify: `docs/RFC/RFC-PERF-15-io-aware-admission-and-execution-fair-scheduling.md` (WP2
  "Mechanism" bullets)

- [ ] **Step 1: Replace the reacquisition bullet** with: reacquisition takes priority over new
  deliveries, ignores the emergency brake, and is not abandoned on cancellation, so cancellation
  handling also runs with a permit; the wait is bounded because suspended activations hold no lane.
  If an operator timeout or cancellation drops a call while the permit is released, the executor
  reacquires it before commit (`ensure_held`).
- [ ] **Step 2:** Run `./scripts/check.sh docs`. Expected: passed.
- [ ] **Step 3: Commit** `docs(rfc): define PERF-15 WP2 reacquisition on cancellation and timeout`.

### Task 2: Priority resume in `AdmissionController`

**Files:**
- Modify: `engine/runtime/src/policy/admission.rs`
- Test: `engine/runtime/src/policy/admission.rs` (`mod admission_tests`)

**Interfaces:**
- Produces: `pub async fn acquire_resume(self: &Arc<Self>) -> AdmissionPermit` — pushes its ticket
  to the **front** of `waiting`, ignores `brake` and cancellation, waits only for `active < limit`.
  It never returns `None`.

- [ ] **Step 1: Write the failing tests**
  - `resume_acquire_takes_priority_over_waiting_tickets`: limit 1, one permit held, one normal
    `acquire` waiting, then `acquire_resume` waiting; drop the held permit; assert the resume
    completes first and the normal acquire is still pending.
  - `resume_acquire_ignores_emergency_brake`: limit 1, `emergency_brake()`; assert
    `acquire_resume()` returns a permit and `permits_in_use() == 1`.
- [ ] **Step 2:** `cargo test -p flektor-runtime --lib admission_tests` — the two new tests fail to
  compile.
- [ ] **Step 3: Implement `acquire_resume`** with the existing `try_admit` and `notify` loop; the
  ticket is inserted with `push_front`.
- [ ] **Step 4:** Rerun Step 2. Expected: all `admission_tests` pass.
- [ ] **Step 5: Commit** `feat(runtime): add priority resume acquisition to worker admission`.

### Task 3: `ExecutorSlot` in the domain and `DeliverySlot` in the runtime

**Files:**
- Create: `engine/domain/src/context/executor_slot.rs`
- Modify: `engine/domain/src/context/mod.rs`, `engine/domain/src/context/node.rs` (field and every
  constructor: `new`, `with_execution`, and the constructors near lines 115 and 124)
- Create: `engine/runtime/src/worker/slot.rs`; modify `engine/runtime/src/worker/mod.rs`
- Modify: `engine/ports/src/telemetry/metrics.rs`, `engine/ports/src/telemetry/catalog.rs`

**Interfaces:**
- Produces (domain, std only, no new dependency):
  ```rust
  pub trait ExecutorSlot: Send + Sync {
      fn suspend(&self);
      fn resume(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
      fn ensure_held(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
  }
  ```
  `NodeContext` gains `pub executor_slot: Option<Arc<dyn ExecutorSlot>>`, `None` in `new()`, copied
  by every derived constructor.
- Produces (runtime): `pub(crate) struct DeliverySlot` with
  `pub(crate) fn new(controller: Arc<AdmissionController>, permit: AdmissionPermit) -> Arc<Self>`.
  State: an outstanding-suspension counter and `Option<AdmissionPermit>` under one `Mutex` from
  `engine/runtime/src/sync.rs`. `suspend` increments; on 0→1 it drops the permit. `resume`
  decrements; on 1→0 it awaits `controller.acquire_resume()` and stores the permit. `ensure_held`
  sets the counter to 0 and reacquires if no permit is held.
- Produces (ports): `Metrics::worker_suspended(value: usize)` (gauge
  `flektor_worker_suspended_activations`) and `Metrics::worker_resume_wait(seconds: f64)`
  (histogram `flektor_worker_resume_wait_seconds`), both registered in the telemetry catalog.

- [ ] **Step 1: Write the failing tests** in `engine/runtime/src/worker/slot.rs`:
  - `suspend_releases_and_resume_reacquires_the_permit`: controller limit 1;
    `permits_in_use()` is 1, then 0 after `suspend`, then 1 after `resume().await`.
  - `nested_suspensions_release_once_and_reacquire_once`: two `suspend` calls, one `resume`;
    `permits_in_use() == 0`; second `resume`; `permits_in_use() == 1`.
  - `ensure_held_reacquires_after_a_dropped_resume`: `suspend`, then `ensure_held().await` with no
    `resume`; `permits_in_use() == 1`.
  - In `engine/domain/src/context/node.rs` tests: `derived_contexts_keep_the_executor_slot`.
- [ ] **Step 2:** `cargo test -p flektor-runtime --lib worker::slot` and
  `cargo test -p flektor-domain --lib derived_contexts_keep_the_executor_slot` fail to compile.
- [ ] **Step 3: Implement** the trait, the field, `DeliverySlot`, and the two metrics.
- [ ] **Step 4: Add the Loom model** `loom_delivery_slot_counter_never_holds_two_permits` in
  `slot.rs` under `#[cfg(loom)]`, over the synchronous counter transitions with two threads
  suspending and one resuming.
- [ ] **Step 5:** Rerun Step 2 and `./scripts/check.sh loom`. Expected: passed.
- [ ] **Step 6: Commit** `feat(runtime): attach a releasable executor slot to node contexts`.

### Task 4: `awaitsExternal` on `CapabilityDescriptor`

**Files:**
- Modify: `plugins/api/src/api/neutral/capability.rs` (field after `egress`, with
  `#[serde(default, skip_serializing_if = "is_false")]` and a rustdoc saying it is separate from
  `egress` and does not change call behavior)
- Modify: every `CapabilityDescriptor { .. }` literal found by
  `rg -n "CapabilityDescriptor \{" -g '*.rs'` (add `awaits_external: false`)
- Modify: `contracts/1.0.0/schemas/capability-descriptors.schema.json` (optional boolean property)
- Modify: `contracts/1.0.0/capability-descriptors.json` (`"awaitsExternal": true` on
  `flektor.http.request.v1` and `flektor.http.graphql.v1` only; digests unchanged)
- Regenerate: `./scripts/sync_generated.sh --write-baseline`, then the public API baseline under
  `api/public-api/` with the `api` suite's update command
- Docs: `docs/features/17-plugins.md` (field meaning and default), `docs/features/18-05-http.md`
  (HTTP capabilities declare it)

**Interfaces:**
- Produces: `pub awaits_external: bool` on `CapabilityDescriptor`.

- [ ] **Step 1: Write the failing tests** in `plugins/api/src/api/neutral/tests.rs`:
  - `awaits_external_defaults_to_false_and_is_omitted_when_false`: deserialize a descriptor without
    the key; assert `false`; serialize; assert the JSON has no `awaitsExternal` key.
  - `catalog_declares_awaits_external_only_for_http`: load the catalog (same `include_str!` as line
    616); assert the set of names with `awaits_external` is exactly the two HTTP capabilities.
- [ ] **Step 2:** `cargo test -p flektor-plugin-api --lib awaits_external` fails.
- [ ] **Step 3: Implement** the field, schema, and catalog entries.
- [ ] **Step 4:** Rerun Step 2, then `./scripts/check.sh contracts` and `./scripts/check.sh api`.
  Expected: Rust and contract steps pass; the known TypeScript `check:file-size` failure on
  `sdk/typescript/packages/authoring/src/harness.ts` is pre-existing and reported, not fixed here.
- [ ] **Step 5: Commit** `feat(plugins): declare capabilities that await external work`.

### Task 5: Slot-releasing capability decorator in `engine/adapters`

**Files:**
- Create: `engine/adapters/src/plugin/slot_release.rs`; modify `engine/adapters/src/plugin/mod.rs`
- Modify: `engine/adapters/src/plugin/connector.rs` near line 1071 (wrap `capabilities` when
  `context.executor_slot` is `Some`)

**Interfaces:**
- Consumes: `ExecutorSlot` (Task 3), `CapabilityDescriptor::awaits_external` (Task 4).
- Produces: `pub(crate) struct SlotReleasingCapabilities { inner: Arc<dyn CapabilityInvoker>,
  slot: Arc<dyn ExecutorSlot> }` implementing `CapabilityInvoker`. `invoke`, `invoke_with_context`,
  and `invoke_required` call `slot.suspend()` before and `slot.resume().await` after the inner call,
  only when `inner.capability_descriptor(name)` is `Some` with `awaits_external`. All other methods
  delegate.

- [ ] **Step 1: Write the failing tests** in `slot_release.rs` with a recording fake slot and a
  fake invoker whose descriptor is configurable:
  - `awaiting_capability_releases_the_slot_during_the_call`: the fake invoker observes the slot as
    suspended inside `invoke`; after return the slot records one suspend and one resume.
  - `compute_capability_keeps_the_slot`: `awaits_external: false`; zero suspends.
  - `capability_without_descriptor_keeps_the_slot`: descriptor `None`; zero suspends.
  - `failed_call_still_resumes_the_slot`: inner returns `Err`; one suspend, one resume, and the
    error is returned unchanged.
- [ ] **Step 2:** `cargo test -p flektor-adapters --lib slot_release` fails.
- [ ] **Step 3: Implement** the decorator and the wrap in `connector.rs`.
- [ ] **Step 4:** Rerun Step 2. Expected: passed.
- [ ] **Step 5: Commit** `feat(adapters): release the executor slot around external capability calls`.

### Task 6: `worker.maxInFlightActivations` and worker loop wiring

**Files:**
- Modify: `engine/runtime/src/config.rs` (`WorkerConfig::max_in_flight_activations: Option<usize>`
  following `limits.retained_payload_bytes`; `integer_at`; `validate` rejects a value below
  `worker.concurrency`; effective value `concurrency.saturating_mul(8)` when unset)
- Modify: `engine/runtime/src/runtime_config_registry.rs` (key next to `worker.concurrency`, range
  1–16,384, `ChangeClass::Immediate`, host options path `worker.maxInFlightActivations`), every
  site that lists `worker.receiveBatchSize` (`rg -n "receiveBatchSize|receive_batch_size"`), and
  the generated configuration reference via `./scripts/sync_generated.sh`
- Modify: `engine/runtime/src/worker/loop.rs` (wait on `joins.join_next()` while
  `joins.len() >= max_in_flight`; cap `batch_limit` by the remaining in-flight room; wrap each
  permit in `DeliverySlot::new` and set `delivery_context.executor_slot`)
- Modify: `engine/runtime/src/execute/executor.rs` (after the `guarded(..).await` at line 643,
  call `node_context.executor_slot.ensure_held().await` when present)
- Docs: `docs/features/14-scheduling-and-concurrent-execution.md`,
  `docs/features/21-configuration-and-deployment.md`, `docs/features/22-observability-and-debugging.md`

**Interfaces:**
- Consumes: Tasks 2, 3, and 5.

- [ ] **Step 1: Write the failing tests** under `engine/runtime/src/worker/` tests, with a
  capability fake declaring `awaits_external` that blocks on a `tokio::sync::Barrier`:
  - `suspended_activations_do_not_count_against_concurrency`: concurrency 1, max in flight 4, two
    executions; both reach the barrier (the test fails by timeout today).
  - `max_in_flight_activations_is_never_exceeded`: concurrency 1, max in flight 2, five executions;
    the fake records peak concurrent calls; assert `peak == 2`.
  - `timed_out_capability_call_reacquires_before_commit`: node timeout shorter than the fake's
    wait; assert the activation completes with a timeout failure and `permits_in_use()` returns to
    0 after the run.
  - `drain_completes_with_a_suspended_activation`: start drain while one activation is at the
    barrier, release it; assert the drain finishes and the execution completes.
  - `claim_lease_renews_while_suspended`: claim lease shorter than the wait; assert at least one
    renewal and no claim loss.
  - In `config.rs` tests: `max_in_flight_activations_defaults_to_eight_times_concurrency` and
    `max_in_flight_activations_below_concurrency_is_rejected`.
- [ ] **Step 2:** `cargo test -p flektor-runtime --lib worker::` and `--lib config::` fail.
- [ ] **Step 3: Implement** the configuration key and the loop and executor changes.
- [ ] **Step 4:** Rerun Step 2, then `./scripts/check.sh affected flektor-runtime flektor-adapters
  flektor-sdk`, `./scripts/check.sh generated`, and `./scripts/check.sh docs`. Expected: passed.
- [ ] **Step 5: Commit** `feat(runtime): release worker slots during external capability waits`.

### Task 7: Measure and record

**Files:**
- Create: `docs/analysis/measurements/2026-12-0X-perf-15-wp2-worker-permit-release.md`
- Modify: `docs/analysis/measurements/README.md` (stage only the new line if the file has other
  uncommitted changes), PERF-15 status, PERF-12 WP8 paragraph

- [ ] **Step 1:** From a clean worktree at the Task 6 commit, run the B39 container cell (120 nodes,
  10 KiB, 25/s, 25 clients, 60-s warmup, 600-s window, `decision-workflow,alloc-jemalloc`,
  `FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0`, `..._CONCURRENCY=64`) with default worker settings.
  Compare with `target/profiling/perf12-wp8-http-rps0-c64-b39-120n-10k-25s.json` (6.437/s) and the
  64-worker stage run (13.537/s). Expected: success throughput well above 6.437/s with 16 workers.
- [ ] **Step 2:** Run one `stage-metrics` 180-s cell with the same settings to record queue wait,
  suspended activations, and resume wait.
- [ ] **Step 3:** Run the PERF-08 CPU-bound lanes once each before and after to confirm no
  regression, and record peak RSS against the 8× default.
- [ ] **Step 4:** Write the record, update the indexes, run `./scripts/check.sh docs`, commit
  `docs(perf): measure PERF-15 WP2 worker permit release`.
- [ ] **Step 5:** Run `./scripts/check.sh` and report as AGENTS.md requires (head SHA,
  `tree_digest`, owners, commands with test counts, deferred checks).
