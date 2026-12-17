# Concurrency and unsafe review

Reviewed on 2026-11-15. This is a focused source review of the repository’s permitted unsafe
boundaries, selected shared-state locks and atomics, Loom models, shutdown, and asynchronous
cancellation paths. It is not a complete Rust memory-model proof or a review of every workspace
lock.

CONC-00 follow-up (2026-11-16, source commit `2b4ad70`): the two control reads now capture owned
handles and release the runtime lock before awaiting. The writer tests are present but could not run
because the Windows `protoc.exe` invocation fails with OS error 623.

## Scope and threat model

The unsafe review covers the C ABI in apps/loopback, Linux process and sandbox syscalls in
plugins/sandbox-linux, and the standalone Wasm guest allocator fixture. Shared-state review follows
the runtime’s Loom-compatible mutex alias and sharded map, Host runtime replacement lock, worker
activation broker sessions and pending maps, worker drain atomics, and engine membership fencing.
The cancellation review samples worker/client streams and durable recovery tests. Native plugins
and C ABI callers are outside the Rust type system; their pointer correctness depends on their
documented contracts.

## Prioritized findings

| ID | Priority estimate | Finding | Prerequisites and scope | Evidence status |
| --- | --- | --- | --- | --- |
| CR-01 | P2 | The existing Loom harness does not model broker pending/session registration or WorkerHandle drain/cancel ordering. | Regression in async activation/session or worker shutdown coordination. | On macOS (2026-12-11), all 9 Loom models passed in 22 seconds with preemption bound 3. Six focused broker/session tests and six focused worker lifecycle tests passed. Tokio transitions remain deterministic-test boundaries because no production helper is shared with Loom; no race was reproduced. |
| CR-02 | P2 | Effective-config and replay reads previously retained the runtime RwLock guard while awaiting. They now capture owned config/store handles and release it first. | Slow effective-config read or long replay export concurrent with replacement/shutdown. | On macOS (2026-12-11), both deterministic writer tests passed: replacement progressed while each read was paused, and each response used its selected runtime snapshot. No timing magnitude is claimed. |
| CR-03 | P3 (coverage note) | ABI pointers and kernel syscall arguments rely on documented caller/descriptor invariants that unit tests cannot prove for arbitrary foreign pointers or kernel configurations. | Foreign caller violates safety preconditions or a supported Linux kernel behaves differently. | Contracts and targeted tests are present; Miri, sanitizer, and kernel-policy campaigns were not run. |

### CR-01 — Loom model coverage boundary

**Evidence.** **engine/runtime/src/sync.rs** switches std synchronization types for Loom types under
cfg(loom). **ShardedMap::with** locks one shard; **drain_all** and **len** acquire and release
shards one at a time. Existing Loom models cover per-key serialization, insert/remove across
shards, and a single claim winner. The separate runtime Loom package models membership renewal,
reclaim, competing commits, worker delivery-slot accounting, volatile entry purge, and volatile job
queue ordering. The configured command is **scripts/check.sh loom**; the macOS run passed all nine
models in 22 seconds at a preemption bound of three.

**Condition and impact.** A future change to session registration, active activation reconciliation,
or worker drain notification could introduce an ordering bug without changing the modeled sharded
map or membership invariants. This is a model-coverage gap, not a demonstrated deadlock or data
race.

**CONC-00 follow-up.** The broker uses `tokio::sync::Mutex` for its pending and session maps. The
worker lifecycle combines atomics with Tokio `CancellationToken` and `Notify`; neither transition
is compiled through the existing Loom shim. A separate handwritten model would duplicate production
business logic, so CONC-00 records both Loom paths as not applicable. On macOS, six focused
broker/session tests and six focused worker lifecycle tests passed, including waiter preservation
across reconnect, stale-session fencing, pending activation registration, drain completion,
timeout, and forced cancellation.

**Acceptance checks.** The current scoped Loom suite ran with a preemption bound of three. The
deterministic broker/session tests assert unique pending registration, preservation of in-flight
waiters, and stale-session fencing; worker tests assert drain notification/timeout and cancellation
cleanup. No broker or WorkerHandle Loom model was added because the Tokio synchronization and
business transitions are not shared with the Loom harness.

Sources: [engine/runtime/src/sync.rs, cfg(loom) synchronization aliases](../../engine/runtime/src/sync.rs), [engine/runtime/src/engine/sharded_map.rs, ShardedMap and loom_tests](../../engine/runtime/src/engine/sharded_map.rs), [apps/tests/runtime-loom-tests/src/membership.rs, membership models](../../apps/tests/runtime-loom-tests/src/membership.rs), and [scripts/check.sh, loom suite](../../scripts/check.sh).

### CR-02 — Runtime read guards across asynchronous control calls

**Evidence.** Before CONC-00, **EmbeddedControlHost::dispatch_effective_config** awaited the runtime
configuration projection and **dispatch_export_replay** awaited replay while the Host runtime read
guard remained alive. Both methods now extract an owned handle in a short scope: the existing
`Arc<RuntimeConfigManager>` for configuration and a narrow `RuntimeReplayReadHandle` owning only the
selected execution-store `Arc` for replay. The control tests pause after extraction and replace the
runtime; they assert the writer proceeds and the response still uses the selected runtime.

**Condition and impact.** Before the change, a pending write lock could not complete until either
read finished. Replay export can include a large history, so a slow store could extend writer wait.
The magnitude was not measured. The new handles preserve one selected runtime's config/store while
allowing replacement to complete during the asynchronous read.

**Remediation.** Implemented in CONC-00: extract the manager or replay-store handle under the lock,
then await through that owned handle. Replay identity/scope validation remains before handle capture.

**Acceptance checks.** Two deterministic control tests use an injected test-only gate and a bounded
writer completion check. Both passed on macOS with the `protocol` test feature. A separate
large-replay test is not required by CONC-00.

Sources: [hosting/src/embedded_host/control/queries.rs, dispatch_effective_config and dispatch_export_replay](../../hosting/src/embedded_host/control/queries.rs) and [hosting/src/embedded_host.rs, runtime replacement paths](../../hosting/src/embedded_host.rs).

### CR-03 — Unsafe boundary invariants

| Unsafe owner and operation | Invariant required | Existing evidence/test |
| --- | --- | --- |
| Loopback FFI input slices in flektor_loopback_host_start and flektor_loopback_host_cancel_start | A non-null input pointer must point to the declared readable byte length for the call; null is accepted only for the documented zero-length start case. Start options are capped at 64 KiB and startup IDs at 128 bytes before slice construction. | FFI tests cover null, zero, oversized and invalid UTF-8 inputs. They cannot establish validity of an arbitrary non-null pointer supplied by C. |
| Loopback handle reads in endpoint/token/admin/stop functions | A non-null handle must be live and uniquely managed according to the ABI; host access is via the host’s Mutex-protected optional state. A stale or freed non-null pointer is outside the safe contract. | Tests cover null handles, live access, repeated stop, and use after logical stop, but not use after free. |
| Loopback handle ownership in start/free | start converts a Rust Box into the returned raw handle; free reconstructs exactly that unique allocation once, stops the host, and must not be called twice on the same non-null pointer. | Tests cover null free, normal lifecycle, idempotent stop, and bounded stop values. Unique ownership is stated in the public safety docs. |
| Loopback output/error buffers in write_buffer and flektor_loopback_host_buffer_free | write_buffer leaks an owned boxed slice and returns its pointer/length; the matching free reconstructs the allocation with the same length and resets the public buffer. Caller must pass an ABI-created, not-yet-freed buffer. | Buffer-free and returned UTF-8/JSON buffer tests. |
| Panic containment in ffi_guard | Rust unwinding must not cross the extern C boundary; error output pointer follows the ABI’s writable-buffer precondition. | A panic-path test asserts STATUS_PANIC and the fixed message. Panic=abort builds cannot recover via catch_unwind. |
| Linux ParentDeathGuard::arm and PreparedEnforcement::install_in_child | pre_exec callback captures the expected parent PID and owned raw file descriptors; owner objects stay alive through spawn. The callback uses async-signal-safe syscalls and a fixed stack buffer, then checks parent identity, joins cgroup, applies no_new_privs/seccomp/Landlock as configured. | Active SDK sidecar_crash Linux integration checks Host-death child termination. Three deeper cgroup/Landlock tests are ignored because they require runner capabilities. |
| Linux CgroupMembership::write_current_process_id and ProcessId::current | getpid returns the child identity; the initialized stack buffer remains live during write; raw descriptor is owned by PreparedEnforcement until spawn returns. | Unit coverage for PID formatting and cgroup paths; actual delegated cgroup behavior requires the ignored Linux fixtures. |
| Linux LandlockRuleset::abi_version, create, add_rule, restrict_child | syscall pointers refer to live stack repr(C) attributes with matching rule types/alignment; descriptor owners stay alive while raw fds are used; syscall results are checked. | Landlock ABI/delegated-cgroup tests are ignored in the normal test path; sidecar crash test does not verify every rule. |
| Linux ProcessSecurity::deny_sockets | sock_fprog.filter points to the live, mutable fixed filter array for the duration of prctl; architecture is checked and filter length converted to u16. | Kernel enforcement assertions are in ignored cgroup/Landlock cases; no sanitizer or kernel matrix was run. |
| Wasm fixture BumpAllocator in both normal and benchmark guest cfgs | A 16 MiB aligned static heap owns every returned pointer; atomic bump allocation reserves disjoint ranges; allocation returns null past the heap; dealloc is intentionally a no-op because the fixture is a monotonic allocator. | Ignored Wasm fixture tests are explicitly selected by scripts/tests/test_wasm_guest_fixture.sh. The guest allocator is a test fixture, not production SDK unsafe code. |

The architecture guard restricts production unsafe code to apps/loopback/src/ffi.rs and
plugins/sandbox-linux/src/lib.rs, plus the standalone Wasm guest allocator fixture. No additional
production unsafe location was found in the paths enumerated by AGENTS.md.

Unsafe source map: [apps/loopback/src/ffi.rs, ffi_guard, write_buffer, flektor_loopback_host_start, flektor_loopback_host_free, and flektor_loopback_host_buffer_free](../../apps/loopback/src/ffi.rs); [plugins/sandbox-linux/src/lib.rs, ParentDeathGuard::arm, CgroupMembership::write_current_process_id, LandlockRuleset, ProcessSecurity::deny_sockets, and PreparedEnforcement::install_in_child](../../plugins/api/src/sandbox_linux.rs); [plugins/host/tests/wasm-guest-fixture/src/lib.rs, both BumpAllocator implementations](../../plugins/host/tests/wasm-guest-fixture/src/lib.rs).

**Condition and impact.** Undefined behavior requires a foreign caller to violate a pointer
precondition or a kernel boundary to behave outside the assumed ABI. A bad handle/pointer can
cause memory unsafety; a rejected or ineffective sandbox syscall can leave a child unenforced.
Neither outcome was reproduced in this review.

**Remediation.** Keep safety preconditions explicit in the C header and ABI docs, preserve one
matching free function for each returned allocation, and keep every raw-fd lifetime tied to an
owner that spans spawn/syscall use. Run the existing ignored Linux enforcement tests in a
capability-enabled job. Apply Miri only to pure Rust ownership helpers; do not treat it as proof for
foreign pointers or kernel policy.

**Acceptance checks.** Compile and run a small C consumer against the generated header, exercise
valid/null arguments and matching frees, contain a deliberate Rust panic at the boundary, and run
the delegated cgroup/Landlock tests on a supported Linux kernel. Confirm the ABI contract and
allocator fixture remain within their stated bounds.

## Shared locks, order, and awaits

| Shared state | Who takes it and in what order | Await behavior and review note |
| --- | --- | --- |
| Runtime ShardedMap | **ShardedMap::with** and **with_str** take exactly one shard. **drain_all** and **len** take shards sequentially and release each before the next. | These methods are synchronous; no await occurs while holding a shard. Loom covers representative same-key and cross-shard operations. |
| WorkerActivationBroker pending and sessions maps | **register_with_deployment_build** takes pending then sessions to update reconnect waiters and install a session. Other inspected broker paths take one map lock at a time; no reverse nested order was found in the reviewed file. | No await occurs while both locks are held. Network/store authority awaits are performed after lock scopes end. Recheck if adding nested acquisitions. |
| EmbeddedControlHost runtime RwLock | Control methods use read guards for inspection/handle extraction and write guards for synchronous registration/cache mutation and replacement. | Effective-config and replay now extract owned handles and release the guard before awaiting; see CR-02. Writer tests are pending Windows execution. |
| WorkerHandle lifecycle and counters | Shared AtomicUsize/AtomicBool state is read by readiness/drain and changed by quiesce/shutdown/task accounting. | lifecycle publication uses Release and observation uses Acquire; one-time resource flags use AcqRel. Diagnostic in_flight accessor uses Relaxed. Drain checks zero with Acquire and waits using Notify. WorkerHandle is not in the Loom models reviewed. |
| Engine membership lease | Membership task updates lease under Tokio Mutex and publishes epoch/readiness/unavailable state through atomics. Consumers acquire-load readiness/epoch state; lease renewal and reclaim use durable authority fences. | External authority calls await outside the lease mutex in the reviewed path. Loom models monotonic epoch and commit/reclaim outcomes, not PostgreSQL behavior. |

The broker’s nested order is pending then sessions. Effective-config and replay now allow replacement
to proceed while their stable selected handles remain alive. No synchronous std::sync mutex held
across an await was found in the selected paths. This is a focused search, not a proof for every
async function in all packages.

## Cancellation and task lifetime

The worker lifecycle quiesces admission, waits for the in-flight count to drain until a deadline,
then shuts down registered resources. The loopback binary handles SIGTERM/SIGINT by requesting
Host drain with configured shutdown grace; forced drain reports failure rather than claiming a clean
shutdown. Cancellation is not itself a durable commit: durable claims and outbox leases provide
recovery if a future is dropped or a process exits.

The worker client has a real-stream reconnect-manifest test, and
postgres_runtime_recovers_a_workflow_call_cascade_after_a_mid_cascade_failure covers a durable
cascade error. **tokio::select!** appears in worker execution, broker, monitor, and transport paths;
this review did not prove cancel safety for every branch. Before adding a new branch around a
non-idempotent external operation, preserve the durable claim/fence and provider idempotency
contract, and add an interruption test at that operation boundary.

## Tooling and test evidence

- `PATH="$PWD/target/tmp/perf05-python:$PATH" CARGO_TARGET_DIR=/tmp/flektor-conc-target ./scripts/check.sh loom`
  passed 6/6 existing models on Windows in 16 seconds. No broker or worker model was added because
  the production Tokio synchronization is not shared by the Loom shim.
- The configured `1.97.1-x86_64-pc-windows-msvc` toolchain has no Miri component
  (`cargo miri --version` reports it is unavailable), and `cargo careful --version` reports no such
  command. `rustc -C help` exposes no sanitizer option on this stable toolchain; no ASan/TSan run or
  tool installation was attempted. These tools are not configured by the repository workflows.
- `cargo test --jobs 1 --locked -p flektor-runtime drain_wakes_from_in_flight_notification` and
  `cargo test --jobs 1 --locked -p flektor-runtime worker_handle_quiesce_cancel_and_shutdown_update_lifecycle_tokens`
  each passed one test. The broker and two new hosting tests remain pending because `protoc.exe`
  fails with Windows OS error 623 before the test binaries build.
- The normal suite skips the three ignored sandbox tests. The Linux workflow runs the separate
  sidecar_crash test; scripts/tests/test_wasm_guest_fixture.sh explicitly selects ignored Wasm
  fixture tests.

## Correct behavior verified in source

- std and Loom use the same runtime synchronization alias, allowing the same ShardedMap code to be
  explored under the model checker.
- ShardedMap never holds multiple shard locks simultaneously in the reviewed methods.
- Worker activation registration checks reconnect manifest capacity and uses a consistent nested
  lock order; the lease authority remains the durable source of fencing.
- FFI start validates pointer nullability/length constraints before slice creation, bounds options,
  catches unwinds at the C boundary, and pairs each returned allocation with a matching free API.
- Linux pre-exec syscall code documents raw-fd ownership and stack-pointer lifetimes next to the
  unsafe call sites.

## Existing RFC overlap

**RFC DEV-01** describes the source-sharing validation selector limitation for domain/ports.
**RFC PERF-04** and **RFC PERF-05** cover worker/stream performance paths, but they do not establish
full Loom coverage of async broker state. **RFC SEC-00** describes the security verification
harness; **RFC SEC-01** covers sidecar lifecycle. The three ignored sandbox tests are a test-runner
selection issue, not a new request to expand those RFCs automatically.

## Open owner decisions

- Should replay export have an explicit deadline or cancellation contract?
- Which Linux CI job owns the ignored cgroup/Landlock tests?
- Should Miri or sanitizers be added for a narrow pure-Rust FFI helper target, given the unsupported
  scope around foreign pointers and kernel syscalls?

## Evidence and limitations

Source symbols read include **ffi_guard**, **write_buffer**,
**flektor_loopback_host_start**, **flektor_loopback_host_free**,
**flektor_loopback_host_buffer_free**, **ParentDeathGuard::arm**,
**PreparedEnforcement::install_in_child**, **LandlockRuleset::add_rule**,
**ProcessSecurity::deny_sockets**, **BumpAllocator::alloc**, **ShardedMap::with**,
**WorkerActivationBroker::register_with_deployment_build**,
**WorkerHandle::drain_until**, **EmbeddedControlHost::dispatch_effective_config**,
**EmbeddedControlHost::dispatch_export_replay**, **RuntimeReplayReadHandle**, and membership renewal.
The configured Loom suite passed 9/9 tests on macOS (2026-12-11); the focused Host and Runtime tests
for CONC-00 also passed. Miri is unavailable in the installed toolchains, `cargo-careful` is absent,
and ASan/TSan were not run (the installed nightly exposes sanitizer flags, but target execution was
not verified). External kernel tests and the full workspace suite were not run as part of this
focused review. Foreign callers are assumed to obey the documented ABI memory contract. No
memory-safety, deadlock, or concurrency defect was confirmed.
