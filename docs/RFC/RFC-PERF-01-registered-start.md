# RFC PERF-01 · Move the registered graph through start admission

**Implemented for graph registrations; latency evidence pending · Host and Runtime**

## Evidence and scope

[Control dispatch](../../hosting/src/embedded_host/control/execution.rs) resolves the workflow,
reserves admission and calls [start_registered](../../hosting/src/embedded_host.rs). A hit in
`ensure_registration` skips loading. It still reaches `start_on_handle` and the
[read handle](../../hosting/src/host/product/read_handle.rs) at lines 639–750.
The word "durable" in this method name alone says nothing about the storage backend.

On a registry hit, `cache_workflow_registration` passes a cloned document to the ledger.
The caller then extracts the digest, starts ledger tracking and passes a cloned registration
and event to the [worker](../../engine/runtime/src/worker/loop/start.rs). The returned handle
retains the original event. On failure the ledger is unwound. The loaded-definition branch
already moves the registration. Measure these branches separately.

[Runtime start](../../engine/runtime/src/engine/wiring.rs) at line 2353 validates the registration,
computes its binding and clones the graph document into the receipt path.
[WorkflowProgram](../../engine/host-api/src/domain/workflow/program.rs) stores that document inline.
[Validation](../../engine/host-api/src/domain/workflow/registration.rs) checks provenance,
artifact integrity, canonical shape, reconstructed bytes and event bindings. A hit in the
[compiler cache](../../engine/core/src/application/plan/compiler/cache.rs) cannot remove work
performed before compilation.

## Decision

1. Move the registration at the read handle after extracting the digest and tracking information.
   Keep the event copy until a caller can prove the returned input is unobservable. Preserve
   failure rollback, requested run ID and the exact idempotency key.
2. In Runtime, validate and derive the graph binding while borrowing, then consume the program
   and move the document. Keep extension validation and ownership on their existing branch.
   Confirm the graph and extension paths independently with compilation and allocation tests.
3. Profile ledger insertion separately. Only skip copying on a proven identical immutable
   registration if recency, eviction and active-run accounting still execute. Reject a shortcut
   keyed solely by workflow ID or tag. Leave validation intact in this proposal.

For R hits and D bytes of owned graph data, each eliminated full graph copy saves work
proportional to R × D for JSON-heavy definitions. This is a reduction in passes. Validation,
cache maintenance and input ownership still scale with their respective payloads.

## Acceptance

Register once and repeat a one-step graph with 1, 64 and 1024 KiB of valid definition data
within configured limits, then vary input independently. Count calls, copied bytes, allocations
and time from lookup to receipt. Separate the first serve, cold lookup, warm hit and fallback.
Require both targeted copies absent on hits, unchanged returned inputs and identical binding,
digest and error classification. Exercise scope collisions, tag changes, disabled versions,
a malformed artifact, extension unavailability, admission failure and a retry of the same key.
Revert each move independently if ownership changes ledger behavior or warm latency regresses.

## Implementation record

The Host read handle now moves the registered workflow into the worker after it has copied
the digest and captured the requested run and idempotency keys. Runtime validates the
registration and derives its graph binding while borrowing, then moves the owned graph
document into receipt construction. This removes the full registration clone at the Host
handoff and the document clone on the graph Runtime path. The returned Host handle still
owns the event it reports, so that event remains independently cloned for worker input.

Validation run on Windows x86_64 with rustc 1.100.1:

- `cargo check --locked -p flektor-runtime -p flektor-host --message-format=short` passed.
- `cargo test --locked -p flektor-host --features host,testing --lib source_trigger_starts_ -- --nocapture` passed, 2 tests.

The structural copy count for the two targeted graph objects is zero after the change.
The Host public benchmark's before/after latency and allocation comparison has not been run,
so this change makes no latency claim; the rest of the acceptance matrix remains covered by
the existing registered-start and replay tests.
