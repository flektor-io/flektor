# RFC PERF-09: Persisted payload ownership and Code journal state

**Status:** implemented on 2026-11-24. WP1-WP4 are complete; before and after measurements are in
the [before](../analysis/measurements/2026-11-24-perf-09-payload-ownership-before.md) and
[after](../analysis/measurements/2026-11-24-perf-09-payload-ownership-after.md) sessions.

**Priority:** **P1**. It changes persisted types and the stored shape of Code execution state, so
it must land before the first publication or it becomes a format migration.

**Owners:** `engine/domain` (`ExecutionView`, `NodeState`, serialization), `engine/ports`
(`TransitionDelta` materialization), `engine/runtime` (extension run path), `extensions/code`
(command and journal contracts), `infrastructure/storage/postgres` (stored view), and
`docs/features/24`, `31`.

**Source analyses:** [Memory usage review](../analysis/memory-usage-review.md) (MEM-03, MEM-11, and
the retained-by-design note on node outputs).

**Code baseline:** `1910b2b6` (2026-11-17). Recheck file and symbol names before editing.

**Dependencies:** [PERF-08](RFC-PERF-08-stateless-execution-path.md) removes most view copies
without touching types and should land first; this RFC removes the copies that remain.
[feature 24](../features/24-versioning-compatibility-and-contracts.md) for persisted state and
canonical bytes. [EVO-02](RFC-EVO-02-code-workflow-versioning.md) adds a Code command and a journal
entry; sequence the Code contract edits.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), features 24 and 31,
and the memory review. The JSON shape of `ExecutionView`, canonical bytes, and every digest are
compatibility-sensitive; each change here must leave them byte-identical, except WP2, which changes
the stored form of Code execution state and is acceptable because Flektor 1.0 is unpublished and
keeps no dual-read path.

## Summary

Cloning an `ExecutionView` deep-copies the input, the variables, and every node output. Only the
definition and the timeline entries are behind `Arc`. A completed node's output and the execution
input never change again, yet each clone copies them, so after PERF-08 removes the redundant clones
the remaining ones still cost a deep copy each. Separately, a Code execution stores its command
journal inside `extensions_state` as a JSON value: each activation clones it, decodes the whole
journal into typed commands, clones it again for the worker request, and re-serializes it with
`json!` on write; opaque state bytes are stored as an array of JSON numbers, one number per byte.
The journal can hold up to 100,000 entries with inline payloads up to 4 MiB.

This RFC puts immutable payloads behind shared ownership without changing Graph's serialized form,
and stores the Code journal and opaque state in a typed, append-only, byte-encoded form. The Code
worker task still carries its complete replay history as required by the existing protocol, but the
Host no longer decodes the journal from generic values or clones it into an intermediate request.

## Evidence from the analysis

- `ExecutionView` fields: `event`, `context`, `config`, `variables`, `nodes` (each `NodeState` with
  `output`, `held_output`, `attempt_history`), `extensions_state`
  ([`engine/domain/src/state/snapshot/durable.rs`](../../engine/host-api/src/domain/state/snapshot/durable.rs)).
  `Timeline` holds `Arc<Vec<TimelineEntry>>`; `definition` is `Arc<WorkflowDocument>`.
- Code state: `handle_workflow_extension_run` in
  [`engine/runtime/src/engine/execution/node/run.rs`](../../engine/runtime/src/engine/execution/node/run.rs)
  uses `decode_extension_value` for `__flektor_commands`, `__flektor_notifications`, and
  `__flektor_opaque_state`, clones `replay_commands` into the worker request, and writes
  `json!(journal)` and `json!(opaque_state)` back.
- Limits: `CODE_WORKER_MAX_HISTORY`, `CODE_WORKER_MAX_INLINE_BYTES`, `CODE_WORKER_MAX_BATCH_BYTES`
  in `extensions/code/src/code_contracts/code_worker.rs`.
- The algorithmic performance review warns against replacing `serde_json::Map`; this RFC changes
  ownership, not the map type or key order.

Not established: the size of a realistic view, how much a view clone costs in absolute terms, and
the in-memory size of a large Code journal. WP1 measures them.

## Goals and non-goals

Goals:

- After PERF-08, a view clone costs a reference-count update for the input and for each completed
  output, not a deep copy.
- A Code activation cost does not include decoding, cloning, and re-encoding the whole journal on
  the Host.
- Opaque Code state costs one byte per byte in memory and base64 on the wire, not a JSON number per
  byte.
- Serialized views, canonical bytes, and digests of Graph executions are unchanged.

Non-goals:

- Changing how Graph node outputs are persisted or hydrated from blob references.
- Dropping a node output after its last consumer (a follow-up decision is recorded below).
- A replacement for `serde_json::Value`.

## Decided exclusions

- **No second serialized form for Graph views.** Shared ownership is an in-memory change only.
- **No lazy or partial view loading.** The `ExecutionStore` port still returns whole views.
- **No generic persistent-collection dependency.** `Arc` over the existing types is enough.

## Decided design

### WP1. Measure

Recorded under the PERF-00 convention: 20-node view clones with 1 KiB and 64 KiB outputs, and Code
journal clones with 100, 10,000, and 100,000 commands. The session records serialized sizes,
retained heap, clone allocations, p50/p95 timings, and workload digests before and after.

### WP2. Typed Code journal and opaque state

Store, for extension-owned executions, a typed owner state in `ExecutionView.workflow_extension_state`
alongside generic `extensions_state`:

- `commands`: an append-only `AppendOnlyHistory<CommandMessage>`, serialized as the existing flat
  JSON array and never rebuilt from a `Value`.
- `notifications`: the same.
- `opaque_state`: shared immutable bytes, serialized as a base64 string instead of an array of
  numbers.
- `observed_cursor`: a number.

The history stores bounded immutable chunks linked through `Arc`; appending a batch shares the
committed prefix. A commit delta carries only the newly appended commands and notifications plus the
new opaque state and cursor. The Code Host serializes borrowed history entries directly into the
existing worker task shape. The worker still receives a full byte payload, but no intermediate
typed command or notification vectors are cloned. The stored shape of Code execution state changes;
Graph executions are untouched. Remove `decode_extension_value` and the generic JSON writes for
these journal keys.

### WP3. Shared immutable payloads

Hold the execution input (`event`, `context`, `config`) and each completed node's `output` behind
`Arc` in the view. Serialization writes the same JSON as today. Mutation goes through
`Arc::make_mut`, which copies only if another view still shares the value; with PERF-08's
move-based commit, sharing exists only where a reader holds a clone, so a mutation copies at most
that value. `variables` stay owned: they change on `set` and `patch`.

Public items that expose `JsonMap` fields are changed in place; the review lists every adapter that
constructs or reads these fields (PostgreSQL store, remote execution adapter, SDK conversions,
protobuf conversions) and updates them in the same change. Add a round-trip test that serializes a
view before and after the type change and asserts identical bytes for every fixture.

### WP4. Document the decision on output lifetime

Outputs stay in the view until the execution ends, even after their last consumer finishes. In the
20-node linear measurement fixture, 19 of 20 outputs (95%) have no future node consumer at
completion; the terminal output supplies the response. Dropping outputs after their last consumer
would change what `execution get` and the trace show for a running execution, so this RFC retains
them. On 2026-11-29 the owner selected a follow-up change: when output capture is disabled, release
an output after its last consumer has used it. Released outputs will no longer be available for
inspection during the execution. This change is not implemented by PERF-09; its design must account
for execution semantics, diagnostics, and the measured workload's limits.

## Examples

These examples show the stored shape before and after WP2 and the activation path after WP2.

How Code execution state looks in a stored view before and after WP2. Before, one key holds the
whole journal as a JSON value and the opaque state as numbers:

```json
{
  "extensionsState": {
    "code": {
      "__flektor_commands": [ { "index": 0, "command": { "...": "..." } } ],
      "__flektor_opaque_state": [ 34, 123, 34, 115, 116, 97, 116, 101, 34, 58, 49, 125 ]
    }
  }
}
```

After, the journal lives in the typed top-level field and is serialized as the same flat array.
Opaque state is a base64 string:

```json
{
  "workflowExtensionState": {
    "code": {
      "commands": [ { "index": 0, "command": { "...": "..." } } ],
      "notifications": [],
      "opaqueState": "InN0YXRlIjoxfQ==",
      "observedCursor": 0
    }
  }
}
```

The Host serializes borrowed journal entries directly into the existing worker request. New commands
and notifications are held in append-only deltas until the transition commits:

```rust,ignore
let request_bytes = serde_json::to_vec(&BorrowedCodeInvocationRequest {
    replay_commands: BorrowedCodeReplayCommands(&journal.commands),
    notifications: BorrowedCodeNotifications(&journal.notifications),
    // other existing request fields
})?;

let commands_append = Arc::new(batch.commands);
let patch = WorkflowExtensionJournalPatch {
    commands_append,
    notifications_append: Arc::new(batch.notifications),
    opaque_state: Arc::new(batch.opaque_state),
    observed_cursor: batch.observed_cursor,
};
```

The measured before and after clone costs and allocation counts are recorded in the linked WP1
sessions. The 20-node view fixture contains twenty outputs; nineteen have no future consumers at
completion, while the terminal output supplies the execution response.

## Validation

- Round-trip: every view fixture in `contracts/1.0.0/fixtures` serializes to the same bytes before
  and after WP3; PostgreSQL view tests pass unchanged.
- Differential: a Graph and a Code workflow produce identical results, traces, and digests before
  and after.
- Code: replay with an existing journal of each size yields the same command sequence; the opaque
  state round-trips as bytes; a batch that does not continue the committed journal is still rejected
  with the same error.
- Mutation after sharing: a test that holds a clone, mutates the view, and asserts the clone is
  unchanged.
- WP1 sizes before and after, recorded.
- Run `./scripts/check.sh contracts`, `generated`, `api`, `docs`, and the full suite, plus the
  PostgreSQL service tests under `FLEKTOR_TEST_SERVICES=1`.

Implementation checks completed on 2026-11-24:

- Focused ownership, journal, delta, runtime transition, and Code dispatch tests passed; the
  benchmark binary's two fixture tests passed. `cargo check` passed for the PostgreSQL library.
- `./scripts/check.sh api`, docs, and the public API snapshot check passed. The contracts suite
  passed 31 Python tests, one native operator identity test, and 11 contract documentation tests,
  then stopped at the existing 521-line TypeScript authoring harness size guard.
- The full check passed SDK assembly, then stopped at existing architecture inventory/source
  findings. The isolated architecture rerun has no remaining PERF-09 findings.
- The generated suite reports the existing stale `transport/src/contract_bundle.rs`; the
  dependencies suite cannot acquire the advisory database lock; proto-breaking requires Buf
  1.73.0 while 1.72.0 is installed. MSRV validation encounters unrelated SQL connector compile
  errors, and the installed SDK consumer compiles but exits on an unrelated queue configuration
  error. PostgreSQL service tests are blocked when the sandbox denies the PostgreSQL test container
  socket. These checks require reruns in an environment with the named prerequisites.
- `git diff --check` passes. Exact-SHA CI results are pending.

## Compatibility and performance impact

WP2 changes the stored form of Code execution state and the Code worker request construction; WP3
changes public field types on a persisted struct but not its JSON. Both are breaking changes to
unpublished surfaces and must update the API baselines and fixtures in the same change. WP1 records
the measured clone timings and allocations. View clones now share immutable payloads; Code journal
clones share committed chunks. The worker still receives its complete replay history, so end-to-end
activation cost still includes request serialization and transport of that history.

## Risks and mitigations

- **A hidden mutation of a shared value.** `Arc::make_mut` copies on write; add a lint-level test
  that no path mutates through an `Arc` without it.
- **Byte-for-byte drift.** The round-trip fixtures gate every change; canonical hashing is not
  touched.
- **Journal append loses a command on a failed commit.** The append happens on the owned view
  inside the transition and is committed or discarded with it.

## Rollback

WP2 and WP3 are independent. Before publication, revert either; no stored data needs conversion
because no release exists.

## References

- [Memory usage review](../analysis/memory-usage-review.md)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
- [Feature 24: compatibility, versioning and contracts](../features/24-versioning-compatibility-and-contracts.md)
- [Feature 31: Code extension](../features/31-code-extension.md)
- [PERF-08: stateless execution path](RFC-PERF-08-stateless-execution-path.md)
