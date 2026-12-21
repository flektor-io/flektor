# RFC PERF-03 · Account for changed payloads in the volatile journal

**Proposed · Runtime local storage · First priority for large retained outputs**

## Evidence

[Journal start and commit_delta](../../engine/runtime/src/local/volatile/execution/journal.rs)
call `execution_payload_bytes` at lines 210 and 510. On commit the new view has already been
materialized when the store computes the next size, replaces the old charge and updates the
entry. [Payload accounting](../../engine/runtime/src/local/volatile/retained_payload.rs)
serializes a camelCase projection of event, context, config, variables, state, KV state,
extension state, workflow extension state and nodes. Timeline and definition are outside
that projection. A counting writer already avoids a full byte buffer. It still walks the JSON.
The unbounded-budget test requires usage tracking even without a configured limit.

With Pᵢ serialized bytes at commit i, the writer processes ΣPᵢ bytes. A constant input of
size I contributes C × I over C commits. If each commit adds b bytes that remain present,
the growth term is b × C(C+1)/2. Count commits directly because one node need not equal
one commit. This work remains even after [planner improvements](RFC-PERF-02-transition-state.md).

## Design

Keep exact byte counts beside the [accounted entry](../../engine/runtime/src/local/volatile/execution/entry_map.rs).
Begin with the top-level projection. Measure each field with the same serializer and charge
the fixed envelope once. Reuse a field count only when the mutation contract proves that
field unchanged. Fall back to the current full writer on replacement or ambiguous deltas.
Do not infer immutability from an equal length.

For the growing nodes map, calculate old and new contributions only for changed keys before
discarding the previous values. Include JSON-escaped keys, colon, value and the change in
comma count, max(0, cardinality − 1). Test empty and nonempty transitions. Prefer a transient
old/new measurement to a second map of all node sizes. Use checked arithmetic and recompute
on overflow, previous saturation or serialization failure. Preserve the full writer's
`usize::MAX` failure result. Never subtract from an unknown total.

Update the size and view in the same entry critical section after successful materialization.
Preserve existing reservation, replacement, job charges and release order. Reconstruct from
the full writer on restore. No accounting data belongs in the serialized execution contract.

## Validation and adoption

In tests compare every incremental result against full serialization, including global
usage after concurrent start, retry, duplicate commit, failed materialization, purge and
reinsert. Generate escaped strings, Unicode keys, nested arrays, deleted nodes, changed
attempt history, trace omissions, state mutations and extension journals. Exercise limits
one byte below, at and above the current admission threshold with jobs still outstanding.

Measure bytes visited, entry lock duration, throughput and metadata bytes per live execution.
Hold the changed node fixed while growing unrelated input and previous outputs. Eligible
commits should stop revisiting unchanged fields and nodes. Report fallback frequency and
separate job serialization. Reject on any byte mismatch, altered admission decision or
leaked charge. Keep full recomputation as the rollback path.
