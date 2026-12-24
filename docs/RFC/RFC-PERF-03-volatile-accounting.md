# RFC PERF-03 · Account for changed payloads in the volatile journal

**Implemented · Runtime local storage · First priority for large retained outputs**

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

## Implementation and measurements

Each volatile entry keeps the serialized sizes of its event, context, configuration, and node
entries beside the charged total. A commit reuses the first three when the projection holds the same
allocation, and adjusts the node sum only for the nodes named in the delta. Variables, state, KV
state, and extension state are measured on every commit, because claims and pending gates change the
stored state in place without charging it. A start, a restore, an arithmetic overflow, or a
serialization failure drops the sizes, and the next commit measures the whole view. Debug builds
compare every commit with the full writer, so the existing store, Runtime, and Host tests check each
result byte for byte.

Three alternating pairs per cell on the owner's M5 MacBook, against commit `abfbe070a`. The public
Host cells use the `stateless_load` lane with 64 clients for 15 seconds under saturation; the B39
cell uses `decision_load` with 160 nodes and 64 clients.

| Workload | Throughput per second | p50 | p99 | CPU per execution |
| --- | ---: | ---: | ---: | ---: |
| Public Host, 40 nodes, 64 KiB per node | 59.2 → 175.5 (+196 %) | 1,131 ms → 371 ms | 1,371 ms → 398 ms | 31.2 ms → 20.9 ms |
| Public Host, 10 nodes, 1 KiB per node | 889 → 915 (+3 %) | 71.0 ms → 68.9 ms | 77.8 ms → 74.2 ms | 4.36 ms → 4.21 ms |
| B39, 160 nodes, small outputs | 6.23 → 6.15 (−1 %) | 10.1 s → 10.3 s | 14.4 s → 14.6 s | 882 ms → 946 ms |

The change is adopted for large retained outputs. B39 pays about 1 % of its throughput in every
pair, although its sequential store-commit stage falls from 90 ms to 64 ms at 320 nodes; the cause
of that regression is not isolated. Peak RSS in the large cell rises about 9 % (1.26 GB to
1.40 GB) while it completes three times as many executions.

A leftover profiling process used about half of one of the 18 cores during these runs. It affected
both versions of each pair.
