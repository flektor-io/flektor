# RFC PERF-05 · Resolve trace policy once and preserve capture order

**Implemented · Runtime with Core graph metadata · Completion path**

## Evidence

[persist_snapshot_and_timeline](../../engine/runtime/src/engine/transition.rs) calls
`rebalance_trace_capture_inputs` at line 389. Even when capture is off, the function checks
node policies with `any`. With no enabled node policy this visits V definitions per call.
With capture enabled, it looks up each stored node by a fresh linear `find` in the definition
vector. It examines attempt histories, serializes each present input into a temporary vector
for its length and sorts candidates by priority, node ID and attempt index.

For S stored nodes, A attempts, K present inputs and B serialized input bytes, the upper
bound per call is O(V + SV + A + B + K log K) ignoring string comparison lengths.
A graph storing the first i nodes in definition order makes i(i+1)/2 ID comparisons at
step i. If rebalanced after every step up to V, that term alone sums to V(V+1)(V+2)/6.
This conditional cubic example concerns policy lookup. The byte budget can reduce K without
reducing the number of stored node lookups.

## Proposed changes

1. Derive the enabled flag and per-node policy once per immutable definition. Prefer an
   existing compiled ID lookup after proving its IDs correspond to the snapshot definition.
   Otherwise benchmark a private index built at compilation. Handle unknown synthetic nodes
   as the current missing-definition case. Invalidate on migration or definition change.
2. Use the ordered nodes map and increasing attempt indices to process three priority classes
   in the same order as the comparator. Compare three filtered passes with three stable
   buckets. The former trades repeated reads for bounded scratch space. Count serialized
   bytes only in the matching class, with a counting writer that saturates on error.
3. Keep the current greedy fit rule. A large omitted input does not exhaust the budget for
   a smaller later candidate. Preserve explicit opt-outs, node overrides, default 256 KiB,
   used-byte metadata and the exact `omitted_budget` marker. Never reconstruct omitted input.
   Coordinate changed attempts with [byte accounting](RFC-PERF-03-volatile-accounting.md).

## Acceptance

Compare every attempt and metadata field after every completion against the existing function.
Cover disabled capture, explicit false, mixed priorities, missing definitions, retries,
Unicode inputs, zero budget, exact fit, one byte over and a late higher-priority attempt.
Vary graph size at fixed payload, then payload at fixed graph size. Count definition
comparisons, input bytes visited, temporary bytes and completion latency. Require constant
policy detection when disabled and at most one indexed lookup per stored node per pass
when enabled. Report remaining history scans. Reject any change to captured content or
redaction. Land policy lookup independently of ordering and sizing.

## Implementation record

- One pass over the definition collects the node input policies. A stored node then needs one
  indexed lookup, and a node without a definition keeps the lowest class.
- A stable sort by class keeps the order of the node map and of the attempts, so candidates no
  longer need their own list or a copy of the node ID.
- A counting writer measures each input without building its JSON. A serialization error still
  counts as the largest size.
- The greedy fit rule, the opt-outs, the default budget, the used bytes, and the
  `omitted_budget` marker did not change.

| Field | Record |
| --- | --- |
| Decision | Adopted without a cached policy. With capture disabled, a call takes less than 0.1 µs, so the constant detection in the proposal would save nothing that can be measured |
| Correctness | A property test compares the result with a copy of the previous function, over random definitions, stored nodes without a definition, opt-outs, retries, Unicode, and budgets from zero. It compares the stored nodes and the used bytes. The existing priority test also passes |
| Deployment | No change to captured content, stored formats, or public API |

Median of 2,000 calls in release mode, with one attempt for each node and a budget of 256 KiB:

| Nodes | Input | Capture | Before | After |
| ---: | ---: | --- | ---: | ---: |
| 40 | 64 B | on | 3.9 µs | 0.9 µs |
| 160 | 64 B | on | 26.1 µs | 3.9 µs |
| 250 | 64 B | on | 42.0 µs | 5.4 µs |
| 160 | 1 KiB | on | 69.9 µs | 38.8 µs |
| 40 to 250 | 64 B | off | at most 0.1 µs | at most 0.1 µs |

The function runs once for each completion. It still visits every stored attempt and counts every
captured input again.

Not covered: the time of a complete execution, and the number of bytes visited.
