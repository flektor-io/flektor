# RFC PERF-09 · Charge pending kernel inputs once

**Proposed · Host-free Core kernel · Wide operation batches**

## Evidence

[Kernel execution](../../engine/core/src/kernel/run.rs) measures a prepared input before
`ensure_retained_capacity` in `next`. That helper at lines 871–889 folds all outstanding
inputs, measuring each with `serialized_size`, which calls `serde_json::to_vec`.
`complete` checks the output, measures the completion and checks retained capacity before
removing the outstanding call. It then searches `outstanding_order` by ID and removes the
matching position. `invalidate_outstanding` clears the active collections.

For k calls admitted without intermediate completion, input remeasurements during admission
sum to k(k−1)/2. Completing them individually without new calls adds k(k+1)/2, since
the completing call is still charged. Equal b-byte inputs therefore cause k²b bytes of
repeated serialization in these folds alone. Limits bound k. A sequential graph cannot
exhibit this wide-batch example. This kernel is a separate execution surface from the
[Host transition reducer](RFC-PERF-02-transition-state.md).

## Proposed changes

Store the measured size with each private pending record and maintain a checked running sum.
Increment only on successful insertion. Check completion capacity with the old sum including
the completing input, then subtract on actual removal. Reset on invalidation, including
cancellation. Failed validation must leave charges unchanged. Preserve the order and labels
of output, retained, pending and step limit errors. Keep public pending calls unchanged.

Next reuse the measured output size where the exact same value survives normalization.
Benchmark a counting writer for remaining length-only measurements. Preserve serialization
errors and checked additions. A counting writer alone still performs all repeated visits.

Measure ordering independently. Reverse completion can require k(k+1)/2 ID comparisons
with the current search. If significant, compare an ordered sequence index with direct
call-ID lookup against the deque. Keep submission order in `next`, exact duplicate-result
handling and immediate invalidation. Do not use unordered removal. Avoid a second index
if normal workloads complete in order and serialization dominates.

## Acceptance

Use the existing pending-order tests plus generated permutations, mixed failures,
invalid outputs, duplicate calls, cancellation and partial completion followed by new work.
At each step compare the running sum with a full fold in tests. Exercise exactly fitting
and one-byte-over budgets including simultaneous input and output. Measure serialization
calls, temporary bytes and pending-order comparisons for 1, 8, 32 and the configured
maximum calls. Require one input measurement per admitted call for accounting, identical
inspection and terminal output, and no residual charges after invalidation.
