# RFC PERF-09 · Charge pending kernel inputs once

**Implemented · Host-free Core kernel · Wide operation batches**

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

The completion output size is reused through the same-value normalization into the node output.
Preserve serialization errors and checked additions. A counting writer alone still performs all
repeated visits.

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

## Implementation record

The private pending record now keeps the input byte count computed during admission, and
`KernelRun` maintains a checked sum. Completion capacity includes the call being completed;
successful removal subtracts its saved count. Cancellation and terminal invalidation clear the
sum. Successful completion reuses its measured output size after conversion to the node output.
Public `PendingCall` serialization and inspection order remain unchanged.

The focused kernel module suite passes 20 tests, including all six completion orders for three
pending calls, mixed completion failures, rejected output, duplicate completion, cancellation,
partial completion followed by new pending work, and exact versus one-byte-over retained limits.
Additional tests exercise widths 1, 8, 32 and 64. Each transition is checked against a full test
fold of the pending inputs.

The release benchmark lane ran five independent baseline/candidate pairs on Windows x86_64,
Rust 1.100.1, `--release --features kernel`, with five batches per cell, a 1-KiB value per
pending input, and widths 1, 8, 32 and 64. Pair order alternated. The baseline used `HEAD`
`10f506ffc51bd64a831b4d116117f5cfcda0ac8a`; the candidate source tree at measurement time was
`sha256:e543836220b0dc91400d71b6db2c84059ec684e4b56c8d14ff2d91de1e823314`. Workload digests
matched for each pair. Each table entry gives the median paired change in cycle time and the
minimum to maximum of the five paired changes:

| Pending calls | Completion order | Baseline median (µs) | Candidate median (µs) | Paired change median | Paired change range |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | forward | 24.49 | 23.79 | −3.34% | −6.31% to +2.83% |
| 1 | reverse | 25.11 | 23.64 | −5.61% | −35.99% to +2.27% |
| 8 | forward | 122.16 | 90.31 | −26.89% | −48.64% to −21.80% |
| 8 | reverse | 122.91 | 90.35 | −27.73% | −50.60% to −22.57% |
| 32 | forward | 934.25 | 441.80 | −52.96% | −53.68% to −51.44% |
| 32 | reverse | 938.35 | 447.40 | −52.04% | −53.93% to −51.17% |
| 64 | forward | 3146.30 | 1223.40 | −61.56% | −61.96% to −60.93% |
| 64 | reverse | 3183.70 | 1219.60 | −61.91% | −63.49% to −60.95% |

The benchmark's work counts are derived from the exact pending inputs and source loops, not
production instrumentation. At 64 calls, the legacy retained-capacity folds reserialized
4,243,456 pending-input bytes per cycle; the cached path repeats zero input-size serializations.
The order-position model is 64 comparisons for forward completion and 2,080 for reverse
completion. Forward and reverse candidate cycle medians are within 0.4% at width 64, so the
deque remains; no additional order index is justified by this run. The width-one timing range
crosses zero, while all five pairs at widths 8, 32 and 64 favor the candidate. This evidence is
specific to the isolated kernel fan-out and does not claim Host or Wasm performance.

Raw first-pair reports remain under ignored `target/profiling/`. The candidate report SHA-256 is
`10459209f56b4762291d076f993c049328a32f23d8a2260d45014ddd88895ee6`; the baseline report
SHA-256 is `6dc1035bcf8a6f528f1c1fd827c5ea8c445080e22328cd345614b56dcf02f520`. Allocation and
post-drain memory were not measured, and no allocator benefit is claimed.
