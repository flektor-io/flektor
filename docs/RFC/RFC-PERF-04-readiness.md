# RFC PERF-04 · Make sparse readiness and large joins cheaper

**Proposed · Core planner · Two independent experiments**

## Sparse candidate sets

[Planner completion](../../engine/core/src/application/plan/planner.rs) calls
[ready_scheduled_from](../../engine/core/src/application/plan/readiness_formula.rs) at line 300
of the planner. It already follows an adjacency list. The method copies the dependent IDs,
then `ready_scheduled_for` checks blocking failure and builds a
[ReadyNodeSet](../../engine/core/src/application/plan/types.rs) with ceil(V/64) zeroed words.
The cursor moves down on insertion and scans empty words on pop. After consuming the last
bit it can scan to the end just to establish emptiness.

A chain with one candidate per invocation can therefore request Θ(V²/64) words of logical
initialization over V invocations. For ascending consecutive candidates, trailing empty-word
probes also sum quadratically in the number of nodes at fixed word width. Actual allocator
zeroing costs depend on the platform. Candidate and edge counts can look linear throughout.

First track the number of distinct live bits, incrementing only on a newly set bit. Stop
immediately at zero. Then test an inline empty/singleton representation that promotes to
the current bitset on a second distinct live ID, including insertions during skip propagation.
Avoid the dependent vector for zero or one ID by copying only the ID before mutating the planner.
Do not bypass the error reset, blocking check or readiness metrics. Retain ascending order,
deduplication and acceptance of earlier IDs after the cursor advances.

## Large joins

In the same [formula evaluator](../../engine/core/src/application/plan/readiness_formula.rs),
`all_satisfied` short-circuits from the left. A pending flat AND with k independent success
leaves revisited after each predecessor in declaration order can inspect
2 + 3 + … + k + k children for k ≥ 2. Reverse completion order can fail at the first
child until the final visit. The graph index bounds candidates but does not bound leaf visits.
On success `triggered` serializes the formula and collects matched leaves. The Any branch
of `collect_satisfied_leaves` tests children again to identify the leftmost winner.

Instrument leaf visits before adding state. For flat, distinct, monotone success events only,
try a missing-predecessor counter updated once per status transition. Recheck the full
formula when the counter reaches zero. Rebuild on restore and invalidate on rerun or reset.
Exclude predicates, weighted choices, error routes, nested alternatives and post-gates until
equivalence is proven. A counter rebuilt from scratch every completion still costs Θ(k²).
For Runtime, defer this stage until [PERF-02](RFC-PERF-02-transition-state.md) demonstrates
reuse. A separate within-call experiment can retain winning Any indexes without caching
predicate outcomes across revisions. Preserve short-circuit error order and exact leaf paths.

## Decision tests

Compare against the full oracle and existing ascending-order, earlier-ID, weighted replay
and leftmost-branch tests. Generate chains, diamonds, duplicate IDs, wide bursts, cascaded
skips and joins in forward, reverse and random order. Verify ordered jobs, matched JSON and
first error after every step. Require zero graph-sized allocations for singleton frontiers
and linear leaf visits for eligible persistent joins including final record construction.
Reject dense-frontier regressions or more retained state than the measured saving justifies.
