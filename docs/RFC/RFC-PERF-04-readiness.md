# RFC PERF-04 · Make sparse readiness and large joins cheaper

**Implemented · Core planner · Sparse frontier adopted; join counters measured and not adopted**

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

## Implementation record

The sparse-frontier part now keeps an empty or singleton `ReadyNodeSet` inline and promotes
to the existing ordered bitset only when a second distinct live node is inserted. The bitset
tracks live entries and sets its cursor to the end after the final pop. Completion also passes
zero or one dependent directly to readiness evaluation, avoiding a copied dependent vector in
those cases. Ascending pop order and reinsertion of an earlier ID remain covered by the tests.

`cargo test --locked -p flektor-core --lib ready_node_set -- --nocapture` passed, 3 tests.
`cargo test --locked -p flektor-core --lib an_any_activation_records_only_the_leftmost_winning_branch -- --nocapture`
passed, 1 test after the within-call `Any` choice reuse change. That change records the first
winning `Any` child during satisfaction and reuses that index while building matched leaves,
so leaf predicates in the winning branch are not evaluated a second time. No persistent
formula cache was added.

### Join measurement and decision

The persistent counter for joins is not adopted. A temporary release-mode test at commit `02daecc70`
completed a set of predecessors on one Core planner, without persistence. The join used
`from: {"all": [...]}`, and each value is the best of five runs. It is the total time to complete all
the predecessors:

| Predecessors | No join | Declaration order | Reverse order | Mixed order |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 0.004 ms | 0.007 ms | 0.005 ms | 0.005 ms |
| 100 | 0.02 ms | 0.17 ms | 0.05 ms | 0.06 ms |
| 250 | 0.05 ms | 0.83 ms | 0.12 ms | 0.17 ms |
| 1,000 | 0.25 ms | 12.4 ms | 0.49 ms | 0.68 ms |
| 4,000 | 0.96 ms | 195 ms | 2.0 ms | 3.1 ms |

Only completion in declaration order grows with the square of the width, as this proposal predicted.
At 1,000 predecessors that is 12 µs for each completion. In the
[PERF-16 measurement](RFC-PERF-16-inline-ownership.md), one durable commit in a fan-out of 100 nodes
takes about 6 ms. A counter would add state that restore, rerun, and reset must keep correct, and
its saving would not be visible.

Consider it again only if a workflow has thousands of predecessors that complete in declaration
order in one long-lived planner, and a profile shows this cost.

Not covered: the count of leaf visits, and the time of the sparse frontier before and after its
change.
