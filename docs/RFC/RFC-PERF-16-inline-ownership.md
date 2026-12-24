# RFC PERF-16 · Transfer inline work without copying the frontier

**Implemented · Runtime · Inline chains in either mode · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[ChainState::push_step](../../engine/runtime/src/engine/chain.rs) stores a cloned snapshot.
[Chained completion](../../engine/runtime/src/engine/completion/policy.rs) clones jobs into
a deque, clones the front job and current view to test eligibility, then removes matching
jobs from effects via `retain`. The plain retry input survives speculative chaining.
[Core eligibility](../../engine/core/src/application/plan/inline.rs) bounds chain length.
Record the effective setting. Disabled chaining is the control.

For k consumed siblings from an initial width w, repeated filtering can visit
kw − k(k−1)/2 jobs if each removes one. At w = 100 and k = 16 this is 1,480 visits.
Snapshot clone counts do not establish deep bytes because some fields are shared.

## Proposed work

1. Evaluate eligibility through short borrows and pop the owned job only after acceptance.
   Inspect `take_current` for transferring the view. Never hold a task-local borrow across
   an await. Keep the original view available where fallback or deferred callbacks need it.
2. If filtering dominates, record consumed positions per originating step and compact
   once before publication. Preserve sibling order and the current treatment of duplicate
   invocation IDs. Prove intermediate consumers cannot observe a consumed job.
3. Keep the plain retry path until an equivalent recovery strategy is demonstrated.
   Measure separately from PostgreSQL transaction batching in PERF-20.

## Acceptance and rollback

Compare disabled, short and maximum supported chains for a line, wide siblings and a
mixed eligible/ineligible frontier. Stop mid-chain on pause, cancellation, lost claim,
conflict and failure. Compare every persisted step, remaining job order, deferred callbacks
and retries. Require fewer owned copies on accepted steps and no duplicate delivery.
Drop compaction if chains are too short to offset its bookkeeping.

## Implementation record

The chain copied every job that a step made ready into its frontier. It then copied the first job,
its node definition, and the complete view to decide whether that job could run.

- The frontier holds only the step and the invocation of each job. The chain decides through short
  borrows, and moves an accepted job out of its step.
- A rejected job stays in its step, in its place, and is published with it.
- An accepted job still needs one copy of the view, because the node reads it while the commit builds
  the next one. The retry input and the plain path did not change.
- A second entry of one invocation ends the chain as a conflict, and the plain path commits instead.
  The old code reached the same result after it tried to run the job.
- Removing a job still compares the invocations of its step. These are short string comparisons, so
  the later compaction in the proposal was not built.

| Field | Record |
| --- | --- |
| Decision | Adopted. It removes copies, but no change in time was measured |
| Correctness | 12 siblings on PostgreSQL in three mixes of nodes that a chain may and may not run, with limits 0, 2, 5, and 33. Every limit gives the same node results, revision, and event count, and no transition repeats. This test also passed on the previous code. Unit tests cover the order, a rejected job, and a repeated invocation |
| Deployment | Chains stay disabled by default. No change to stored formats or public API |

Durable B39 on PostgreSQL 17 with a limit of 33, order reversed every other round. The baseline is
commit `8d3c28de7`:

| Metric | 40 nodes, four rounds | 160 nodes, two rounds |
| --- | ---: | ---: |
| p50 | 249.9 → 249.9 ms | 2,001 → 2,028 ms |
| Process CPU | 83.0 → 83.6 ms | 661 → 645 ms |
| Allocated | 157.5 → 157.7 MB | 1,399 → 1,373 MB |

These differences are within the variation between rounds.

### A wide fan-out with chains

One node with 100 mapping siblings and a join, on PostgreSQL 11 in release mode. Each cell has 12
executions. Every run stops its Hosts, and the two limits alternate their order. The time goes from
the start call to the first read of the final state:

| Hosts | Limit | Median | Range | Claims |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 746 ms | 736 to 908 ms | 102 |
| 1 | 33 | 683 ms | 670 to 712 ms | 70 |
| 3 | 0 | 894 ms | 848 to 927 ms | 102 or 103 |
| 3 | 33 | 752 ms | 724 to 774 ms | 70 |

An earlier version of this record said that chains make a wide fan-out slower. That was an error of
the measurement. Its Hosts kept running after each execution, because dropping a runtime does not
stop it, and the runs with chains always came last. With 12 to 24 Hosts on one execution, deliveries
lost revision conflicts and waited 200 ms before each retry. This comparison is between limits, not
between versions of the code.

The measurement also stopped using the stored times. At that commit, `finished_at` of an execution
was the time when the operator of the last committed node ended. The commits of siblings wait for
each other, so in this workflow that time was about 400 ms before the final commit. A later change
made `finished_at` the time of the
[terminal transition](../features/22-observability-and-debugging.md#stable-metric-contract-and-sink-policy).

Not covered: a pause or a lost claim in the middle of a chain of siblings. The existing test covers
cancellation of a line.
