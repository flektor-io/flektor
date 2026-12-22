# RFC PERF-16 · Transfer inline work without copying the frontier

**Proposed · Runtime · Inline chains in either mode · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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
