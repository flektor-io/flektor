# RFC PERF-13 · Derive planner facts from history once

**Proposed · Core and Runtime · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[reduce_completion](../../engine/runtime/src/transition.rs) prepares weighted choices and
failure routes in `command_planner_options`. [apply_pure_transition](../../engine/runtime/src/engine/transition.rs)
rebuilds failure routes from the same view before restoring errors and timeouts. The
[choice helpers](../../engine/core/src/application/plan/mod.rs) traverse matched leaves.
[Error restoration](../../engine/core/src/application/plan/plan_state.rs) walks backward to
select the latest error per node. Timeout restoration walks forward. These scans precede
the measured node restore interval. [PERF-02](RFC-PERF-02-transition-state.md) already
changed output ownership.

For Hᵢ history entries at step i, these five loops visit 5 × ΣHᵢ entries, excluding leaf
processing. If Hᵢ = 2i, 1,000 reductions visit 5,005,000 entries even on a success-only
chain. One pass per reduction still visits 1,001,000 entries.

## Proposed work

1. Remove the overwritten failure-route calculation on this path. Check all entry points
   before assigning responsibility to one helper. Coordinate the options edit with PERF-14.
2. Build the four derived collections in a single traversal. Preserve the exact winner for
   repeated keys in each existing helper. A forward traversal must replace earlier errors
   only when a later entry actually has an error. Keep the existing public accessors.
3. If full scans remain material, prototype a bounded execution-local projection updated
   on committed appends. Require matching run, generation, revision and history prefix.
   Rebuild after truncation, restore, migration, failed publication or ambiguous changes.
   Never persist derived facts as a second source of truth.

## Acceptance and rollback

Count timeline entries and leaves separately at 10, 40, 160 and 320 nodes. Compare all
four collections, ordered jobs and replay after each generated append, including repeated
choices, skipped nodes, timeouts and reruns. Require four scans or fewer after step 1 and
one after step 2. For step 3 require work proportional to appended history on hits, report
misses and retained bytes, and keep the single pass if caching loses under short runs.
