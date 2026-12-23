# RFC PERF-13 · Derive planner facts from history once

**Implemented · Steps 1 and 2 adopted, step 3 not adopted · Core and Runtime · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

`TimelineFacts` in `engine/core/src/application/plan/timeline_facts.rs` reads weighted choices,
failure routes, timeouts, and errors in one forward pass. `Planner::resume_from_timeline` builds a
planner from that pass, and both the reducer and `Engine::new_planner_for_view` use it. The reducer
goes from five passes per completion to one, and the other planner setups from four to one. The
public accessors keep their signatures.

Step 3, an execution-local projection, is not adopted. The whole restoration of the planner, which
includes this pass, takes 1.6 ms of the 350 ms of CPU of an execution with 160 nodes, and 0.14 ms of
about 60 ms with 40 nodes ([PERF-14](RFC-PERF-14-planner-inputs.md) runs, stage counter
`restoreNanos`). Removing it completely would save less than 0.5 %, which does not justify a cache
that has to be invalidated.

| Field | Record |
| --- | --- |
| Decision | Adopted. CPU falls in long workflows and no workload regresses beyond noise |
| Reproduction | macOS 27, Apple M5 Pro, commit `84954b416` against the candidate built from it; B39 lane `decision_stages`, 10 KiB responses, 30 samples, three pairs in alternating order; public lane `stateless_load`, 10 nodes, 1 KiB, three rounds in each order |
| Correctness | A property test compares the pass with four separate scans over random histories with repeated nodes, malformed leaves, later entries without an error, and timeouts; 2,167 Core and Runtime tests pass |
| Performance | See the table. The public lane stays within ±3 % and the sign follows the run order |
| Deployment | No persisted or wire change. Revert the commit to roll back |

| Nodes | CPU per execution | p50 | Allocated |
| ---: | ---: | ---: | ---: |
| 40 | 81.8 → 80.4 ms (−1.7 %) | 69.8 → 69.6 ms | 110.8 → 110.8 MB |
| 80 | 179.0 → 174.8 ms (−2.4 %) | 142.5 → 140.9 ms | 251.9 → 251.8 MB |
| 160 | 384.9 → 375.7 ms (−2.4 %) | 301.7 → 300.8 ms | 627.5 → 627.2 MB |
| 320 | 894.0 → 862.2 ms (−3.6 %) | 603.8 → 605.1 ms | 1,697.6 → 1,697.7 MB |

These runs also include the assignment cleanup of [PERF-14](RFC-PERF-14-planner-inputs.md). The two
effects were not separated. Three pairs are fewer than the five that the shared protocol asks for.
