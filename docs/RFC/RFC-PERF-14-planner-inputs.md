# RFC PERF-14 · Prepare graph inputs once per reduction

**Partial · Duplicate assignments removed · Runtime and Core · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[command_planner_options](../../engine/runtime/src/transition.rs) clones options and fills
variables, configuration and execution metadata. [apply_pure_transition](../../engine/runtime/src/engine/transition.rs)
fills them again, clones event and context for the planner, then supplies owned variables
to `restore_sharing_outputs`. The command also carries its own variables. Treat those as
a separate semantic input until the update order is proven.

With event 256 KiB, context 32 KiB, configuration 16 KiB and variables 128 KiB, the
identified source operands sum to 256 + 32 + 2 × 16 + 3 × 128 = 704 KiB per reduction.
This is a logical volume estimate. `clone_from` can reuse storage and shared fields can
be cheap. Measure actual allocations before changing ownership.

## Proposed work

1. After PERF-13, assign a single owner for filling the view-derived options. Check that
   the function resolver, limits, execution identity and choice maps still come from
   their correct sources. Remove only assignments overwritten before their first use.
2. Inspect the planner constructor and restoration together. Move values on the last
   consuming use or borrow immutable inputs for the reduction lifetime where feasible.
   Preserve owned public entry points and retry inputs. Avoid retaining an entire view
   through a small borrowed result.
3. Evaluate copy-on-write only for measured read-mostly maps. Charge reference counting
   and first-write copies to the candidate. No new shared wrapper solely for convenience.

## Acceptance and rollback

Vary input, context, configuration and variables independently at constant graph size.
Compare read-only expressions, repeated writes, command overrides, retries and function
memoization. Require one preparation of each view-derived option and identical deltas,
errors and resolver results. Report bytes allocated, CPU and post-drain memory. Keep the
assignment cleanup independently if borrowing changes API shape or extends lifetimes.

## Implementation record

`CompletionOutcome::apply` is now the only place that fills the view-derived options of a reduction.
`command_planner_options`, which filled the same values first, is gone. The planner moves variables,
configuration, and execution metadata out of its options instead of keeping a second copy that
nothing read. The reducer no longer copies variables into the options, because
`restore_sharing_outputs` replaces them before the first use. One reduction now copies variables
once and configuration once.

Event and context are still copied for each planner, because `PlanState` stores them as owned JSON
values. Sharing them is open and needs a workload with large inputs. The measurements are in
[PERF-13](RFC-PERF-13-timeline-facts.md); that workload has small variables and configuration, so
it does not show the effect of this cleanup.
