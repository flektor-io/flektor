# RFC PERF-14 · Prepare graph inputs once per reduction

**Implemented · One preparation per reduction, shared event and context · Runtime and Core · Both modes · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

The assignment cleanup was measured together with
[PERF-13](RFC-PERF-13-timeline-facts.md). That workload has small variables and configuration, so it
does not show the effect of the cleanup.

### Shared event and context

An allocation trace of a 40-node execution with a 128 KiB event showed four copies of the event per
node: the planner of the transition, the planner that prepares the next work, the inputs of the retry
policy, and the snapshot given to the connector. The execution view already holds the event and the
context in an `Arc`, and none of the four readers changes them.

`PlanState`, `ExecutionSnapshot`, and the retry inputs now keep that `Arc`. An expression that reads
a path borrows from the shared map. The runtime builds an owned JSON value only when an expression
asks for the whole event or context, or when a retry condition is evaluated. Variables,
configuration, and node outputs keep their owners. No wrapper was added to a public type:
`ExecutionSnapshot` uses the `Arc<JsonMap>` that `ExecutionView` already exposes. Feature 24 records
that change of the Rust API.

The execution still copies the event a few times when it starts, and once for each `core.match`
evaluation. These copies do not grow with the number of the other nodes.

| Field | Record |
| --- | --- |
| Decision | Adopted. Cost no longer follows event size × nodes, and a small event shows no change beyond noise |
| Reproduction | Windows 11 x86_64, 16 threads, rustc 1.100.1, Release; commit `6e6e46b` against the candidate, each built from its own tree and target directory; B39 lane `decision_stages` with `alloc-count`, 10 samples, five pairs in alternating order; `FLEKTOR_BENCH_EVENT_PADDING_BYTES` adds event records that no node reads |
| Correctness | `execution_snapshots_share_the_event_and_the_context_with_the_planner` checks that a snapshot and its planner share one allocation. The Core, Runtime, and Host suites cover expressions, retries, replay, and memoization |
| Performance | See the table |
| Deployment | No persisted or wire change. Revert the commit to roll back |

Medians of five runs:

| Event | Nodes | CPU per execution | p50 | Allocated | Allocations | Peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Default | 40 | 54.7 → 64.1 ms (ranges overlap) | 94.9 → 95.6 ms | 110.6 → 110.6 MB | 529 k → 530 k | 35.2 → 35.3 MB |
| Default | 160 | 340.6 → 353.2 ms (ranges overlap) | 393.4 → 394.4 ms | 620.6 → 620.5 MB | 3.14 M → 3.14 M | 112.4 → 112.7 MB |
| +16 KiB | 40 | 198.4 → 73.4 ms (−63 %) | 110.1 → 108.8 ms | 152.2 → 114.5 MB (−25 %) | 961 k → 561 k | 46.5 → 38.5 MB |
| +16 KiB | 160 | 765.6 → 381.2 ms (−50 %) | 407.8 → 393.9 ms (−3 %) | 765.2 → 624.5 MB (−18 %) | 4.66 M → 3.17 M | 143.4 → 115.5 MB |
| +128 KiB | 40 | 1,056 → 95.3 ms (−91 %) | 169.4 → 110.3 ms (−35 %) | 431.9 → 143.0 MB (−67 %) | 3.85 M → 780 k | 141.6 → 69.3 MB |
| +128 KiB | 160 | 4,545 → 487.5 ms (−89 %) | 709.0 → 411.9 ms (−42 %) | 1,800 → 675 MB (−62 %) | 15.6 M → 3.63 M | 367.0 → 142.8 MB |

Windows reports process CPU in steps of 15.6 ms, so the CPU values of the default event are noisy.
The context stays small in this benchmark; it uses the same code path as the event. Memory after the
drain was not measured.
