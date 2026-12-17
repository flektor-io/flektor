# How execution cost scales with workflow size and concurrent executions

Source baseline: `35ba18dd8` (2026-12-14). Recheck each symbol before implementing a change.

## Scope and method

This review asks two questions:

- How does the time to run one execution grow as its workflow gets more nodes and edges?
- How does the cost of each execution grow as more executions run at once, from one or many
  clients?

It is based on a source reading of the activation path and on existing measurement records. It ran
no new benchmark. Where a cost is quoted, its record is linked; everything else is a complexity
derived from the code and is labelled as such. It complements the
[release performance analysis](release-performance-bottlenecks.md), which ranks per-activation costs
at the release cell, and the [algorithmic performance review](algorithmic-performance.md), which
covers other subsystems.

Notation:

| Symbol | Meaning |
| --- | --- |
| N | Nodes in the workflow definition |
| E | Edges (dependencies) in the definition |
| k | Predecessors of one join node |
| T | Timeline entries of one execution; at least one per activation, about 2–3 per node |
| A | Activations of one execution; about N for an acyclic workflow without retries |
| F | Executions in flight for one organization |
| D | Delayed jobs (timers, retries) in the volatile queue |

## Summary

1. **Concurrency.** Every tenant flow-control update writes a few small keys, but the state store
   then reads or copies the whole scope, which holds one marker per in-flight execution. So the cost
   of admitting and releasing one execution grows with F. The PERF-20 benchmark shows it: on the
   volatile store, updates per second fall from about 99,000 with no executions in flight to 1,079
   with 10,000 in flight; on PostgreSQL, from about 250 to 52 (one worker each). Bytes written per update stay near
   250. This is the largest scaling limit found and has no RFC yet.
2. **Workflow size.** The readiness algorithm is already incremental. What grows with N is the work
   done around each activation: rebuilding planner state, scanning the timeline, copying the
   timeline and outputs, and looking nodes up linearly. Each of these is O(N) or O(T) per
   activation, so O(N²) per execution. Allocation already grows faster than node count: in the
   in-process lane, 40 → 120 nodes (3×) raises bytes allocated per execution from 48.9 MB to
   316.2 MB (6.5×) and blocks from 313,028 to 2,122,805 (6.8×)
   ([PERF-16 WP1](measurements/2026-12-07-perf-16-wp1-in-process-lane.md)). At 120 nodes a
   `sample` profile puts the planner and transition terms under 0.5% of on-CPU samples
   ([PERF-13 status](../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md)), so they are
   not the bottleneck at the release cell; no measurement exists above 160 nodes.
3. **Wide joins.** A join with k predecessors re-evaluates its whole readiness formula after each
   predecessor completes: O(k) per completion and O(k²) per join.
4. **Fixed cost per activation.** Every node, including pure computation, goes through queue,
   claim, planner setup, and commit. In the 120-node B39 cell that is about 115–118 claims per
   execution. Running eligible pure successors inside the activation that made them ready removes
   that fixed cost for them and the queue wait between them.

Section [Proposals](#proposals) maps each finding to an RFC.

## Workflow size: nodes and edges

### What is already incremental

- **Readiness.** Completion paths call `Planner::ready_scheduled_from`
  (`engine/core/src/application/plan/readiness_formula.rs`), which evaluates only the dependents
  of the completed node. The candidate set is a bitset (`ReadyNodeSet` in `types.rs`) sized to N.
- **Skip propagation.** `propagate_skip` is a breadth-first walk with a visited set: O(nodes
  skipped + their edges).
- **Compilation, validation, redaction plans, and expression plans** are computed once per
  definition hash and shared (`WorkflowCompiler::global()`, `ValidatedDocumentCache`,
  `CompiledRedaction::for_view`).
- **Delivery reads.** The worker reads a delivery view without history before and after each job
  ([PERF-12 WP13](../RFC/RFC-PERF-12-large-workflow-commit-costs.md)).

### Terms that grow with N per activation

Each row is O(N) or O(T) per activation. Over an execution of A ≈ N activations, it adds O(N²).

| Id | Term | Source (code-confirmed) | Per activation | Existing RFC |
| --- | --- | --- | --- | --- |
| S1 | Planner rebuilt twice per activation, once to run the node (`Engine::new_planner_for_view`, `engine/runtime/src/engine/wiring.rs`) and once to reduce its completion (`apply_pure_transition`, `engine/runtime/src/engine/transition.rs`). Each restore sets statuses by name and calls `rebuild_index`, which clones the status vector. | `plan_state.rs` `restore_from_nodes`, `rebuild_index` | O(N) | PERF-13 WP3–WP5 |
| S2 | Weighted choices, failure-route choices, timeline errors, and timed-out nodes derived by scanning the timeline in each planner build; `node_start_entry` (`engine/runtime/src/engine/core.rs`) scans it again in reverse. | `wiring.rs`, `transition.rs`, `plan_state.rs` | about 8 × O(T) | PERF-13 WP4 |
| S3 | `ExecutionView::node_outputs()` deep-copies every output map, on each completion and on control paths. | `engine/host-api/src/domain/state/snapshot/durable.rs` | O(total output bytes) | PERF-13 WP3 step 1 |
| S4 | `Timeline::push` and `extend` call `Arc::make_mut` on a shared vector, so a commit can copy the whole timeline. | `durable.rs`, `engine/runtime/src/engine/commit.rs` | O(T) | PERF-12 WP12 (second copy removed; first copy open) |
| S5 | `Job::node_spec_ref` finds the node definition with a linear scan of `definition.nodes`. | `engine/runtime/src/engine/core.rs` | O(N) | PERF-13 WP2 |
| S6 | `NodeRun::prepare` clones the node input and walks it to find referenced outputs, although the set is fixed per definition. | `engine/runtime/src/engine/execution/node/run.rs` | O(input size) | PERF-13 WP5 |
| S7 | Choosing the cached input plan compares the whole node input with `==`, twice (`resolve_values_with_function_resolution` and `dependency_names`), and clones `spec.input` even when the cached plan is used. | `engine/core/src/application/plan/planner.rs` | O(input size) | none |
| S8 | `execution_snapshot` and `execution_snapshot_for` clone event, context, config, constants, variables, extension state, and per-node statuses; `resolve_input` builds one even on the flow-control admission path, which uses only the values. | `planner.rs`, `run.rs` | O(N + context size) | partly PERF-13 WP4 |
| S9 | Preconditions are evaluated with `ExpressionResolver::evaluate` on a cloned condition object, which compiles the expression on every evaluation. | `readiness_formula.rs` `failed_precondition` | compile + evaluate | none |
| S10 | `ready_scheduled_for` clones the node's `Arc<NodeDefinition>` and builds an expression environment per candidate. | `readiness_formula.rs` | O(1), constant factor | none |

S1–S6 are in PERF-12 and PERF-13. S7–S9 are new. S10 is a constant factor, listed for completeness.

### Wide joins

A node whose readiness formula is `All` over k predecessors is a candidate each time one of them
completes. Each time, `trigger_satisfied` evaluates all k leaves, and when it is satisfied
`triggered` serializes the formula and collects every satisfied leaf. Cost per join:
O(k) per predecessor completion and O(k²) per join; for k = 1,000 that is about one million leaf
evaluations. Fan-in of this width appears in aggregation steps after a large fan-out.

A pending-predecessor counter per join makes the common case O(1): a leaf that only requires a
predecessor status, without a `match` predicate, decrements the counter when the predecessor reaches
that status, and the full formula is evaluated only when the counter reaches zero or when a leaf has
a predicate. The matched-trigger record must stay identical.

### Fixed cost per activation

The release analysis lists each stage of one activation (queue receive, delivery read, claim,
planner setup, operator, commit). Pure nodes (mappings, conditions, decision tables) do little work
inside the operator, so the fixed stages dominate their cost, and under load each one also waits in
the queue. An activation that completes a pure node and makes a pure successor ready could run that
successor in the same activation and commit both in one transition, as long as journal entries,
timeline order, effect classification, deadlines, and cancellation stay as they would be with
separate activations. This is the "fuse pure computation" prototype in the release analysis; it is
not specified anywhere yet.

## Concurrent executions

### What is already sharded or per execution

- **Execution views** are held in `ShardedExecutionViews`, and commits to one execution serialize on
  its own lane; different executions do not share a lock.
- **Terminal notifications** use a per-execution `watch` signal (`TerminalNotifications` in
  `hosting/src/embedded_host.rs`), so a terminal transition wakes only its own waiters.
- **Volatile queue receive** keeps one deque per execution plus an aging index
  (`engine/runtime/src/local/volatile/job_queue.rs`); the quadratic drain found in the first release
  analysis is gone.

### Terms that grow with concurrent executions

| Id | Term | Source | Growth | Existing RFC |
| --- | --- | --- | --- | --- |
| C1 | Each `StateStorePort::apply` returns the whole scope. The volatile store clones the scope's map under its global mutex and takes the maximum revision by iterating it (`apply_mutation` in `engine/runtime/src/local/volatile/state.rs`). The PostgreSQL store locks the scope row and reads every entry of the scope (`entries_on` in `hosting/src/storage_postgres_implementation/state.rs`). Tenant flow control keeps one marker per in-flight execution in one scope per organization. | measured, see below | O(F) per update | none; PERF-20 changed the layout but not the store |
| C2 | `earliest_due_at` takes the minimum over all delayed jobs on each wait of the queue loop. | `job_queue.rs` | O(D) per wait | none |
| C3 | `oldest_aged_ready` finds a job by linear `position`, and queue bookkeeping builds keys with `transition_id.to_string()`. | `job_queue.rs` | O(jobs of one execution) | none |
| C4 | `CompiledSchemaCache::compile` searches a `VecDeque` linearly and compares whole schemas with `==` after computing a fingerprint. | `connectors/data-validation/src/validation.rs` | O(cache size × schema size) | PERF-19 (fingerprint only) |
| C5 | `ValidatedDocumentCache` takes a global mutex and formats a string key on each lookup. | Host | O(1), contention | none |
| C6 | PostgreSQL state-store and journal statements per transition. | PERF-18 | per transition | PERF-18 |

C1 measured on the PERF-20 split layout
([record](measurements/2026-12-13-perf-20-wp2-split-tenant-layout.md)), updates per second with
4 to 64 workers:

| Executions in flight | Volatile store | PostgreSQL |
| ---: | ---: | ---: |
| 0 | 57,309–60,123 | 166–293 |
| 1,000 | 7,849–8,224 | 132–207 |
| 10,000 | 489–497 | 53–64 |

Bytes written per update are about 240–260 in every volatile cell, so the remaining slope points
to what the store reads, copies, or locks rather than to what flow control writes; no profile has
confirmed it yet. Returning only the
touched entries, keeping the scope's maximum revision incrementally, and taking row locks per key
instead of per scope make an update independent of F. `StateCommit` is public and serialized,
and the remote adapter rebuilds it from a full load, so the change needs a feature 24 decision.

## Proposals

| Finding | RFC | What it does |
| --- | --- | --- |
| No measurement above 160 nodes, of wide joins, or of in-flight counts end to end; no recorded breaking point | [PERF-21](../RFC/RFC-PERF-21-scaling-curves.md) | Scaling curves for nodes, fan-in, in-flight executions, and delayed jobs, a slope guard, and a stress baseline |
| C1 | [PERF-22](../RFC/RFC-PERF-22-state-store-mutation-cost.md) | State-store mutations whose cost does not depend on scope size |
| S7, S8, S9, wide joins, C2, C3, C4 | [PERF-23](../RFC/RFC-PERF-23-readiness-and-queue-algorithms-at-scale.md) | Join counters, plan identity, compiled preconditions, a due-time index, and an indexed schema cache |
| Fixed cost per activation | [PERF-24](../RFC/RFC-PERF-24-inline-pure-successors.md) | Running eligible pure successors inside the activation that made them ready |
| S1–S6 | [PERF-13](../RFC/RFC-PERF-13-completion-reducer-sharing-and-node-index.md), [PERF-12 WP12](../RFC/RFC-PERF-12-large-workflow-commit-costs.md) | Existing work packages; PERF-21 decides whether they leave the final queue |

Order: PERF-21 WP1 first, because it gives every other RFC its before numbers and decides whether
the O(N²) terms matter at the node counts adopters use. PERF-22 can start in parallel, since its
effect is already measured. PERF-23 and PERF-24 follow their PERF-21 curves.

## Expected effect

These are estimates from the complexity, to be replaced by PERF-21 measurements:

- **PERF-22:** admission and release cost flat in F. At 10,000 in flight, volatile updates per
  second would return toward the empty-organization rate, and PostgreSQL toward its 0-in-flight
  rate, limited by PERF-18 statement cost.
- **PERF-13 with PERF-12 WP12:** per-activation setup O(changed) instead of O(N + T). Allocation
  per execution would grow about linearly with N instead of about N^1.7.
- **PERF-23 join counters:** O(k) per join instead of O(k²).
- **PERF-24:** for a chain of pure nodes, one claim, one planner setup, and one commit per run of
  the chain instead of one per node, and no queue wait inside the chain.

## Measurement gaps

- No end-to-end measurement above 160 nodes; the PERF-10 generator produces larger graphs but no
  cell has run them.
- No benchmark of a join wider than the fixture workflows'.
- No end-to-end run with thousands of executions in flight for one organization; the PERF-20 numbers
  come from a focused benchmark of the flow-control store.
- No benchmark of the queue with many delayed jobs.
