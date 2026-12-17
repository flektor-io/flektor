# RFC PERF-24: Running pure successors inside the activation that made them ready

**Status:** Implemented as an opt-in 2026-12-17 (default off), gate cleared: at 120 nodes on PostgreSQL the
inline chain cuts CPU per execution by 43% and engine overhead p50 by 44%
([measurement](../analysis/measurements/2026-12-17-perf-24-wp3-wp4-inline-chain.md)). WP1 (2026-12-16) found 70%
of activations pure, WP2 added `InlineEligibility` and `MAX_INLINE_CHAIN = 32`, the WP3 storage primitive is
`ExecutionJournalStore::commit_delta_chain` (atomic on PostgreSQL), and the WP3 runtime chain follows the head-claim
decision: `Engine` collects the completing node and its eligible ready pure successors on the uncommitted view and
commits them as one chain, falling back to separate activations on any failure. It is enabled with
`inline_chain_limit` on `HostBuilder`, `HostComposition`, and `RuntimeBuilder`. WP4 ran 10,500 differential
comparisons with no mismatch; a PostgreSQL Host test (`apps/playground/tests/postgres_inline_chain.rs`) pins that a chain takes fewer claims and stores the same final view and the same journal rows (sequence, revision, and the whole event including the `before` and `after` snapshots, once the execution id, definition id, hashes, and timestamps are normalized), and the same events through the Host replay API (`replay_execution`), and that cancelling during a chain still reaches a terminal state with no stuck claim or job, and the 1,000-seed, fixed-clock, journal-level comparison, the cancellation, deadline,
and crash tests inside a chain, the replay and audit owner review, and a many-client measurement are still open,
so the default stays off.

**Priority:** **P2, gated.** It removes the fixed per-activation cost for pure nodes, which is most of
the work for mapping and decision chains, but it changes how activations are grouped, so it needs a
measured gain and a differential suite before product work.

**Owners:** `engine/runtime/src/engine/execution/node/run.rs`, `engine/runtime/src/engine/commit.rs`,
`engine/runtime/src/engine/completion/policy.rs`, and the readiness API in
`engine/core/src/application/plan`. The Runtime owner reviews; the replay and audit owners review
WP3.

**Source analysis:** [How execution cost scales with workflow size and concurrent executions](../analysis/workflow-and-concurrency-scaling.md),
"Fixed cost per activation"; [release performance analysis](../analysis/release-performance-bottlenecks.md),
prototype "fuse pure computation".

**Code baseline:** `35ba18dd8` (2026-12-14). Recheck symbols before implementation.

**Dependencies:** [PERF-21](RFC-PERF-21-scaling-curves.md) WP1 for before numbers;
[PERF-16](RFC-PERF-16-single-task-stateless-execution.md), whose single-task path is the stateless
alternative and must not duplicate this work; [AUD-01](RFC-AUD-01-per-node-trace-capture.md) for
per-node traces; [feature 24](../features/24-versioning-compatibility-and-contracts.md) if journal or
timeline shape changes.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), the architecture guide's sections on transitions, journal, and
replay, and the activation path from `handle_job` to `commit_with_lane`. Replay, timeline order,
per-node traces, metrics, deadlines, cancellation, and fencing must be identical to running each
node in its own activation.

## Summary

Each node runs as its own activation: queue receive, delivery read, claim, planner setup, operator,
and commit. In the 120-node B39 cell that is about 115–118 claims per execution. For a pure node the
operator does little, so the fixed stages dominate, and under load each activation also waits in the
queue. This RFC lets an activation that completes a node continue with successors that became ready,
are pure, and run in process, up to a bound, and commit them together.

## Goals and non-goals

Goals:

- One claim, one planner setup, and one commit for a run of eligible pure nodes.
- Observable behavior identical to separate activations: timeline entries and order, journal,
  traces, metrics, results, and replay.

Non-goals:

- Inlining nodes with external effects, suspension, timers, retries pending, or compensation.
- Replacing PERF-16's stateless single-task path.

## Decided design

### WP1. Bound measurement

Measure the share of activations that run a pure operator (`EffectClass::Pure`, or a built-in for
which `is_pure_operation` holds) in the PERF-10 generator at 40, 120, and 320 nodes, and the fixed
per-activation cost from PERF-12 stage attribution. Proceed only if the estimated saving exceeds 20%
of CPU per execution at 120 nodes.

### WP2. Eligibility

**Implemented 2026-12-16.** A node is admitted when its operation is `Mapping`, `Match`, `Set`, `Assert`, or `End`, it dispatches locally with no placement, and it declares none of: flow control, cache policy or contract, cancellation event, breakpoint, response to the caller, timeout, retries, simulation, circuit breaker, repeat, skip route, or a failure route other than fail. The rule is stricter than the text below (any timeout rejects, because the remaining activation budget is not known at compile time). The chain bound is the constant `MAX_INLINE_CHAIN` (32); the CPU-time budget is applied by WP3 at run time.

A ready successor is inlined when all hold: its operator is pure and in process; it has no cache
policy hit to record differently, no flow-control policy, no deadline shorter than the remaining
activation budget, no `waitFor` or suspension, and no retry pending; the execution is not cancelling;
and the inlined chain is below a bound (start at 32 nodes and a CPU-time budget). Eligibility is
computed from the compiled definition, not per activation.

### WP3. One transition for the chain

**Decision (2026-12-16, owner): one claim and one store write that applies m sequential deltas.** The
alternative that commits one transition per chain is rejected because every transition advances
`ExecutionView.revision` by one (`engine/runtime/src/engine/transition.rs`) and the revision is part of
attempt identifiers (`{execution}:{revision}:{node}`), events, journal records, and the committed delta's
`expected_revision`; one revision for m nodes would change all of them, which this RFC forbids. The chosen
shape keeps revisions r+1 to r+m, attempt ids, events, and journal records identical to separate
activations. It removes the claims, queue round trips, delivery loads, tenant admissions, and pin
classifications of the m-1 inlined nodes, and keeps the m delta builds.

**Implemented 2026-12-16 (storage primitive only).** `commit_delta_chain(context, Vec<ChainedTransition>)` validates a non-empty chain of consecutive revisions of one execution (at most 64), then applies every delta in order inside one PostgreSQL transaction through the same code as `commit_delta`, so each keeps its revision, transition id, event, journal row, outbox effects, fencing, and lock fences; any failure rolls the whole chain back. The volatile store reports `supports_delta_chain() == false` because its per-commit job enqueue cannot be rolled back, so the runtime must fall back to separate activations there. Still to do: the runtime chain (claim fencing for inlined nodes, outbox handling for the nodes it does not inline), the remote adapter, and WP4.

**Decision 2026-12-16 (owner): head-claim fencing.** One claim per chain: the head node's claim fences every
delta of the chain, and the inlined nodes take no claim of their own. The runtime consumer is not started. Facts
verified in source for whoever implements it:

- `Engine::txn` and `commit_with_lane` (`engine/runtime/src/engine/commit.rs`) derive both the transition id
  and the fencing ownership of a delta from `context.execution.invocation_id`; the PostgreSQL store checks the
  claim row of `delta.invocation_id`. A chained step therefore needs a commit path that takes the head's
  ownership but its own transition id, which the current single-invocation context cannot express.
- A node's successors are created inside the completion transaction closure
  (`persist_complete_with_skip` in `completion/policy.rs`, through `jobs_for`) and committed with the node's own
  delta; the closure can be retried on conflict, so inlined work cannot run inside it. The chain has to be
  assembled before the head's commit: run the pure successor against the head's would-be snapshot, build its
  delta from that snapshot, and send `[head, successor, ...]` to `commit_delta_chain`.
- Successors that stay on the queue keep their job in the outbox of the delta that makes them ready; an inlined
  successor must not also be enqueued, or another worker would claim it.
- The volatile store has no chain commit, so the differential suite (WP4) runs on PostgreSQL.
- Claiming does not change the view: `Engine::claim_from` (`lifecycle/start.rs`) inserts a claim row through
  `store.claim` and keeps it in `active_claims`; it then checks `view_revision_matches`. The head's claim row
  is therefore all the PostgreSQL fence check needs, provided each chained delta carries the head's
  `invocation_id`, `claim_owner_id`, engine instance, epoch, and fencing token and its own `transition_id`.
- Completion is a pure reduction: `reduce_with_pure(Command::Complete(..))` returns the next snapshot, the
  ready jobs, and the pending invocations from the current view. A chain can fold successive reductions over
  successive snapshots without touching the store, which is how the steps of the chain are built.
- Design correction from the B39 shape (`projection_layers` in `decision_workflow_benchmark.rs`): the mapping
  layers have widths 1, 2, ..., 8 repeating, and every node of a layer depends on all of the previous layer
  (`edges` with `from: {all: previous layer}`). A completion therefore readies a whole layer at once, and only
  a layer of width 1 (one node in 36 of the mapping nodes) has a sole ready successor. A first version limited
  to "exactly one ready eligible job" would chain about 3% of the activations and could not reach the 20% gate.
  The chain has to follow the FIFO frontier instead: run the ready pure jobs in the order they would be
  dequeued (breadth first, the order of `jobs_for`), while no other job of the same execution is ahead of
  them, append each completion's newly ready jobs to the back of the frontier, and enqueue the first
  non-eligible or over-bound job and everything behind it. With one worker per execution this reproduces the
  separate-activation order exactly, which is what the differential suite compares; with concurrent workers
  the order of independent branches was already a race.

Scope found when the work was sized (2026-12-16):

- `TransitionDelta` carries `expected_revision`, `revision`, `claim_owner_id`, `fencing_token`, lock fences,
  and a per-node `transition_id`/`invocation_id`. Applying m of them in one write needs a new
  `ExecutionStore` method (a chain commit taking the ordered deltas and rejecting the whole chain when any
  `expected_revision` or fence fails). That is a published port, so feature 24 applies: API baseline, the
  volatile and PostgreSQL stores, the conformance suite, and the replay and audit review.
- Each inlined node's completion currently creates its successors' jobs through the same commit (durable
  outbox). A chain must keep that for the nodes it does not inline and drop it only for the ones it runs
  in process, or a crash between two nodes would lose a ready successor.
- The saving is bounded by the WP1 figure: the removed terms (claim, admission, delivery load, pin
  classification) are the 34% of on-CPU samples counted there, so the upper bound stays at 24% of CPU per
  execution at 120 nodes (38% with the lock-wait share), before the wave structure of the graph.

Run inlined nodes through the same `NodeRun` stages without the queue and claim, append their
timeline entries and journal records in the order separate activations would produce, and commit
the chain in one transition. Replay reads the same entries; if the journal shape would change, stop
and take a feature 24 decision.

### WP4. Differential suite and measurement

Run every fixture workflow and the PERF-10 generator at 1,000 seeds with inlining on and off on a
fixed clock and id generator, comparing timelines, journals, traces, node states, results, and
replay. Then PERF-21 WP1 and the B39 cell before and after.

## Validation

- WP4 differential suite with no mismatch except measured durations.
- Cancellation, deadline, and crash-recovery tests at every point inside an inlined chain.
- `./scripts/check.sh affected flektor-runtime flektor-core`, `loom`, the full check.

## Compatibility and performance impact

No contract change is intended. Expected effect for a chain of m pure nodes: m − 1 fewer claims,
planner setups, commits, and queue waits.

## Risks and mitigations

- **Longer activations hold a worker.** The chain bound and CPU budget limit it; pure nodes do no
  I/O.
- **Different crash points.** A crash inside a chain loses the whole uncommitted chain, which is
  equivalent to losing the first activation; recovery reruns pure nodes, which is safe by
  definition.

## Rollback

A Host setting disables inlining; with it off the path is unchanged.

## References

- [Scaling analysis](../analysis/workflow-and-concurrency-scaling.md)
- [Release performance analysis](../analysis/release-performance-bottlenecks.md)
- [PERF-16](RFC-PERF-16-single-task-stateless-execution.md)
