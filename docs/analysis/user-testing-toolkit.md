# User testing toolkit review

Reviewed against `25c65d03` on 2026-11-16. This review covers what a Flektor user has for testing
their own workflows. The project's own test suite is covered by the
[test suite quality review](test-suite-quality.md) and is not repeated.

## Scope and method

- **Read:** the Rust SDK testkit (`sdk/rust/src/testkit.rs`), the runtime testkit it wraps
  (`engine/runtime/src/testing/testkit.rs`), the SDK `testing` module in `sdk/rust/src/lib.rs`, the
  fault barriers in `engine/runtime/src/local/fault_injection.rs`, the TypeScript testing entry
  (`sdk/typescript/packages/sdk/src/testing.ts`) and its graph runner
  (`sdk/typescript/packages/core/src/testkit/graph.ts`), the node-test and replay-export session
  methods, [feature 25](../features/25-testing-and-validation.md), and the
  [write and test guide](../guides/write-and-test-a-workflow.md).
- **Executed:** nothing. No user test was written or run against either testkit.
- **Web research:** reused from [competitive capability gaps](competitive-capability-gaps.md),
  consulted on 2026-11-16; source numbers below refer to that document.

## What exists today

| Need | Rust SDK | TypeScript SDK |
| --- | --- | --- |
| Run a Graph in memory | `testkit::run_graph(document, input, options, clock)` behind the `testing` feature | `runGraph` and `SimulationRuntime` from `@flektor-io/sdk/testing` |
| Advance time | `FakeClock::advance(millis)` resumes one suspended `core.delay` | `FakeClock`, also advanced by the runner between retries |
| Mock operators and connectors | `TestkitOptions.operations`: a map from operation name to `fn(&JsonMap) -> HandlerResolution` | `OperationHandler` functions per operation |
| Inject a failure | A handler returns `HandlerResolution::Failure(String)` | A handler throws |
| Inject a store fault or park a commit | `testing::FaultInjector`, `FaultBarrier`, `FaultyExecutionStore` (ten barriers, error or park) | None found |
| Assert on what happened | `Trace`: status, output, per-node status, output, error, attempts, `skipped_reason`, `compensated_by`, timeline kinds, logs, spans, observations | `Trace` type from the same module |
| Test one node on a Host | `diagnostics.start_node_test_handle` | `StartNodeTestOptions`, `NodeTestHandle` |
| Export a recorded execution | `ReplayExport` through the session | `executions.exportReplay` |
| Re-run an export as a regression test | None found | None found |
| Provider fault fixtures | `testing::providers` (`FaultyHttpServer`, `FixtureS3Server`, cancellation harness) | None found |

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| UT-01 | P1 | The Rust testkit is a separate interpreter that executes four built-in operations and delegates every other node, including control flow, to a mock. | No, if documented |
| UT-02 | P1 | The two SDK simulators are independent implementations with different behavior. | No |
| UT-03 | P1 | A recorded execution cannot be replayed as a regression test. | No |
| UT-04 | P2 | Time control covers one delay; schedules, timeouts, and event waits have no clock-driven test path. | No |
| UT-05 | P2 | Fault injection is storage-level and Rust-only; a user cannot simulate "the process died here". | No |
| UT-06 | P2 | No documentation teaches any of this. | No |

### UT-01 — The Rust testkit does not run the engine

**Evidence:** `TestkitSession::drive` in `engine/runtime/src/testing/testkit.rs` at the review
commit strips the
`core.` prefix and matches the operation: `delay` suspends on a virtual timer, `mapping`, `set`, and
`end` complete inline, and every other operation returns `TestkitStep::AwaitingHandler`. The
session keeps its own node table, readiness formulas, and variables. The file contains no retry
loop; `attempts` counts node starts and `compensated_by` is never set, and no code path applies a retry
policy or runs a compensation. `run_graph` in `sdk/rust/src/testkit.rs` at the review commit fails
with "missing handler for operation" when a node has no mock.

**Confidence:** verified by reading; not executed.

**Impact:** A Rust user testing a workflow with `FOR_EACH`, `TRY`, `WAIT_EVENT`, `HUMAN_TASK`,
`WORKFLOW_CALL`, retry policies, or timeouts must mock the very construct they want to test, so the
test passes regardless of how the engine would behave. The trace has fields that suggest retries
and compensation are simulated.

**Proposal:** Offer a test session backed by the real stateless runtime with an injected clock and
operator registry, and keep the current testkit as an explicitly named structural simulator.
Effort M–L. Additive SDK API behind `testing`; no persisted state.

### UT-02 — Two simulators, two behaviors

**Evidence:** The TypeScript runner in
`sdk/typescript/packages/core/src/testkit/graph.ts` at the review commit is a 495-line TypeScript
implementation that applies `RetryPolicy` and advances its clock by
`retryDelay(policy, attempt)`. The Rust testkit does not retry (UT-01). The TypeScript guide calls
these helpers "non-normative test tools". `ARCHITECTURE.md` states that Rust owns workflow
semantics.

**Confidence:** verified for the retry difference; other differences were not enumerated.

**Impact:** The same document and the same mocks can produce different traces in the two SDKs, and
neither is guaranteed to match a Host.

**Proposal:** Back both test entry points with one implementation: the Rust runtime through the
existing native bridge or the Wasm binding. Add a shared conformance fixture that runs one document
through both test APIs and a managed Host. Effort L. No contract change; the test API is additive.

### UT-03 — No replay-based regression test

**Evidence:** `ExportReplay` and `executions.exportReplay` return a redacted `ReplayExport`.
A search for a function that takes an export and a document and reports divergence found only
`run_replay` in the internal conformance adapter (`sdk/rust/src/adapters/service/conformance.rs`).
Temporal documents replaying recorded histories against new code as a test [T5].

**Confidence:** verified for the absence in the public session surface; external for Temporal.

**Impact:** Users cannot check, before deploying a new workflow version, that it is compatible with
executions recorded in production. This is the test that would catch the migration blockers
described in [workflow evolution and upgrades](workflow-evolution-and-upgrades.md) ahead of time.

**Proposal:** Add `testing::replay(export, target_document)` that runs the existing
`MigrationPlan` logic and replay validation offline and returns blockers. Effort M. Additive API;
it makes `ReplayExport` a longer-lived contract, which needs a feature 24 note.

### UT-04 — Time control stops at one delay

**Evidence:** `TestkitSession` holds a single `waiting: Option<WaitingTimer>`. Schedules are Host
operations that require a durable schedule store (`sdk/schedules.md`), and a stateless Host reports
`SCHEDULES_UNAVAILABLE`. No test clock is accepted by `Flektor::create` options in the pages read.
Temporal's test server skips time for timers globally [T5].

**Confidence:** verified for the single timer field; inferred for the missing Host clock injection.

**Impact:** Users with timeouts, parallel delays, cron schedules, or callback TTLs cannot test them
without real waiting or a PostgreSQL-backed Host.

**Proposal:** Inject a controllable clock into the test session from UT-01 and expose
`advance_to_next_timer`. Effort M, after UT-01.

### UT-05 — Crash simulation is not a user feature

**Evidence:** `FaultBarrier` has ten points around offload, commit, promote, flow-control release,
and purge, with `Error` or `Park` actions, exported as `flektor_sdk::testing::FaultInjector`. It
wraps an `ExecutionStore`. No TypeScript export was found. No helper restarts a test Host over the
same store to observe recovery.

**Confidence:** verified.

**Impact:** Users cannot assert that their activity is idempotent under redelivery, which feature 09
makes their responsibility (see FC-03 in the durability review).

**Proposal:** Add a test helper that runs an activity twice with the same idempotency key and one
that drops a completed activity result before commit. Effort M. Additive.

### UT-06 — Documentation

**Evidence:** Feature 25 describes how to validate changes to Flektor itself. The write-and-test
guide has no code. Neither SDK guide shows a test.

**Confidence:** verified.

**Impact:** The toolkit that exists is undiscoverable.

**Proposal:** One tested example per SDK with a delay, a mocked connector, a failure, and trace
assertions; state the fidelity limits of UT-01 and UT-02. Effort S.

## Comparison with other engines

Only Temporal's testing documentation was read for the competitive review; other engines are "not
researched" there. Against that single reference: Flektor has mocking and a fake clock, matching
the basic shape; it lacks global time skipping, history replay as a test, and a test environment
that runs the production engine [T5]. Step Functions documents single-state testing with mocked
errors [S3], which is close to Flektor's node test.

## Not established

- Actual behavior of either testkit on control-flow nodes; conclusions come from reading.
- Whether `SimulationRuntime` (TypeScript) covers constructs that `runGraph` does not.
- Whether Code workflows have a test harness; none was looked for beyond the modules listed.
- Whether the node test works on a default managed Host; the Rust guide says it needs a
  draft-revision source.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Engine-backed test session with injected clock and operators, shared by both SDKs | UT-01, UT-02, UT-04 | L | Additive SDK API | No | Yes |
| P1 | Offline replay and migration check from a `ReplayExport` | UT-03 | M | `ReplayExport` lifetime | No | Same RFC |
| P2 | Redelivery and lost-result helpers | UT-05 | M | Additive | No | Same RFC |
| P2 | Tested examples and fidelity notes | UT-06 | S | None | Recommended | No |
