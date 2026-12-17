# Execution debugging experience review

Reviewed against `25c65d03` on 2026-11-16. Given one failed or stuck execution, this review counts
the steps and surfaces a user needs to learn which node failed, with what input, how many attempts
ran, why it was retried or compensated, and why a node did not run. It complements the
[operability and diagnosability review](operability-and-diagnosability.md), which looks at the
platform rather than one execution.

## Scope and method

- **Read:** `ExecutionTrace` and its node and attempt records (`engine/domain/src/state/trace.rs`),
  `NodeState`, `AttemptRecord`, and `SkipReason` in the durable snapshot, the timeline, pending
  status, and trace messages in
  [flektor_control_v1.proto](../../transport/proto/flektor_control_v1.proto), the trace and error
  projection in `hosting/src/embedded_host.rs`, the generated [CLI reference](../reference/cli.md),
  [feature 22](../features/22-observability-and-debugging.md), and the
  [stuck workflow guide](../guides/debug-a-stuck-workflow.md).
- **Executed:** nothing. No execution was failed and inspected; field availability is from types.
- **Web research:** none.

## Where each answer lives

| Question | Surface | Field | Steps |
| --- | --- | --- | --- |
| Which node failed? | Terminal result error | `FlektorError.node`, `code`, `phase` | 1 |
| With what error? | Result error, then timeline | `error_code`, `error_phase`, `error_retryable`, `error_id`, `parent_error_id`, `error_message` | 1–2 |
| With what input? | None | The trace has no input field; outputs are captured only if `include_node_outputs` was set at start | Not answerable |
| How many attempts? | Trace | `NodeTrace.attempts[]` with status and timings | 2 |
| Why was each attempt retried? | Snapshot | `NodeState.attemptHistory[].failure`; `NodeAttemptTrace` has no error | 3 |
| Why was it compensated? | Not established | No compensation field in `NodeTrace`; timeline kinds were not enumerated | — |
| Why was a node skipped? | Snapshot | `NodeState.skipReason` (`Precondition`, `Unreachable`, `Cancelled`, `UpstreamSkipped`, `Timeout`, `FlowControl`, `PostApprovalRejected`) | 2–3 |
| Why has a node not started yet? | Pending status, partly | `PendingExecutionStatus.blocked_reason`, `gate`, `queue` describe the execution, not a node's unmet edges | Partly |
| Which edges fired? | Trace | `ExecutionTrace.edges[]` with `from`, `to`, `on` | 2 |

A complete diagnosis of one retried failure therefore takes the result, the timeline, the trace,
and the snapshot: four reads over three shapes.

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| DBG-01 | P1 | Node input is not recorded in any diagnostic surface, and output capture must be requested before the execution starts. | No |
| DBG-02 | P1 | The answer is split across result, timeline, trace, and snapshot; the trace omits the error and skip reason that the snapshot has. | No |
| DBG-03 | P1 | On the default stateless Host a finished execution is purged, so only the returned result and trace remain. | Document |
| DBG-04 | P2 | `GetExecutionTrace` has no CLI command. | No |
| DBG-05 | P2 | "Why has this node not run?" has no per-node answer for a pending node. | No |
| DBG-06 | P2 | The debugging guide is written in RPC names, and workflow logs are discarded unless a sink is configured. | No |

### DBG-01 — No input, and outputs only by prior opt-in

**Evidence:** `NodeTrace` has timing fields, `attempts`, and optional `outputs` with
`output_capture_status`; no field holds resolved input. `trace_for_view` in
[hosting/src/embedded_host.rs](../../hosting/src/embedded_host.rs) adds outputs only when
`view.metadata.include_node_outputs` is true, and that flag is set from the start request
(`hosting/src/embedded_host/control/execution.rs`). Feature 22 states the default omits outputs and
caps capture at 256 KiB.

**Confidence:** verified.

**Impact:** The most common debugging question, "what did this node receive?", cannot be answered
after the fact. A user must reproduce the failure with capture enabled, and still sees upstream
outputs rather than the failing node's resolved input.

**Proposal:** Record a redacted, size-bounded resolved input for failed attempts by default, using
the existing API redaction plan, and allow output capture to be enabled for a retained execution
after the fact. Effort M. Adds an optional field to the trace JSON and to persisted node state
(feature 24); check the bound against the
[resource limits review](resource-limits-and-exhaustion.md).

### DBG-02 — Four reads for one story

**Evidence:** `NodeAttemptTrace` carries `attempt`, `status`, and durations. `AttemptRecord` in
[engine/domain/src/state/snapshot/durable.rs](../../engine/host-api/src/domain/state/snapshot/durable.rs)
carries `error` and `failure` per attempt, and `NodeState` carries `skip_reason`. `TimelineEntry`
carries error code, phase, retryable flag, and error lineage. `durable_error_envelope` builds the
result error from the last failed timeline entry.

**Confidence:** verified.

**Impact:** Users learn three record shapes to explain one retried node.

**Proposal:** Add per-attempt error code and retry decision, skip reason, and compensation link to
`NodeTrace`, so the trace is the single explanation. Effort S–M. Additive JSON fields in a
versioned contract.

### DBG-03 — Stateless default leaves little to inspect

**Evidence:** Feature 22: "An ephemeral host returns the trace before purging state". Both
quickstarts create a stateless managed Host. `ExecutionHandle::result` "consumes the delivery once
and leaves no response or trace in the handle" (Rust SDK guide).

**Confidence:** verified from documentation; purge timing was not executed.

**Impact:** New users on the default Host who do not keep the result object cannot inspect a failed
run afterwards with `execution get`, `timeline`, or `journal`.

**Proposal:** State this in the quickstarts, and consider a short in-memory retention window for
terminal executions in the stateless Host. Effort S for documentation, M for retention (runtime
configuration key, memory bound).

### DBG-04 — CLI lacks the trace

**Evidence:** The `flektorctl execution` command list has `get`, `timeline`, `journal`, `watch`,
`pending`, `export-replay`, and no trace command; a search of `apps/cli/src` for the trace RPC
found no caller. Both SDKs expose it.

**Confidence:** verified.

**Impact:** Operators working from a terminal cannot see attempts and edge traversals.

**Proposal:** Add `flektorctl execution trace` with a compact table and JSON output, or one
`execution explain` command that joins result error, trace, and skip reasons. Effort S.

### DBG-05 — Pending nodes are not explained

**Evidence:** `PendingExecutionStatus` has `gate`, `admission`, `blocked_reason`, and `queue` for
the execution. `SkipReason` exists only once a node is skipped. `flektorctl workflow explain` is an
offline structural view. No operation that evaluates a node's readiness formula against a live
execution was found.

**Confidence:** inferred from the message types; handlers were not all read.

**Impact:** For a join that never fires, the user must read the document and the trace's traversed
edges and work out which input edge is missing.

**Proposal:** Add a read-only "readiness" query returning, per pending node, the unmet terms of its
formula. Effort M. Additive RPC.

### DBG-06 — Guide and logs

**Evidence:** [The guide](../guides/debug-a-stuck-workflow.md) lists `ControlService.*` RPCs and no
CLI or SDK call. Feature 22: workflow logs go "only to a configured `LogSink`. Without that adapter
they are discarded". Metrics must not carry `execution_id` by design.

**Confidence:** verified.

**Impact:** A user with a stuck execution must translate RPC names to their tool, and by default
has no logs for it.

**Proposal:** Rewrite the guide with `flektorctl` and SDK snippets per step, and document a
default development log sink. Effort S.

## Correct behavior verified in source

- A failed workflow returns a typed error with node, code, phase, details, and contract version.
- The timeline keeps error lineage (`error_id`, `parent_error_id`) and can be filtered by node and
  event kind.
- The trace separates queue, execution, retry-delay, and blocked time per node and per attempt.
- Skip reasons are typed, including the upstream node and the flow-control policy.
- Output capture is redacted with the workflow definition and bounded.

## Not established

- The actual content of a trace, timeline, and snapshot for a real failure.
- How compensation appears in the timeline and whether a node records which failure triggered it.
- Whether an OpenTelemetry trace ID can be found from an execution ID, or the reverse.
- Whether `flektorctl execution get` prints `attemptHistory` and `skipReason`.
- Whether the Console, unsupported in 1.0, already renders any of this.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Redacted input capture for failed attempts | DBG-01 | M | Trace JSON, persisted node state | No | Yes |
| P1 | Make the trace the single explanation | DBG-02 | S–M | Trace JSON (additive) | No | Same RFC |
| P1 | Document stateless inspection limits; optional retention | DBG-03 | S / M | Runtime config if retained | Documentation yes | No |
| P2 | `flektorctl execution trace` or `explain` | DBG-04 | S | CLI | No | No |
| P2 | Per-node readiness query | DBG-05 | M | Additive RPC | No | Same RFC |
| P2 | Tool-level debugging guide and default log sink | DBG-06 | S | None | No | No |
