# Workflow language expressiveness review

Reviewed against `25c65d03` on 2026-11-16. This review contrasts the use cases in
[feature 26](../features/26-use-cases.md) with what a Graph workflow document can express, and
evaluates where the document ends and a Code workflow or a custom operator begins.

## Scope and method

- **Read:** [the authoring schema](../../contracts/1.0.0/schemas/authoring.schema.json),
  [feature 07](../features/07-workflow-definition-and-composition.md), features 03, 14, 26, and 31,
  the control plan types and parser under `engine/application/src/plan/control_flow/`, the delay
  configuration in `engine/application/src/operators/config.rs`, and the shared fixtures under
  `contracts/1.0.0/fixtures/`.
- **Executed:** the five YAML examples below were parsed with `Workflow.fromYAML` and checked with
  `preflight` from the built TypeScript SDK (`sdk/typescript/packages/sdk/dist`). All five returned
  `valid: true` with `structuralOnly: true`. They were not registered on a Host, so Rust's
  authoritative validation and runtime behavior were not exercised.
- **Web research:** none; see [competitive capability gaps](competitive-capability-gaps.md).

## Verdict per construct

| Construct | Verdict | How | Evidence |
| --- | --- | --- | --- |
| Sequence, branch, fan-in | Expresses well | `edges` with `from.all`, `to.any`, `on`, `when`; `match` | `$defs.edge`, `$defs.endpoint` |
| Subworkflows | Expresses well | `workflow_call` with `workflowId`, `version` or `versionTag`, `input.map`, `async`; terminal `defers` | `workflow_call.rs`, `$defs.defer` |
| Dynamic fan-out and join | Expresses well within bounds | `for_each` with expression `items`, `max_concurrency` ≤ 256, `on_error`, `aggregate`; `batch` | `$defs.forEachInput`, `ForEachPlan` |
| Loops with state | Awkward | Node `repeat` (`while`/`until`, `intervalMs`, `limit`) re-runs one node; edge cycles are rejected; multi-node loops need `continue_as_new` or a child workflow | `$defs.repeatPolicy`, feature 07 "Cycles are detected" |
| Error handling by type | Awkward | `retries.retryOn` filters by error code, HTTP status, transport kind, and domain code; an edge can only say `on: failed`, not which error | `$defs.retryOn`, `$defs.edgeOutcome` |
| Compensation | Expresses well | `try` with `body`, `compensate`, `finally`; node `compensateWith`; `onFailure` | `TryPlan`, `$defs.node` |
| Per-step timeout | Expresses well | Node `timeout` in milliseconds | `$defs.node` |
| Per-execution timeout | Not found | `workflow.decisionBudgetMs` exists; no execution deadline field was found | `$defs.workflowMetadata` |
| Long waits | Awkward | `delay` is capped at 24 hours (`MAX_DELAY_MS = 86_400_000`); `wait_callback` TTL is at most 24 hours | `operators/config.rs`, feature 07 |
| Composite waits | Partly | `promise` combinators `all`, `any`, `race`; `wait_event` with its own timeout; "event or timer, whichever first" across node kinds was not found as one construct | `PromiseCombinatorMode`, `wait_event.rs` |
| Variables and data scope | Expresses well, one global scope | `set`/`patch` write workflow variables; `lets`, `consts`; references `@event`, `@context`, `@variables`, `@node`, `@consts` | feature 03 |
| Human approval | Expresses well | `human_task`; no UI | feature 26 |
| Arbitrary computation | Leaves the document | Expressions are a closed operator catalog; anything else is a custom operator or a Code workflow | feature 03 |

## Use cases from feature 26

| Use case | Fit | Limiting construct |
| --- | --- | --- |
| Data pipeline | Good | None in the language; idempotency of `LOAD` is the provider's |
| Durable automation | Good up to 24-hour waits | LANG-01 |
| HTTP, S3, SSH, Kubernetes integration | Good | Error-type routing (LANG-02) |
| Long-running, resumable job | Awkward | LANG-01, LANG-03 |
| Branches and parallelism | Good | Fan-out ceilings (256 concurrent, `maxFanOut` ≤ 64) |
| Human approval | Awkward for approvals that can take days | LANG-01 if the wait is timer-bounded |
| Distributed execution | Not a language concern | — |

## Examples

Fan-in, a per-step timeout, a typed retry, and a failure path:

```yaml
apiVersion: "1.0.0"
workflow:
  id: "order-fulfilment"
  entry:
    - "reserve"
    - "price"
nodes:
  - id: "reserve"
    operation: "core.mapping"
    timeout: 5000
    retries:
      maxAttempts: 3
      backoffMs: 200
      retryOn:
        errorCodes:
          - "NODE_TIMEOUT"
    input:
      sku: "@event.sku"
  - id: "price"
    operation: "core.mapping"
    input:
      amount: "@event.amount"
  - id: "confirm"
    operation: "core.end"
    input:
      sku: "@node.reserve.output.sku"
      amount: "@node.price.output.amount"
  - id: "reject"
    operation: "core.end"
    input:
      reason: "reservation failed"
edges:
  - from:
      all:
        - "reserve"
        - "price"
    to: "confirm"
  - from: "reserve"
    to: "reject"
    on: "failed"
```

Dynamic fan-out with a join:

```yaml
apiVersion: "1.0.0"
workflow:
  id: "notify-all"
  entry:
    - "fan_out"
nodes:
  - id: "fan_out"
    operation: "for_each"
    input:
      items: "@event.recipients"
      as: "item"
      max_concurrency: 8
      on_error: "collect"
      body:
        - id: "render"
          operation: "core.mapping"
          input:
            to: "@item.address"
      aggregate:
        mode: "concat"
        source: "results"
  - id: "done"
    operation: "core.end"
    input:
      sent: "@node.fan_out.output.aggregate"
edges:
  - from: "fan_out"
    to: "done"
```

A single-node loop:

```yaml
apiVersion: "1.0.0"
workflow:
  id: "poll-until-ready"
  entry:
    - "check"
nodes:
  - id: "check"
    operation: "core.mapping"
    repeat:
      mode: "until"
      condition:
        $eq:
          - "@node.check.output.state"
          - "ready"
      intervalMs: 60000
      limit: 30
      onLimit: "fail"
    input:
      state: "@event.state"
  - id: "done"
    operation: "core.end"
    input:
      state: "@node.check.output.state"
edges:
  - from: "check"
    to: "done"
```

Compensation:

```yaml
apiVersion: "1.0.0"
workflow:
  id: "charge-with-undo"
  entry:
    - "saga"
nodes:
  - id: "saga"
    operation: "try"
    input:
      body:
        - id: "charge"
          operation: "core.mapping"
          input:
            orderId: "@event.orderId"
      compensate:
        - id: "refund"
          operation: "core.mapping"
          input:
            orderId: "@event.orderId"
      finally:
        - id: "audit"
          operation: "core.mapping"
          input:
            orderId: "@event.orderId"
  - id: "done"
    operation: "core.end"
    input:
      orderId: "@event.orderId"
edges:
  - from: "saga"
    to: "done"
```

A three-day wait, which the 24-hour cap forces into three nodes:

```yaml
apiVersion: "1.0.0"
workflow:
  id: "remind-in-three-days"
  entry:
    - "day_one"
nodes:
  - id: "day_one"
    operation: "core.delay"
    input:
      durationMs: 86400000
  - id: "day_two"
    operation: "core.delay"
    input:
      durationMs: 86400000
  - id: "day_three"
    operation: "core.delay"
    input:
      durationMs: 86400000
  - id: "remind"
    operation: "core.end"
    input:
      userId: "@event.userId"
edges:
  - from: "day_one"
    to: "day_two"
  - from: "day_two"
    to: "day_three"
  - from: "day_three"
    to: "remind"
```

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| LANG-01 | P1 | Timers are capped at 24 hours, so waits of days or weeks cannot be written directly. | Document before 1.0 |
| LANG-02 | P1 | A failure edge cannot select by error type. | No |
| LANG-03 | P2 | Loops over more than one node have no direct form. | No |
| LANG-04 | P2 | No per-execution timeout was found. | No |
| LANG-05 | P2 | One global variable scope, and control bodies are inline node lists limited to 64 steps. | No |
| LANG-06 | P3 | Feature 07 does not state the boundary with Code. | No |

### LANG-01 — The 24-hour timer cap

**Evidence:** `DelayConfig` in
[engine/application/src/operators/config.rs](../../engine/core/src/application/operators/config.rs)
defines `MAX_DELAY_MS = 86_400_000` and rejects larger values; feature 07 states the same bound for
`until` and a 24-hour maximum TTL for `wait_callback`.

**Confidence:** verified.

**Impact:** Subscription renewals, trial expirations, dunning, SLA escalations, and approvals with a
deadline of days. The workaround is a chain of delays, a `repeat` around a delay, or an external
schedule. Step Functions documents executions of up to one year (source [S1] in the competitive
review), so users arriving from a document engine will assume long timers.

**Proposal:** Raise the cap for durable Hosts, or state the reason for the bound and add a
documented long-wait pattern. Effort S for documentation; M for the cap, which touches persisted
timer state and limits (feature 24) and should be checked against the
[resource limits review](resource-limits-and-exhaustion.md). CAP-00 now documents `continue_as_new`
as the way to keep long waits and loops below the selected timeline cap.

### LANG-02 — No error-typed routing

**Evidence:** `$defs.edgeOutcome` is the enum `succeeded`, `failed`, `skipped`. `retries.retryOn`
accepts `errorCodes`, `httpStatuses`, `transportKinds`, and `domainCodes`. Feature 03 lists `@error`
as available "only in `retry_if`". Whether `when` on a failed edge can read
`@node.<id>.error` was not established.

**Confidence:** verified for the schema; open for `when`.

**Impact:** "On a validation error go to manual review, on a timeout go to retry later" needs an
intermediate `match` node, if the error is readable at all.

**Proposal:** Allow an error-code filter on `on: failed` edges, mirroring `retryOn`. Effort M.
Additive to the authoring schema and the readiness formula; affects document digests only for
documents that use it.

### LANG-03 — Multi-node loops

**Evidence:** Feature 07: "Cycles are detected in `ReadinessGraph`"; `$defs.repeatPolicy` is a node
policy; `continue_as_new` restarts the execution; the limitations section says "arbitrary
edge-based loops ... have not been verified".

**Confidence:** verified.

**Impact:** Poll-then-act loops with two or more steps become a child workflow with `repeat` on the
`workflow_call`, or a Code workflow.

**Proposal:** Add a `while` control node with a `body`, built on the existing control plan and
bounded like `for_each`. Effort M. Additive schema and control plan; persisted control state.

### LANG-04 — Execution-level timeout

**Evidence:** `$defs.workflowMetadata` has `decisionBudgetMs` and `onBudgetExhausted` and no
deadline field. A source search for an execution timeout symbol found none.

**Confidence:** inferred from the absence; start options were not read.

**Impact:** Users cannot say "this order must finish within two hours or fail".

**Proposal:** Confirm whether a start option covers it; if not, add `workflow.timeoutMs` that
cancels the execution through the existing cancellation path. Effort S–M. Additive schema.

### LANG-05 — Scope and nesting

**Evidence:** `set` writes `VariablePatch` into execution variables (feature 07). `for_each`, `try`,
and `batch` bodies are `Vec<Value>` inline node lists; the parser rejects more than 64 body steps
and some nested control nodes (`body.control`, nested `batch`).

**Confidence:** verified for the limits; whether concurrent `for_each` iterations can overwrite one
another's variables was not tested.

**Impact:** Large loop bodies and name collisions in wide documents.

**Proposal:** Document variable visibility inside control bodies and recommend `workflow_call` for
bodies beyond a few steps. Effort S.

### LANG-06 — Where the document should stop

The current boundary is a sound design: the document is a finite graph plus a closed expression
catalog, which is what makes digests, diffs, explain output, and declarative migration possible
(see [workflow evolution and upgrades](workflow-evolution-and-upgrades.md)). Adding general loops
with arbitrary jumps or user-defined functions would remove those properties. LANG-01, LANG-02, and
LANG-04 are gaps inside that design; LANG-03 is a gap only in its bounded form.

**Evidence:** feature 07 limitations; feature 31 scope.

**Confidence:** reviewer judgment.

**Impact:** Users need to know early which workflows belong in Code.

**Proposal:** Add a "document or Code" decision table to feature 07. Effort S.

## Not established

- Rust registration and execution of the five examples.
- The correct reference for the `for_each` binding inside a body step; the example uses `@item`,
  taken from a stream body test, and feature 03 restricts `@item` to `$filter`, `$find`, and `$map`.
- Whether `when` can read a failed node's error.
- Whether start options provide an execution deadline.
- Variable isolation between concurrent iterations.
- Open product question: is the 24-hour cap a deliberate product limit or an implementation bound?

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Long-timer policy: raise the cap or document the pattern | LANG-01 | S–M | Limits, persisted timers | Documentation yes | Yes |
| P1 | Error-typed failure edges | LANG-02 | M | Authoring schema | No | Yes |
| P2 | Bounded `while` control node | LANG-03 | M | Authoring schema, control state | No | Same RFC |
| P2 | Execution timeout | LANG-04 | S–M | Authoring schema | No | Same RFC |
| P2 | Scope and nesting documentation | LANG-05 | S | None | No | No |
| P3 | Document-or-Code decision table | LANG-06 | S | None | No | No |
