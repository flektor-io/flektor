# RFC SDK-10: flektor-kernel, a host-free workflow interpreter

**Status:** **Implementation complete** (2026-12-13); local targeted conformance passes, with full-corpus
Windows and exact-SHA CI evidence pending. The Rust kernel is the `kernel` feature of the published
`flektor-core` package (`flektor_core::kernel`), reexported by `flektor-sdk` as
`flektor_sdk::kernel`. There is no standalone `flektor-kernel` Rust package, and this RFC no longer
proposes one; see [Architecture reconciliation](#architecture-reconciliation-2026-12-07). The npm
`@flektor-io/kernel` package keeps its name. Local packaged-Wasm conformance, a consumer built from
the packaged `flektor-core` crate, and successful TypeScript Host/kernel operator execution now
pass. The 73-case packaged-Wasm corpus passes on Bun/macOS ARM64 and Node on Linux glibc and Alpine;
the browser has a packaged workflow smoke. The managed Host preserves typed `APP.*` operator failure
codes in its terminal envelope and honors their retry classification during execution. Full-corpus
Windows evidence and exact-SHA CI remain open. The size and latency gates are excluded from this
work by the session decision to omit performance RFC work; no result is claimed for them.

**Priority:** **P2**. It serves two kinds of consumer:

- applications that need Flektor's definition format and expression language without embedding a
  Host;
- internal tools that today start a Host only to simulate a definition.

**Owners:**

- `engine/core/src/kernel` (`flektor-core` features `kernel` and `kernel-bindings`): the driver,
  profile, convenience runner, and Wasm binding
- `engine/core/src/application` (`plan`, operator executors) and `engine/core/src/expressions`
- `sdk/rust`: the `kernel` and `kernel-bindings` facade features
- `.github/workflows/release.yml` and `sdk/typescript/scripts/generate-wasm-kernel.ts`: packaging
  and the kernel Wasm build
- `sdk/typescript/packages/kernel`: the new `@flektor-io/kernel` package
- `sdk/typescript/packages/sdk/src/host-operators.ts`: existing TypeScript Host operator contract
- `contracts/1.0.0/fixtures/kernel`
- [ARCHITECTURE.md](../../ARCHITECTURE.md)
- [Feature 07](../features/07-workflow-definition-and-composition.md),
  [feature 24](../features/24-versioning-compatibility-and-contracts.md), and
  [feature 33](../features/33-native-core-bridge.md)

The architecture owner and the SDK owner review it.

**Source analysis:** an adopter runs an existing workflow service whose mapping step evaluates
templates as JavaScript. The adopter wants a middle ground between that and embedding a full Host:

- Flektor's definition format and expressions, interpreted in-process;
- no `eval`;
- I/O kept in the application.

The owner decided on 2026-12-02 to build it as part of Flektor. Flektor uses it internally and also
publishes it for other projects. `flektor-kernel` remains this RFC's name and the Wasm module name;
the Rust distribution is the `flektor-core` `kernel` feature (2026-12-07 reconciliation).

**Code baseline:** `61acab4c` (2026-12-01).

**Dependencies:**

- [AUTH-03](RFC-AUTH-03-offline-semantic-validation.md): offline validation.
- [AUTH-04](RFC-AUTH-04-authoring-profile-value.md): authoring profiles.
- [EXPR-00](RFC-EXPR-00-evaluator-correctness-and-architecture.md).
- [SDK-07](RFC-SDK-07-feature-profiles-and-authoring-default.md): feature profiles.
- [PERF-07](RFC-PERF-07-distribution-footprint.md): size budgets.
- [EXPR-05](RFC-EXPR-05-application-expression-functions.md): `$call` and application functions
  (WP8 only).
- Feature 24.

## How to use this RFC (read first)

Read these first:

- [AGENTS.md](../../AGENTS.md).
- The "Crate responsibilities" and "Public and internal APIs" sections of
  [ARCHITECTURE.md](../../ARCHITECTURE.md).
- [`engine/core/src/application/plan/transition.rs`](../../engine/core/src/application/plan/transition.rs)
  and
  [`engine/core/src/application/plan/headless.rs`](../../engine/core/src/application/plan/headless.rs).

The kernel drives the existing planner and shares workflow semantics with the runtime. The
compatibility guarantee and its preconditions are specified in WP6; retry timing, completion order,
and operation side effects must not be assumed equivalent without evidence. WP8's pure
application-function behavior is in the shared corpus; packaged-Wasm execution remains pending.

## Summary

The kernel exposes a deterministic step protocol, given the same ordered external inputs:

```text
definition + input ──start──▶ run ──next──▶ Pending[calls] ──(caller performs I/O)──complete──▶ next ...
                                         └─▶ Completed{output} | Failed{error}
```

- It evaluates pure nodes itself: `MAPPING`, `MATCH`, `SET`, `ASSERT`, and `END`.
- It returns every other operation as a pending call, with its input already resolved, for the
  caller to perform.
- It calls synchronous, pure application functions from inside expressions through `$call`
  (WP8, EXPR-05).
- It holds no clock, network, storage, secrets, or threads, so it compiles to Wasm and runs
  anywhere.

It is published in three forms:

- **Rust:** the `kernel` feature of the published `flektor-core` package (`flektor_core::kernel`),
  reexported unchanged by the `kernel` feature of `flektor-sdk` (`flektor_sdk::kernel`).
- **npm:** `@flektor-io/kernel`, a Wasm package.
- **Expressions only:** a standalone expression API inside the same npm package, which replaces
  template engines that `eval` code. It accepts the same synchronous application functions as a
  workflow definition.

Inside Flektor, it backs authoring simulation, the playground, and conformance tests.

## Purpose and boundary

This section is normative. Every later section must stay inside it, and a change to it needs an RFC.

### Purpose

`flektor-kernel` lets an application run the decision logic of a Flektor workflow **inside its own
process**:

- no server;
- no database;
- no background threads;
- no `eval`.

The application keeps doing everything that touches the outside world.

The kernel decides and the application acts:

- **The kernel** reads the definition, computes values, chooses the next step, and says which
  external results it needs.
- **The application** performs those operations (HTTP, cache, tokens, queues), returns the results,
  and supplies the time.

It is meant to be the lightest way to adopt Flektor definitions: an application that today
interprets its own JSON workflows replaces its interpreter with the kernel and keeps its I/O code.

### Internal and public at the same time

The kernel is one implementation with two kinds of user:

- **Flektor itself.** The kernel is part of the Flektor workspace and is built from the same
  planner, executors, and expression evaluator as the runtime. Flektor uses it for:
  - authoring simulation (`simulate.ts`);
  - the playground;
  - the conformance corpus;
  - previews in tools built on Flektor.
- **Other projects.** The kernel is published as the lightweight way to use Flektor definitions
  without a Host:
  - for Rust, `flektor-core` with its `kernel` feature, without a dependency on `flektor-sdk`,
    `flektor-runtime`, or `flektor-host`; the SDK reexports the same module through its `kernel`
    feature;
  - for JavaScript and TypeScript, `@flektor-io/kernel`.

Applications provide and register their own operation handlers; the initial release bundles no
first-party I/O connectors.

Both uses run the same code. There is no separate "lite" fork, and no behavior that exists only for
external users. The kernel is versioned and released in lockstep with Flektor, and the published
API and the `kernel.v1` profile are contracts under feature 24.

### What the kernel does

| Capability | Example |
| --- | --- |
| Transform JSON | Build a request body from the event (`MAPPING`, `resolveTemplate`) |
| Compute | Scores, instalments, dates, percentages (`$math`, decimal operators) |
| Decide | "Score ≥ 700 approves, ≥ 500 goes to review, otherwise reject" (`MATCH`, edge `when`) |
| Validate | "The amount must be positive", with a stable error code (`ASSERT`) |
| Order steps | Sequence, parallel branches, joins, failure edges, completion policy |
| Request external work | "Run `app.http_request` with this input" (a pending call) |
| Retry | Deferred to a later profile after runtime parity is demonstrated |
| Call application functions | `$call` to synchronous, pure application functions (WP8) |
| Explain | Status, output, and attempts of every node (`inspect`) |

### What the kernel does not do

| Not in the kernel | Reason | Where it goes |
| --- | --- | --- |
| HTTP, databases, queues, files | The kernel performs no I/O | An operation that the application implements |
| State between executions | The kernel has no storage | The application's store, or a Flektor Host |
| Survive a restart mid-execution | The kernel is not durable | A Flektor Host with persistence |
| Wait minutes, hours, or for events | No timers or signals | A Flektor Host |
| Shared result cache or circuit breaker | They need shared state | Application operations, or a Host with LANG-01 and LANG-03 |
| Child workflows, human tasks, durable loops | They belong to the durable runtime | A Flektor Host |
| Read the clock or secrets | Determinism; no secret store | Passed in by the application as `now` and input |
| Run code written inside a definition | That is `eval` | Functions registered in application code (WP8) |
| Background work, threads, or scheduling | The kernel runs only inside `next` | The application |

### Decision rule

- **An execution that starts and ends within one request**, and only needs to fetch things and
  decide, fits the kernel.
- **An execution that must wait, remember, or survive a crash** needs a Flektor Host.

A definition accepted by `kernel.v1` can run on a compatible Host when the same operation contracts
and required capabilities are available. The guarantee and its limits are specified in WP6. `$call`
uses the EXPR-05 application-function contract and is included in the shared conformance corpus.

### What "lightweight" means

These are acceptance criteria for WP5, not aspirations:

- **Size.** The `@flektor-io/kernel` Wasm is at most 1.5 MB uncompressed and 600 KiB gzip. The full
  SDK Wasm is about 4.1 MB in a local build at `61acab4c`.
- **Dependencies.** No npm runtime dependencies, no native code, no post-install step.
- **API surface.** The public facade offers compilation, the step protocol, cancellation,
  inspection, expression evaluation, and a convenience runner; Wasm handles have explicit disposal.
- **Synchronous core.** The step API is synchronous. Convenience runners are asynchronous and
  coordinate application handlers and cancellation; their overhead and dependencies are measured.
- **Cold start.** `compileDefinition` for a 50-node definition takes under 5 ms, and the compiled
  definition is reused across runs.
- **Per-run overhead.** The kernel's own work for a 50-node definition, excluding handler time, is
  under 1 ms at the median on the reference container cell of PERF-10.

## Evidence

This analysis was recorded at the code baseline `61acab4c`. Paths name the current owners after the
ARCH-01 package consolidation; the former private crates `flektor-application`,
`flektor-expressions`, and `flektor-domain` are now modules of `flektor-core` and
`flektor-contracts`.

- **The pure transition core exists.** `TransitionKernel` holds a `Planner`, and
  `apply(TransitionInput)` returns `KernelTransition { statuses, outputs, ready, … }`
  (`engine/core/src/application/plan/transition.rs`). The runtime wraps it with persistence,
  sagas, claims, and timeline.
- **A headless driver existed but took completions as input.**
  `HeadlessExecutor::execute_partial` advances a `Planner` with externally supplied completions,
  `PartialExecutionLimits { max_steps: 100, max_output_bytes: 16 MiB }`, and stop reasons
  `Completed | StepLimit | OutputLimit | InputExhausted`
  (`engine/core/src/application/plan/headless.rs`). It does not evaluate nodes itself.
- **Pure node logic lived behind async operators.** The `MAPPING`, `SET`, `ASSERT`, and `END`
  executors implement an async `NodeOperator` interface and use port types. `MATCH` is a control
  node.
- **The application layer does not run infrastructure** (ARCHITECTURE.md). Its Tokio use is limited
  to `rt`, `sync`, and `time`.
- **The SDK's Wasm build already compiled the application layer for `wasm32-unknown-unknown`.** It
  builds `flektor-sdk` with `bindings,yaml`, profile `release-size`
  (`sdk/typescript/scripts/generate-wasm.ts`).
- **The SDK Wasm binding had no workflow or expression evaluation export.** The Code VM already used
  a step-and-notify interface (`progress`, `notify`, `invoke`), which is the model this RFC follows.
- **Authoring simulation started a full test session.** `simulateWorkflowDocument` in
  `sdk/typescript/packages/authoring/src/simulate.ts` used `TestSession` from
  `@flektor-io/sdk/testing`.
- **Six Rust packages are publishable today:** `flektor-contracts`, `flektor-plugin-sdk`,
  `flektor-core`, `flektor-runtime`, `flektor-host`, and `flektor-sdk` (ARCHITECTURE.md, "Cargo
  packages, source modules, and entry points"). They package directly from their source manifests;
  there is no assembly step. At the baseline only `flektor-sdk` and `flektor-plugin-sdk` were
  published products.

## Goals and non-goals

Goals:

- Publish an independently usable Rust API as a lightweight Flektor distribution: the `kernel`
  feature of `flektor-core`, usable without `flektor-sdk`, `flektor-runtime`, or `flektor-host`.
- Interpret Flektor definitions that fit a declared **kernel profile**, with the compatibility
  guarantee and conditions specified in WP6.
- Keep a sans-I/O step interface. The caller performs every external operation and supplies time.
  Provide an optional convenience runner for application handlers in Rust and TypeScript.
- Provide a standalone expression API for JSON templating and evaluation without `eval`.
- Use the same validator as the full Host, so a definition valid for the kernel is valid for a
  Host with the same operations.
- Keep a small Wasm package with its own size budget, usable in Node, browsers, and Alpine.
- Make the kernel the engine for authoring simulation and the playground.
- Let applications extend expressions with their own pure functions, with the same syntax as the
  full runtime.

Non-goals:

- Durability, replay storage, scheduling, timers, waits, signals, child workflows, locks, entity
  state, hooks, sagas, or secrets.
- Node policies that need shared state (`cache`, `circuitBreaker`, `idempotency`). Definitions that
  use them are rejected under the kernel profile. First-party I/O connectors are not included;
  applications implement and register their own operation handlers.
- Replacing the runtime's own use of `TransitionKernel`.
- A second definition format.
- Function source code inside definitions, and asynchronous functions inside expressions.

## Decided design

### WP1. Standalone expression API

Expose the evaluator in `engine/core/src/expressions` as a stable, minimal API.

- **`resolve(template, env)`** resolves a JSON value whose leaves may be references (`@…`) or
  single-key operator objects (`$…`), as node inputs are resolved today
  (`ExpressionResolver::resolve_owned`). This replaces template engines.
- **`evaluate(expression, env)`** evaluates one expression.
- **`compile(expression)`** returns a reusable compiled handle, through the existing plan cache.
- **The environment** is `{event, context, variables, consts, now}`. These standalone calls have no
  workflow, so `@node`, `@secret`, `@outcome`, and `@execution` are rejected with
  `FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE`. Inside a definition run (WP3), `@node` and
  `@execution.id` are available as in the runtime, and `@secret` is still rejected.
- **Limits** are the evaluator's existing budget, plus caller-supplied
  `maxOutputBytes` (default 1 MiB) and `maxDepth` (default 64).
- **Time:** time-dependent operators read `now` from `env.now` (RFC 3339). Without it they fail
  with `FLEKTOR.KERNEL.CLOCK_REQUIRED`. The kernel never reads a clock.

### WP2. Kernel profile

The kernel profile is defined with the AUTH-04 authoring profile mechanism. It allows:

- **Control and pure nodes:** `MAPPING`, `MATCH`, `SET`, `ASSERT`, `END`.
- **External operations:** operations listed in the profile catalog. TypeScript Host operators use
  the existing descriptor and registration contract described below; the low-level step API can
  also be driven by an application-provided catalog. Descriptor effect and error classification
  are preserved rather than replaced by a new retryable-operation flag.
- **Edges:** edges with `when`, failure edges (`on: failed`), and the completion
  policy and `responseNode`.
- **Node policies:** the initial `kernel.v1` rejects retries and timeouts. Add them to a later
  versioned profile only after their runtime semantics, error classification, timing, cancellation,
  and conformance are specified and demonstrated; no accepted policy is silently ignored.

Everything else is rejected at validation with `FLEKTOR.KERNEL.UNSUPPORTED_FEATURE`, with a path
and a reason. The profile is versioned (`kernel.v1`) and published under
`contracts/1.0.0/profiles/`. Later RFCs can add `FOR_EACH` and `TRY` over pure bodies.

### WP3. The driver (`engine/core/src/kernel`, `flektor_core::kernel`)

The following is an interface sketch; final names and types are subject to API review:

```rust
pub struct KernelDefinition; // validated and compiled
pub struct KernelRun;
impl KernelDefinition {
    pub fn compile(document: &[u8], profile: &KernelProfile) -> Result<Self, KernelError>;
}
impl KernelRun {
    pub fn start(definition: &KernelDefinition, input: Value, options: RunOptions) -> Result<Self, KernelError>;
    pub fn next(&mut self) -> Result<KernelStep, KernelError>;
    pub fn complete(&mut self, call: CallId, result: CallResult, observed_at: DateTime<Utc>) -> Result<(), KernelError>;
    pub fn advance_time(&mut self, now: DateTime<Utc>) -> Result<(), KernelError>;
    pub fn cancel(&mut self) -> Result<(), KernelError>;
    pub fn inspect(&self) -> KernelInspection;
}
pub enum KernelStep {
    Pending(Vec<PendingCall>),
    Completed { status: WorkflowStatus, output: Value },
    Failed { error: KernelFailure },
    Cancelled,
}
```

**State and time contract:**

- `start` creates a run with a caller-supplied execution ID and initial time. `next` executes ready
  pure work in planner order until it reaches pending external work or a terminal state.
- Each pending call has a unique call ID, execution ID, node ID, operation name, resolved input,
  and attempt number. `next` returns a snapshot of all outstanding calls; repeated reads retain the
  same IDs and do not authorize a second dispatch. The driver tracks which IDs it has dispatched.
- `complete` accepts exactly one result for an outstanding ID and applies the transition. Unknown,
  duplicate, and late completions return stable, distinguishable errors without changing state.
  `next` can expose newly ready work even while other calls remain outstanding.
- `advance_time` and completion timestamps are caller supplied, never move backwards, and define
  expression time; no implicit wall clock is read. A terminal or cancelled run cannot advance or
  accept results. `inspect` and repeated `next` calls report its terminal state.
- `cancel` transitions the run to `Cancelled`, invalidates outstanding call IDs, and is idempotent.
  The convenience runner requests cancellation of active handlers and stops dispatching new work.
  A handler can ignore cancellation or already have produced an external effect; neither cancellation
  nor a timeout can guarantee rollback or termination of that work.
- Pending calls may complete in any order. Do not promise order-independent results: variable
  updates, branch readiness, completion policy, and supplied times can make order observable. A
  run can be reproduced only with the same ordered completions, timestamps, inputs, and deterministic
  handler and function results. WP6 compares matching ordered stimuli with the Host.

**Handler and resource contract:**

- The application registers handlers for every operation referenced by the compiled definition.
  The convenience runner checks registration before starting; a missing handler fails before any
  operation is dispatched. Low-level drivers have the same obligation. No Flektor I/O connector is
  included in the initial kernel distribution.
- Handlers receive the call metadata and a cancellation signal. They return a JSON value or a typed
  failure with stable code and classification; messages are redacted by default. The runner converts
  thrown exceptions and rejected futures into failures without abandoning other outstanding calls.
- The catalog specifies input and output schemas. Validate resolved input before dispatch and output
  before applying completion using the same supported schema profile as the Host. A mismatch fails
  the node with a stable diagnostic and never silently changes the value. Conformance tests establish
  matching Host behavior before publication.
- `KernelLimits` bounds definition and input bytes, expression depth and evaluation work, total
  steps, output bytes, pending calls, and retained per-run state. The initial existing targets are
  1,000 steps, 16 MiB output, and 64 pending calls. The prototype measures and proposes the other
  concrete defaults and stable limit errors before the public profile is frozen. Limits are enforced
  before allocation or retention where practical; boundary tests cover each one.
- The convenience runner separately bounds concurrently active handlers and documents its default
  and queue behavior. Limits do not interrupt synchronous callbacks or control memory allocated by
  application handlers. The application owns idempotency and safe retry of external side effects.
- Inspection and optional events expose execution ID, node, attempt, status, and stable error code.
  Inputs, outputs, and handler error messages are omitted by default; any opt-in payload capture is
  explicitly bounded and redacted. Wasm exposes explicit disposal for run and definition handles,
  including defined behavior after disposal; applications must release handles.

The kernel module starts no Tokio runtime and spawns no tasks; the synchronous step API and the
convenience runner run on the caller's executor (the example uses `futures::executor::block_on`).
The `kernel` feature implies `flektor-core/full`, which still links the optional `tokio` dependency
used by the shared application layer. Record the direct and transitive dependency closure of
`flektor-core --no-default-features --features kernel` before claiming a port-free or Tokio-free
dependency graph.

### Shared TypeScript Host operator integration

The existing TypeScript SDK exposes `defineHostOperator` and `HostOperatorError` from
`sdk/typescript/packages/sdk/src/host-operators.ts`. A defined operator combines `kind`, version,
input/output schemas, effect declaration, limits, sensitive paths, and its `run` function. The
current Host runtime in `sdk/typescript/packages/sdk/src/host.ts` invokes it through the PortBridge,
using a Node-specific implementation. This is a useful existing extension contract, not a generic
contract for every plugin or connector. Reuse the same operator definition and handler for the
kernel's TypeScript convenience runner; do not create a second operator-definition API.

- Extract the existing definition, error class, normalization, and validation into one shared source
  owner usable by the SDK and the kernel package. Preserve existing SDK imports and behavior.
  Bundle the shared source in both distributions if needed to retain the kernel's zero npm runtime
  dependencies; do not make the kernel depend on `@flektor-io/sdk`, `koffi`, Node-only APIs, or Host
  infrastructure. The existing `@flektor-io/types` workspace package is private, so verify the
  published bundle resolves its actual runtime helpers without an unpublished dependency.
- The kernel runner registers the same `DefinedHostOperator` values and passes its descriptors to
  validation. Keep kind namespace and version rules, effect class, schema, default and size limits,
  sensitive paths, and `HostOperatorError` code/retryable behavior aligned with the existing Host
  contract. Distinguish descriptor limits such as per-operator timeout and concurrency from workflow
  node retry/timeout policies, which the initial kernel profile still rejects.
- Implement a small environment-neutral invocation adapter, or extract a shared invocation core if
  the prototype demonstrates it is smaller and preserves Host behavior. Do not copy Host transport,
  metrics, or process lifecycle. The adapter supplies execution ID, invocation ID, node ID, attempt,
  effect key, deadline when available, and cancellation signal. Establish effect-key derivation and
  deadline semantics against the existing Host implementation before claiming compatibility. An
  effect declaration describes the operator; it does not make external work durable or idempotent.
- The application may supply a secret resolver with the same authorization rules. Without one,
  a permitted secret lookup returns the existing `APP.HOST_OPERATOR.SECRET_UNAVAILABLE` failure;
  an unlisted handle returns `APP.HOST_OPERATOR.SECRET_UNAUTHORIZED`. The kernel does not gain a
  secret store or `@secret` workflow references. The current descriptor does not declare all runtime
  secret requirements, so registration cannot guarantee that a handler will never request one.
- Enforce compatible per-operator byte limits, concurrency, cancellation, and descriptor timeout;
  map typed and thrown failures to the existing codes. A timeout aborts the handler's signal and
  stops waiting, but cannot undo effects or interrupt synchronous JavaScript. Do not claim node
  timeout or retry support. Compare Host behavior for busy, timeout, late results, sensitive paths,
  and cancellation; a missing capability must fail explicitly, never be silently ignored.
- Gate release on a proof using the same operator object, handler, and compatible workflow in Host
  and kernel, without importing the full SDK from the kernel consumer. Test schemas, values, error
  codes, identity/effect context, limits, cancellation, and secret-resolver cases. Check Node and
  browser support and measure build graph, bundle/Wasm size, startup, dispatch overhead, and the
  PERF-17 short suite. If the adapter cannot meet the existing size and isolation budgets without
  behavior drift, defer this integration and record the failed evidence; do not ship a duplicate
  public operator model or weaken the budgets silently.

This integration targets TypeScript Host operators. Rust's existing plugin and operator contracts
are not automatically interchangeable with TypeScript handlers; no Rust equivalence is asserted
without a separate design and conformance evidence.

### WP4. Rust exposure

Expose the kernel through the `kernel` feature of the published `flektor-core` package as
`flektor_core::kernel`; `kernel-bindings` adds the Wasm binding. No additional Rust package is
created: the workspace keeps its six publishable Rust owners, and there is no assembly step that
could emit a standalone crate. A kernel-only consumer depends on `flektor-core` with
`default-features = false, features = ["kernel"]` and must build without `flektor-sdk`,
`flektor-runtime`, or `flektor-host`. `flektor-core`'s published manifest depends only on
`flektor-contracts` among workspace packages.

The `flektor-sdk` feature `kernel` reexports the same module as `flektor_sdk::kernel`
(`kernel-bindings` reexports `kernel_wasm_binding`). It does not imply `runtime`. Because the SDK
reexports the `flektor-core` module rather than assembling a copy, the two paths name identical
types, and an application may use either. The public API is tracked in the `flektor-core` and
`flektor-sdk` `all-features` baselines under `api/public-api/`, and feature 24 records the kernel
API and `kernel.v1` as contracts owned by `flektor-core`.

Provide a Rust convenience runner that registers application handlers and runs a compiled definition
as an async operation. Its async integration is optional and does not require a specific runtime in
the synchronous kernel. Its dependency, timer, concurrency, cancellation, and ownership requirements
must be documented. Publish a runnable external-consumer example with two handlers, a successful run,
and a typed handler failure; the lower-level step API remains available.

The kernel is released with `flektor-core` in lockstep with the other Rust packages under the
registry version policy in REL-01; that package version is distinct from the version of `kernel.v1`
and `contracts/1.0.0`. The existing release workflow packages each of the six manifests. Before
publication, verify the `flektor-core` feature combinations, dependency closure, MSRV, SemVer
baseline, and a clean external consumer that builds the kernel feature from the packaged
`flektor-core` artifact rather than from a workspace path. Publishing itself remains a release-owner
action.

### WP5. npm package `@flektor-io/kernel`

- **Build:** a separate Wasm build of `flektor-core` with `--no-default-features --features
  decimal,kernel-bindings`, profile `release-size`, so the kernel Wasm never compiles the SDK,
  runtime, or Host. `generate:wasm-kernel` (`sdk/typescript/scripts/generate-wasm-kernel.ts`)
  generates it beside the existing Wasm, and the release workflow measures the same build.
- **JavaScript API:**

  ```ts
  import { compileDefinition, runToCompletion } from '@flektor-io/kernel';

  const definition = compileDefinition(json, { operations: catalog });
  try {
    const result = await runToCompletion(definition, input, handlers, {
      now: new Date(), executionId, maxConcurrency: 8,
    });
    // Handle the terminal result or a typed failure.
  } finally {
    definition.dispose();
  }
  ```

  The runner validates handler registration before dispatch, bounds concurrency, propagates a
  cancellation signal, and maps handler failures to node failures. It accepts the shared TypeScript
  Host operator definitions under the integration gate described above. Its timer and cancellation
  behavior must match the selected profile; the initial profile rejects retries and timeouts.
  Include a runnable external-consumer example with two handlers and a failure case. Define the
  lifetime and disposal of run handles as well as compiled definitions.
- **Footprint:** no native code, no `koffi`, and no native runtime assets. Works on glibc, musl, and in
  browsers; the package includes its required Wasm binary.
- **Size budget:** an entry `wasm/kernel` in `scripts/config/size-budgets.json`, from a measured
  baseline under the PERF-07 rule. The target is under one third of the full SDK Wasm. If the
  kernel build exceeds the budget, narrow the `flektor-core` feature graph used by
  `kernel-bindings`; do not add a Rust package. An unmet budget remains a failed release gate and is
  recorded, not relaxed silently.

### WP6. Conformance with the full runtime

A `kernel.v1` definition is portable to a Host that supports the same profile, operation contracts,
and capabilities. For identical input and ordered operation results and timestamps, compare the
observable workflow behavior the two implementations actually share: emitted operation names,
inputs and attempt numbers, terminal status and output, node statuses, and stable error codes and
classifications. Host configuration, scheduling, operation implementation, concurrency and external
side effects remain application responsibilities. Different completion orders or times are different
stimuli and may produce different results; do not claim identical timing or schedules.

The initial profile rejects retry and timeout policies. A later profile may add them only after
sharing or explicitly reconciling the Host's retry classification, backoff including jitter, time
and timeout semantics, and cancellation. The runtime currently applies jitter; deterministic tests
must control the relevant randomness rather than silently substitute no jitter. Until EXPR-05 is
supported by the Host, `$call` is an explicit kernel-only exception, and its Host conformance is
pending rather than passing.

Add `contracts/1.0.0/fixtures/kernel/`: definitions, inputs, operation catalogs, ordered stimuli
with results and times, and expected calls, states, outputs, and errors. Rust kernel, Wasm kernel,
and `TestSession` runners execute the shared cases. Include at least 60 meaningful cases covering
all accepted nodes, conditions, failure edges, completion policies, schema failures, limits, and
parallel branches. Test permutations of completion order, competing variable updates, and repeated
or late completions. Compare each ordering with the corresponding Host ordering, rather than
assuming different orderings have the same result. Future retry and timeout fixtures must cover
classification, jitter, cancellation, and late results before those policies are accepted.

### WP7. Internal adoption and documentation

- **Authoring simulation.** `simulateWorkflowDocument` uses the kernel when the document fits the
  kernel profile, and falls back to `TestSession` otherwise. The result says which engine ran.
- **Playground.** Add a kernel scenario level.
- **Documentation.**
  - Feature 07 adds "Running definitions without a Host".
  - Feature 33 lists the package.
  - Feature 24 records the profile and the API as contracts.
  - Feature 28 records what the kernel does not support.

### WP8. Application functions

Applications register synchronous, pure functions that definitions call through `$call`. The syntax,
the `functions` declaration, the validation diagnostics, and the limits are those of
[EXPR-05](RFC-EXPR-05-application-expression-functions.md). This WP only adds the kernel side.

```ts
const definition = compileDefinition(json, {
  operations: catalog,
  functions: {
    'app.frenchInstallment': { version: '1', args: 3, fn: (p, r, n) => p * r / (1 - (1 + r) ** -n) },
  },
});
```

```rust
let profile = KernelProfile::v1()
    .with_function("app.frenchInstallment", "1", 3, |args: &[Value]| -> Result<Value, FunctionFailure> { ... });
```

- **Compile-time checks.** Every function declared by the definition must be supplied with the same
  name, version, and arity. Otherwise `compile` fails with `FLEKTOR.EXPR.FUNCTION_UNREGISTERED`.
  `KernelProfile` exposes the registered list, so authoring validation can use it as the profile
  function list.
- **Resolution.** The kernel installs a resolver that calls the function directly and returns
  `Ready` or `Failed`. It never returns `Missing`, so there is no rerun. In Wasm, the JavaScript
  function is called synchronously through an imported callback.
- **Rejected functions.** A function that returns a promise fails with
  `FLEKTOR.KERNEL.FUNCTION_ASYNC`. A function that throws fails with
  `FLEKTOR.EXPR.FUNCTION_FAILED`, using the error's `code` property when it matches
  `^[A-Z][A-Z0-9_.]*$`.
- **Value conversion.** Values cross the boundary as JSON. JavaScript callbacks reject unsafe
  integer numbers; exact decimal values must be represented as strings. Function declarations do
  not have a `decimal` option.
- **Limits.** EXPR-05's call count, argument bytes, and result bytes apply. The kernel adds no
  timeout of its own, because it cannot interrupt synchronous JavaScript. The documentation says
  that functions must be fast.
- **Standalone expressions.** `resolveTemplate` and `evaluate` (WP1) accept the same `functions`
  option, without a definition declaration.
- **Inspection.** `inspect()` reports the number of calls per function.

EXPR-05 provides the Host contract for `$call`. The shared corpus now includes a declared function
and verifies its resolved output in both the Rust kernel and the Rust SDK `TestSession`.

## Adopter integration guide

This section shows how an application that runs its own JSON workflow interpreter moves to the
kernel. It uses neutral names.

### Mapping typical tasks

| Task in the application's current format | Kernel form |
| --- | --- |
| Template mapping (JavaScript templates) | `MAPPING` node, or `resolveTemplate` |
| Formula (math library) | `$math` and the arithmetic and decimal operators |
| Conditional | `MATCH` node, or edges with `when` |
| Input validation | `ASSERT`; for JSON Schema, an operation backed by the existing validator |
| HTTP request | Operation `app.http_request`, handled by the application's HTTP client |
| Service token | Operation `app.get_token`, handled by the application's token client |
| Result cache lookup | Operation `app.cache_get` (and `app.cache_put`), handled with the application's Redis |
| Circuit breaker before and after | Operations `app.breaker_check` and `app.breaker_record`, with the existing Redis logic |
| Small shared helper function | `$call` (WP8) |
| Large or I/O-bound helper | An operation |

### Two-step adoption

1. **Expressions only.** Replace the template engine and the math library with `resolveTemplate`
   and `evaluate`, and leave the application's workflow interpreter unchanged. This removes `eval`
   and checks Flektor's expression language against real definitions before anything else
   changes.
2. **Whole definitions.** Rewrite the definitions in the Flektor format and replace the
   interpreter with `compileDefinition` and `runToCompletion`, with one handler per operation.
   Compile each definition once and cache it by definition hash.

Before step 2, inventory every function that the current templates and formulas use, and map each
to a catalog operator, a `$call` function, or an operation. Any gap goes to an EXPR RFC, not to a
workaround.

### Minimal integration

```ts
import { compileDefinition, runToCompletion } from '@flektor-io/kernel';

const definition = compileDefinition(json, {
  operations: catalog,                                  // name, input and output schema, retryable
  functions: { 'app.frenchInstallment': { version: '1', args: 3, fn: frenchInstallment } },
});

try {
  const result = await runToCompletion(definition, request, {
    'app.get_token':    call => tokens.get(call.input.service),
    'app.http_request': call => http.request(call.input),
    'app.cache_get':    call => cache.get(call.input.key),
  }, { now: new Date(), executionId });

  if (result.status === 'completed') reply(result.output);
  else reply(mapFailure(result.error));
} finally {
  definition.dispose();
}
```

### Moving to a Host later

When the application needs durability, waits, or shared policies, the same definitions register in
a Flektor Host:

- the operations become Host operators (`defineHostOperator`) with the same names;
- the `$call` functions are registered with `app.functions` (EXPR-05);
- application cache and breaker operations may be replaced by the `cache` and `circuitBreaker` node
  policies.

WP6 checks shared behavior under the same ordered stimuli, including `$call`. The local Rust
`TestSession` and kernel runners both execute that function case; packaged-Wasm execution remains a
release gate.

## Delivery gates

1. **Prototype.** Execute a definition with pure nodes and an application handler from an external
   Rust consumer and Wasm. Record dependency closure, Wasm size, JSON boundary copies, retained
   memory, and the feasibility of a shared synchronous seam. No public profile is frozen yet.
2. **First release.** Ship the versioned initial profile, the `flektor-core` kernel feature and
   the independent npm artifact, convenience runners, runnable examples, bounded state,
   cancellation, and differential conformance.
   Gate shared TypeScript Host operator integration on its compatibility and footprint proof above.
   The initial profile rejects retries and timeouts. Publication is gated on the WP4 release checks,
   concrete resource defaults, and WP6 evidence.
3. **Later profiles and extensions.** Add retries and timeouts only after the WP6 parity gate.
   Application functions use the EXPR-05 contract and must remain synchronous and pure in the
   kernel; future extensions require their own compatibility evidence.

## Implementation guide

1. **Expressions (WP1).**
   - Add `engine/core/src/expressions/standalone.rs` with `resolve`, `evaluate`, and `compile`
     over the existing resolver.
   - Enforce the environment root restrictions in that module, not in the resolver.
   - Add a Wasm export in `engine/core/src/kernel/wasm_binding.rs` behind `kernel-bindings`, and
     add tests.
2. **Profile (WP2).**
   - Add the profile document under `contracts/1.0.0/profiles/kernel.v1.json`.
   - Add a validation rule set in `engine/core/src/application/validate/` that checks node types,
     policies, and references against the profile and emits `FLEKTOR.KERNEL.UNSUPPORTED_FEATURE`
     diagnostics with paths.
   - Regenerate the contracts with [scripts/README.md](../../scripts/README.md).
3. **Driver (WP3).**
   - Add `engine/core/src/kernel/` behind the `kernel` feature of `flektor-core`.
   - Implement `KernelRun` on `Planner` and `TransitionKernel`. Prototype a synchronous seam for
     the pure logic currently behind async `NodeOperator` and port types. Extract shared logic in
     its owning layer if needed; both runtime and kernel must use it without semantic duplication.
   - Reuse appropriate existing limits and add the remaining measured limits.
   - Unit-test every state transition, handler outcome, cancellation, and limit.
4. **Rust publication (WP4).** Expose the `kernel` and `kernel-bindings` features in
   `engine/core/Cargo.toml` and reexport them from `sdk/rust/Cargo.toml`. Gate the
   `kernel_two_handlers` example and the kernel test targets on their required features, and
   generate both public API baselines using the documented generator.
5. **Package (WP5).**
   - Add `sdk/typescript/packages/kernel/`, modeled on `packages/wasm`.
   - Add `scripts/generate-wasm-kernel.ts`, modeled on `generate-wasm.ts`, and a size-budget
     entry.
   - Add `runToCompletion`, with tests on Node, browsers, and Alpine; include handle disposal.
   - Prototype the shared Host operator source and invocation adapter; run the compatibility,
     distribution, and footprint gates before including the integration in the release.
6. **Conformance (WP6).**
   - Add the fixture corpus.
   - Add a Rust test runner (`engine/core/tests/kernel_v1.rs`, feature `kernel`) and a
     shared-runtime runner (`sdk/rust/tests/kernel_conformance.rs`, feature `testing`) that uses
     `TestSession`.
   - Add a TypeScript runner (`sdk/typescript/scripts/check-kernel-wasm.ts`) for the packaged Wasm
     build.
7. **Adoption (WP7).** Update `simulate.ts`, the playground, and the four feature documents.
8. **Functions (WP8).**
   - Install the EXPR-05 `FunctionResolver` from `KernelProfile` and resolve calls during planner
     input evaluation.
   - In `engine/core/src/kernel/wasm_binding.rs`, wrap a `js_sys::Function` for each registered
     function. Detect a promise result with `js_sys::Promise::instanceof`.
   - Cover arity, version mismatch, callback failure, Promise forwarding, safe-number conversion,
     expression byte limits, and the `$call` case in the WP6 corpus.
9. **Architecture.** Record in ARCHITECTURE.md that `flektor_core::kernel` drives the planner for
   host-free interpretation of the kernel profile and owns no semantics of its own, and that no
   standalone Rust kernel package exists.

## Validation

- WP6 conformance on Linux, macOS, Windows, and Wasm (Node glibc and Alpine).
- Unit tests for WP1 to WP3, and diagnostics tests for every rejected feature. Cover missing
  handlers, input and output schemas, typed errors, duplicate and late results, cancellation,
  concurrent calls, retained-state limits, and handle disposal.
- Run the Rust and TypeScript external-consumer examples with two application handlers, success,
  and failure. Record prototype dependency, size, allocation, and JSON-boundary measurements.
- Run the same TypeScript Host operator and workflow against Host and kernel, covering descriptors,
  context, error codes, limits, secret authorization, timeout and cancellation. Verify SDK existing
  exports and independently packaged kernel in Node and a browser.
- Package `flektor-core` and `flektor-sdk`; verify the kernel feature's dependency closure and
  build an external consumer from the packaged artifacts, including a kernel-only `flektor-core`
  build and the supported SDK composition.
- Check both public Rust API baselines, SemVer policy, feature combinations, and workspace MSRV.
- Benchmarks:
  - a 50-node pure-plus-external definition, kernel versus `TestSession`, per evaluation;
  - `resolveTemplate` over a 10 KiB template.
  - `compileDefinition` for a 50-node definition, and the kernel's per-run overhead with no-op
    handlers, against the "lightweight" criteria.
  - 1,000 `$call` invocations of a trivial function in Wasm, to measure the boundary cost (WP8).
- Checks:
  - `./scripts/check.sh contracts`
  - `./scripts/check.sh generated`
  - `./scripts/check.sh api`
  - `./scripts/check.sh`
  - `./scripts/check.sh docs`

## Compatibility and performance impact

The `flektor-core` and `flektor-sdk` kernel features, profile, error codes, and npm package are
additive. Shared
executor refactoring must preserve runtime behavior. The published APIs and profile become
contracts under feature 24. Measure simulation performance before claiming an improvement.

## Architecture reconciliation (2026-12-07)

**Decision.** The Rust kernel stays in `flektor-core` (`engine/core/src/kernel`, features `kernel`
and `kernel-bindings`) and is reexported by the `flektor-sdk` facade. The workspace keeps exactly
six publishable Rust packages; no standalone `flektor-kernel` package, assembly step, or private
helper package is added. Reasons:

- ARCHITECTURE.md and feature 24 already assign the host-free kernel API and `kernel.v1` to
  `flektor-core`, and ARCH-01 removed the assembler that a standalone crate would need.
- `flektor-core` is itself publishable and depends only on `flektor-contracts` among workspace
  packages, so a kernel-only Rust consumer already avoids the SDK, runtime, and Host.
- A reexport keeps one set of types; the independently assembled crate in the original plan would
  have produced distinct, non-interchangeable types.

**Work items changed by this decision.** WP3 and WP4 name `flektor_core::kernel` and the SDK
reexport instead of a standalone crate. WP5 builds the kernel Wasm from `flektor-core`, and a budget
miss is resolved within `flektor-core` features rather than by a new package. WP6 names the current
runners. Owners, goals, evidence paths, the implementation guide, validation, and rollback follow
the same distribution. The npm package `@flektor-io/kernel` and the `kernel.v1` profile are
unchanged. The inventories in ARCHITECTURE.md, features 01, 07, 24, and 33, the public API
baselines, and `scripts/tests/test_owner_feature_graph.py` already matched this distribution.

**Artifacts reconciled in this change.**

- `sdk/typescript/scripts/generate-wasm-kernel.ts` built the removed `flektor-kernel` package; it
  now builds `flektor-core` with `decimal,kernel-bindings` and reads `flektor_core.wasm`, matching
  the release workflow's size measurement.
- `engine/core/Cargo.toml` declares `required-features = ["kernel"]` for the
  `kernel_two_handlers` example, which failed `cargo check --all-targets` with default features.
- `sdk/rust/Cargo.toml` declares `required-features = ["testing"]` for the `kernel_conformance`
  test, which imports `flektor_sdk::testing`.

**Evidence at this change** (`CARGO_BUILD_JOBS=2`, macOS arm64):

- Before the manifest fix, `cargo check -p flektor-core --example kernel_two_handlers --locked`
  failed with `E0432` because `flektor_core::kernel` is gated behind `kernel`. After it,
  `cargo check -p flektor-core --examples --locked` passed.
- `cargo test -p flektor-core --features kernel --locked --test kernel_v1`: 4 tests passed,
  covering the 73 shared cases, the six kernel-only cases, function registration and failures, and
  the expression result-byte limit.
- `cargo run -p flektor-core --features kernel --locked --example kernel_two_handlers`: the
  workspace two-handler consumer printed one completed run and one typed failure
  (`APP.LOOKUP.UNAVAILABLE`).
- `cargo test -p flektor-sdk --features testing --locked --test kernel_conformance`: 1 test passed,
  running the 73 shared cases in `TestSession`.
- The cargo step of `generate-wasm-kernel.ts` (`cargo build -p flektor-core --lib
  --no-default-features --features decimal,kernel-bindings --target wasm32-unknown-unknown
  --profile release-size`) linked with the script's macOS `llvm-ar` environment. The unstripped
  module before `wasm-bindgen` and `wasm-opt` is 10,090,773 bytes; it is not the packaged artifact
  measured by the `wasm/kernel` budget, so no budget result is claimed. Without that environment,
  `ring` fails to link with undefined `ring_core_0_17_14_*` symbols, and a `ring` artifact built
  that way must be cleaned before rebuilding.

**Release gates status (2026-12-12).** Local evidence is recorded below; pending and excluded gates
are not reported as passes.

- The packaged `@flektor-io/kernel` passes 73 shared cases, two schema/profile gates, and an
  external-handler run under Bun 1.4.5/macOS ARM64, Node 24.22.1/Linux glibc, and Node
  22.17.0/Linux Alpine. A browser smoke also loads the package and completes the same MAPPING
  workflow under Chromium 156.0.8078.4 on Linux ARM64; the full corpus has not been run in a browser.
- `engine/core/tests/check_kernel_external_consumer.sh` packages `flektor-core`, extracts the crate,
  and builds a separate consumer with `default-features = false, features = ["kernel"]`. The
  consumer compiles and its dependency closure excludes Runtime, SDK, and Host.
- A managed TypeScript Host and the packaged kernel run the same workflow and `DefinedHostOperator`
  with the same input and produce the same successful output. Both provide invocation identity,
  node ID, attempt, effect-key, and secret-handle context. Node ID now matches the workflow node;
  identity and effect-key derivations differ:
  the kernel uses its caller-supplied execution ID and call ID, while Host uses runtime-generated
  execution and invocation IDs and a hashed `fx:v1` effect key. Exact identifier equality is not
  claimed.
- The focused TypeScript conformance file passes six tests with 40 assertions. Its managed
  Host/kernel test verifies successful output and matching `APP.SDK10.UNAVAILABLE` terminal error
  codes. The Host retains the typed `NODE_FAILED` node-state code, carries the safe application code
  in `NodeFailure.details.applicationCode`, applies the operator's retry classification, and
  returns the application code in the terminal error envelope under the existing unknown-code
  rules. The shared versioned error-envelope corpus now fixes the `APP.*` projection: the terminal
  wire code and `details.applicationCode` preserve the safe application code, while its uncatalogued
  category and flags remain `unknown` and false. Adapter-level checks cover authorized,
  unauthorized, and unavailable secret resolution;
  input and output byte limits; per-operator concurrency; timeout; cancellation; and rejection of
  late results. The Host workflow sensitivity paths remain covered by the Host's separate redaction
  test because the kernel does not persist execution traces.
- WP6 full-corpus Windows conformance and exact-SHA SDK quality and release workflow runs remain
  pending CI for the implementation SHA.
- Closeout validation (2026-12-13): `./scripts/check.sh api` and `./scripts/check.sh docs` pass;
  `./scripts/check.sh semver` passes with its explicit pre-publication skip. The SDK-10 conformance
  file passes six tests with 40 assertions, the Host envelope unit test passes, and the Rust and
  TypeScript shared error-envelope corpus tests pass. Generated contract checks, the TypeScript
  contract-schema validator, and shared fixture validator pass. `./scripts/check.sh contracts`
  stops at the pre-existing missing `json-schema-derive` entry in
  `contracts/1.0.0/sdk-capability-matrix.json` (`publicSurface.rustFeatures`); later lanes in that
  suite do not run. The `--wasm` contract variant cannot regenerate Wasm here because Binaryen 133's
  `wasm-opt` executable is absent. `./scripts/check.sh sdk-features` also remains blocked because
  `cargo-hack` is absent; its session contract, ten declared profiles, native runtime profile, and
  default/no-default builds pass. An explicit `cargo check -p flektor-sdk --no-default-features
  --features <feature> --locked` loop passed for all 26 non-default SDK features.
- `./scripts/check.sh msrv` found Rust 1.95.0 and passed independent checks for Plugin SDK, Contracts,
  Core, Runtime, Host, and SDK. Its workspace check and test phases fail in the unrelated test at
  `engine/host-api/src/domain/workflow/migration.rs:1390`, where `serde_json::from_value` cannot infer
  its type because `serde_json::Map` has multiple `PartialEq` implementations with Schemars enabled.
- The Wasm size ceiling and cold-start/per-run latency targets are performance gates. They were not
  run or claimed under the session decision to omit performance RFC work.

## Historical implementation record (2026-12-06)

The evidence below was recorded before the current workspace package consolidation. It does not
establish that the standalone Rust crate or its publication artifacts exist in the current tree.

- WPs 1–8 are implemented. The shared corpus has 73 cases; the Rust kernel runner passes all 73
  plus six kernel-only profile, schema, and limit cases. The SDK `TestSession` runner passes the 73
  shared cases, including the declared `app.double` call. The playground and authoring simulation use
  the kernel with their documented fallback behavior.
- The standalone crate assembly and two-handler external consumer pass. The three
  `flektor-kernel` public API snapshots were generated from the assembled crate, and the SDK API
  snapshots were regenerated from their source owners.
- The TypeScript package, shared Host operator adapter, Wasm generation script, and packaged-Wasm
  conformance runner are implemented. The runner checks the 73 shared cases, profile/schema gates,
  function-call counts, and the convenience handler path. Its actual packaged-Wasm run is pending:
  this machine has `wasm-bindgen-cli` 0.2.128 instead of the pinned 0.2.130, lacks `wasm-opt` from
  Binaryen 133, and has no kernel Wasm artifact under `sdk/typescript/.generated/wasm-kernel`.
- Binaryen 133 installation was retried with
  `./scripts/toolchain/install_binaryen.sh /private/tmp/flektor-binaryen-133`; the verified download
  stopped before producing artifacts because this environment could not resolve `github.com`. The
  exact-SHA SDK quality and release workflows remain the pending source of packaged-Wasm evidence.
- Therefore, Wasm conformance on Node and Alpine, browser execution, the TypeScript Host-versus-kernel
  operator compatibility proof, the 1.5 MB / 600 KiB Wasm size budget, and the cold-start and
  per-run latency targets remain release gates. No result for those gates is claimed. Run them in
  CI for the implementation commit before publication.
- WP8 adds `KernelProfile::with_function`, TypeScript callback registration, standalone-expression
  callbacks, stable callback failure codes, safe integer conversion, and per-function inspection
  counts. The Rust kernel and Rust `TestSession` pass the same `$call` fixture. The TypeScript
  wrapper tests its callback seam, while executing the complete Wasm corpus remains pending the
  pinned build toolchain.
- AUTH-03, AUTH-04, SDK-07, and feature 24 provide the implemented validation, profile, and
  compatibility foundations. SDK-10 integrates PERF-07's hard-ceiling budget policy; its kernel
  Wasm measurement remains a release gate. EXPR-05 supplies the implemented Host contract used by
  WP8.

Focused local evidence:

- `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 cargo test --offline -p flektor-kernel --test kernel_v1`:
  4 Rust tests passed, covering 73 shared fixtures, six kernel-only fixtures, function registration,
  stable failures, and the expression result-byte limit.
- `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 cargo test --offline -p flektor-sdk --features testing,kernel --test kernel_conformance`:
  1 Rust test passed, covering 73 shared fixtures in `TestSession`.
- Focused `flektor-application` assertion test: 1 Rust test passed.
- Playground scenario `test_scn_1801`: 1 Rust test passed.
- `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 cargo test --offline -p flektor-expressions standalone::tests::standalone_preserves_stable_application_function_failures`:
  1 Rust test passed.
- Focused `flektor-runtime` async expression-function regression tests: 3 Rust tests passed; the
  workflow-call output-map journal-memo test passed (1 Rust test).
- Focused `flektor-kernel` JavaScript-safe-number test: 1 Rust test passed.
- The `wasm32-unknown-unknown` `flektor-kernel` bindings build passed in `cargo check` with
  `decimal,kernel-bindings` enabled.
- TypeScript kernel package tests: 9 tests passed (19 assertions). Kernel package `typecheck` and
  the packaged-Wasm runner's strict TypeScript check passed.
- Focused artifact-size, SDK/release workflow, and SBOM tests: 23 Python tests passed.
- `scripts/internal/check_kernel_external_consumer.sh` and
  `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 ./scripts/sync_generated.sh --write --only api` passed.
- `./scripts/check.sh plan` passed as an advisory; the full repository suite and Markdown checks
  have not been run in this implementation session.
- `./scripts/check.sh api` passed. `./scripts/check.sh contracts` verified the generated bundle,
  then failed on the existing message-text branch in
  `sdk/typescript/packages/authoring/src/simulate.ts:208`.
- `PATH="/Users/dylanbarbona/.local/bin:/opt/homebrew/bin:$PATH" CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 ./scripts/check.sh generated`
  verified generated sources, manifests, and public API snapshots, then failed because
  `sdk/typescript/.generated/wasm-kernel` is absent and the pinned Wasm packaging toolchain is not
  installed. The SDK package build therefore could not complete.

## Risks and mitigations

- **The subset grows into a second runtime.** The profile is the boundary. Anything involving
  time, durability, or shared state needs an RFC that explains why a Host is not the answer.
- **The kernel and the runtime diverge.** There is one planner, and WP6 runs the same corpus on
  both in CI.
- **Wasm size.** A separate build and a hard budget ("What lightweight means"). The
  `flektor-core` feature graph is narrowed before publishing if needed; no Rust package is added.
- **Application functions become hidden I/O or nondeterminism.** Synchronous callbacks can still
  perform I/O, read time, mutate state, or block indefinitely. Purity and bounded execution are
  application obligations; use operation handlers for I/O. Deterministic replay requires the same
  function results. The kernel cannot interrupt a synchronous callback.
- **Callers mistake the kernel for a Host.** The documentation and the package README state the
  non-goals. Unsupported features fail at compile time, never at run time.

## Rollback

Before publication, remove the features, npm package, and profile; simulation falls back to
`TestSession`. After publication, apply the published compatibility and deprecation policy: a
registry release cannot be undone by removing workspace code.

## References

- [`transition.rs`](../../engine/core/src/application/plan/transition.rs),
  [`headless.rs`](../../engine/core/src/application/plan/headless.rs),
  [`wasm_binding.rs`](../../engine/core/src/kernel/wasm_binding.rs),
  [`simulate.ts`](../../sdk/typescript/packages/authoring/src/simulate.ts)
- [AUTH-04](RFC-AUTH-04-authoring-profile-value.md), [PERF-07](RFC-PERF-07-distribution-footprint.md),
  [SDK-07](RFC-SDK-07-feature-profiles-and-authoring-default.md)
