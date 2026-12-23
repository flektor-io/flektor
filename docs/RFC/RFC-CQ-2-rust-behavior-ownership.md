# RFC CQ-2: Rust behavior ownership

**Status:** complete, 2026-12-23. WP0–WP2 are implemented. WP1's ten ownership and allocation lints are
denied in `flektor-runtime`, and all Runtime targets pass Clippy. WP3 has generic route wrappers for
the standard Connect JSON handlers and all unary REST control routes, and centralized admin command
receipts and required-scope parsing for Host Admin handlers. CQ-3 WP2 moved the
remaining Connect JSON transformations and Host Admin commands into the shared route table and
command runner, so WP3 is complete; discovery and the event stream stay explicit by design.
WP4 is complete: its Runtime pipelines now share borrowed trigger-delivery, control-operation,
resilience, extension-patch, expression-resolution, start-metadata, lifecycle-hook, replay-patch,
and input-capture contexts. WP5 removed the private
`PatchOperations` and `TenantKeys`
unit namespaces, and the public `StateKeys` helpers now live on the state map, the node map, and
`ExecutionView`. WP6 is complete for the functions
over 300 lines listed in the analysis. Those entries cover the DataFrame descriptor, Core fixed
operator evaluator and authoring validator, loopback remote PortBridge composition, Host workflow
resolution, CLI command dispatch, control-receipt conformance, Playground order flow, and SDK
managed runtime builder.

**Owners:** every Rust workspace member. The largest owners are `engine/runtime`, `hosting`,
`engine/core`, `sdk/rust`, `engine/host-api`, `apps/playground`, and `apps/cli`. Root `Cargo.toml`
owns the workspace lint table.

**Code baseline:** commit `9986c0e62` on `dev`.

**Evidence:** [Code quality, memory ownership, and simplification analysis](../analysis/code-quality-memory-and-simplification.md),
section "Rust: behavior ownership" and the workspace lint configuration.

**Related:** [CQ-1](RFC-CQ-1-runtime-memory-ownership.md) (memory work that these lints surface) and
[CQ-3](RFC-CQ-3-duplication-and-dead-code.md) (the handler duplication in shape A).

## How to use this RFC

Read [AGENTS.md](../../AGENTS.md) first: imports at the top of each module, short names, narrow
re-exports, and typed errors all apply to the code this RFC moves. Run `git status --short` and
preserve other authors' changes.

Work one module per commit. A commit that moves behavior must not change behavior: existing tests
pass unchanged and the public API baseline does not move, unless the WP says otherwise. Moving
functions into types creates no new allocation, clone, `Arc`, `Box`, or dynamic dispatch.

## Summary

The workspace convention says behavior lives as methods on the type that owns the data, with free
functions allowed only for serde callbacks. At the baseline there are 2,972 production free
functions against 14,005 methods, 168 functions longer than 150 lines, and no lint that targets
ownership or allocation. This RFC:

| WP | Change | Effect |
| --- | --- | --- |
| WP0 | Free-function inventory and guard ratchet | progress is measured and cannot regress |
| WP1 | Enable ownership and allocation lints as warnings | the compiler lists the mechanical memory fixes |
| WP2 | Shape B: borrowed view types for helpers that share arguments | repeated parameters disappear; no allocation |
| WP3 | Shape A: generic route types for repeated handlers | about 1,500 lines fewer (shared with CQ-3 WP2) |
| WP4 | Shape C: per-operation context types for pipelines | fewer parameters and fewer clones |
| WP5 | Shape D: move associated functions of namespace structs onto data owners | methods live with their data |
| WP6 | Split functions longer than 300 lines | readable dispatch |

## Motivation

A free function that takes the same value as its first argument everywhere is a method without a
receiver. Grouping such functions on the owning type:

- puts the invariants and the operations in one place (`impl NodeStates`), which AGENTS.md asks
  for ("Put domain behavior in its owning type");
- lets the type's privacy protect its invariants, because fields can stay private when every
  operation is a method;
- shortens call sites and parameter lists;
- costs nothing at run time. Methods are statically dispatched; a borrowed receiver
  (`&self` on a view holding `&'a T`) is a pointer, exactly like the free function's argument.

The goal is not to wrap functions in empty structs. A unit struct with only associated functions
is a module under another name, and the workspace already has 359 unit structs. Behavior belongs to
the type that owns the data.

## Design

### WP0: inventory and ratchet

Add a free-function inventory to the existing architecture guard
(`scripts/internal/check_architecture.py`), using the brace-scope method in the analysis appendix
or a `syn`-based scan if the guard already parses Rust. Per crate, it records production free
functions, excluding:

- serde callbacks referenced by `#[serde(default = …)]`, `#[serde(with = …)]`,
  `serialize_with`, and `deserialize_with`;
- `main`, `extern "C"` exports, `const fn` used in constant context, and `#[cfg(test)]` code;
- functions listed in a reviewed allowlist with a reason.

The guard fails if a crate's count goes up. Each later commit lowers the recorded counts. This
follows the existing "source concentration ratchet" pattern and adds no CI job.

Implementation: the existing architecture guard now records a baseline for 54 source crates and
rejects increases. The baseline is 2,819 production free functions. It excludes standalone test,
benchmark, fixture, and reference sources, `#[cfg(test)]` code, Serde callbacks, `main`, C exports,
and const functions called from `const` or `static` initializers. Additional exceptions require a
function path, source line, and non-empty review reason in
[`scripts/internal/free-function-inventory.json`](../../scripts/internal/free-function-inventory.json).
The historical analysis count was 2,972; this inventory measures the current workspace with the
guard's source ownership and explicit test-source exclusions.

### WP1: ownership and allocation lints

Add to `[workspace.lints.clippy]` at `warn`:

| Lint | Finds |
| --- | --- |
| `redundant_clone` | clones whose original is never used again |
| `needless_pass_by_value` | owned parameters that are only read |
| `implicit_clone` | `to_owned`/`to_string` used as a hidden clone |
| `assigning_clones` | `a = b.clone()` that could reuse `a`'s allocation with `clone_from` |
| `unnecessary_to_owned` | owned conversions passed where a borrow suffices |
| `inefficient_to_string` | `to_string` on `&&str` and similar |
| `large_types_passed_by_value` | large values moved where a reference suffices |
| `trivially_copy_pass_by_ref` | small `Copy` values passed by reference |
| `needless_collect` | intermediate collections that are consumed immediately |
| `redundant_allocation` | `Box<Arc<T>>`, `Arc<Box<T>>` and similar |

`redundant_clone` is in the nursery group and may produce false positives. Enable it locally first
and adopt it only if its findings in `engine/runtime` are correct.

Order of work: run the lints on one crate at a time with a dedicated `CARGO_TARGET_DIR`, keeping at
least 50 GB of disk free. Fix or justify each warning with a local `#[expect(clippy::…, reason = "…")]`,
then raise the crate to `deny` only when it is clean. Public signatures flagged by
`needless_pass_by_value` are reported to the owner and handled in CQ-1 WP5, not changed here.

### WP2: shape B, borrowed view types

Target files: `engine/core/src/expressions/operators/date_time.rs`, `tier1.rs`,
`extended/formats.rs`, `extended/objects.rs`, `engine/core/src/application/semantic/authoring/guardrails.rs`,
`connectors/http/provider/src/provider/auth.rs`, and `engine/host-api/src/domain/workflow/remote/durable.rs`.

Pattern, using `date_time.rs`:

```rust
struct OperatorArgs<'a> {
    fields: &'a Map<String, Value>,
    id: OperatorId,
}

impl<'a> OperatorArgs<'a> {
    fn from_raw(raw: &'a Value, id: OperatorId) -> Result<Self, ExprError> { /* object_fields */ }
    fn required(&self, field: &'static str) -> Result<&'a Value, ExprError> { /* … */ }
    fn text(&self, field: &'static str) -> Result<&'a str, ExprError> { /* … */ }
    fn zone(&self) -> Result<Tz, ExprError> { /* field_zone */ }
    fn invalid(&self, field: &'static str, issue: &'static str) -> ExprError { /* … */ }
}
```

Pure value helpers such as `is_leap_year(year)` and `days_in_month(year, month)` become methods on
the value they compute from (for example a small `CalendarMonth { year, month }` value type, or
`NaiveDate` extension traits where a foreign type owns the data). The returned references borrow
from the input, so no value is copied that was not copied before.

Implementation log: `date_time.rs` uses a borrowed `OperatorArgs` view for parsed fields and
operator-specific errors. Calendar year queries live on `CalendarYear`. `extended/formats.rs` uses
one borrowed `FormatInput` view for its unary and CSV formatting helpers. `extended/objects.rs` uses
a borrowed `ObjectInput` view for its raw object operations. `guardrails.rs` now keeps borrowed
values and paths together during recursive diagnostics. `tier1.rs` routes regex and object
evaluators through a borrowed `RawOperatorInput`. The HTTP provider now groups shared auth services,
request-signing data, and OAuth cache identity in borrowed context types. The remote durable cache
uses a borrowed `RemoteResolutionInput` inside its private resolution and retry helpers; its public
resolver signatures and serialized types remain unchanged. All WP2 target modules are complete.

### WP3: shape A, generic routes

Target files: `hosting/src/transport_impl/connect_json/control_handlers.rs` (64 handlers),
`hosting/src/transport_impl/engine_service/control/rest.rs`, `control/validation.rs`, and
`engine_service/admin.rs`.

```rust
struct ControlRoute<Req, Resp> {
    path: &'static str,
    decode: Decode,
    call: fn(ControlClient, Req) -> BoxFuture<'static, Result<Response<Resp>, Status>>,
}

impl<Req: Message + DeserializeOwned, Resp: Message + Serialize> ControlRoute<Req, Resp> {
    async fn handle(&self, state: &ConnectJsonState, auth: Option<&str>, value: Value)
        -> Result<Value, (StatusCode, String)> { /* decode, call_control, to_camel_json */ }
}
```

A `macro_rules!` table registers one route per line. Handlers that do extra work (for example
`register_graph`, which applies defaults and code-feature transforms) stay as explicit methods on a
`ControlHandlers` type. Each route keeps its path, decoding mode (`decode_request`,
`decode_request_with_defaults`, `decode_request_with_empty_message_fields`), authorization, and
error mapping, so the external protocol is unchanged. The existing transport tests and
`check_control_authorization.py` confirm this.

If the `call` field needs a boxed future, the cost is one allocation per request, which the current
`call_control` closure already pays. Where generics avoid it, prefer generics.

### WP4: shape C, per-operation context types

Target files: `engine/runtime/src/engine/wiring.rs`, `execute/executor.rs`,
`engine/execution/node/run.rs`, `execute/control/commands.rs`, `adapters/remote/wire.rs`,
`adapters/replay/model.rs`, `local/runner.rs`, and `policy/redaction.rs`.

Pattern:

```rust
struct NodeRun<'a> {
    engine: &'a Engine,
    context: &'a NodeContext,
    view: &'a ExecutionView,
    node: &'a NodeDef,
}

impl NodeRun<'_> {
    fn hidden_request_node(&self, hidden: &str) -> NodeDef { /* … */ }
    fn cancel_registration(&self, cancel_on: &CancelOn) -> JsonMap { /* … */ }
}
```

The context holds only references. Async methods that must outlive a borrow (spawned tasks) keep
taking owned arguments, as they do today.

### WP5: shape D, namespace structs

For each unit struct whose `impl` has only associated functions that take the same data type,
move them to the data's owner. `StateKeys::status_map(&nodes)` becomes `nodes.status_map()` on a
`NodeStates` newtype, or on an extension trait if the map type is foreign. Unit structs that
implement a trait, act as type-level markers, or carry constants stay.

### WP6: long functions

Split the functions longer than 300 lines listed in the analysis. Typical techniques:

- one method per variant of the command or operator enum, with the outer function reduced to the
  `match`;
- data tables (`descriptor`, `operations`) moved to `const` or `static` data;
- CLI command bodies (`execute_with_color`, `execute_remote`) split into one method per subcommand
  on a command type.

`assert_control_receipt_commit_replay_conformance` is a conformance assertion; split it into named
assertion steps only if this keeps failure messages as precise as they are.

## Alternatives considered

- **Mechanical wrapping in unit structs.** Rejected: it adds names without owners (see shape D).
- **`syn`-based automatic refactoring.** Rejected for behavior moves: each move needs a decision on
  the owning type.
- **Turning all pedantic lints on at once.** Rejected: thousands of unrelated warnings would hide
  the ownership findings. The list in WP1 is targeted.

## Compatibility

Every WP is internal unless it touches a `pub` item of a published crate. Such items are listed
in the commit and checked with `./scripts/check.sh api`. Routes in WP3 keep paths, payloads,
authorization, and error mapping.

## Validation

- `./scripts/check.sh fast <package>` and focused tests per module;
- `./scripts/check.sh affected <package>...` per commit;
- the WP0 ratchet passes with a lower count;
- `./scripts/check.sh api` when a published crate's `pub` item moves;
- for WP3: transport tests, `check_control_authorization.py`, and the conformance suite.

## Owner decisions

| ID | Decision | Recommendation |
| --- | --- | --- |
| D1 | Adopt `redundant_clone` (nursery) | Adopt per crate once its findings are verified |
| D2 | Raise clean crates from `warn` to `deny` for WP1 lints | Accept |
| D3 | Free-function allowlist policy (who approves additions) | The crate owner, with a written reason |

## Implementation record

### WP6 — Playground order-flow scenario

`order_flow` now delegates workflow and Host setup, approval and event handling, payment and cache
operations, and final order completion to private helpers. The scenario retains its existing
workflow inputs, event order, capability calls, state transitions, and trace outputs.

Validation: `cargo check --locked -p flektor-app-playground --bin flektor-app-playground
--features flektor-host/host-support`, Clippy for the same target, `cargo fmt --all -- --check`,
`git diff --check`, and the documentation language and link checks passed. The focused
`test_scn_1701` command is blocked because the `sasl2-sys` build requires unavailable `nmake`; zero
tests ran.

### WP6 — CLI execution command routing

`execute_remote` now delegates query, control-action, timeline, migration, batch, reset, restart,
pending, capture, and node-test work to private helpers. The parent retains stream and mutation
metadata handling, and the command variants keep their existing client requests and validation.

Validation: `cargo test --locked -p flektor-app-cli --lib --quiet` passed 84 tests;
`cargo test --locked -p flektor-app-cli --test operations execution_ --quiet` passed 5 tests;
`cargo clippy --locked --no-deps -p flektor-app-cli --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported existing warnings in
unrelated CLI files.

### WP6 — control receipt conformance steps

`assert_control_receipt_commit_replay_conformance` now delegates outbox redelivery, queue retry,
and receipt fencing scenarios to private helpers. The same durable operations, ordering, and
assertion messages remain in place, while each helper returns the observations used by the shared
contract assertions.

Validation: `cargo test --locked -p flektor-sdk --features testing --lib
in_process_execution_store_passes_shared_control_receipt_conformance --quiet` passed 1 test;
`cargo clippy --locked --no-deps -p flektor-sdk --features testing --all-targets
--message-format=short`, `cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported
existing warnings outside the changed conformance helper.

### WP6 — CLI command dispatch

`execute_with_color` now delegates Workflow, Host, and Schedule commands to private domain
helpers. The helpers keep their existing validation, client calls, shutdown handling, and result
values; the top-level dispatcher remains responsible for resolving context and rendering output.

Validation: `cargo test --locked -p flektor-app-cli --lib --quiet` passed 84 tests;
`cargo clippy --locked --no-deps -p flektor-app-cli --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported existing warnings in
unrelated CLI files.

### WP0 — free-function inventory and ratchet

The inventory is part of `scripts/internal/check_architecture.py`; it adds no CI job or Rust
dependency. Focused guard tests cover scope classification, test and Serde exclusions, C exports,
const initializer calls, reviewed allowances, and count increases. The initial baseline was
recorded in `scripts/internal/free-function-inventory.json`.

### WP1 — Runtime ownership and allocation lints

On 2026-12-21, the ten workspace lints were added at `warn` and the Runtime findings were fixed or
given narrow, reasoned expectations. Runtime wire decoders and context helpers borrow read-only
inputs, immediate intermediate collections and redundant clones were removed where ownership
allowed, and the only required stream collections keep their chunks alive after the local buffer is
dropped. Existing public signatures were preserved for CQ-1 WP5 review. `engine/runtime/src/lib.rs`
denies all ten lints after every Runtime target passed Clippy; the workspace defaults remain at
`warn` until each other crate is clean.

Validation on this change:

- `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` —
  passed with the ten lints denied.
- `cargo test --locked -p flektor-runtime --lib --quiet` — 1,220 passed, 1 ignored.
- `cargo fmt --all` and `git diff --check` — passed.

### WP3 — unary REST control routes

On 2026-12-21, the REST route wrapper was extended to run route-specific request normalization and
validation while owning the common JSON extraction, authorization context, response wrapping, and
error conversion. Every unary route uses the wrapper; the streaming watch route stays explicit.
Existing validators and handler paths are unchanged.

Validation: `cargo check --locked -p flektor-host --features "host plugin-manager" --lib` passed;
`cargo test --locked -p flektor-host --features "host plugin-manager" --lib -- --test-threads=1`
passed 254 tests; `python scripts/internal/check_control_authorization.py` passed; and
`python scripts/tests/test_check_control_authorization.py` passed 7 tests. One narrower test
filter was tried first and matched zero tests; the full Host library suite provided the coverage.
Cargo reported the pre-existing unused imports in `hosting/src/lib.rs`.

### WP4 — trigger delivery context

On 2026-12-21, the private trigger-admission pipeline now receives a `TriggerDeliveryContext`
containing borrowed execution context, trigger id, event, and optional source delivery id. The
workflow document, workflow context, and start options remain owned because the pipeline moves them
into execution start. The public engine methods keep their signatures, and the private helper no
longer needs a too-many-arguments expectation.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with 1
ignored; `cargo fmt --all -- --check`, `cargo clippy --locked --no-deps -p flektor-runtime
--all-targets --message-format=short`, and `git diff --check` passed. The other WP4 target pipelines
remain open.

### WP4 — control operation context

On 2026-12-21, `execute_plan` and the control command handlers that share execution inputs now
receive one borrowed `ControlOperationContext` for the node context, runtime, node definition, and
resolved input. Match, event publication, and stream handling continue to receive only the values
they use. This keeps plan payloads owned while avoiding repeated context parameters and clones.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with 1
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. A first test run completed with the
same result while Rust reported insufficient space for incremental object copies; a rerun with
incremental compilation disabled passed cleanly. The other WP4 target pipelines remain open.

### WP4 — resilience execution context

On 2026-12-21, the private resilience retry pipeline now receives a borrowed `ResilienceContext`
for the node context, node definition, and runtime. Normal node execution and hook execution build
the same view. The factory, retry inputs, output validation, resolver, and per-attempt closure stay
owned because the retry loop moves or clones them into attempt futures.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with 1
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. The other WP4 target pipelines remain
open.

### WP4 — extension state patch input

The extension state-patch builder now takes one borrowed `ExtensionStatePatchInput` carrying the
owner, journal append data, cursor, state, and pending work. Failure, completion, and suspension
paths assemble the same input shape; the helper no longer needs a `too_many_arguments` allowance.
The pending sleep remains owned because the patch builder serializes and consumes it.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with 1
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed.

### WP4 — expression input resolution context

The private expression input resolver now receives an `ExpressionInputResolutionContext` with the
planner, node, execution snapshot, cache generation, node context, optional expression-function
port, and recorded results. The exported `resolve_input_for_attempt_with_expression_functions`
keeps its established signature; its lint expectation documents that compatibility boundary.

Validation: `cargo test --locked -p flektor-runtime --lib
async_expression_functions_batch_independent_calls_and_rerun_dependencies --quiet` passed 1 test;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` and
`cargo fmt --all` passed.

### WP4 — start metadata context

`finalize_start_metadata` now receives a borrowed `StartMetadataContext` for the start options,
selected workflow, runtime profile, execution context, budget, timer limit, and start time. This
removes the private helper's eight-argument allowance; metadata validation, idempotency identity,
deadline selection, and timeout checks keep the same order and values.

Validation: `cargo test --locked -p flektor-runtime --lib start_ --quiet` passed 32 tests;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` and
`cargo fmt --all` passed.

### WP4 — local lifecycle hook context

Local init, outcome, and exit hooks now pass a borrowed `LocalHookExecutionContext` containing the
Runner, execution context, workflow definition, planner, hook, moment, and hook outcome. The
execution helper keeps the same validation, secret resolution, and node execution steps.

Validation: `cargo test --locked -p flektor-runtime --lib hook --quiet` passed 31 tests;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` and
`cargo fmt --all` passed.

### WP4 — replay patch application context

Replay patch application now carries the borrowed patch, mutable replay state, and event sequence in
a `PatchApplicationContext`. The typed round-trip fallback, eligible in-place operations, and undo
path use that same context while retaining the existing hash checks and patch error sequence.

Validation: `cargo test --locked -p flektor-runtime --lib replay_ --quiet` passed 14 tests;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` and
`cargo fmt --all` passed.

### WP4 — node input trace capture context

Node attempt input capture now uses an `InputTraceCaptureContext` for the execution view, node
definition, and configured byte budget. The policy lookup, byte accounting, and attempt history
attachment share these inputs without adding ownership or allocation to the execution path.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests, with 1
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`
and `cargo fmt --all` passed.

### WP4 — target audit closure

The remaining target review found existing owners for their related inputs: `NodeRun` owns the
per-attempt engine state, `RedactionPlan` owns redaction policy, and `PortBridgeRequest` already
packages the remote call context at the transport boundary. No additional wrapper was introduced
for those paths. The exported `resolve_input_for_attempt_with_expression_functions` and
`start_trigger_with_source_delivery_id` signatures remain unchanged; their private pipelines use
the internal contexts recorded above.

### WP6 — DataFrame descriptor

On 2026-12-21, the DataFrame descriptor moved its configuration schema, output schema, and
configuration definitions into focused builders. The descriptor now contains metadata assembly,
while each schema builder stays below the 300-line threshold; schema contents and operator version
remain unchanged.

Validation: `cargo test --locked -p flektor-connector-dataframe --lib --quiet` passed 7 tests;
`cargo clippy --locked --no-deps -p flektor-connector-dataframe --all-targets
--message-format=short`, `cargo fmt --all -- --check`, and `git diff --check` passed.

### WP6 — Core fixed operator evaluator

On 2026-12-21, the fixed-operator evaluator in `engine/core/src/expressions/operators/tier1.rs` now
dispatches collection, text, and numeric operators to focused helpers. The dispatch and every helper
are below the 300-line threshold; operator behavior and the public API remain unchanged.

Validation: `cargo test --locked -p flektor-core --lib --quiet` passed 806 tests;
`cargo clippy --locked --no-deps -p flektor-core --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported existing warnings in
unrelated Core files.

### WP6 — SDK managed runtime builder

`FlektorBuilder::build` now hands managed runtime construction to `ManagedRuntimeBuild`. The
runtime assembly delegates adapter installation, remote PortBridge setup, connector-provider
registration, workflow-extension mounting, and PortBridge mode validation to private helpers.
`build_runtime` is now 294 lines, below the WP6 threshold; startup ordering and existing cleanup
paths are preserved.

Validation: `cargo check --locked -p flektor-sdk --features plugins --lib` and the same command
with `--features runtime` passed. `cargo test --locked -p flektor-sdk --features plugins --lib
client::builder::tests::` passed 2 tests. The full SDK library suite ran 287 tests: 286 passed and
one failed in
`client::tests::tests::in_memory_and_loopback_sessions_report_the_same_execution` with
`EVENT_STREAM_FAILED`. The same isolated test also fails on the original `HEAD` version of
`builder.rs`, so this failure predates the change. `cargo fmt --all -- --check` and
`git diff --check`, the documentation language check, and the check of 751 Markdown links passed.
`cargo clippy --locked --no-deps -p flektor-sdk --features plugins --all-targets
--message-format=short` passed with existing warnings in unrelated SDK files and the Host
composition test. On the current Windows worktree, `builder_keeps_component_bootstrap_separate_from_host_options`
passed 1 focused test, and the Host composition regression
`builder_with_stateless_composition_installs_operator_package_and_closes_resource_once` passed 1
test. Both used a dedicated `CARGO_TARGET_DIR` on `D:` after the repository target filled the `C:`
volume; the Host integration target reported three existing unused-import warnings.
The full SDK library suite with `--features runtime` then ran 286 tests: 285 passed and the same
pre-existing `in_memory_and_loopback_sessions_report_the_same_execution` test failed with
`EVENT_STREAM_FAILED`. The D: target kept the C: workspace volume untouched during this run.

### WP3 — Host Admin required scopes

Host Admin route handlers and the workflow-tag command builder now use one private
`required_selector` parser for required protobuf scopes and the existing `InvalidArgument` mapping.
Route-specific selector checks, authorization, command construction, and dispatch remain in their
original handlers.

Validation: `cargo test --locked -p flektor-host --features "protocol plugin-manager postgres"
--lib transport_impl::engine_service::admin::tests --quiet` passed 9 tests;
`python scripts/internal/check_control_authorization.py`, Host Clippy with all targets,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed. Clippy reported pre-existing warnings in other Host modules.

### WP6 — trigger invocation resolution

`start_trigger_with_delivery_identity` now delegates trigger lookup, evaluation, target validation,
idempotency derivation, and candidate execution metadata to `resolve_trigger_invocation`. The public
entry points and subsequent flow-control and cancellation order remain unchanged.

Validation: `cargo test --locked -p flektor-runtime --lib
concurrent_trigger_admissions_cancel_the_previous_execution_once --quiet` passed 1 test;
`cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with 1 ignored;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed.

### WP6 — PostgreSQL row decoding

`PostgresSqlProvider::row_json` now owns column iteration and delegates non-null values to scalar
and array decoders. SQL type dispatch, JSON and binding values, and typed unsupported-column errors
remain unchanged.

Validation: `cargo test --locked -p flektor-connector-sql-provider --features sql-postgres --lib
--quiet` passed 16 tests; `cargo clippy --locked --no-deps -p flektor-connector-sql-provider
--features sql-postgres --all-targets --message-format=short`, `cargo fmt --all -- --check`, and
`git diff --check` passed. Clippy reported existing warnings outside the extracted decoders. The
service-backed `promotion` suite could not run because the Docker daemon was unavailable. The other
long functions remain open.

### WP6 — sidecar file preparation

`start_plugin` now delegates verified executable staging and launch-directory preparation to a
private async helper. Admission, isolation, process launch, rollback, and lifecycle-state ordering
remain in the supervisor method.

Validation: `cargo test --locked -p flektor-host --features "protocol plugin-manager" --lib
--quiet` ran 618 tests: 617 passed and one unrelated embedded-host provenance test failed with
`remote content is invalid`; a focused rerun reproduced that failure. `cargo clippy --locked
--no-deps -p flektor-host --features "protocol plugin-manager" --all-targets
--message-format=short`, `cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported
existing warnings elsewhere in Host.

### WP6 — migration plan construction phases

`MigrationPlan::build_until` now delegates node steps, data requirements, wait summaries, and active
lease summaries to a private build context. The public entry point retains its validation order and
signature; sorting, plan classification, size checks, and digest generation remain unchanged.

Validation: `cargo test --locked -p flektor-contracts --lib migration --quiet` passed 24 tests;
`cargo test --locked -p flektor-contracts --lib --quiet` passed 1,591 tests;
`cargo clippy --locked --no-deps -p flektor-contracts --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported existing warnings in
unrelated Contracts files.

### WP6 — engine operation data table

The test-only Engine operation inventory is now a constant tuple table. `operations()` still builds
the same owned records for capability and artifact assertions, in the same order and with the same
field values.

Validation: `cargo test --locked -p flektor-runtime --lib
contract_catalogs_have_unique_operations_ports_and_error_codes --quiet` and
`cargo test --locked -p flektor-runtime --lib
engine_capabilities_and_artifact_share_the_registry_catalog --quiet` each passed 1 test;
`cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short` and
`cargo fmt --all` passed.

### WP6 — loopback remote port bridge

`build_control` now delegates bridge transport construction, Host operator installation, capability
discovery, and adapter selection to `install_remote_port_bridge`. Both functions are below the
300-line threshold. Protocol choice, authorization, request limits, health checks, capability
handling, and startup errors remain unchanged.

Validation: `cargo test --locked -p flektor-app-loopback --lib --quiet` passed 79 tests. Clippy
passed for all loopback targets with existing warnings in unrelated lines. `cargo fmt --all --
--check` and `git diff --check` passed.

### WP6 — Host start workflow resolution

`dispatch_start_execution` now delegates authoring, tag, and version selection to
`resolve_start_workflow`. Start admission, result reservation, and failure cleanup remain in the
dispatcher, and the extracted resolver preserves request field ownership without added clones.

Validation: `cargo test --locked -p flektor-host --features "protocol plugin-manager" --lib
start_workflow_resolution_requires_registered_workflow_id` passed 1 test (617 filtered out).
`cargo clippy --locked --no-deps -p flektor-host --features "protocol plugin-manager" --lib
--message-format=short`, `cargo fmt --all -- --check`, and `git diff --check` passed. Clippy
reported 51 existing warnings outside the extracted resolver.

### WP5 — tenant key helpers

`TenantConfig`, `TenantAdmission`, `TenantShard`, and `TenantExecutionMarker` now build the state key
that stores them, and `TenantShard` maps executions and activations to shard indexes. No unit
namespace or helper module remains, and the generated key names and shard calculations are
unchanged.

### WP5 — shared patch operations

`VariablePatch` and `ExtensionStatePatch` share `PatchEntries`, a private borrowed view of their
`set` and `unset` collections that validates and applies the patch. The public patch types and their
behavior remain unchanged.

### WP6 — Core authoring validation

On 2026-12-21, `AuthoringWorkflow::validate` now delegates event-catalog checks, invocation-trigger
checks, and defer fan-out limits to private helpers. The validation order and diagnostic contents
remain unchanged, and the main method is below the 300-line threshold.

Validation: `cargo test --locked -p flektor-core --lib --quiet` passed 806 tests;
`cargo clippy --locked --no-deps -p flektor-core --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed. Clippy reported existing warnings in
unrelated Core files.

### WP5 — managed session startup and timer selection

The SDK session builder no longer has free functions for startup. `RuntimeAdapters`,
`PortBridgeEndpoint`, `StorageMode`, `SecurityOptions`, and `Scope` own the steps that use their
data. `PluginProcesses` owns the optional plugin supervisor and stops it when a startup step fails,
which replaces six repeated feature-gated blocks. In the volatile queue, `SmallestCandidates` names
the selected timers and the number of candidates read. The recorded SDK count falls from 191 to 188.

### WP2 and WP5 — runtime redaction, transition, and view helpers

`RedactionPlan`, `SensitivePath`, `SensitiveFieldNames`, and `Policy` own the redaction steps; the
published redaction functions keep their signatures. Collecting sensitive names no longer clones
the definition. `SnapshotUpdate` owns the steps that change the next snapshot of a transition, and
`PersistSnapshotInput` and `CompletionOutcome` own the operations that consume them. Helpers over
types from Contracts are methods of the extension traits `RuntimeViewExt`, `RuntimeTimelineExt`,
and `HookMomentExt`, next to the existing `RuntimeJobExt`. The recorded Runtime count falls from 647
to 606. Tests changed only where they called a moved private function; their assertions are the same.

### Current worktree audit — 2026-12-22

At `bdc20b0`, WP3 still has explicit Connect JSON transformations in
`hosting/src/transport_impl/connect_json/control_handlers.rs`, the REST event stream in
`hosting/src/transport_impl/engine_service/control/rest.rs`, and Host Admin dispatch in
`hosting/src/transport_impl/engine_service/admin.rs`. These paths share scope with CQ-3 WP2;
coordinate them as one change and retain route-specific decoding, authorization, and stream
cancellation. `ControlRoute` and its route macro already exist and should be reused where their
semantics apply.

WP3 was completed by CQ-3 WP2, and the next section records the `StateKeys` move.

### WP5 — execution state accessors, 2026-12-23

`StateKeys` was a public unit struct whose 13 functions took the data they read as an argument. It
is removed. Each function now belongs to the value it reads:

| Before | After |
| --- | --- |
| `StateKeys::subscriptions(state.get(STATE_SUBSCRIPTIONS))`, and the same for `saga_stack`, `promises`, `pending_gate`, `extensions_state` | `state.subscriptions()` and so on, from `StateMapExt` on `JsonMap` |
| `StateKeys::put_pending_gate`, `put_extensions_state` | `state.set_pending_gate(…)`, `state.set_extensions_state(…)` |
| `StateKeys::state_map_preserving(&state, &statuses)`, `state_map(&statuses)` | `state.with_statuses(&statuses)`, `JsonMap::new().with_statuses(&statuses)` |
| `StateKeys::status_map(&nodes)` | `nodes.status_map()`, from `NodeStatesExt` |
| `StateKeys::apply_extension_state_patches(&mut view, &patches)` | `view.apply_extension_state_patches(&patches)` |
| `StateKeys::fields(&state)` | `ExecutionStateFields::from_json_map(state)` |
| `StateKeys::string_map` | removed; it had no caller |

A caller can no longer pair an accessor with the wrong state key. The accessors also deserialize
from the borrowed value, where the old ones cloned it first. The stored JSON does not change.

`JsonMap` and the node map are foreign types, so the accessors are extension traits. This is a
breaking change to the public Rust API of `flektor-contracts`. Feature 24 allows it before the first
publication, and the three `flektor-contracts` baselines record it.

An inventory found 134 unit structs that only have associated functions, `StateKeys` included. The
others stay. Most are a named process whose functions take different data: validators, compilers,
runners, provider registration, and error constructors. `JsonOps`, `JsonValue`, and similar helpers
read `serde_json::Value`, a foreign type with no Flektor invariant, so an extension trait would only
change the call syntax.
