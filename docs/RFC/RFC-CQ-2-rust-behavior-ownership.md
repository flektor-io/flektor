# RFC CQ-2: Rust behavior ownership

**Status:** proposed. No work package is implemented.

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
