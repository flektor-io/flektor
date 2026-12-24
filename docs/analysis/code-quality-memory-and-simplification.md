# Code quality, memory ownership, and simplification analysis

**Baseline:** commit `9986c0e62` on `dev`, measured on 2026-12-20. The working tree had one unrelated
uncommitted change (`CHANGELOG.md`).

**Scope:** Rust production code in every workspace member and the TypeScript SDK under
`sdk/typescript/packages`. The analysis covers three questions:

1. Where does behavior live outside its owning type, and how should it move?
2. Where does the code allocate, copy, or dispatch more than its ownership needs?
3. Where can the project shrink (repetition, unused code, redundant layers) without losing a
   feature?

**Status:** analysis only. Decisions and work packages are in the follow-up RFCs:

| RFC | Topic |
| --- | --- |
| [CQ-1](../RFC/RFC-CQ-1-runtime-memory-ownership.md) | Runtime snapshot copies, identifier representation, allocation in signatures |
| [CQ-2](../RFC/RFC-CQ-2-rust-behavior-ownership.md) | Free functions to owning types, long functions, memory lints |
| [CQ-3](../RFC/RFC-CQ-3-duplication-and-dead-code.md) | Rust duplication, suppressed dead code, facade alias layers |
| [CQ-4](../RFC/RFC-CQ-4-typescript-sdk-quality.md) | TypeScript classes vs functions, unsafe casts, duplication, unused exports |

## Contents

- [Method and limits](#method-and-limits)
- [Baseline metrics](#baseline-metrics)
- [Rust: behavior ownership](#rust-behavior-ownership)
- [Rust: memory ownership and allocation](#rust-memory-ownership-and-allocation)
- [Rust: duplication and unused code](#rust-duplication-and-unused-code)
- [TypeScript SDK](#typescript-sdk)
- [What should not change](#what-should-not-change)
- [Prioritization](#prioritization)
- [Appendix: measurement scripts](#appendix-measurement-scripts)

## Method and limits

The numbers come from static scripts run over `git ls-files` (see the
[appendix](#appendix-measurement-scripts)). Unless a section says otherwise they exclude:

- test files (`tests.rs`, `*_tests.rs`, `tests/` directories, the trailing `#[cfg(test)] mod tests`
  block of a source file), `test_support`, `testkit`, and fixtures;
- benches and `src/bin` entry points;
- the vendored `rdkafka` copy and generated TypeScript (`*.generated.*`, `generated/`).

The scripts use regular expressions and brace counting, not a parser. Treat every count as an order
of magnitude with an error of a few percent. Every finding cited by name was confirmed by reading the
source.

Not run, and why:

- **Clippy with pedantic memory lints.** The machine had 55 GB free, and the owner keeps at least
  50 GB free during builds. CQ-2 WP1 runs these lints as its first step.
- **Benchmarks.** No behavior changed, so no comparison was needed. CQ-1 names the benchmark that
  gates each work package.
- **`knip`** (unused TypeScript exports). It is not installed; CQ-4 proposes adding it as a local
  check.

`cargo machete` did run: apart from `serde_derive` in the vendored `rdkafka` manifest, it found no
unused Rust dependency.

## Baseline metrics

### Workspace totals (production code)

| Metric | Value |
| --- | --- |
| Rust production lines / files | ~515,000 / 1,270 |
| Rust test lines (separate files and `tests/`) | ~147,000 |
| Rust free functions (excluding serde `default`/`with` callbacks and tests) | **2,972** |
| Rust serde callback free functions (allowed by convention) | 212 |
| Rust methods (`fn` inside `impl` or `trait`) | 14,005 |
| `.clone()` calls | **9,347** |
| `.to_string()` / `.to_owned()` / `String::from` | 2,383 / 957 / 67 |
| `format!` | 3,095 |
| Parameters typed `x: String` / `x: Vec<_>` | 3,450 / 1,309 |
| `impl Into<_>` / `impl AsRef<_>` parameters | 738 |
| `.cloned()` | 867 |
| `Arc::new` / `Arc<dyn _>` / `Box<dyn _>` | 1,336 / 1,036 / 154 |
| `Arc<str>` / `Box<str>` / `Cow<_>` | 5 / 5 / 41 |
| `BTreeMap<String, _>` / `HashMap<String, _>` | 499 / 116 |
| `with_capacity` vs `collect` | 384 vs 1,215 |
| `#[async_trait]` traits / impls | 111 / 376 |
| `Mutex<_>` / `RwLock<_>` | 270 / 31 |
| `Rc` / `RefCell` | 0 / 2 |
| `#[allow(dead_code)]` / `#[allow(unused_*)]` | 26 / 25 |
| Functions longer than 150 lines | 168 |
| Lines inside duplicated 8-line windows | ~25,100 (**7.5 %**) |

### Per-crate view (largest owners)

| Crate | Prod lines | Free fns | Methods | `.clone()` | `Arc::new` | `x: String` | `format!` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `hosting` | 132,914 | 594 | 3,514 | 2,455 | 332 | 672 | 691 |
| `engine/runtime` | 114,969 | 688 | 2,375 | 3,682 | 480 | 304 | 424 |
| `engine/host-api` | 70,665 | 186 | 2,886 | 850 | 62 | 1,095 | 397 |
| `engine/core` | 50,415 | 439 | 1,327 | 647 | 33 | 182 | 623 |
| `sdk/rust` | 34,100 | 203 | 1,095 | 462 | 88 | 345 | 186 |
| `connectors/messaging/provider` | 18,240 | 88 | 558 | 144 | 30 | 102 | 55 |
| `apps/cli` | 12,409 | 125 | 212 | 283 | 14 | 307 | 141 |
| `plugins/api` | 10,116 | 43 | 378 | 77 | 26 | 109 | 75 |
| `apps/playground` | 9,377 | 183 | 67 | 172 | 44 | 19 | 112 |
| `apps/loopback` | 8,033 | 72 | 122 | 122 | 67 | 48 | 58 |
| `connectors/sql/provider` | 5,236 | 11 | 144 | 60 | 10 | 12 | 12 |
| `connectors/http/provider` | 4,428 | 62 | 41 | 44 | 27 | 3 | 28 |

The free-function counts in this table exclude test files and serde callbacks. The other columns
count the production part of each file.

### Workspace lint configuration

`Cargo.toml` enables `clippy::all` (warn), `unwrap_used`, `expect_used`, `large_futures`,
`absolute_paths`, and `undocumented_unsafe_blocks`. No lint from the pedantic or nursery groups that
targets ownership or allocation (`redundant_clone`, `needless_pass_by_value`, `implicit_clone`,
`assigning_clones`, `unnecessary_to_owned`, `inefficient_to_string`, `large_types_passed_by_value`,
`trivially_copy_pass_by_ref`, `needless_collect`) is enabled.

## Rust: behavior ownership

### The convention and where code departs from it

The workspace convention is that behavior lives as methods on the type that owns the data; free
functions are allowed only for serde `default =` callbacks and `with =` modules. At the baseline,
2,972 production free functions remain. The files with the most:

| Free fns | File |
| ---: | --- |
| 64 | `hosting/src/transport_impl/connect_json/control_handlers.rs` |
| 47 | `engine/core/src/expressions/operators/date_time.rs` |
| 38 | `hosting/src/transport_impl/engine_service/control/validation.rs` |
| 37 | `engine/runtime/src/adapters/remote/wire.rs` |
| 36 | `engine/core/src/application/semantic/authoring/guardrails.rs` |
| 35 | `apps/cli/src/operations/mod.rs` |
| 35 | `connectors/http/provider/src/provider/auth.rs` |
| 34 | `engine/host-api/src/domain/workflow/remote/durable.rs` |
| 31 | `engine/runtime/src/engine/wiring.rs` |
| 30 | `hosting/src/transport_impl/connect_json/proto_json.rs` |
| 29 | `engine/runtime/src/execute/executor.rs` |
| 29 | `hosting/src/transport_impl/engine_service/control/rest.rs` |
| 28 | `engine/core/src/expressions/operators/tier1.rs` |
| 28 | `engine/runtime/src/execute/control/commands.rs` |
| 27 | `apps/loopback/src/ffi.rs` (C ABI exports; must stay free `extern "C"` functions) |
| 27 | `engine/runtime/src/adapters/replay/model.rs` |
| 27 | `engine/runtime/src/engine/execution/node/run.rs` |
| 26 | `apps/console/src/lib.rs` |
| 26 | `sdk/rust/src/authoring/semantic.rs` |
| 25 | `connectors/shell/provider/src/runner.rs` |
| 25 | `engine/core/src/expressions/operators/extended/formats.rs` |
| 24 | `engine/core/src/expressions/operators/extended/objects.rs` |
| 24 | `hosting/src/transport_impl/engine_service/admin.rs` |
| 23 | `connectors/messaging/provider/src/claim_check.rs` |
| 22 | `engine/runtime/src/adapters/plugin/connector.rs` |
| 22 | `engine/runtime/src/local/runner.rs` |
| 22 | `engine/runtime/src/policy/redaction.rs` |
| 22 | `sdk/rust/src/client/admin.rs` |
| 22 | `sdk/rust/src/client/mod.rs` |

The most common name prefixes are `validate_` (193), `is_` (68), `run_` (61), `evaluate_` (61),
`parse_` (49), `resolve_` (49), `decode_` (47), and `redact_` (40). Each prefix is a verb applied to
a value, and that value's type is where the method belongs.

### Four shapes, four remedies

Free functions in this workspace fall into four shapes. Each needs a different fix, and a mechanical
"wrap every function in a struct" would make the code worse.

**Shape A: near-identical handlers.** `control_handlers.rs` has 64 handlers with the same body:
decode the request, call `call_control` with a closure that invokes one client method, run
`into_inner`, and encode with `to_camel_json`. `control/rest.rs`, `control/validation.rs`, and
`engine_service/admin.rs` repeat the pattern. Here the problem is repetition, not the missing
receiver. The fix is one generic route type with one `handle` method and a declarative table of
routes. Generic methods are monomorphized, so the table costs nothing at run time. See CQ-2 WP3 and
CQ-3 WP2.

**Shape B: helpers that take the same borrowed arguments.** In `date_time.rs`, 47 functions such as
`required(fields, id, …)`, `text(fields, id, …)`, `field_zone(fields, id)`, `parse_date(value, id)`,
and `invalid(id, field, issue)` all take `(&Map<String, Value>, OperatorId)`. A borrowed view type
(`OperatorArgs<'a> { fields: &'a Map<String, Value>, id: OperatorId }`) with methods removes the
repeated parameters. It does not allocate: the view is two machine words and lives on the stack.
`guardrails.rs`, `http/provider/auth.rs`, `remote/durable.rs`, `extended/formats.rs`, and
`extended/objects.rs` have the same shape.

**Shape C: pipelines that thread state through parameters.** `wiring.rs`, `executor.rs`,
`node/run.rs`, and `control/commands.rs` pass `snapshot`, `node`, `context`, and `registration`
through chains of free functions. A per-operation context type that borrows these
(`NodeRun<'a> { view: &'a ExecutionView, node: &'a NodeDef, … }`) groups the steps as methods. It
also cuts clones: with borrowed fields the compiler no longer pushes call sites to clone values in
order to hand them over.

**Shape D: namespace structs.** The workspace has 359 unit structs. Some are trait implementors and
are correct as they are. Others group associated functions with no data. For example, `StateKeys`
in `engine/host-api/src/domain/state/keys.rs` is called as `StateKeys::status_map(&current.nodes)`.
That is a module under another name. The goal is a method on the owner of the data: here, a newtype
over the node map with `.status_map()`. A unit struct with only associated functions should not
replace a free function, because it adds a name without adding an owner.

**Legitimate free functions** stay: `extern "C"` exports in `apps/loopback/src/ffi.rs`, serde
callbacks, `main`, test helpers, and `const fn` items used in constant contexts.

### Long functions

168 production functions exceed 150 lines. The longest:

| Lines | Function | File |
| ---: | --- | --- |
| 766 | `execute_with_color` | `apps/cli/src/operations/mod.rs` |
| 647 | `execute_remote` | `apps/cli/src/commands/execution.rs` |
| 519 | `order_flow` | `apps/playground/src/scenarios/level_17_showcase.rs` |
| 485 | `build` | `sdk/rust/src/client/builder.rs` |
| 411 | `assert_control_receipt_commit_replay_conformance` | `engine/runtime/src/adapters/conformance.rs` |
| 406 | `evaluate_fixed_resolved` | `engine/core/src/expressions/operators/tier1.rs` |
| 401 | `row_json` | `connectors/sql/provider/src/postgres.rs` |
| 378 | `descriptor` | `connectors/dataframe/src/definition.rs` |
| 362 | `dispatch_start_execution` | `hosting/src/embedded_host/control/execution.rs` |
| 359 | `validate` | `engine/core/src/application/semantic/authoring/validation.rs` |
| 320 | `build_until` | `engine/host-api/src/domain/workflow/migration.rs` |
| 320 | `build_control` | `apps/loopback/src/lib.rs` |
| 318 | `start_plugin` | `hosting/src/plugin_host/supervisor.rs` |
| 316 | `start_trigger_with_delivery_identity` | `engine/runtime/src/engine/wiring.rs` |
| 307 | `operations` | `engine/runtime/src/contract_engine/artifact.rs` |

Most of these are one large `match` on a command or operator identifier. The usual fix is one
method per variant on the command enum, or one implementation per operator family behind the
existing operator dispatch. `descriptor` and `operations` are data tables written as code; they may
be clearer as `const` or `static` data.

## Rust: memory ownership and allocation

### Finding M1: two full snapshot copies per transition

`ExecutionView` (`engine/host-api/src/domain/state/snapshot/durable.rs`) is the durable execution
state passed to every transition. Some fields are already shared: `definition: Arc<WorkflowDocument>`,
`event`, `context`, and `config` are `Arc<JsonMap>`. The rest are owned:

- `state` and `variables` (`JsonMap`);
- `nodes: BTreeMap<String, NodeState>`;
- `kv_state: BTreeMap<StateKey, StateEntry>`;
- `timeline`, `incidents`, `hook_results`;
- `control` (stream runs and other control state), `pins`, `pending_invocations`;
- `extensions_state`, `workflow_extension_state`, `extension_versions`.

In `Engine::commit_with_lane` (`engine/runtime/src/engine/commit.rs`), each attempt runs
`let transition_base = current.clone();`, which is recorded by `Metrics::view_cloned`, and then
hands `current` to the mutation closure by value. Many closures start with another full copy:
`let mut next = current.clone();`. The script found 40 such sites in 11 production files, for
example `engine/runtime/src/engine/control/stream.rs` (line 221 and line 464).

The cost of a transition therefore includes two deep copies of every owned map and vector. Each
copy is proportional to the size of the execution (node count, state size, timeline length), not to
the size of the change. This path is on every node transition and every replay step, which the
workspace lists as performance-sensitive.

Two observations make this tractable:

1. The closure already owns `current`. The second clone exists only so the closure can read old
   values (for example `StateKeys::status_map(&current.nodes)` and `current.state.get(…)`) while it
   builds `next`. Reading those few values first and then mutating `current` in place removes the
   second copy without any type change.
2. `transition_base` is needed to compute the committed mutation against the base. If the large
   owned fields are `Arc`-shared and updated with `Arc::make_mut` (copy on write), this clone costs
   one reference-count increment per field, and only the subtrees a transition writes are copied.
   With serde's `rc` feature, `Arc<T>` serializes exactly as `T`, so canonical JSON and digests stay
   byte-identical.

CQ-1 WP1 and WP2 cover this.

### Finding M2: identifiers are owned `String` values cloned everywhere

Node, control, invocation, delivery, and package identifiers are plain `String`. Seven identifier
newtypes in `engine/host-api` and `engine/runtime` (`EntityKey`, `AdminCommandId`,
`IdempotencyKey`, `FeatureDecisionCatalogDigest`, `DefinitionDigest`, `VQueueId`, `RuleId`) wrap a
`String`. The workspace has 499 `BTreeMap<String, _>`, 116 `HashMap<String, _>`, and only 5
`Arc<str>`.

A typical case is in `engine/runtime/src/engine/control/stream.rs` (lines 180–184). Before each
commit attempt, the closure captures `job`, `control_id`, `parent_node`, `configuration_value`, and
`effective_value` by clone. In the closure body, `control_id.clone()` and `parent_node.clone()`
appear eight more times. Each clone of a `String` is a heap allocation plus a copy.

An `Arc<str>`-backed identifier (`NodeId(Arc<str>)` with `#[serde(transparent)]`) makes each of
those clones an atomic increment with no allocation. It also adds type safety: today nothing stops
a control id from being passed where a node id is expected. Serialization is unchanged, but
identifiers appear in canonical forms, digests, protobuf mappings, and the public API, so this is
compatibility-sensitive. CQ-1 WP3 phases it by owner.

### Finding M3: deserialization through a cloned `Value`

`stream.rs` line 85 runs `serde_json::from_value(configuration.clone())`. `serde_json` implements
`Deserializer` for `&Value`, so `T::deserialize(&value)` produces the same result without copying
the tree. This is a mechanical, behavior-preserving fix (CQ-1 WP4), and the pattern can be found
across the workspace with a search for `from_value(` followed by `.clone()`.

### Finding M4: signatures that force allocation

- **Owned parameters that are only read.** 3,450 parameters take `String` and 1,309 take `Vec<T>`.
  The rule: take ownership only when the callee stores the value; take `&str` or `&[T]` when it only
  reads; take `impl Into<String>` when it sometimes stores (already used 738 times). Clippy's
  `needless_pass_by_value` finds the read-only cases.
- **Constant error messages that allocate.** Errors such as
  `CoreError::InvalidCommand { reason: "invalid stream configuration".into() }` allocate a `String`
  for a literal. A `Cow<'static, str>` field lets literals stay static and dynamic text stay owned.
  Error types are often public, so CQ-1 WP5 limits this to internal error types and lists the
  public ones as an owner decision.
- **`.cloned()` before a decision.** 867 calls. For example, stream.rs line 220 runs
  `.find(…).cloned().unwrap_or_else(…)`. Working with references until an owned value is actually
  needed removes the copy on the paths that do not need one.
- **`to_string` and `format!`.** 2,383 and 3,095. Most are on error paths, where they do not
  matter. On hot paths, `write!` into a reused buffer avoids repeated allocation.

### Finding M5: dynamic dispatch and boxed futures

- **`#[async_trait]`.** 111 traits and 376 impls. Every call through an `#[async_trait]` method
  allocates a `Box<dyn Future>`. Rust 1.95 supports `async fn` in traits natively. Traits used only
  through generics can drop `async_trait` at no cost. Traits used as `Arc<dyn Trait>` still need a
  boxed future, either from `async_trait` or written by hand.
- **`Arc<dyn _>`.** 1,036 uses. The most frequent are `PortBridgeTransport` (80),
  `EgressAuthorizer` (44), `ExecutionStore` (39), `Clock` (37), `SecretHandleResolver` (29),
  `CapabilityInvoker` (25), `ArtifactStorePort` (20), `StreamingArtifactStore` (20),
  `ResourceLifecycle` (19), and `StateStorePort` (19). Dynamic dispatch at composition boundaries
  is the intended design and should stay. The rule to apply is narrower: `dyn` at composition
  edges, generics or concrete types inside a hot loop.

### Finding M6: collection sizing

There are 384 `with_capacity` calls against 1,215 `collect` calls, and no `SmallVec`/`ArrayVec`.
`collect` from an exact-size iterator already reserves correctly, so the gap is mostly harmless.
Small-vector types add a dependency and code size, so they need evidence from
`allocation_profile` or `kernel_allocation_benchmark` before adoption. This is the lowest-value
memory item.

### Existing measurement assets

The workspace already has the instruments these changes need:

- `apps/benchmarks/benches/allocation_count.rs` (counting allocator), `allocation_profile.rs`,
  `kernel_allocation_benchmark.rs`, `payload_ownership_benchmark.rs`;
- `runtime_benchmark.rs`, `replay_benchmark.rs`, `stream_runtime_benchmark.rs`,
  `decision_workflow_benchmark.rs`, `expression_benchmark.rs`;
- the runtime metric `Metrics::view_cloned`, which already counts snapshot copies.

## Rust: duplication and unused code

### Duplicated windows

A window is eight consecutive significant lines (no blank lines, comments, imports, or lone
braces), compared after whitespace normalization. About 25,100 production lines (7.5 %) fall in at
least one repeated window. The largest clusters:

| Repeated windows | Files | Nature |
| ---: | --- | --- |
| 880 | `connectors/sql/provider/src/mysql.rs` (2,162 lines) and `postgres.rs` (2,836 lines) | Same provider logic per engine; only types, SSL options, and error mapping differ |
| 261 | `hosting/src/plugin_manager/resolver.rs` and `resolver/reference.rs` | Test-only frozen copy (see below) |
| 162 | `engine/runtime/src/entity/in_memory.rs` and `in_memory_reference.rs` | Test-only frozen copy (see below) |
| 151 + 141 | `hosting/src/host/product/{execution,control}.rs` and `read_handle.rs` | Delegation boilerplate repeated per facade |
| 88 | `hosting/src/transport_impl/engine_service/port_bridge.rs` and `port_bridge/connect.rs` | Shared framing and validation between transports |
| 72 | `engine/runtime/src/engine/suspension/decision.rs` | Repeated within one file |
| 72 | `hosting/src/host/product/mod.rs` | Repeated within one file |
| 67, 53, 46, 36 | `hosting/src/storage_postgres_implementation/{execution,schedule_control,archive,visibility}.rs` | Repeated query and row-mapping code |
| 60 | `engine/host-api/src/telemetry/metrics.rs` | Repeated metric registration |
| 60 | `hosting/src/embedded_host/schedules.rs` | Repeated within one file |
| 58 + 38 | `entity/in_memory_reference.rs`, `entity/in_memory.rs`, `storage_postgres_implementation/entities.rs` | Entity validation repeated per store |
| 49 | `connectors/messaging/provider/src/amqp.rs` and `sqs.rs` | Shared broker logic |
| 48 | `apps/cli/src/operations/mod.rs` and `apps/cli/src/output.rs` | Output rendering in two places |
| 45, 37 | `engine/runtime/src/engine/control/{stream,commands}.rs` | Repeated commit closures |
| 34 | `engine/host-api/src/ports/registry/in_memory.rs` | Repeated within one file |
| 34 | `hosting/src/transport_impl/engine_service/admin.rs` | Handler boilerplate (shape A) |

The control handler family (shape A) is also duplication, though the window method undercounts it:
each handler is about 15 lines and differs only in a type name and a method name.

### Test-only frozen copies

`hosting/src/plugin_manager/resolver/reference.rs` (565 lines) states that it was "copied from
c76ccb205c49fdd56b41ddc8d603dbca69f18f1b for differential tests only" and carries
`#![allow(dead_code)]`. `engine/runtime/src/entity/in_memory_reference.rs` (704 lines) has the same
role. Both are compiled only under `#[cfg(test)]` and are not shipped. They still cost
maintenance: a frozen copy is a second implementation to keep compiling, and `allow(dead_code)`
hides which parts the differential tests actually use. CQ-3 WP5 asks the owner to keep, trim, or
replace each one.

### Unused code hidden by suppressions

`sdk/rust/src/lib.rs` carries about 20 `#[allow(dead_code, unused_imports)]` attributes, mostly on
crate aliases:

- `pub(crate) use flektor_contracts as contracts;`
- `pub(crate) use flektor_host as hosting;`
- `pub(crate) use flektor_runtime as core_runtime;`
- `pub(crate) use flektor_core::application;` and `pub(crate) use flektor_core::engine_api;`
- `pub(crate) mod domain_model { … }` and nested `pub(crate) mod expressions { … }`

`hosting/src/lib.rs` carries 10 more `#[allow(unused_imports)]`, including
`extern crate self as sqlx;` with a `sqlx_facade` module glob-re-exported under the `postgres`
feature. These suppressions turn off the compiler diagnostics that would report unused imports and
modules. The alias layer also renames crates inside the facade, which goes against the AGENTS.md
guidance to avoid facade-to-facade re-export chains. Removing the suppressions and compiling each
feature combination shows what is actually unused. Anything that reaches the public API must be
compared against `api/public-api/`.

### Dependencies

`cargo machete` reports no unused dependency in any first-party manifest. Dependency hygiene is
already enforced by `deny.toml` and the `dependencies` check suite; no action is proposed.

## TypeScript SDK

### Baseline

| Package | Source lines | Generated lines | Test lines | Exported fns | All top-level fns | Classes | `as unknown as` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `sdk` | 12,029 | 997 | 11,812 | 49 | 114 | 36 | 12 |
| `client` | 11,564 | 82 | 5,787 | 50 | 125 | 39 | **77** |
| `core` | 4,319 | 8,346 | 1,611 | 31 | 33 | 8 | 8 |
| `authoring` | 4,261 | 0 | 892 | 22 | 93 | 2 | 3 |
| `runtime` | 4,213 | 0 | 1,216 | 20 | 50 | 19 | 5 |
| `nestjs` | 3,707 | 0 | 1,354 | 16 | 47 | 11 | 2 |
| `contracts` | 2,646 | 2,227 | 734 | 13 | 19 | 4 | 4 |
| `wasm` | 2,607 | 0 | 988 | 16 | 39 | 9 | 1 |
| `plugin-host` | 1,206 | 0 | 241 | 12 | 3 | 8 | 1 |
| `plugin-api` | 1,194 | 0 | 189 | 11 | 8 | 6 | 1 |
| `code` | 1,145 | 0 | 346 | 17 | 1 | 6 | 1 |
| `kernel` | 827 | 0 | 389 | 24 | 1 | 4 | 0 |
| `types` | 343 | 0 | 88 | 17 | 1 | 1 | 0 |

"All top-level fns" counts top-level `function` declarations, exported or not; exported functions
are counted separately, so the two columns overlap.

Strengths already in place: `strict`, `noUncheckedIndexedAccess`, `exactOptionalPropertyTypes`,
`verbatimModuleSyntax`, `isolatedModules`, Biome `recommended`, zero `any`, and existing checks for
architecture, bundle graph, declaration baselines, no comments, and file size.

### Classes versus functions in a published SDK

The behavior-ownership goal from the Rust side applies with one TypeScript-specific limit: bundlers
cannot tree-shake individual methods of a class, while they can drop unused exported functions.
`@flektor-io/sdk` is published and has a bundle-graph check. Converting stateless utilities into
static-only classes would grow consumer bundles. Biome's `noStaticOnlyClass` is turned off in
`biome.json`, which suggests the pattern has appeared. The recommendation is:

- classes for stateful or lifecycle-bearing objects (clients, workers, registries, servers,
  connections, test sessions);
- module-level pure functions, grouped by the type they act on, for stateless utilities;
- no static-only classes in published packages.

### Unsafe casts

`client` has 77 `as unknown as` casts. Most are in `packages/client/src/worker.ts` (lines 141–169
and nearby). There, worker frames are assembled as object literals and cast to `JsonObject`, which
bypasses type checking on a wire protocol. Building frames with the protobuf-es `create(Schema, …)`
and `toJson` APIs, or with a typed discriminated union, restores compiler checking.

### Duplication

About 18 % of TypeScript source lines sit in a repeated six-line window. Part of that is generated
code; the hand-written clusters are:

| Repeated windows | Files | Proposal |
| ---: | --- | --- |
| 121 | `core/src/public-workflow.ts` and `core/src/workflow.ts` | Derive the public surface from the internal one |
| 70 | `limits.ts` in `contracts`, `plugin-host`, and `sdk` | Generate once in `contracts`; import elsewhere |
| 64 | `nestjs/src/index.ts` and `sdk/src/nestjs.ts` | Replace copied type lists with `export type * from` |
| 20 | `plugin-api/src/index.ts` and `sdk/src/plugins.ts` | Same |
| 16 | `contracts/src/index.ts` and `sdk/src/runtime.ts` | Same |
| 35 | `runtime/src/memory-state.ts` and `runtime/src/state.ts` | Shared base |
| 15 | `plugin-host/src/json-server.ts` and `plugin-host/src/server.ts` | Shared base |
| 15 | `wasm/src/code-port-streams.ts` and `wasm/src/code-ports.ts` | Shared base |

The three `limits.ts` files are excluded from Biome in `biome.json` (as generated files), so they
come from the generator. The fix belongs in `scripts/` per the source-to-output map in
[scripts/README.md](../../scripts/README.md), not in hand edits.

### Unused code

`tsconfig.base.json` does not set `noUnusedLocals` or `noUnusedParameters`. No tool checks for
unused exports, files, or dependencies across the 13 packages. `knip` covers all three and fits the
workspace layout; per the owner's free-plan constraint, it would be a local `check:*` script, not a
new CI job.

## What should not change

- The connector split (15 contract crates and 15 providers) follows the dependency rule that core
  never depends on connectors and connectors never depend on one another. Merging them would
  remove nothing a user sees and would break that rule.
- `Arc<dyn Port>` at composition boundaries is intended. The hot-path rule above is narrower.
- `extern "C"` functions in `apps/loopback/src/ffi.rs` must stay free functions.
- Dependency hygiene needs no work.
- Canonical serialization, digests, protobuf fields, and stable error codes must remain
  byte-identical through every change proposed here.

## Prioritization

| # | Change | RFC | Impact | Risk | Effort |
| --- | --- | --- | --- | --- | --- |
| 1 | Remove the second snapshot copy per transition | CQ-1 WP1 | High (hot path) | Low | S |
| 2 | Enable pedantic memory lints as warnings | CQ-2 WP1 | High (guides the rest) | Low | S |
| 3 | Copy-on-write subtrees in `ExecutionView` | CQ-1 WP2 | High | Medium (serialization, replay) | M |
| 4 | `Arc<str>` identifiers | CQ-1 WP3 | High | Medium (digests, public API) | M–L |
| 5 | Generic SQL provider over MySQL and PostgreSQL | CQ-3 WP1 | ~2,000 fewer lines | Low–medium | M |
| 6 | Route table for control handlers | CQ-2 WP3, CQ-3 WP2 | ~1,500 fewer lines | Low | S–M |
| 7 | Remove facade suppressions and alias layers | CQ-3 WP4 | Unused code becomes visible | Medium (public API) | S |
| 8 | Free functions to owning types (shapes B, C, D) | CQ-2 WP2, WP4, WP5 | Readability | Low | L, incremental |
| 9 | Split functions longer than 300 lines | CQ-2 WP6 | Readability | Low | M |
| 10 | TypeScript casts, re-exports, `limits.ts`, `knip` | CQ-4 | Medium | Low | S–M |
| 11 | `async_trait` to native `async fn` where no `dyn` is used | CQ-1 WP6 | Low–medium | Low | M |

## Appendix: measurement scripts

The scripts below reproduce the counts. They were run from the repository root with Python 3.

### Rust metrics

```python
import collections, json, re, subprocess, sys

files = subprocess.check_output(["git", "ls-files", "*.rs"], text=True).split()
test_file = re.compile(r"(tests?\.rs$|/tests?/|test_support|testkit|fixture|/benches/|/bin/|reference\.rs$|vendor/)")
fn_line = re.compile(r'^(\s*)(pub(\([^)]*\))?\s+)?(const\s+)?(async\s+)?(unsafe\s+)?(extern\s+"C"\s+)?fn\s+(\w+)')
patterns = {
    "clone": r"\.clone\(\)", "to_string": r"\.to_string\(\)", "format": r"format!\(",
    "string_param": r"\w+: String[,)]", "vec_param": r"\w+: Vec<", "arc_new": r"Arc::new\(",
    "arc_dyn": r"Arc<dyn ", "box_dyn": r"Box<dyn ", "cloned": r"\.cloned\(\)",
}
stats = collections.Counter()
for path in files:
    if test_file.search(path):
        continue
    source = open(path, encoding="utf-8").read()
    tests = re.search(r"#\[cfg\(test\)\]\s*\n\s*mod tests", source)
    source = source[: tests.start()] if tests else source
    for name, pattern in patterns.items():
        stats[name] += len(re.findall(pattern, source))
    depth, context = 0, []
    for line in source.split("\n"):
        if line.strip().startswith("//"):
            continue
        match = fn_line.match(line)
        scope = context[-1][0] if context else "mod"
        if match and scope == "mod":
            name = match.group(8)
            if not name.startswith(("default_", "serialize_", "deserialize_")) and name != "main":
                stats["free_fn"] += 1
        elif match and scope in ("impl", "trait"):
            stats["method"] += 1
        opens, closes = line.count("{"), line.count("}")
        if opens > closes:
            kind = "block"
            if re.match(r"\s*(pub(\([^)]*\))?\s+)?(unsafe\s+)?impl\b", line):
                kind = "impl"
            elif re.match(r"\s*(pub(\([^)]*\))?\s+)?(unsafe\s+)?trait\b", line):
                kind = "trait"
            elif re.match(r"\s*(pub(\([^)]*\))?\s+)?mod\s+\w+\s*\{", line):
                kind = "mod"
            depth += opens - closes
            context.append((kind, depth))
        elif closes > opens:
            depth -= closes - opens
            while context and context[-1][1] > depth:
                context.pop()
json.dump(stats, sys.stdout, indent=2)
```

### Duplicated windows

```python
import collections, hashlib, re, subprocess, sys

glob, window = sys.argv[1], int(sys.argv[2])  # "*.rs" 8, or "sdk/typescript/packages/*.ts" 6
excluded = re.compile(r"(tests?\.rs$|/tests?/|test_support|testkit|fixture|/benches/|\.test\.ts$|\.d\.ts$|/generated/)")
noise = {"}", "{", "};", "),", ")", "});", "})"}
seen = collections.defaultdict(list)
total = 0
for path in subprocess.check_output(["git", "ls-files", glob], text=True).split():
    if excluded.search(path):
        continue
    source = open(path).read()
    tests = re.search(r"#\[cfg\(test\)\]\s*\n\s*mod tests", source)
    source = source[: tests.start()] if tests else source
    lines = [(i, re.sub(r"\s+", " ", l.strip())) for i, l in enumerate(source.split("\n"))]
    lines = [(i, l) for i, l in lines
             if l and not l.startswith(("//", "use ", "import ")) and l not in noise]
    total += len(lines)
    for k in range(len(lines) - window + 1):
        digest = hashlib.md5("\n".join(l for _, l in lines[k:k + window]).encode()).hexdigest()
        seen[digest].append((path, lines[k][0] + 1))
duplicated = {(p, n + j) for occ in seen.values() if len(occ) > 1 for p, n in occ for j in range(window)}
print(total, len(duplicated), f"{100 * len(duplicated) / total:.1f}%")
```

### Other commands

- Unused dependencies: `cargo machete` (from the repository root).
- Snapshot copies: a search for `let mut next = current.clone()` and
  `let mut (next|updated|snapshot)… = (current|snapshot|existing).clone()` over production files.
- Long functions: brace-depth tracking from each `fn` line, reporting bodies longer than 150 lines.
