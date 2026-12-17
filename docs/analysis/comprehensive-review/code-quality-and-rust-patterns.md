# Code quality and Rust design patterns

Part of the [comprehensive project review](README.md). Reviewed on 2026-11-29 against commit
`2834d8f4` plus the working-tree changes present that day. Evidence labels: **[M]** measured here,
**[V]** verified by reading source, **[D]** documented in the repository, **[J]** judgment.

## Summary

The Rust is disciplined at the level of lints, error typing, unsafe confinement, and test layout.
The workspace denies `unsafe_code`, warns on `unwrap` and `expect`, prefers `#[expect]` with a
reason over `#[allow]`, keeps production `unwrap()` to 23 calls, and governs every `expect` through
an inventory. Design patterns are applied with intent: ports and adapters, role traits with a blanket
aggregate, strategy objects for every effect, RAII guards for metrics, and builders for authoring.

Quality drops in three places:

1. **Size concentration.** The hottest runtime paths contain functions of 811 and 542 lines, and 23
   production files exceed 2,500 lines.
2. **Weak typing of internal data.** Identifiers are `String`, many internal control values travel
   as `serde_json::Value` with string keys, about 200 functions return `Result<_, String>`, and a
   138-variant `CoreError` carries 17 untyped `String` payloads.
3. **Public-library hygiene.** Rustdoc covers roughly a quarter of the SDK facade's public items and
   5% or less of the domain and ports that the SDK re-exports, only 23 items are `#[non_exhaustive]`,
   and async state machines are large enough that consumers need 8 MiB test stacks.

## Measured indicators

Static counts over production Rust (test modules, `tests/`, test-support files, benchmarks, the
playground, and test harnesses excluded; the vendored `rdkafka` fork excluded). The classification
is heuristic; counts are indicative, not exact [M].

| Indicator | Value | Reading |
| --- | ---: | --- |
| Production / test lines | 388,078 / 343,322 | Test-to-production ratio 0.88: high |
| Production functions | 14,825 | Mean measured length 20.3 lines |
| Functions over 100 / 200 lines | 356 / 85 | Concentrated in runtime, CLI, admin, providers |
| Files at or above 2,500 lines | 23 | Tracked in `scripts/config/source-concentration.json` |
| `.clone()` calls | 7,186 | 18.5 per 1,000 lines; 35.8 in `engine/runtime` |
| `Arc<` / `Arc::new` | 1,647 / 677 | Shared services, plans, payloads |
| `dyn Trait` / `Box<dyn` | 1,273 / 118 | Port boundaries |
| `#[async_trait]` | 494 | One heap allocation per async port call |
| `Mutex` / `RwLock` / atomics | 216 / 28 / 299 | Sharded maps limit contention |
| `unwrap()` / `expect(` | 23 / 357 | Governed by an inventory of 233 functions |
| `panic!` / `unreachable!` / `todo!` | 9 / 33 / 0 | No placeholder code |
| `#[expect(` / `#[allow(` | 149 / 64 | Suppressions mostly carry reasons |
| `Result<_, String>` signatures | about 200 | Transport, hosting, loopback, SDK, domain |
| `serde_json::Value` references | 1,096 | Dynamic data in the core model |
| `BTreeMap<` / `HashMap<` | 641 / 141 | Deterministic ordering preferred |
| `#[must_use]` / `#[non_exhaustive]` | 264 / 23 | Little room for additive evolution |
| Traits / structs / enums | 212 / 3,077 / 859 | Data-heavy model |
| Newtype structs / `PhantomData` / sealed traits | 35 / 0 / 0 | No type-state or sealing |
| `///` lines / `//!` lines / `//` lines | 3,186 / 786 / 230 | Comments are rare by policy |
| Test attributes / `proptest!` blocks | 6,583 / 24 | Many example tests, few property tests |

## What is done well

### Lints and suppression discipline [V]

The workspace sets `unsafe_code = "deny"`, `clippy::all = "warn"`, `unwrap_used` and `expect_used`
to `warn`, and CI runs Clippy with `-D warnings` (`scripts/check.sh`). Suppressions use
`#[expect(..., reason = "...")]` 149 times against 64 plain `#[allow]`, so most exceptions explain
themselves and fail when they become unnecessary. The `expect` inventory
(`scripts/internal/expect-usage-inventory.json`) records 354 `expect` and 12 `unwrap` calls in 233
functions; 197 `expect` and 2 `unwrap` sit in functions that are not benchmarks, tests, fixtures, or
conformance helpers.

### Typed errors and a stable error catalog [V]

About 1,000 `thiserror` annotations define focused error enums, and the external contract is a
catalog of 324 stable codes with category, retryability, terminal and pausable flags, and a
recommended action (`contracts/1.0.0/errors.json`). Separating the Rust type from the stable code is
the right structure for a long-lived protocol.

### Unsafe confined to two owners [V]

Production `unsafe` exists only in `apps/loopback/src/ffi.rs` (the C ABI bridge) and
`plugins/sandbox-linux/src/lib.rs` (cgroups and Landlock), enforced by the architecture check.
Each of the 13 exported `unsafe extern "C"` functions in `ffi.rs` has a `# Safety` section.

### Patterns applied with intent [V]

| Pattern | Where | Assessment |
| --- | --- | --- |
| Ports and adapters (hexagonal) | `engine/ports`, `engine/adapters`, `infrastructure/*`, `connectors/*/provider` | Consistent; the backbone of the design |
| Role interfaces with a blanket aggregate | `ExecutionStore` over eight role traits | Textbook interface segregation |
| Strategy | `OperatorHandler`, `Clock`, `IdGenerator`, `ExecutionPlatform`, `CacheProvider`, `EgressAuthorizer` | Every effect is injectable and testable |
| Builder | `WorkflowBuilder`, `NodeBuilder`, `HostBuilder`, `FlektorBuilder`, `AuthoringProfileBuilder` | Good for authoring; `HostOptions` still exposes raw fields |
| RAII guard | `JobHandlingStage`, `NodeSpecStage`, `PlannerSetupStage` record stage latency in `Drop` | Cheap and exception-safe instrumentation |
| Registry and plugin | `ConnectorPackage`, `StaticConnectorPackage`, workflow-extension registry | Clear extension points |
| Event journal and replay | Timeline, durable commits, replay checks | Core of the durability model |
| Transactional outbox, leases, fencing tokens | PostgreSQL adapter, membership, activation ports | Correct distributed-systems primitives |
| Saga and compensation | `engine/runtime/src/kernel/saga.rs`, Try/compensation control flow | First-class |
| Circuit breaker, admission gate, sharded locks | `circuit_breaker.rs`, `policy/admission_gate`, `ShardedMap` with 32 shards | Bounded contention and overload behavior |
| Conformance kit | `flektor_sdk::testing::conformance` | Lets third-party adapters prove substitutability |

### Test layout [V]

Tests sit beside the code in `#[cfg(test)] mod tests` blocks or `tests.rs` files and follow an
Arrange, Act, Assert layout. Engine-level scenarios, Loom models, fuzz targets, cluster tests, and
conformance suites are separated by purpose. See [testing, tooling, and governance](testing-tooling-and-governance.md).

## Findings

### CQ-01: God functions on the hot path [V]

| Function | File | Approximate lines |
| --- | --- | ---: |
| `handle_workflow_extension_activation` | `engine/runtime/src/engine/execution/node/run.rs` | 811 |
| `handle_run` | `engine/runtime/src/engine/execution/node/run.rs` | 542 |
| `start_receipt_with_seed` | `engine/runtime/src/engine/lifecycle/start/receipt.rs` | 497 |
| `FlektorBuilder::build` | `sdk/rust/src/client/builder.rs` | 480 |
| `offboard_organization`, `apply_operation` | `hosting/src/admin.rs` | 446 and 395 |
| HTTP provider `request` | `connectors/http/provider/src/provider/mod.rs` | 440 |
| `evaluate_fixed_resolved` (Tier 1 operators) | `engine/expressions/src/operators/tier1.rs` | 407 |
| `execute_with_color`, `execute_remote` (CLI) | `apps/cli/src/operations/mod.rs`, `apps/cli/src/commands/execution.rs` | 738 and 647 |

An 811-line `async fn` is hard to review, impossible to unit-test by stage, and produces a very large
future (CQ-06). The node-run path already has natural stages (claim, pin check, planning, input
resolution, operator dispatch, redaction, commit, trace) that the RAII stage guards name. Extracting
each stage into a method on a small `NodeRun` context struct, with a per-`JobKind` handler table
(command pattern over the 11 `JobKind` variants), keeps behavior and makes each stage testable [J].

### CQ-02: Error typing is broad and partly stringly [V]

- `CoreError` has 138 variants across all layers; 17 carry a bare `String`. Call sites build them
  with `format!` or `error.to_string()`, for example
  `CoreError::PolicyRejected(error.to_string())` and
  `CoreError::InvalidCommand("extension execution has no program pin".into())` in `run.rs`.
- About 200 non-test functions return `Result<_, String>`, mostly in `transport`, `hosting`,
  `apps/loopback`, `sdk/rust`, and `engine/domain`. ARCHITECTURE.md asks to avoid `String` errors
  when callers need to branch; several of these are internal.
- Error-code spelling is inconsistent inside one file:
  `plugins/api/src/api/neutral/invocation.rs` uses `"operator_backend_unavailable"` next to
  `"FLEKTOR.SECRET.UNAVAILABLE"` and `"FLEKTOR.RESOURCE.UNAVAILABLE"`.

Recommendation: one error enum per layer or subsystem, structured fields instead of messages
(for example `PolicyRejected { policy: PolicyKind, reason: RejectReason }`), and a single code
formatter checked against the catalog [J].

### CQ-03: Primitive obsession and validation outside the type [V]

Identifiers (`execution_id`, `run_id`, `invocation_id`, node ids, `definition_hash`,
`transition_id`) are `String`. `ExecutionRef` validates in `new()` but also derives `Default` and
has public fields, so invalid values are representable. Only 35 newtype structs exist in production
code, and there is no type-state (`PhantomData` count is 0).

A validated newtype with private fields, `#[serde(transparent)]`, and an `Arc<str>` payload would:
make invalid identifiers unrepresentable ("parse, don't validate"), make clones of identifiers a
reference-count increment instead of a heap copy, and prevent argument swaps such as passing an
invocation id where an execution id is expected. The wire format does not change [J].

### CQ-04: Internal control data in untyped JSON [V]

The runtime reads internal metadata from JSON payloads by string key, for example in
`engine/runtime/src/engine/core.rs`:
`payload.event.get("streamControlId")`, `"streamDeliveryId"`, and `"streamRetryAttempt"`. Production
code references `serde_json::Value` or `Value::Object` 1,096 times. User data must stay dynamic, but
engine-owned control fields should be typed structs inside `JobKind` payloads. Typing them removes a
class of misspelled-key bugs, avoids hash lookups and allocations on the hot path, and lets the
compiler enforce versioned evolution through serde attributes [J].

### CQ-05: Very large files [M]

Twenty-three production files are at or above the 2,500-line threshold recorded in
`scripts/config/source-concentration.json`. The largest production files measured here are
`infrastructure/storage/postgres/src/execution.rs` (3,371 lines), `engine/runtime/src/engine/wiring.rs`
(3,333), `engine/runtime/src/engine/control/stream.rs` (3,114), `engine/ports/src/telemetry/metrics.rs`
(3,020), and `apps/cli/src/operations/mod.rs` (2,927). The project already records a disposition
for each file; the recommendation is to tie each to the CQ-01 decomposition instead of reviewing
them one by one [J].

### CQ-06: Large futures and stack requirements [V]

Rust tests that use the SDK test session need `RUST_MIN_STACK=8388608` (8 MiB) according to the
[testing guide](../../features/25-testing-and-validation.md) and the Rust quickstart. The CLI configures
8 MiB Tokio worker stacks (`apps/cli/src/bin/flektorctl.rs`), and the loopback bridge starts Host
threads with 64 MiB stacks (`HOST_THREAD_STACK_BYTES` in `apps/loopback/src/lib.rs`). These values
indicate very large async state machines, consistent with CQ-01. For a library this is a real
adoption risk: a consumer that drives the SDK from an existing runtime with default 2 MiB worker
stacks can hit a stack overflow, which aborts the process instead of returning an error.

Recommendation: measure future sizes (`std::mem::size_of_val` on the main futures in a test, or
`-Zprint-type-sizes` on nightly), enable `clippy::large_futures` with a threshold, `Box::pin` the
largest sub-futures at stage boundaries, and remove the stack requirement from the public
documentation as the acceptance criterion [J].

### CQ-07: `async_trait` everywhere [V]

There are 494 `#[async_trait]` uses. Each call allocates a boxed future. Most port traits are used
as `Arc<dyn Trait>`, so a boxed future is needed for object safety; the per-call cost is small next to
JSON processing. With the 1.95 MSRV, traits that are only used generically can move to native
`async fn` in traits, and object-safe traits can keep boxing explicitly. This is a low-priority
cleanup to do opportunistically, not a performance project [J].

### CQ-08: Clone density in the runtime [M]

The runtime has 35.8 `.clone()` calls per 1,000 lines, about twice the workspace average. The top
files are `engine/control/stream.rs` (184), `engine/wiring.rs` (142), `execute/control/commands.rs`
(139), and `local/runner.rs` (109). Many clones are cheap (`Arc` or short strings), and the PERF-08
and PERF-09 work already removed the costly whole-view clones. The remaining risk is
size-proportional clones such as `node_spec_for_job`, which clones a full `NodeDefinition` per job
(see [performance and algorithms](performance-and-algorithms.md)).

### CQ-09: Documentation coverage of public items [M]

Approximate share of `pub` items (functions, structs, enums, traits, types, constants, modules) with
a preceding `///` comment:

| Source | Public items | Documented |
| --- | ---: | ---: |
| `sdk/rust/src` | 874 | 26% |
| `plugins/api/src` | 313 | 18% |
| `hosting/src` | 323 | 12% |
| `engine/runtime/src` | 913 | 7% |
| `engine/ports/src` | 1,831 | 5% |
| `engine/domain/src` | 1,587 | 4% |

The published `flektor-sdk` has no crate-level `//!` documentation, so its docs.rs landing page will
be empty; `flektor-plugin-sdk` has one. No crate enables `missing_docs`. Because the SDK re-exports
domain and port types under `flektor_host_api` and the crate root, most types a consumer meets
are undocumented. The repository's comment policy (document public contracts and invariants, not
fields) is compatible with fixing this; it simply has not been applied to the published surface [J].

### CQ-10: Unsafe blocks without local justification [V]

The review found 69 `unsafe { ... }` blocks in `apps/loopback/src/ffi.rs` without local
`// SAFETY:` comments. **Closed by SEC-05 (2026-12-05):** both unsafe owners deny
`clippy::undocumented_unsafe_blocks` and `clippy::multiple_unsafe_ops_per_block`; loopback Clippy
passes with default and `test-session` features, and the FFI buffer/handle subset is wired to nightly
Miri. Exact-SHA Miri and Linux sandbox lint evidence remain pending CI [J].

### CQ-11: Conventions applied unevenly [V]

The project convention prefers behavior as methods on types; `engine/runtime/src/engine/core.rs`
still exposes free functions (`registration_key`, `node_spec_for_job`, `invocation_id_for`,
`job_is_current`). Imports are required at module top, but `wiring.rs` imports `std::env` and still
calls `std::env::var` inline. These are minor and mechanical; they matter mostly because the
architecture checker enforces some conventions strictly and others not at all [J].

### CQ-12: API evolution tools are absent from public types [M]

In the default SDK API baseline, counted by unique item name, 2 of 50 public enums and 12 of 176
public structs are `#[non_exhaustive]`; there are no sealed traits. Under Rust semver rules, adding
an enum variant or a public field to any other type is a breaking change. This is analyzed in
[library adoption and publication](library-adoption-and-publication.md).

## Recommendations

| ID | Recommendation | Effort |
| --- | --- | --- |
| CQ-R1 | Decompose `handle_run` and `handle_workflow_extension_activation` into stage methods and a per-`JobKind` handler table; add stage-level tests. | M |
| CQ-R2 | Enable `clippy::large_futures` (with a threshold) and `Box::pin` the largest futures until the 8 MiB stack requirement disappears; add a regression test that runs the quickstart test on a 2 MiB thread. | M |
| CQ-R3 | Replace `String` identifiers with validated newtypes (`ExecutionId`, `RunId`, `InvocationId`, `NodeId`) using `#[serde(transparent)]`; remove `Default` derives from types whose default is invalid. | L |
| CQ-R4 | Type engine-owned control payloads (stream, retry, delivery metadata) instead of reading JSON keys. | M |
| CQ-R5 | Split `CoreError` per layer, replace `String` payloads with structured fields, and route all error-code spelling through one formatter. | M |
| CQ-R6 | Add `#![warn(missing_docs)]` to the published facade modules and a crate-level guide to `flektor-sdk`; track rustdoc coverage as a CI metric. | M |
| CQ-R7 | Enable `undocumented_unsafe_blocks` and `multiple_unsafe_ops_per_block` for the unsafe owners; add a Miri job for the FFI buffer and handle tests. | S |
| CQ-R8 | Migrate generic-only async traits to native `async fn`; keep `async_trait` where `dyn` is required. | S, opportunistic |
| CQ-R9 | Extend the architecture checker with the conventions that are cheap to enforce (no `env::var` in libraries, no inline `std::` paths) or drop the conventions it cannot enforce. | S |
