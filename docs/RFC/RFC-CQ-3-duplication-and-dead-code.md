# RFC CQ-3: Rust duplication and dead code

**Current audit, 2026-12-22:** At `46f1cee`, the SQL provider still has separate MySQL and
PostgreSQL implementations; no shared `SqlDialect` or `SqlEngine` implementation was found in
their source. The Connect JSON route consolidation overlaps CQ-2 WP3, whose remaining explicit
transformations and SSE paths are recorded in that RFC. AMQP and SQS provider implementations
remain separate. The SQL, transport, PostgreSQL, and messaging changes need their owner-specific
tests and, where applicable, service and API evidence before adoption. No implementation or test
was run for this audit. Local build validation is blocked by insufficient free space on C, and
Docker is unavailable for service-backed checks. Earlier test counts below belong to their recorded
revisions and do not establish a current passing suite.

**Status:** in progress. WP3 now shares Host product read queries and control dispatch across the
writable and read-only facades. WP4 removed SDK and Host facade suppressions and alias layers; its
SDK suite passes 323 tests, and the Host suite passes 254 tests with the product feature set. The
public API snapshot gate remains blocked on this Windows worktree because the installed targets
cannot reproduce the committed snapshots. WP5 keeps both test-only reference models as active
differential oracles; the resolver's blanket dead-code suppression has been removed. WP6 now has
one CLI output slice: operation tests use the production renderer, which handles nested execution
IDs. The entity validation cluster was already satisfied by `EntityRef::validate`, which both
stores call. The metrics descriptor proposal is not applicable: metric names are already constants
and instrumentation uses inline macros, with no registration loop. Runtime suspension paths now
share one deadline conversion helper, and try-control phases share one step-job constructor. The
schedule create and update paths now share serialization and next-occurrence calculation.
The suspension decision module now shares its stale-registration outcome across three commit paths.
The in-memory operator registry also shares descriptor contract and schema-version validation
across its registration entry points. Stream control commits now share the no-op outcome wrapper
across their stale, missing, and unchanged-state branches; the Runtime control command paths use
the same helper. The PostgreSQL schedule store shares transaction startup and SQLx error conversion,
and the visibility indexer shares its scope validation across write and lease paths. Host Admin
handlers also share the required protobuf scope parser while preserving route-specific dispatch.
PostgreSQL, messaging, and remaining runtime helper clusters remain open, along with WP1 and WP2.

**Owners:** `connectors/sql/provider`, `connectors/messaging/provider`, `hosting` (product facade,
transport, PostgreSQL storage, plugin manager), `engine/runtime` (entity stores, control commands),
`engine/host-api` (telemetry metrics), `sdk/rust` (facade), and `apps/cli`.

**Code baseline:** commit `9986c0e62` on `dev`.

**Evidence:** [Code quality, memory ownership, and simplification analysis](../analysis/code-quality-memory-and-simplification.md),
section "Rust: duplication and unused code".

**Related:** [CQ-2](RFC-CQ-2-rust-behavior-ownership.md) WP3 shares the handler work in WP2 here.

## How to use this RFC

Read [AGENTS.md](../../AGENTS.md) and [ARCHITECTURE.md](../../ARCHITECTURE.md) before starting.
Connectors must not depend on one another or on core implementation crates, so shared connector code
stays inside one connector. Run `git status --short` and preserve other authors' changes.

One WP per commit. Each WP removes code without removing a feature: every existing test passes,
connector conformance passes, and the public API baseline does not move unless the WP says so.

## Summary

About 25,100 production Rust lines (7.5 %) sit in repeated eight-line windows. Two test-only frozen
copies add about 1,270 lines. About 30 blanket `#[allow(dead_code, unused_imports)]` attributes in
the SDK and Host facades hide whatever is unused behind them.

| WP | Change | Estimated reduction |
| --- | --- | --- |
| WP1 | One generic SQL provider core for MySQL and PostgreSQL | ~2,000 lines |
| WP2 | Route table for Connect-JSON, REST, and admin handlers | ~1,500 lines |
| WP3 | Shared delegation in the Host product facade | ~600 lines |
| WP4 | Remove facade suppressions and crate alias layers | unknown until compiled; unused items become visible |
| WP5 | Decide the fate of test-only frozen copies | active differential coverage retained; no blanket dead-code suppression |
| WP6 | Smaller clusters: PostgreSQL storage, entity validation, messaging brokers, CLI output, metrics | ~1,000 lines |

The reductions are estimates from repeated-window counts; each WP records the real diff size.

## Design

### WP1: generic SQL provider core

`connectors/sql/provider/src/mysql.rs` (2,162 lines) and `postgres.rs` (2,836 lines) share 880
repeated windows. What differs per engine is small: connection options and SSL modes, argument and
row types, the type-name mapping in `row_json`, interval and time types, and database error
classification.

Design: a `SqlDialect` trait inside the SQL provider crate with an associated `sqlx::Database`
type, implemented by `MySqlDialect` and `PostgresDialect`. The shared logic becomes a generic
`SqlEngine<D: SqlDialect>`. The dialects provide:

- connection option construction from the connector configuration;
- per-column decoding to JSON (the engine-specific part of today's 401-line `row_json`);
- error classification to the connector's stable error codes;
- engine-specific statements (for example quoting and type casts).

The existing `mysql` and `postgres` features keep selecting the compiled dialects. Monomorphization
keeps one specialized copy of the generic core per enabled engine, so run time is unchanged; binary
size changes little, because both engines are compiled today. Gate: `sql_benchmark`, before and
after, and the SQL connector conformance tests.

### WP2: handler route table

Shared with CQ-2 WP3. `connect_json/control_handlers.rs`, `engine_service/control/rest.rs`,
`control/validation.rs`, and `engine_service/admin.rs` move to one generic route type and one
declarative table per service. The protocol surface (paths, decoding mode, authorization, status
mapping) is unchanged and is checked by the transport tests and `check_control_authorization.py`.

### WP3: Host product facade delegation

`hosting/src/host/product/{execution,control,read_handle}.rs` repeat delegation code (151 and 141
repeated windows against `read_handle.rs`, plus 72 within `mod.rs`). Extract the shared pieces
(lookup of the runtime handle, authorization context, error conversion) into one inner type that
the three facades hold, or into a trait with provided methods. Public method signatures do not
change; `./scripts/check.sh api` confirms it.

### WP4: facade suppressions and alias layers

In `sdk/rust/src/lib.rs`, remove the `#[allow(dead_code, unused_imports)]` attributes and the crate
aliases (`contracts`, `hosting`, `core_runtime`, `application`, `engine_api`, `domain_model`,
nested `domain::expressions`). Then:

1. compile every feature combination that `./scripts/check.sh` exercises;
2. delete items the compiler reports as unused;
3. replace alias paths with direct imports of the owning crate, at the top of each module as
   AGENTS.md requires;
4. keep only re-exports that belong to the public facade or are an explicit cross-crate contract.

In `hosting/src/lib.rs`, do the same for its ten `#[allow(unused_imports)]` attributes. Review
`extern crate self as sqlx;` and the glob re-export of `sqlx_facade`: if they exist so that `sqlx`
macros resolve inside the crate, document that reason at the item and narrow the glob. Otherwise,
remove them.

Gates: `./scripts/check.sh api` (no public change unless listed), `./scripts/check.sh generated`,
and the `hidden_bridges.py --check` inventory.

### WP5: test-only frozen copies

`hosting/src/plugin_manager/resolver/reference.rs` (565 lines, "copied from c76ccb205c… for
differential tests only", `#![allow(dead_code)]`) and `engine/runtime/src/entity/in_memory_reference.rs`
(704 lines) are compiled only in tests. For each one, the owner chooses (decision D1):

- **Keep:** remove `#![allow(dead_code)]` and delete the parts the differential tests do not call.
- **Replace:** record the reference outputs for the differential cases as fixtures, compare against
  the fixtures, and delete the copy.
- **Retire:** if the behavior is now covered by property or conformance tests, delete the copy and
  its differential test.

Decision D1 (2026-12-21): keep both references while their generated differential cases remain
active. The Host resolver compares 50 generated multi-target projects, and the Runtime reference
drives a stateful entity inbox/outbox scenario. Replacing these with fixed fixtures would drop those
generated comparisons. Removed the resolver reference's blanket `dead_code` allowance and changed
its consent-request comparison from formatted debug strings to field-level assertions, including a
serialized comparison of permissions. The focused resolver differential test passed; the runtime
library suite passed 1,220 tests with one ignored, including its entity differential tests.

### WP6: smaller clusters

- `hosting/src/storage_postgres_implementation/{execution,schedule_control,archive,visibility}.rs`:
  one typed query helper and row-mapping methods on the row types.
- Entity validation repeated in `engine/runtime/src/entity/in_memory.rs` and
  `hosting/src/storage_postgres_implementation/entities.rs`: move the checks into the entity domain
  type in `engine/host-api` so both stores call one constructor.
- `connectors/messaging/provider/src/amqp.rs` and `sqs.rs`: a broker trait inside the messaging
  provider for the shared claim, acknowledgement, and retry flow.
- `apps/cli/src/operations/mod.rs` and `output.rs`: one output renderer type.
- `engine/host-api/src/telemetry/metrics.rs`: a table of metric descriptors instead of repeated
  registration code. Metric names and labels are part of the observability contract;
  `check_observability.py` must pass unchanged.
- In-file repetition in `engine/runtime/src/engine/suspension/decision.rs`,
  `hosting/src/embedded_host/schedules.rs`, `engine/host-api/src/ports/registry/in_memory.rs`, and
  `engine/runtime/src/engine/control/{stream,commands}.rs`: extract private methods.

## Not in scope

- Merging connector crates: their separation is an architecture rule.
- Removing dependencies: `cargo machete` found none unused in first-party manifests.

## Validation

- `./scripts/check.sh affected <package>...` per commit;
- connector conformance suites for WP1 and WP6 (messaging);
- `sql_benchmark` and `messaging_benchmark` before and after WP1 and WP6;
- `./scripts/check.sh api` and `generated` for WP3 and WP4;
- `check_observability.py` for the metrics change;
- re-run the duplicated-window script from the analysis and record the new percentage.

## Owner decisions

| ID | Decision | Recommendation |
| --- | --- | --- |
| D1 | Keep, replace, or retire each frozen reference copy | Keep both while the generated differential tests remain active; remove unused code and blanket suppressions |
| D2 | Accept removal of `pub(crate)` alias modules in `sdk/rust` even if internal tooling paths change | Accept |

## Implementation record

### WP3 — shared Host product services

Moved duplicated execution loading, listing, and pending-status queries into a borrowing
`RuntimeProductRead`, then moved both facades' duplicated operational control dispatch into a
borrowing `RuntimeProductControl`. The writable facade still checks the request's expected revision
before dispatch and preserves its special repin behavior. The read-only facade still carries an
optional protocol receipt and dispatches action-level repin revisions. Public method signatures did
not change.

Validation: `cargo fmt --all -- --check` and `git diff --check` passed. The Host unit suite
(`cargo test --locked -p flektor-host --features "host plugin-manager" --lib -- --test-threads=1`)
passed 254 tests. The default parallel run passed 253 tests but the unrelated
`synchronous_local_workflow_call_wakes_within_five_milliseconds` test exceeded its 5 ms threshold;
it passed on an isolated retry and in the serial suite.

The wrapper `./scripts/check.sh api` could not run because the available Bash entry point rejected
the repository's CRLF script and WSL denied the compatibility-mode launch. Direct
`cargo-public-api 0.52.0` output on Windows Rust 1.100.1 differs from the committed snapshots in
target-generated `Arc` and auto-trait entries. Only Windows and Wasm Rust targets are installed, so
the snapshot gate remains unverified locally; the source diff contains no public signature changes.

### WP4 — facade suppressions and alias layers

Removed the ten unused-import suppressions from `hosting/src/lib.rs`. The SQLx `self as sqlx`
bridge remains for query macro resolution, while its root re-export now lists only the types and
macros used by Host code. Removed the SDK's internal `contracts`, `application`, `hosting`,
`core_runtime`, `engine_api`, `domain_model`, plugin, protocol, Code, and expression aliases; 43 SDK
Rust files now import directly from their owner crates. Removed the unused private SDK
memory-diagnostics forwarding path.
Regenerated the hidden-bridge inventory through `scripts/internal/hidden_bridges.py`.

Validation passed: `cargo fmt --all -- --check`; `cargo check --locked -p flektor-host
--all-features`; `cargo check --locked -p flektor-sdk --all-features`; Host product unit tests with
`host plugin-manager` (254 tests); SDK all-feature library tests (323 tests); `python
scripts/internal/check_architecture.py` (55 workspace packages); `python
scripts/internal/hidden_bridges.py --check`; and `git diff --check`. The all-feature Host library test
run was interrupted after several minutes without a summary; it did not produce test coverage.

The full `./scripts/check.sh api` and `generated` wrappers could not run because the available Bash
entry point rejected the repository's CRLF script and WSL denied the compatibility-mode launch.
The focused hidden-bridge generated check passed. Direct `cargo-public-api` output has the same
Windows target-generated snapshot differences described under WP3; no public signatures changed.

### WP6 — CLI output renderer

Removed the test-only `render_output`, `render_name`, and field/status helpers from
`apps/cli/src/operations/mod.rs`. The operation tests now call `output::render` directly. The
production renderer also recognizes the nested execution reference in ephemeral run results, so
the existing terminal-status behavior is covered at its owning implementation.

Validation: the CLI library suite passed 84 tests. `cargo test --locked -p flektor-app-cli
--quiet` also passed its 16-test target and 36 of 38 operation integration tests; the two local
process tests failed with stack overflows in spawned Windows processes. Clippy completed with 18
pre-existing warnings outside the changed files. Formatting and the final diff check passed.

### WP6 — entity validation

No change was needed: `EntityRef::new` and `EntityRef::validate` in
`engine/host-api/src/domain/context/entity.rs` already own the scope and key invariants. The
in-memory and PostgreSQL entity stores call `validate` at their request boundaries, so they share
the same canonical checks.

### WP6 — metric descriptors

No change was needed: `telemetry::metrics::names` already centralizes metric names as constants,
and instrumentation emits them through direct counter and histogram macros. The module has no
metric registration loop to replace with a descriptor table; introducing one would add another
representation without removing duplicated registration code.

### WP6 — suspension deadlines

The timer, event, promise, lock, and human-task suspension paths now use one
`suspension_deadline` helper to convert standard durations into UTC deadlines. The conversion and
overflow fallback are unchanged.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with one
ignored. `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed.

### WP6 — stale suspension outcomes

The hook, node, and debug suspension commit paths now share the same stale-job outcome helper.
Each path still compares the active registration with its scheduled metadata and preserves the
same `Noop` snapshot and cancellation result.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with one
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed.

### WP6 — operator descriptor registration validation

`BuiltinRegistry` now applies the same descriptor contract and schema-version checks through one
private validator from executable, package-owned, and catalog registration paths. Existing kind
normalization, namespace rules, duplicate handling, and error text remain at their request paths.

Validation: `cargo test --locked -p flektor-contracts --lib --quiet` passed 1,591 tests;
`cargo clippy --locked --no-deps -p flektor-contracts --all-targets --message-format=short`,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed. Clippy reported existing warnings elsewhere in the package.

### WP6 — control no-op outcomes

Stream and control commit paths now construct their unchanged outcome through `no_op_transition`,
which preserves the current snapshot and unit result. The repeated branches keep their existing
early-return and validation order.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with one
ignored; `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed.

### WP6 — schedule write fields

Schedule creation and update now share the private conversion that serializes a validated
`ScheduleSpec` and computes its next occurrence from the same timestamp. Validation and error
mapping remain at the existing request boundary.

Validation: the focused schedule helper test passed 1 test. The Host library suite with
`protocol plugin-manager` ran 617 tests: 616 passed and one unrelated remote-content projection
test failed; its isolated rerun reproduced the same failure in untouched
`embedded_host_tests.rs`. Host Clippy and formatting passed; Clippy reported 51 existing warnings,
including one on an unrelated schedule helper. `git diff --check` passed.

### WP6 — schedule transaction startup

The PostgreSQL schedule control store now opens its transactions through one private helper, which
also centralizes the existing SQLx-to-Core error conversion. Query bodies, transaction boundaries,
and commit order remain unchanged.

Validation: `cargo check --locked -p flektor-host --features "protocol plugin-manager postgres"
--lib` and Clippy for the same package and features with `--all-targets` passed. The Host library
suite ran 654 tests: 653 passed and one pre-existing embedded remote-content projection test failed
in `embedded_host_tests.rs` with `remote content is invalid`. After Docker became available,
`cargo test --locked -p flektor-host --features "protocol plugin-manager postgres" --test postgres
-- --test-threads=1` passed 71 tests with 3 ignored and no failures. Formatting, `git diff --check`,
and the documentation language and link checks passed.

### WP6 — visibility scope validation

The PostgreSQL visibility indexer now applies one scope validator before scope mutations, lease
claims, and rebuilds. The same `InvalidOption` classification and error name remain in place.

Validation: `cargo test --locked -p flektor-host --features "protocol plugin-manager postgres"
--lib visibility_ --quiet` passed 15 tests (639 filtered); `cargo clippy --locked --no-deps
-p flektor-host --features "protocol plugin-manager postgres" --all-targets --message-format=short`,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed. Clippy reported existing warnings outside the visibility indexer.

### WP6 — try-control step jobs

Body, Compensation, and Finally now share the `step_job` method, which supplies the common
execution, invocation, transition timestamp, and node context to the existing job builder. The
phase remains explicit at each call site.

Validation: `cargo test --locked -p flektor-runtime --lib --quiet` passed 1,220 tests with one
ignored. `cargo clippy --locked --no-deps -p flektor-runtime --all-targets --message-format=short`,
`cargo fmt --all -- --check`, and `git diff --check` passed.

### WP2 — Host Admin required scopes

Host Admin routes and the workflow-tag command builder now share a private parser for required
protobuf scopes and the existing `InvalidArgument` mapping. Authorization, selector restrictions,
and command dispatch remain in the owning methods.

Validation: `cargo test --locked -p flektor-host --features "protocol plugin-manager postgres"
--lib transport_impl::engine_service::admin::tests --quiet` passed 9 tests;
`python scripts/internal/check_control_authorization.py`, Host Clippy with all targets,
`cargo fmt --all -- --check`, `git diff --check`, and the documentation language and link checks
passed. Clippy reported pre-existing warnings in other Host modules.
