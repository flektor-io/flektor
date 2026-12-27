# RFC CQ-3: Rust duplication and dead code

**Status:** complete, 2026-12-23. Every work package is implemented or closed with a recorded
decision. The duplicated-window share falls from 7.95 % to 6.93 % (32,214 to 27,885 lines), measured
at `486c779` and after this change with the same script. The two test-only reference models that
decision D1 keeps account for the two largest remaining clusters. See
[the closing record](#closing-record-2026-12-23).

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

### WP1 — generic SQL provider core

`connectors/sql/provider/src/engine.rs` holds `SqlEngine<D: SqlDialect>`: capability dispatch,
pools, transactions, the effect ledger, streaming, batches, and result encoding. `MySqlDialect` and
`PostgresDialect` supply connection options, argument binding, column decoding, engine statements,
and error classification. `mysql.rs` falls from 2,161 to 592 lines and `postgres.rs` from 2,867 to
about 1,200; the shared engine has about 1,860 lines with its tests. Reserving a ledger effect and
committing a write each had three copies and now have one. The provider's public names, features,
and wire results do not change.

Validation: Clippy with all targets for `sql-postgres`, `sql-mysql`, both, and neither; 48 tests
passed against real PostgreSQL and MySQL servers on Linux (16 unit, 5 MySQL promotion, 27 PostgreSQL
promotion). In one later run, under a parallel release build, one fixture could not connect its own
observer; three repeated runs passed all 27 promotion tests. `sql_benchmark` calls SQLx directly and never enters this provider, so it
cannot measure this change; no before and after timing exists.

### WP2 — control and admin routes

- `ControlRoute` carries its decoder and encoder. Every unary Connect JSON control handler is a row
  of `define_control_routes!`, with a named function where a payload needs its own validation or
  shape. `register_code` stays separate because only the `code` feature compiles it.
- `HostAdmin` runs its commands through one `run_command`, and its selectors come from
  `host_selector` and `tenant_selector`. The order of authentication, validation, and dispatch is
  unchanged.
- Discovery and the REST event stream stay outside the table. Discovery has no control command, and
  the stream is the only route that returns events over time, with its own cancellation.

`control_handlers.rs` falls from 1,010 to 777 lines and `admin.rs` from 1,768 to 1,740. The saving is
far below the 1,500 lines estimated: earlier slices had already taken the unary REST routes, and the
remaining handlers differ in their payloads.

Validation: 218 `transport_impl` tests passed; `check_control_authorization.py` passed.

### WP6 — PostgreSQL storage

`query_keys.rs` adds `bind_scope`, `bind_execution`, and `push_scope`. They replace the repeated
binds of organization, project, environment, execution, and run in 16 storage modules, so two text
keys can no longer trade places at a call site. `execution.rs` has one implementation each for the
scan page, the restored-row loop, the migration receipt, and the registry existence checks.
`archive.rs` has one check each for pending outbox jobs, receipts, and activations, which archive
obligations and purge blockers share. The SQL text did not change. The storage modules lose about
650 lines net.

Validation: Host library suite 1,064 passed, 3 failed, 4 ignored; `postgres` suite 107 passed,
2 failed, 9 ignored, on Linux with a real server. The five failures also occur before this change:
a 5 ms wake threshold, a kernel sandbox missing from the container, a static token that the
schedule dispatch test reuses, and two assertions that compare nanosecond clocks with PostgreSQL
microseconds.

### WP6 — messaging brokers

`broker.rs` owns request decoding, contract validation, dispatch, the capability catalog, and batch
failures behind the `MessagingBroker` trait that AMQP, SQS, and Kafka implement. `upload.rs` owns the
guard that aborts an unfinished claim-check upload. Acknowledgement and retry stay in each broker,
because their protocols differ. `amqp.rs`, `sqs.rs`, and `kafka.rs` fall from 5,734 to 5,191 lines.

Validation: Clippy for each feature set; 66 unit, 13 Kafka conformance, and 4 AMQP and SQS promotion
tests against real brokers. One Kafka conformance test could not run before: it built an HTTP client
without a TLS provider. It now installs the same provider as the promotion suite.

`messaging_benchmark` ran five alternating pairs of release binaries, before and after, against one
local Kafka broker, with 100 iterations, 10 warmup iterations, and one 1,024-byte message per sample.
The median p50 stays at 5.80 ms for a single publish and at 5.83 ms for a batch publish. The
producer's linger time dominates both, so the runs only exclude a large regression. Batches of 16 and
64 messages were not measured, and the benchmark has no AMQP or SQS lane.

### WP6 — remaining in-file clusters

- `hosting/src/host/product/mod.rs`: four constructors shared 50 lines each; they call one
  `assemble`. Two trigger ports share `settle_admission`.
- `hosting/src/embedded_host/schedules.rs`: audit transitions come from `requested`, `applied`, and
  `failed`, instead of 14 struct literals.
- `engine/runtime/src/engine/control/{stream,commands}.rs`: 16 commits use `TxnOutcome::enqueue`.

Validation: Runtime library suite 1,249 passed, 0 failed, 4 ignored; Host library suite 1,065 passed,
2 failed, 4 ignored; `postgres` suite 107 passed, 2 failed, 9 ignored. The four failures are in the
list above. The sandbox test in that list passed in this run.

### Closing record, 2026-12-23

What remains duplicated is deliberate or small. The resolver and entity reference models are 329 and
196 repeated windows and stay under decision D1. The next clusters are the Host product facades (146)
and the two port-bridge transports (113), whose public signatures or protocols differ. No other
cluster exceeds 100 windows.

The percentages come from a reimplementation of the analysis script, because the original was not
committed. It counts production lines inside repeated windows of eight significant lines, and it
reports 7.95 % where the analysis reported 7.5 %, so compare only the two figures above.
