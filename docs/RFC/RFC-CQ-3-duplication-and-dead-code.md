# RFC CQ-3: Rust duplication and dead code

**Status:** in progress. WP5 keeps both test-only reference models as active differential oracles;
the resolver's blanket dead-code suppression has been removed. WP1 to WP4 and WP6 remain open.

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
