# RFC ARCH-03 · Split large owners by behavior

**Implemented · P1 · Host and Runtime**

## Context and problem

Flektor commits transitions to PostgreSQL in durable mode. The same
[execution module](../../hosting/src/storage_postgres_implementation/execution.rs)
contains commit coordination, duplicate checks, event replay, receipt handling and
retention. [Runtime wiring](../../engine/runtime/src/engine/wiring.rs) and
[plugin supervision](../../hosting/src/plugin_host/supervisor.rs) are other substantial
owners. File length motivates inspection. The decision criterion is whether unrelated
changes and tests require understanding different invariants in the same file.

## Starting point and prerequisites

**First task** — Extract one PostgreSQL responsibility.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Inventory methods by caller, transaction scope, error type, feature and adjacent
   tests. Identify concurrent performance work on the same methods before editing.
2. Pilot with the replay reader and its tightly related helpers. Keep the existing
   execution module as the parent and add a private child. Preserve the existing type,
   trait implementation and externally visible paths. Prefer a small delegating method
   when a trait implementation must stay together. Import names at module scope.
3. Keep the transaction coordinator, lock ordering and rollback paths visible together.
   Avoid exposing a private helper across crates to make a split compile. Move tests
   with behavior when possible. Separate mechanical moves from any logic correction.
4. Evaluate receipts and retention next. Repeat for Runtime only after the pilot
   demonstrates easier navigation without wider dependencies.

## Acceptance criteria

Use existing PostgreSQL integration fixtures to compare empty and paged replay,
compaction boundaries, missing execution and decode errors. Verify identical SQL,
query order, transaction lifetime, visibility and compiled feature combinations.
Review a move-aware diff and show how to locate one operation and its tests from the
parent module. Count changed exports and new cross-owner dependencies. Both must be zero.

## Scope and rollback

Stop at one module if the split forces widespread visibility changes or obscures a
transaction. Revert the mechanical extraction independently of later optimizations.
No schema changes, new crates or arbitrary line-count gate.

## Verification and handoff

For Rust edits run `bash ./scripts/check.sh fast <package>` and focused owner tests
with a positive test count. Select packages from manifests. Check affected consumers
and run API, contract and generated checks when those boundaries change.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

Two responsibilities left `hosting/src/storage_postgres_implementation/execution.rs`, which goes from
3,053 to 2,132 lines. Both children are private modules that implement methods of the existing
`PostgresStorage`.

| Module | Owns | Shares with the commit |
| --- | --- | --- |
| `journal.rs` | Event encoding, paged replay, compaction reads. It was extracted with RFC PERF-17, which changed the format, so it is not a mechanical move. | The commit writes events through it inside its own transaction. |
| `workflow_registry.rs` | Versions, tags, tag history, version lifecycle, and the registry revision. A mechanical move. | Nothing: it has its own locks and tables. |

The parent keeps short delegating methods for the replay part of `ExecutionJournalStore`, because that
trait implementation must stay in one place. To find an operation, open the parent, follow the
delegation or the `mod` line, and look for the tests under `hosting/tests/postgres/`.

The registry move changes no `pub` item, SQL text, or query order, and adds no dependency between
owners. `execution.rs` no longer exceeds the concentration threshold, so its reviewed exception is gone.

While compiling the features separately, the `postgres` feature of `flektor-host` did not build alone,
before or after the move: it used `futures`, `tokio-util`, and `tracing` without enabling them. The
feature now declares the three packages, which were already dependencies of the crate.

### What stays together

- **Control receipts.** The commit resolves a duplicate command, completes the claimed receipt, and
  prunes expired receipts in the transaction that advances the execution. Moving the claim methods
  would split one table and its lock order across two files.
- **Retention.** A purge deletes rows of every table that the commit writes. It must change with the
  commit, so it stays next to it.
- **Runtime wiring and the plugin supervisor.** The review of 2026-12-23 in
  `scripts/config/source-concentration.json` keeps both whole. Their helpers already live in
  submodules, and the remainder is one state machine each.

### Service evidence

The Host PostgreSQL suite passed on Linux with services enabled after the workflow registry moved: 118
passed, 0 failed, 9 ignored.
