# RFC ARCH-03 · Split large owners by behavior

**Proposed · P1 · Host and Runtime**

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
