# RFC PERF-27 · Reduce intermediate JSON trees at PostgreSQL boundaries

**Proposed · Host PostgreSQL · Serialization · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[PostgresStorage::encode and decode](../../hosting/src/storage_postgres_implementation/storage.rs)
use `serde_json::to_value` and `from_value`. [Commit and event insertion](../../hosting/src/storage_postgres_implementation/execution.rs)
bind the intermediate tree through SQLx JSON. [Outbox insertion](../../hosting/src/storage_postgres_implementation/job_outbox.rs)
also clones the prepared payload before binding it. Inspect these sites independently
because some callers need a mutable JSON value.

For a 512 KiB view and similarly sized event across 100 commits, roughly 100 MiB of
logical content enters intermediate trees. Typed binding still serializes the content.
The target is fewer allocations and traversals, with unchanged persisted representation.

## Proposed work

1. Profile a single hot write and read with nested maps, arrays and large strings.
   First try borrowing an existing outbox payload through execution of its query.
2. Prototype a typed borrowed JSON bind for the view, then the event, independently.
   Check how SQLx reports encoding failures before changing production bindings.
   Keep the current path for fallible values unless errors can be mapped identically
   without panics. Preserve canonicalization and digest inputs elsewhere.
3. Test typed reads only where restoration can still attach definitions, validate
   incidents and preserve legacy defaults. Compare the same queries and transaction
   boundaries before combining this with PERF-18, PERF-21 or PERF-24.

## Acceptance and rollback

Round-trip old and new writes through both readers in PostgreSQL. Compare JSONB equality,
restored views, events, duplicate handling and classified errors for nulls, escaped keys,
numeric boundaries, malformed fixtures and missing fields. Measure allocations, peak
temporary bytes, CPU and transaction p99. Require fewer intermediate allocations with
unchanged wire semantics. Keep the original conversion per site if the typed path
changes errors or merely moves allocations into the driver.
