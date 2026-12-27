# RFC PERF-27 · Reduce intermediate JSON trees at PostgreSQL boundaries

**Implemented · Host PostgreSQL · Serialization · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

The view, the definition, the event, and a single outbox job are now bound as `Json(&value)`, so
the driver writes their JSON text into the message without a tree. Views, definitions, events, jobs,
and claim facts are decoded from the column bytes. Small records, such as promises and receipts,
keep the tree.

SQLx reports a value that it cannot encode as `Error::Encode` when the query runs, without a panic.
`PostgresStorage::core_sqlx` maps it to the serialization error of the tree path. That error now
appears inside the transaction, which rolls back. A stored view that does not decode is parsed again
as a tree, only to tell an unknown node status apart from other damage.

Binding text that was serialized first was also tried. It needed more than twice the time of the
direct form and nearly twice the memory, so it was not used.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Correctness | Three PostgreSQL tests passed on the previous code and pass on this one. They compare stored views, definitions, and events with the ones of a JSON tree in SQL, compare reads, replay, and a repeated commit, and check the error class of six malformed views. The values include nulls, escaped keys, Unicode, and integer limits |
| Performance | See the tables. PostgreSQL time and query counts did not change |
| Deployment | No migration or format change. Mixed versions can share a database |

Durable B39 workflow, release build, PostgreSQL 11 in Docker on the same Mac, mean of three rounds
of 10 executions in alternating order, per execution:

| Measure | 40 nodes | 160 nodes |
| --- | ---: | ---: |
| Host CPU | 186 → 167 ms (−11 %) | 1,289 → 1,082 ms (−16 %) |
| Allocated memory | 285 → 226 MB (−21 %) | 2,891 → 2,211 MB (−24 %) |
| Allocations | 1.25 → 0.76 million (−40 %) | 12.2 → 5.8 million (−53 %) |
| Peak live memory | 22.0 → 22.2 MB | 84.2 → 86.9 MB |
| Duration, p50 | 500 → 494 ms | 3,908 → 3,798 ms (−3 %) |

One conversion of a 450 KiB view with 40 nodes, without PostgreSQL:

| Path | Time | Allocated | Allocations |
| --- | ---: | ---: | ---: |
| Write | 1,651 → 447 µs | 4,745 → 1,095 KiB | 54,442 → 109 |
| Read | 2,436 → 1,780 µs | 8,152 → 4,170 KiB | 64,560 → 53,970 |

Peak live memory did not fall, and the difference in duration at 40 nodes is within the noise. The
transaction p99 was not measured.

The tests also found an older limit that this change keeps: a number next to the largest `f64` is
stored, but the view cannot be read again, because PostgreSQL prints all its digits and the JSON
parser reports it as out of range.
