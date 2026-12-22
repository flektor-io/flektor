# RFC PERF-24 · Bound transient memory during PostgreSQL replay

**Proposed · Host PostgreSQL · Replay and recovery · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[replay_event_values](../../hosting/src/storage_postgres_implementation/execution.rs)
uses ordered `jsonb_agg` for both paged and unbounded history, decodes a JSON value into
typed events and attaches the definition. [The event contract](../../engine/host-api/src/ports/execution/models.rs)
caps a page at 256 events. A page of 256 events averaging 1 MiB contains 256 MiB of
logical JSON before temporary representations. A consumer returning all H events still
needs memory for the final vector.

Distinguish database aggregation, network buffers, JSON trees and resident typed results.
PERF-17 may change future event sizes. Use current stored events for this comparison.

## Proposed work

1. Fetch ordered event rows and decode them individually. Keep the same execution/run
   predicate, exclusive sequence boundary, page cap, earliest available sequence and
   definition attachment. Preserve missing-execution and corrupt-row behavior.
2. Evaluate streaming within one statement before using multiple queries. Avoid holding
   a borrowed pool connection across unrelated awaits. Bound time and memory under
   cancellation. A multi-statement reader must define its snapshot under concurrent
   append, migration and compaction.
3. Introduce byte-bounded windows only for internal incremental consumers that can
   release processed events. Handle a single oversized event without livelock. Preserve
   the public page size and full-vector contracts. Coordinate typed decoding with PERF-27.

## Acceptance and rollback

Compare paged and full replay for empty history, sequence gaps, boundaries 255/256/257,
legacy rows, archived or compacted prefixes and mixed event sizes. Inject a late decode
failure and cancel midway. Verify identical events and cursor semantics, no partial
success and released connections. Measure server memory or spill, client peak RSS and
first-event latency. Require transient memory to track the window for streaming consumers.
Keep aggregation if row handling degrades common small histories without meaningful savings.
