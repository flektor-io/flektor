# RFC PERF-24 · Bound transient memory during PostgreSQL replay

**Implemented · Host PostgreSQL · Replay and recovery · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

`replay_event_values` reads ordered rows from one statement and decodes each row as it arrives, for
both paged and full replay. The statement keeps one snapshot, so concurrent appends cannot mix two
states. The page cap, the exclusive cursor, the earliest available sequence, the definition
attachment, and the errors do not change. The stream ends before the definition is read, so a replay
holds one pool connection at a time.

Step 3, byte-bounded windows, is not started. The callers either return every event to their own
caller or already read bounded pages of at most 256 events, so no consumer can release events sooner.

| Field | Record |
| --- | --- |
| Decision | Adopted. Latency and memory improve for every measured size, including small histories |
| Reproduction | Linux x86_64 container on Windows 11, 16 threads, rustc 1.100.1, Release without LTO, PostgreSQL 11 in a local container; `measure_replay_memory_and_latency` in `hosting/tests/postgres/postgres_replay_events.rs` with `FLEKTOR_REPLAY_READER=aggregate` or `rows`; five pairs in alternating order. `aggregate` runs the previous query without the definition read, so it does slightly less work than the previous replay |
| Correctness | New tests cover histories of 1, 255, 256, and 257 events with sequence gaps, page boundaries, an unknown execution, a removed prefix, a damaged last event, and a cancelled replay. The damaged event fails the whole replay, and both failures return the connection to the pool. The PostgreSQL suite of the Host passes 107 of 109 tests; one archive export test and one batch preview test also fail without this change |
| Performance | See the table |
| Deployment | No stored or wire change. Revert the commit to roll back |

Medians of five runs. Server memory is the growth of the peak virtual memory (`VmPeak`) of
the largest PostgreSQL process. Client memory is the peak of the test process, which starts near 32 MiB.

| Events | Bytes per event | p50 | Server memory | Client peak |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 1 KB | 1.65 → 1.11 ms (−33 %) | 1 → 0 MiB | 33 → 33 MiB |
| 256 | 1 KB | 33.8 → 16.9 ms (−50 %) | 26 → 0 MiB | 37 → 33 MiB |
| 256 | 100 KB | 1,919 → 177 ms (−91 %) | 265 → 1 MiB | 198 → 94 MiB |

The client still needs memory for the typed events that it returns. First-event latency was not
measured, because no caller receives events before the page is complete.
