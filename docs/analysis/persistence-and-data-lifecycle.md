# Persistence and data lifecycle (4, 21)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

Processed-row cleanup can commit deletions that never reach the removal counters. Capacity plans should use measured backlog alongside counters. Execution purge, processed-row cleanup and database recovery require separate procedures.

## Scope and method

Read PostgreSQL statement ordering, migration indexes, default constructors and integration tests with rg and Get-Content. Searching Rust for PostgresProcessedRowSweeper::new found test callers only. No database, query plans, backup drill or isolation-level override verified.

The execution adapter uses transaction boundaries and scoped locking for idempotency (`hosting/src/storage_postgres_implementation/execution.rs:895`–906, 1067). That does not imply serializable isolation across separate calls. Purge guards at 2068 distinguish JournalOnly from destructive scopes. Journal compaction explicitly coordinates concurrent append (`hosting/src/storage_postgres_implementation/journal.rs:504`–525). See [CI-A02](ci-and-documentation-accuracy.md) for physical storage.

## What works well

In `hosting/src/storage_postgres_implementation/processed_rows.rs:113`–125 the eligible release query uses ordered bounded selection and skips locked rows. Its partial index matches the order (`hosting/src/migrations/core/0001_baseline.sql:228`–229), as does visibility at `hosting/src/migrations/visibility/0001_baseline.sql:146` for processed_rows.rs 175–177. Check EXPLAIN with mostly pending rows before adding indexes. Optional modules are detected at runtime. `hosting/tests/postgres/postgres_processed_row_sweep.rs:169` and 224 exercise eligibility, batch size and lifecycle.

## Findings

### DATA-A01 A partial sweep can permanently undercount deleted rows

P1 · Confirmed by statement ordering · S · Metric semantics only.

In processed_rows.rs 113–151 the first DELETE executes on the pool before another acquisition, module discovery and optional visibility and activation work. A later acquisition error returns early after the first statement has committed. Lines 237–242 count only a failure. Lines 266–276 credit deletions only on a complete report. A retry cannot count previously deleted rows. The task can still pass health at 348–359. This affects accounting, with no evidence of deletion of ineligible records.

Credit each observed successful statement immediately, preserving the failure counter, or explicitly define the totals as successful batches only. Test a successful release deletion followed by a forced module lookup failure, then retry. Compare actual table delta with counters and check for double counting. A lost commit acknowledgment still needs independent reconciliation.

### DATA-A02 A healthy periodic sweep can fall behind indefinitely

P2 · Confirmed capacity bound · S · No default change.

Lines 35–44 and 72–85 cap each batch at 1,000 and require five minutes of age. Lines 226–237 skip missed ticks and run one sweep at a time. One resource at a hypothetical 60-second period can sustain at most about 16.7 removals/s per table over time. At 25 eligible rows/s, at least 30,000 accumulate per hour in steady state absent other deletion. Lock skipping and failures reduce throughput. No matching sweep rule surfaced in `docs/operations/alerts.yml`.

Add a sizing example and oldest eligible age check to the operating guide. Verify by stepping arrivals above and below capacity with a locked old row and checking recovery after unlock. Budget disk from measured live rows, indexes, WAL and backup retention separately. Test database restore in isolation and replay an in-flight execution before trusting a backup. Archive restore records a terminal marker (`docs/operations/archive-retention.md:58`–60).

## Already decided or rejected

[STORAGE-03](../RFC/RFC-STORAGE-03-clean-baseline.md) already consolidated initial migrations. `docs/operations/data-handling.md:11`–21 already explains opt-in cleanup. The six optional windows default to None (`engine/host-api/src/domain/state/snapshot/retention.rs:135`–143), while connector idempotency and terminal publication have seven-day and 72-hour defaults (9–12). Preserve explicit retention choices. Volatile terminal expiry (data-handling.md 68–69) cannot establish durable deletion parity. Test equivalent API visibility at expiry separately from physical deletion.

## Open questions

Which maximum backlog age, recovery point and restore time should the durable profile support?
