# RFC IMP-09 · Observe dispatcher completion and propagate failed joins

**Proposed · P1 · M · Embedded Host lifecycle**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [CON-A01](../analysis/concurrency-and-resilience.md), [CON-A02](../analysis/concurrency-and-resilience.md)

## Problem and evidence

The [Host](../../hosting/src/embedded_host.rs) takes dispatcher handles out of their slots and times out a combined join. [Batch recovery](../../hosting/src/embedded_host/batch_recovery_dispatch.rs) awaits reauthorization after checking cancellation. A task surviving the deadline is probable, pending reproduction. Separately the [sweep shutdown](../../hosting/src/storage_postgres_implementation/processed_rows.rs) distinguishes timeout but can discard an inner join failure.

## Starting point

**First task** — Gate a fake authorization call with a controllable barrier. Start shutdown after entry, release the barrier after the deadline and record task lifetime and whether new work begins.

**Dependencies** — None.

## Proposal

1. P1 investigation. Measure time spent acquiring locks, joining monitors and draining runtime against one absolute deadline. Include a second shutdown request. Record task completion independently from the caller result.
2. Only if late work is observed, preserve supervisor ownership until exit. Recheck cancellation before admitting new work after a slow await. Retain fencing and reconciliation for effects already issued. Avoid holding a synchronous task-slot lock while joining.
3. P2 independent fix. Match successful completion, join failure and timeout separately for the sweep resource. Preserve abort followed by join on timeout. Surface a sanitized typed error for a failed task.

## Acceptance and evidence

Use barriers and controlled time for normal stop, delayed authority, lock contention, panic, timeout and repeated stop. Assert no new batch starts after cancellation, each handle has an observable terminal outcome and the documented deadline includes acquisition. If the delayed case is already bounded, retain the regression test and close the dispatcher redesign without implementation.

## Compatibility and rollback

Keep public signatures and stable error classifications. A newly surfaced shutdown failure changes observable reporting. Roll back dispatcher supervision separately from join error handling. Do not introduce an unbounded cleanup wait to hide a timeout.
