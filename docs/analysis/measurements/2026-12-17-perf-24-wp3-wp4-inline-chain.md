# Measurement: PERF-24 WP3 and WP4, inlined pure successors on PostgreSQL

- Commit: `0814a1db` plus the working-tree change under test (the runtime chain, `inline_chain_limit`).
- Toolchain: rustc 1.100.1, Apple M5 Pro, release, native process; PostgreSQL 16 in a Docker Desktop container.
- Features: `decision-workflow,campaign-metrics,postgres-state`.
- Phase: before and after, same binary, `FLEKTOR_BENCH_INLINE_CHAIN=0` (separate activations) against `32`.

## What changed

A completion that holds a claim now collects its own transition and the transitions of the ready pure
successors that `InlineEligibility` admits (breadth first, in the order separate activations would dequeue
them), runs those successors in process on the uncommitted view without a claim, queue round trip, tenant
admission, or heartbeat, and commits the whole chain with `commit_delta_chain`. The head node's claim fences
every step. Jobs that are not inlined stay in the outbox of the step that made them ready. A lost race, a
revision conflict, or any failure before the commit discards the chain and runs the completion as a separate
activation. The default is off (`inline_chain_limit` 0); stores that do not support delta chains (volatile)
never chain.

## Gate measurement (B39 `decision_load`, 120 nodes, 10 KiB responses, one client, 1 offer per second)

Window 20 s after 3 s of warmup, durable PostgreSQL store, three alternating repetitions.

| Mode | Rep | Successes | CPU per execution | Engine overhead p50 | End to end p50 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Separate activations | 1 | 7 | 1,331 ms | 2,176 ms | 2,405 ms |
| Separate activations | 2 | 7 | 1,336 ms | 2,204 ms | 2,422 ms |
| Separate activations | 3 | 7 | 1,330 ms | 2,215 ms | 2,437 ms |
| Inline chain 32 | 1 | 10 | 760 ms | 1,200 ms | 1,431 ms |
| Inline chain 32 | 2 | 10 | 778 ms | 1,269 ms | 1,471 ms |
| Inline chain 32 | 3 | 10 | 756 ms | 1,240 ms | 1,465 ms |

CPU per execution falls by 43% (1,332 ms to 765 ms mean), engine overhead p50 by 44%, and end-to-end p50 by
39%. The RFC gate was more than 20% of CPU per execution at 120 nodes; it is cleared by a wide margin. The
client is closed-loop, so the inline mode also completes more executions in the same window. Every execution
ends at revision 121 in both modes, and the stored events per execution match.

An earlier 40-node run (12 executions, rate 2) gave 2,840 ms against 2,145 ms of process CPU (24.5% lower).

## Differential comparison (WP4)

The `decision_differential` lane (each seed runs a workflow on a Host and digests the status, revision,
output, error code, and a normalized digest of the stored view) now runs against PostgreSQL, one cell per
run (`FLEKTOR_BENCH_DIFF_CELL`) because PostgreSQL keeps registered workflows between cells, and records a
failed run as its own digest instead of aborting. The same seeds ran with the chain off and on.

| Cell (nodes, shape, server) | Seeds | Equal digests |
| --- | ---: | ---: |
| 40, plain, no faults | 1,000 | 1,000 |
| 40, plain, partially failing server | 1,000 | 1,000 |
| 40, compact, no faults | 1,000 | 1,000 |
| 40, compact, partially failing server | 1,000 | 1,000 |
| 80, plain, no faults | 1,000 | 1,000 |
| 80, plain, partially failing server | 1,000 | 1,000 |
| 80, compact, no faults | 1,000 | 1,000 |
| 80, compact, partially failing server | 1,000 | 1,000 |
| 160, plain, no faults | 1,000 | 1,000 |
| 160, plain, partially failing server | 1,000 | 1,000 |
| 160, compact shapes | 250 each | 500 of 500 |
| all 12 cells | 4 each | 48 of 48 |

10,500 comparisons, no mismatch. In the failing-server cells half of the seeds fail the same way in both
modes, so those cells hold 200 distinct digests per 400 seeds.

## Limits and what is not covered

- The suite ran 1,000 seeds on each of the four 40-node and four 80-node cells, 250 on each of the two compact 160-node cells, where the RFC asks 1,000, and not every fixture workflow.
- The digest covers the stored view and result; it does not compare the journal rows, traces, or replay
  output one by one, and it does not use a fixed clock and identifier generator.
- Cancellation, deadline, and crash-recovery tests inside a chain are not written. A conflicting writer is
  covered only by the fallback path, which no test exercises.
- Tenant concurrency quota counts a chain as one activation (the head's); the inlined nodes take no
  admission.
- Single machine, Docker PostgreSQL.

## Many clients, repeated

120 nodes, 30 s window, 3 s warmup, durable PostgreSQL, alternating modes, after the lane fix. Both rates are
above what one client sustains (the host is saturated in the separate mode), so end-to-end latency includes
queueing.

| Offers per second, clients | Mode | Reps | Successes | CPU per execution | Engine overhead p50 | End to end p50 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2, 4 | Separate activations | 3 | 17 to 19 (one error in rep 1) | 1,953 to 2,027 ms | 5.7 to 6.5 s | 5.9 to 6.8 s |
| 2, 4 | Inline chain 32 | 3 | 39 to 41 | 1,112 to 1,137 ms | 2.4 to 2.5 s | 2.6 to 2.7 s |
| 3, 6 | Separate activations | 2 | 18 | 2,313 to 2,388 ms | 10.3 s | 10.5 s |
| 3, 6 | Inline chain 32 | 2 | 35 to 36 | 1,328 to 1,373 ms | 4.5 to 4.7 s | 4.7 to 4.9 s |

The chain cut CPU per execution by 43% to 44% at 2 offers per second and 42% at 3, completed about twice the
executions, and had no errors. The one error in the separate mode (rep 1 at 2, 4) is not investigated.

## Many clients (overload)

120 nodes, 30 s window, 3 s warmup, one run per cell, so these are indicative only. At 4 offers per second with
8 clients the host is already past saturation in both modes, so latency includes queueing.

| Offers per second, clients | Mode | Successes | CPU per execution | Engine overhead p50 | End to end p50 |
| --- | --- | ---: | ---: | ---: | ---: |
| 4, 8 | Separate activations | 16 | 2,864 ms | 17.0 s | 17.3 s |
| 4, 8 | Inline chain 32 | 38 | 1,398 ms | 6.0 s | 6.2 s |

The chain completes 2.4 times the executions in the same window and halves CPU per execution with no errors.
At 8 offers per second with 16 clients the separate mode completed 16 executions (41 s end-to-end p50, 3,827 ms
CPU per execution). The first chain run at that rate never drained: one execution stayed running at revision
115 with five expired node claims. The cause was a deadlock in the fallback path: when collecting a chain failed,
`persist_complete_chained` returned to the plain completion while still holding the non-reentrant execution
lane. The fix drops the lane before falling back. After it, the same run completes all 46 executions with no
running execution left, 28 successes in the window at 2,207 ms CPU per execution and 18.8 s end-to-end p50.
The fallback is therefore exercised under overload and works, and the reason chains fail to collect is now
known: at 4 offers per second with 8 clients a debug run logged 200 collection failures, all
`engine membership is not current; semantic commit rejected`, so the engine's membership lease was not renewed
in time under overload and every semantic commit was rejected, with or without chains. The fallback then hit the
same rejection through the plain path. No test pins the fallback path yet.
