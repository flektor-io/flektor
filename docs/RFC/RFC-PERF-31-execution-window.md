# RFC PERF-31 · Bound runnable work per execution

**Proposed · P0 · M · Runtime scheduling · Both**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

A wide frontier can occupy many workers while all completions wait for the same execution
lane. [commit_with_lane](../../engine/runtime/src/engine/commit.rs) serializes publication
per execution. More independent workflows could use those workers. The current
[managed concurrency calculation](../../engine/runtime/src/config.rs) starts from machine
parallelism. It cannot infer how many siblings share a revision from CPU count alone.

In memory with HTTP spacing removed on loopback, B39 at 320 nodes took 492–575 ms
with automatic settings, 427 ms at 16 workers and 413 ms at four. Process CPU was
762–828, 677 and 573 ms respectively. At four workers, accumulated lane wait fell from
10.5–12.0 seconds to 0.67 seconds but accumulated queue wait rose to 10.75 seconds.
Waits overlap. The harness can also change queue capacity when worker count is set.
These single-workflow results do not justify a global default of four.

In PostgreSQL at 80 nodes with chains enabled, four workers reduced aggregate claim
statement time from 3.0–4.5 seconds to 237 ms. End-to-end p50 improved only 6–9%.
Use latency, CPU and fairness to decide whether a window pays for itself.

## Ownership and boundaries

This work limits simultaneous work for one execution before obtaining extra claims.
[PERF-04](RFC-PERF-04-readiness.md) owns discovery of ready nodes,
[PERF-15](RFC-PERF-15-volatile-admission.md) owns start admission and
[IMP-07](RFC-IMP-07-backlog-alerts.md) owns alerts. Keep existing queue credit, leases,
global capacity, scope quotas and [PERF-35](RFC-PERF-35-destination-budgets.md) destination limits authoritative.

## Experiment sequence

1. **First task** — Trace ready, enqueue, claim, start, operator finish, lane acquisition,
   commit and release in [job handling](../../engine/runtime/src/engine/lifecycle/start.rs)
   and [node execution](../../engine/runtime/src/engine/execution/node/run.rs).
   Record effective limits. Hold global worker and queue settings fixed in the new test.
2. Evaluate static per-execution windows 1, 2, 4, 8 and 16. Rotate eligible executions
   fairly. Leave blocked siblings in bounded existing queues. Avoid acquiring a durable
   lease just to wait for capacity. Release reservations on errors, cancellation, panic,
   handoff and shutdown. Keep idle execution bookkeeping bounded.
3. Compare CPU-bound and I/O-bound siblings. Preserve useful I/O overlap and capacity for
   unrelated executions. Add adaptation only if no fixed window works across both.
   Shrink on rising lane wait and retained bytes with flat commit rate. Increase gradually
   after sustained spare capacity. Bound changes and prevent oscillation.
4. Treat a Host-local window as local. In multi-Host runs measure aggregate claims before
   proposing any distributed coordination. Do not add a database lock per ready node.

## Acceptance and rollback

Mix one wide graph with short independent graphs, tenants of unequal weight, slow HTTP,
retries and a stalled join. Check stable outcomes, queue bounds, eventual service,
pause latency and no lease leaks. Require the shared threshold under sustained arrivals
with no material regression in short-flow p99, throughput or drain. Compare [PERF-32](RFC-PERF-32-volatile-segments.md) separately.
Remove the local window and drain reservations to restore ordinary scheduling. No public
tuning option until a stable policy and compatibility review exist.

## Campaign result

**REJECTED for global tuning.** Four workers saved 9.8% p50 against the first
automatic 320-node unpaced control. Waiting moved from the execution lane to
the queue. At equal queue capacity the preferred worker count depended on the
HTTP budget. A pre-claim window still needs a mixed-tenant fairness experiment.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-31).

### Host experiment

**Reject a universal cap.** A local window of four saved about 6% in the 320-node
unpaced screen. One slot more than doubled latency. A mixed workload still needs tenant
fairness, timed job and cancellation evidence.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-31).
