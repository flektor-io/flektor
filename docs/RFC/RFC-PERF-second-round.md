# RFC PERF · Second round of stateless and durable performance work

**Implemented · Source baseline `efb826235009595cfb0c880f8d18b29722e70c5a`**

This register extends [PERF-00](RFC-PERF-00-stateless.md). All examples in PERF-13
through PERF-27 are cost models. The owning RFCs record what was implemented, measured,
and rejected.
Check current source and active work before editing. Record measurements and decisions
in the owning RFC. Leave the original baseline intact for comparison.

## Where to start

For stateless execution, begin with the duplicate history calculation in PERF-13 and
the presence probes in PERF-15. For durable execution, count delivery reads and idle
monitor queries together, then separate the effect of PERF-18 from PERF-19. For wide
fan-out, count SQL calls before starting PERF-21. PERF-17 starts with measurement only.

“First” identifies a bounded initial experiment. “Next” depends on profiling or shares
a sensitive path. “Design” needs a recovery or memory model before changing semantics.
Each proposal can be rejected independently. The numbers in the last column refer to
companion RFCs.

| RFC | Stage | Primary counter | Coordination |
| --- | --- | --- | --- |
| [13 · Derive planner facts from history once](RFC-PERF-13-timeline-facts.md) | First | Timeline visits per reduction | After 02, before 14 |
| [14 · Prepare graph inputs once per reduction](RFC-PERF-14-planner-inputs.md) | First | Owned bytes per reduction | Same reducer as 13 |
| [15 · Shorten volatile start admission under contention](RFC-PERF-15-volatile-admission.md) | First | Admission lock wait and hold | Independent volatile store |
| [16 · Transfer inline work without copying the frontier](RFC-PERF-16-inline-ownership.md) | Next | Clones per accepted inline step | Compare inline disabled |
| [17 · Reduce PostgreSQL journal write amplification](RFC-PERF-17-durable-journal.md) | Design | View, event and WAL bytes per mutation | Measure now, review format after 24 and 27 |
| [18 · Load only the facts required for PostgreSQL delivery](RFC-PERF-18-delivery-projection.md) | First | Bytes returned per delivery read | Baseline for 19 and 25 |
| [19 · Wake durable result waiters without frequent full reads](RFC-PERF-19-terminal-waits.md) | First | Idle queries and terminal wake latency | Measure before and after 18 |
| [20 · Reduce serialized SQL exchanges during commit](RFC-PERF-20-commit-round-trips.md) | Next | SQL exchanges per committed step | Baseline before 21, then remeasure |
| [21 · Batch transition jobs in the PostgreSQL outbox](RFC-PERF-21-outbox-batches.md) | First | Inserts per fan-out | Coordinate outbox edits with 20 and 27 |
| [22 · Shorten the visibility sequence critical section](RFC-PERF-22-visibility-order.md) | Next | Scope lock wait and hold | Measure alongside 23 |
| [23 · Bound visibility cardinality validation work](RFC-PERF-23-visibility-cardinality.md) | Next | Rows examined per changed attribute | Same visibility transaction as 22 |
| [24 · Bound transient memory during PostgreSQL replay](RFC-PERF-24-replay-memory.md) | Design | Peak memory per replay window | Test row decoding before 17 |
| [25 · Avoid repeated transfer of immutable definitions](RFC-PERF-25-definition-transfer.md) | Next | Definition bytes per warm read | After 18 and 19 |
| [26 · Avoid redundant runtime event ownership and enrichment](RFC-PERF-26-event-ownership.md) | Next | Copies and loads per event | Independent telemetry path |
| [27 · Reduce intermediate JSON trees at PostgreSQL boundaries](RFC-PERF-27-postgres-json.md) | First | Intermediate allocation bytes | One binding at a time, before 17 |

## Final throughput baseline

[PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) is proposed and is not part of this
implemented round. It measures the maximum request rate of every execution mode after all other
changes are closed. It records possible improvements without implementing them.

## Common experiment protocol

Use [the public Host benchmark](../../apps/benchmarks/benches/host_public_benchmark.rs)
for stateless caller measurements and the [decision benchmark](../../apps/benchmarks/benches/decision_workflow_benchmark.rs)
for long graphs. Check each lane's actual accepted parameters. New durable scenarios
below are proposed fixtures. A connector SQL benchmark alone cannot measure durable
workflow commits. Run PostgreSQL tests on disposable, isolated data.

| Workload | Controlled variation | Hold constant |
| --- | --- | --- |
| Short stateless chain | 10 nodes, 1 KiB, 1/4/16/64/128/256 clients | Definition, warmup, rate policy |
| Large retained outputs | 40 nodes, 1 versus 64 KiB, 64 clients | Graph shape, tracing and retention |
| History and allocation | 40/80/160/320 nodes, success versus failure | Payload, frontier width, retry policy |
| Durable commits | Local and injected 1/5 ms RTT, 1/2/4 workers | Pool size, dataset, durability settings |
| Durable waiting | 1/100/1,000 collected results, 30 s wait | Actual completions and fallback policy |
| Visibility | Disabled, one hot scope, distributed scopes | Offered work, attribute changes, row count |
| Publication and replay | 1–4,096 jobs or 100–10,000 events within limits | Total logical bytes and ordering per pair |

Run an unprofiled baseline and one candidate at a time. Alternate order across at least
five independent pairs for an adoption decision. Warm up separately, measure steady state
for at least 60 seconds when feasible and drain. For retention work cross multiple expiry
windows. Include a longer saturation and recovery run before making capacity claims.
Avoid competing benchmark processes. Record SHA, dirty tree digest, toolchain, features,
host, database version, migration level, limits, workload digest and any deviations.
Separate allocation profiling from latency runs. Report medians and paired ranges.

## Scorecard and release decision

- Report offered, admitted, completed, successful, failed, timed out and dropped requests.
  Useful throughput is successful requests divided by elapsed seconds. Report p50, p95,
  p99 and admission delay. Include the error rate next to each latency result.
- Divide process CPU seconds by successful workflows and by executed nodes. Separate Host,
  worker and PostgreSQL CPU. Record retries and actual commit counts. Higher throughput
  at higher CPU cost needs an explicit tradeoff decision.
- Separate allocated bytes, live bytes per execution, peak RSS and post-drain RSS. Report
  bytes copied and serialized separately. Do not infer resident memory from allocation totals.
- For PostgreSQL record pool and row lock wait, transaction duration, statements, exchanges,
  returned bytes, WAL and retained storage after compaction. Divide logical write bytes and
  WAL bytes separately by changed state bytes. For zero-change operations report raw bytes.
- Keep metric labels bounded and free of execution identifiers, inputs and secrets.
  Compare ordered jobs, outputs, errors, replay, idempotency, fencing, authorization,
  cancellation, limits and crash recovery as relevant. Stop on any semantic mismatch.
- Adopt only when the target counter improves and a relevant user or resource metric
  improves beyond baseline variation. Report regressions and fallback frequency. Retain
  the baseline when evidence is inconclusive. Never sum improvements across overlapping runs.

## Implementation record template

For each experiment append the following fields to its RFC. Follow the
[repository validation guide](../../scripts/README.md) and owner-specific tests.
Read [architecture](../../ARCHITECTURE.md) and [versioned contracts](../features/24-versioning-compatibility-and-contracts.md)
before changing persistence, scheduling or compatibility-sensitive boundaries.

| Field | Record |
| --- | --- |
| Decision | Adopted, partial, rejected or pending, with the reason |
| Reproduction | Commands, environment, baseline and candidate identities |
| Correctness | Test counts, injected failures, replay and compatibility evidence |
| Performance | Paired results, work counters, controls and limitations |
| Deployment | Fallback, rollback point, mixed-version behavior and remaining risks |
