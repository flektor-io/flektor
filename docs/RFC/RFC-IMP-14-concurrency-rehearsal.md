# RFC IMP-14 · Rehearse contention and backpressure before the throughput baseline

**Proposed · P2 · M · Performance and deployment**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PERF-A02](../analysis/performance-and-scalability.md)

## Problem and evidence

The [allocation gate](../../apps/benchmarks/scripts/check_allocation_gate.py) compares allocations and slope on sequential work. Queueing can degrade without moving either counter. [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md) already owns the final official throughput campaign.

## Starting point

**First task** — Choose one representative graph and fixed payload. Record actual worker slots, connection pool size, hardware and resource ceilings. Map existing PERF-28 cells before adding any probes.

**Dependencies** — Reuse PERF-28 harness work. [IMP-10](RFC-IMP-10-snapshot-attribution.md) supplies a useful sequential control but does not block setup.

## Proposal

1. Reuse the throughput harness for short exploratory runs at one caller, effective capacity and twice capacity. Compare volatile and PostgreSQL modes. Hold node count, service delays and response size fixed.
2. Add a slow stream consumer and a cancellation during saturation. Measure offered and completed rate, p50/p95/p99, errors, queue age, lock wait and hold, pool wait, CPU, peak heap and time to drain. Count WAL separately from retained rows.
3. Only follow a measured bottleneck into specialized experiments. Separate cold versus reused Wasm instances and narrow versus wide DataFrames from the core graph workload. Exclude unsupported deployment modes from release claims.

## Acceptance and evidence

Report warmup, sample count, duration, raw distributions, missing probes and repeat spread. Verify accepted work reconciles to completions, cancellations and remaining work. Repeat a suspect cell with only the constrained resource varied. State whether waits rise while allocations stay stable. A flat result is valid evidence.

## Compatibility and rollback

Measurement only. Remove probes before the official run. Keep local perf-gates and PERF-28 prerequisites unchanged. Do not publish exploratory numbers as service guarantees.
