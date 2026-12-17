# RFC PERF-21: Scaling curves and stress baseline

**Status:** In progress 2026-12-16. WP1, WP2, WP3, WP4, and WP5 are done, each with a measurement
record; the sample shares of WP2 are not measured. WP3 is done for the volatile store and for a PostgreSQL Host composed without Kafka or Redis. WP6,
WP7, WP8, and WP10 are implemented for the volatile store:
`apps/benchmarks/scripts/run_stress.py` (ramp, soak, spike, and faults profiles, the breaking-point
rule, and the comparison mode, with container-free tests), and the lane settings for rate schedules
and fault ratios. The durable profiles (`durable`, `faults-durable`) and the restart hook are
now run: the B39 lane accepts `FLEKTOR_BENCH_STORE=postgres` (feature `postgres-state`), composes a durable
Host through `HostComposition::durable`, and implements `FLEKTOR_BENCH_RESTART_AT_SECONDS` (drain, close and
rebuild on the same store); the driver starts and resets a PostgreSQL container per step. The first durable
ramp at 40 nodes finds no sustainable rate at or above 5/s (successes 0.54/s, p50 28 s), recorded in the
[durable B39 record](../analysis/measurements/2026-12-16-perf-21-durable-b39.md); `faults-durable` ran once at a manual 1/s (no sustainable ramp rate exists): 600 admitted, 600 terminal exactly once, no duplicate or missing result across the restart ([record](../analysis/measurements/2026-12-16-perf-21-faults-durable.md)). The
[concurrency-limit record](../analysis/measurements/2026-12-16-perf-21-durable-concurrency-limit.md)
explains the ceiling: the per-scope `FOR UPDATE` of the tenant flow-control state (about 85 mutations/s),
then the per-commit load and rewrite of the whole execution view. WP9 is recorded for the volatile store in
[the 2026-12-15 stress baseline](../analysis/measurements/2026-12-15-perf-21-stress-baseline.md):
the 40-node soak fails the RSS plateau, which the record keeps as a finding, and the durable
baseline stays open.

**Priority:** **P1.** PERF-22, PERF-23, and PERF-24 take their before numbers from it, and it decides
whether the PERF-13 terms leave the final queue. Its stress baseline (WP6–WP10) is the reference
that later performance work is compared against.

**Owners:** `apps/benchmarks` (`decision_workflow_benchmark`, `activation_cost_benchmark`,
`tenant_flow_control_benchmark`), with review from the Runtime owner.

**Source analysis:** [How execution cost scales with workflow size and concurrent executions](../analysis/workflow-and-concurrency-scaling.md).

**Code baseline:** `35ba18dd8` (2026-12-14). Recheck symbols before implementation.

**Dependencies:** [PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) generator and B39
runner; [PERF-14](RFC-PERF-14-hardware-independent-regression-gates.md) counting allocator for the
guard; [PERF-20](RFC-PERF-20-tenant-flow-control-record-layout.md) WP1 benchmark.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), the source analysis, and the PERF-10 runner notes. Every cell
records the revision, host, CPU limit, and command, and baseline and candidate cells are interleaved
on one host. Keep the disk-policy floor of 50 GiB free while building benchmark targets.

## Summary

Existing measurements stop at 160 nodes, use fixture joins only a few predecessors wide, and measure
in-flight executions only in a focused flow-control benchmark. The source shows terms that grow as
O(N²) per execution, O(k²) per join, and O(F) per admission, but there are no curves to tell how
much each costs at the sizes adopters run. There is also no recorded breaking point: the release
cells run one offered rate each, so the maximum sustainable rate per pod, the behavior under a
burst, and recovery under faults are unknown. This RFC adds four scaling curves, a slope guard, and
a repeatable stress suite whose first run becomes the baseline for later changes.

## Goals and non-goals

Goals:

- A curve for each scaling axis, recorded under `docs/analysis/measurements/`.
- A fitted exponent per curve, so a change can be judged by the slope it removes.
- A guard that fails when allocation per execution grows faster than an agreed slope.
- A stress suite (ramp to breaking point, soak, spike, durable store, and faults under load) run by
  one command, with a recorded baseline per revision and a rule for comparing later runs with it.

Non-goals:

- New CI jobs. The guard runs in a local `check.sh` suite or an existing benchmark lane.
- Changing the release cells or their gates.
- Load testing a deployed cluster; the suite runs one Host in the PERF-10 container.

## Decided design

### WP1. Workflow-size curve

Extend `FLEKTOR_BENCH_NODES` in `decision_workflow_benchmark` beyond 160 to 320, 640, and 1,000,
keeping the generator's node mix. Run the in-process lane and the B39 cell at 40, 120, 320, and
1,000 nodes. Record per execution: wall time, CPU, allocated bytes and blocks, claims, and the
stage attribution that PERF-12 WP1 already reports. Fit `cost = a·N^k` for CPU and allocated bytes.

**Done 2026-12-15.** The generator accepts 320, 640, and 1,000 nodes, and the fault server accepts
512 routes. The curve is in the
[WP1 record](../analysis/measurements/2026-12-15-perf-21-wp1-workflow-size-curve.md): CPU per
execution k = 1.49, allocated bytes k = 1.62, and the persist stage k = 2.26. The B39 cell does not
sustain 1 execution per second at 1,000 nodes.

### WP2. Join-width curve

Add a generated workflow with one fan-out of width k feeding one `All` join, for k = 10, 100, and
1,000, with pure branch nodes. Record readiness evaluations (`Metrics::readiness_observed`), CPU per
execution, and the share of samples in `trigger_satisfied` and `triggered`.

**Done 2026-12-15 except the sample shares.** The existing `fan_out_execution` lane is the
generator, and its report now carries the readiness counters. Readiness work is linear in the width
(2k+1 candidates); the super-linear time is in the persist phase. The share of samples in
`trigger_satisfied` and `triggered` is not measured. See the
[WP2 record](../analysis/measurements/2026-12-15-perf-21-wp2-join-width-curve.md).

### WP3. In-flight curve end to end

Run admissions and terminals through the Host with tenant flow control enabled and 0, 1,000, and
10,000 executions held in flight for one organization by a suspended node, on the volatile and
PostgreSQL stores. Record admitted executions per second, p99 admission latency, and a profile of
`apply` on the state store. This confirms or rejects the PERF-20 benchmark slope end to end.

**Done 2026-12-16 for the volatile store.** The first blocked note was wrong: `HostBuilder::in_memory`
with the Host `testing` feature (enabled by `campaign-metrics`) gives a volatile-durable Host, and the
new `inflight_curve_benchmark` holds K executions in flight on `wait_event` with tenant quotas set.
Admission and completion cost is flat from 0 to 30,000 held executions (admission p50 about 80–93 µs,
the time per block of 1,000 starts constant at 0.13–0.20 s), which confirms the PERF-20 slope end to
end. On PostgreSQL (a Host composed from the storage, job queue, membership, state, timer and scheduler
adapters, holding executions with `delay`) admission p50 is 15.5 ms at 0 held executions and 17.0 ms at
20,000, also flat. No `apply` profile was taken because no term grows. See the
[WP3 record](../analysis/measurements/2026-12-16-perf-21-wp3-inflight-curve.md).

### WP4. Delayed-job curve

Hold 0, 10,000, and 100,000 delayed jobs (timers) in the volatile queue and run the 40-node cell.
Record receive latency and CPU in `earliest_due_at`.

**Done 2026-12-15 at the queue.** The new `queue_delayed_benchmark` lane measures the volatile queue
directly: receive latency is linear in the delayed count (0.78 ms at 10 000 jobs, 8.8 ms at 100 000).
The end-to-end 40-node cell is not measured because the Host does not expose its queue. See the
[WP4 record](../analysis/measurements/2026-12-15-perf-21-wp4-delayed-job-curve.md).

### WP5. Slope guard

Using the PERF-14 counting allocator, record allocated bytes per execution at 40 and 320 nodes and
fail when the fitted exponent exceeds a threshold chosen from WP1 (start at the measured value plus
0.1). It counts allocations, not time, so it is stable across machines.

**Done 2026-12-15.** The PERF-14 gate (`check_allocation_gate.py`) covers 40, 80, 160, and 320
nodes and guards the 40 to 320 exponent (bytes 1.522, blocks 1.586, tolerance 0.10). See the
[WP5 record](../analysis/measurements/2026-12-15-perf-21-wp5-slope-guard.md).

### WP6. Stress runner

Add `apps/benchmarks/scripts/run-stress.sh` (or a Python driver next to `check-sustained.py`) that
runs a named profile through `run-perf10-container.sh`, writes one report per step under an output
directory, and produces a summary JSON and Markdown table. The profiles fix every
`FLEKTOR_BENCH_*` variable, the image digest, and the vCPU and memory limits, so two runs of one
profile differ only by revision. Before each profile it checks for at least 50 GiB of free disk
and stops otherwise. It never runs in CI by default; it is a local suite, optionally exposed as
`./scripts/check.sh stress` without joining the full suite.

Profiles, at 40 and 120 nodes, 10 KiB responses, 4 vCPU and 8 GiB:

- **ramp:** offered rate in steps (5, 10, 15, 20, 25, 35, 50, 75, 100 per second; 30 s warm-up,
  120 s measured each) with clients at twice the rate. The step stops after the first step that
  breaks the gate below, plus one more step to show the shape past it.
- **soak:** 30 minutes at 70% of the ramp's maximum sustainable rate, evaluated by
  `check-sustained.py` (RSS plateau and no throughput decay between thirds).
- **spike:** 120 s at 50% of the maximum, 60 s at 5× the maximum, then 300 s at 50%. Record rejected
  admissions during the burst and the time until p99 overhead returns within 10% of its pre-burst
  value.
- **durable:** the ramp against the PostgreSQL stores, so PERF-18 and PERF-22 changes have a
  reference.
- **faults:** the soak rate with the fault server returning HTTP 500 for 5% of requests and
  p99 latency of 2 s on 5%, plus one Host restart in the middle on the durable profile. Check that
  every admitted execution reaches exactly one terminal status and that no external call is
  duplicated beyond its declared effect class.

### WP7. Breaking-point definition

The maximum sustainable rate of a profile is the highest step where all hold: successes per second
are at least 95% of the offered rate, successful engine-overhead p99 is below 200 ms, there are no
Host errors, client rejections are below 1%, and the container is not CPU-throttled for more than 5%
of periods. The summary reports, per step: offered and successful rate, p50/p95/p99 overhead, CPU
seconds per success, RSS peak, throttled periods, errors, and rejections.

### WP8. Fault and burst hooks

Add the benchmark settings that WP6 needs and that do not exist: a fault-server error ratio and slow
ratio, a rate schedule for the spike profile, and a restart hook for the durable profile. They
default to off, so existing cells are unchanged.

### WP9. Baseline record

Run every profile twice, interleaved, on one host at the revision where WP6–WP8 land, and record
the result as `docs/analysis/measurements/<date>-perf-21-stress-baseline.md` with the revision,
host, image digest, profile definitions, summary tables, and report hashes. This record is the
reference for PERF-12, PERF-13, PERF-18, PERF-22, PERF-23, and PERF-24 and for later releases.

Recorded 2026-12-15 for the volatile store at revision `771b21a9a`; the durable profiles are not
part of it until a durable Host composition exists for the lane.

### WP10. Comparison rule

Add a comparison mode to the runner that takes two summaries and flags, per profile: maximum
sustainable rate lower by more than one step, CPU seconds per success higher by more than the
recorded spread between the two baseline rounds, any soak failure, any fault-profile correctness
failure, and a longer spike recovery. A performance RFC that claims a gain reruns the affected
profiles against the baseline and links both summaries. The baseline is refreshed, with a new
record, when a change is accepted or the reference host changes; old records are kept.

## Validation

- Each WP produces a measurement record with two interleaved rounds per cell.
- The guard fails on a deliberately added O(N) clone per activation in a test branch and passes on
  the baseline.
- The stress runner has unit tests for step selection, the breaking-point rule, and the comparison
  mode on recorded reports (no container), in the style of `test_check_sustained.py`.
- The fault profile's correctness check fails on a deliberately injected duplicate terminal.
- `./scripts/check.sh affected flektor-app-benchmarks`, then the full check.

## Compatibility and performance impact

Benchmark code only. No product behavior changes. WP8's settings are benchmark-only and off by
default.

## Risks and mitigations

- **Build size and disk.** Large-workflow cells build the same targets; reuse the workspace target
  directory and check free space before each campaign.
- **Noisy wall-time curves.** Exponents are fitted on CPU and allocation; wall time is reported but
  not gated.
- **Long campaigns.** A full stress run takes several hours; profiles can run alone, and the
  comparison rule only reruns the profiles a change affects.
- **Machine drift.** Baseline and candidate always run interleaved on one host; a baseline from
  another host is not compared.

## Rollback

Revert the benchmark changes; no state or contract is involved.

## References

- [Scaling analysis](../analysis/workflow-and-concurrency-scaling.md)
- [PERF-16 WP1 in-process lane](../analysis/measurements/2026-12-07-perf-16-wp1-in-process-lane.md)
- [PERF-20 split layout record](../analysis/measurements/2026-12-13-perf-20-wp2-split-tenant-layout.md)
