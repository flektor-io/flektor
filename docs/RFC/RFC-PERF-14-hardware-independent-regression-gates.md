# RFC PERF-14: Hardware-independent performance regression gates

**Status:** Implemented 2026-12-16. WP1 and WP2 are implemented, and WP3 is implemented as a
local `check.sh` suite, not a CI job. The noise prerequisite was
analysed on 2026-12-07 in the
[allocation count noise record](../analysis/measurements/2026-12-07-perf-14-allocation-count-noise.md):
counts differ by at most 0.67% between runs of the same binary.

**Priority:** **P4 (lowest)** for the comprehensive review series. The owner deferred this RFC on
2026-12-04 until all other RFC work is complete.

**Owners:** `apps/benchmarks`, `engine/runtime` test support, `.github/workflows/rust-quality.yml`,
`scripts/check.sh`, [measurement records](../analysis/measurements/README.md). The runtime owner
reviews it.

**Source analysis:** [Performance and algorithms](../analysis/comprehensive-review/performance-and-algorithms.md)
(PA-07, PA-R5), [testing](../analysis/comprehensive-review/testing-tooling-and-governance.md) (TT-05).

**Code baseline:** `2834d8f4` (2026-11-29).

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) convention;
[PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) generator.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) and PERF-00. Benchmarks stay ungated for wall time; this RFC gates
only quantities that do not depend on the machine.

## Summary

Benchmarks are manual diagnostics without thresholds, which is correct for wall time on shared CI.
Allocation counts per activation and the growth slope across workflow sizes are stable across
machines and can catch super-linear regressions such as those PERF-08, PERF-12, and PERF-13 remove.

## Goals and non-goals

Goals:

- A test that counts allocations and allocated bytes per activation for fixed workflows (10, 40, 160
  nodes; fixed payload sizes) and fails above the recorded baseline plus a tolerance.
- A slope check: allocations (or instructions under a counting harness) between 40 and 160 nodes
  must stay below the recorded exponent plus tolerance.

Non-goals:

- Absolute latency or throughput thresholds.

## Decided design

### WP1. Counting allocator harness

**Implemented 2026-12-15 with a changed design.** Instead of a new test-only allocator in a
dedicated crate, `apps/benchmarks/scripts/check_allocation_gate.py` runs the existing B39
`decision_stages` lane with the `alloc-count` feature, which already counts allocations around
sequential stateless executions of the PERF-10 generator. This adds no `unsafe` outside the recorded
benchmark allocator. The lane supports 40, 50, 80, 120, 160, 320, 640 and 1000 nodes; the gate uses
40, 80, 160 and 320 instead of 10, 40 and 160, so its slope is the PERF-21 WP5 exponent from 40 to
320 (see the [WP5 record](../analysis/measurements/2026-12-15-perf-21-wp5-slope-guard.md)).

### WP2. Baselines and tolerance

Store baselines in `scripts/config/perf-gates.json` with workload digests; the default tolerance is
10%. Updating a baseline requires a measurement record.

**Implemented 2026-12-15.** The baselines and the first record are in the
[allocation gate baseline](../analysis/measurements/2026-12-15-perf-14-allocation-gate-baseline.md).
The gate also checks the growth exponent between 40 and 160 nodes against the recorded one plus 0.10.
Its self-test is the unit test that injects a per-activation clone and expects both a count and a
slope failure.

### WP3. Local suite

**Implemented 2026-12-16 as a local suite, not CI wiring.** The repository runs on a free GitHub
plan, so the gate is `./scripts/check.sh perf-gates [--rounds N]`, which runs
`apps/benchmarks/scripts/check_allocation_gate.py check`. It is not part of `all`, the default suite,
or any workflow. Run it before merging a change under `engine/runtime`, `engine/application`, or
`engine/domain/src/state`. On the reference machine the four cells take about 23 minutes because the
script rebuilds the benchmark for each cell (about 6 minutes each); the first run at `6e0499b5`
passed. Sharing one build across the cells would cut that and is left as an improvement.

## Validation

- The gate fails on an injected O(N) clone in a test branch (gates self-test).
- `./scripts/check.sh gates-selftest` and the new suite.

## Compatibility and performance impact

Test-only.

## Risks and mitigations

- **Noisy counts from lazy statics.** Warm up once before counting; exclude first-activation setup.

## Rollback

Disable the CI step.

## References

- [PERF-12](RFC-PERF-12-large-workflow-commit-costs.md)
