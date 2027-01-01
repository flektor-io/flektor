# RFC 0028 — Bounded performance and resource regressions

Specified for **0.2.0** · [Implementation plan](implementation-0.2.0.md) · Dependencies — [RFC 0014](0014-session-lifecycle.md), [RFC 0017](0017-kernel-parity.md), [RFC 0019](0019-durable-adapters.md), [RFC 0025](0025-connector-promotion.md), [RFC 0026](0026-diagnostics.md)

## Evidence and ownership

The earlier campaign verified functional cluster recovery. It did not quantify retained waits,
replay cost or memory across SDK boundaries. Debug binaries also needed larger stacks for the
external quickstart. Separate build configuration effects from resource growth in release artifacts.

- [apps/benchmarks/benches/allocation_count.rs](../../apps/benchmarks/benches/allocation_count.rs)
- [apps/benchmarks/benches/authoring_benchmark.rs](../../apps/benchmarks/benches/authoring_benchmark.rs)
- [apps/tests/cluster-tests/tests/cluster_harness.rs](../../apps/tests/cluster-tests/tests/cluster_harness.rs)
- [sdk/typescript/packages/sdk/src/result-wait-registry.ts](../../sdk/typescript/packages/sdk/src/result-wait-registry.ts)

## Decision and constraints

Use the [binding decisions](0.2.0/decisions.md) and [acceptance cases](0.2.0/test-matrices/acceptance.md)
with this RFC. The work order defines the change boundary. Existing code examples describe the
baseline only when explicitly marked current.

Use fixed samples with matched builds. An unbounded campaign is excluded. Treat a leaked resource as a correctness failure independent of timings.

[cross layer](0.2.0/test-matrices/cross-layer.md) · [investigations](0.2.0/investigations/README.md)

The linked documents form part of this RFC. Apply the [shared design rules](0.2.0/README.md)
and [review record](0.2.0/test-matrices/cross-layer.md#review-record) to every work order.

## Required behavior

Use fixed inputs and operation counts. Measure cold and warm startup, graph validation and planning,
kernel expression and handler calls, JSON conversion, state commit and replay, result subscription
cancellation, trace capture and large DataFrame batches. Compare one and four concurrent clients and
a deliberately blocked consumer. Record throughput, p50, p95, p99 with sample count, peak RSS,
allocation counts, queue depth, retained handles and shutdown latency. Do not run prolonged load,
soak or open-ended capacity campaigns.

Run reference and candidate on the same machine and profile with the same lock strategy. Use three
paired runs of 1000 short operations after 50 warmups per microcase, with a 60-second ceiling per
run. Stop on ceiling and report incomplete. For cold process starts use ten isolated launches and
report the range. Do not infer tail percentiles from those ten. Store raw samples, clock source,
flags and revision.

## Expected example

Illustrative target behavior. Compile the public examples in the implementation PR with real imports and fixtures.

```json
{"scenario":"cancel-waits","operations":1000,"concurrency":4,"expected":{"pendingAfterClose":0,"lostReceipts":0}}
```

## Implementation changes

### PR 28A

[Implementation and regression case](0.2.0/pull-requests/28A.md)

After 14B,17C,19C,25D,26B. Branch suggestion — `feat/020-bounded-performance-a`.

Add finite fixtures for Rust allocation and replay and Node and Bun lifecycle costs. Include an idle
control and an instrumented run with telemetry disabled and enabled.

### PR 28B

[Implementation and regression case](0.2.0/pull-requests/28B.md)

After 28A. Branch suggestion — `feat/020-bounded-performance-b`.

Run paired reference and candidate measurements. Fail on leaked tasks, unbounded queue growth beyond
configured credit or lost effects. Investigate repeatable median regressions over 10 percent across
all pairs before accepting them.

## Acceptance and rollback

The 10 percent threshold is a proposed review trigger, not an SLA. Publish uncertainty and separate
setup time. Keep deterministic correctness checks mandatory when timing is noisy. Revert the
responsible optimization if it changes outcomes.

First focused check from the repository root after the [test setup](implementation-0.2.0.md#test-setup)

```sh
cargo test --locked -p flektor-sdk --features testing --lib wait_ownership_tests
```

Record the new regression case and its failing and passing observations. Apply the [shared completion criteria](implementation-0.2.0.md#completion-criteria) to every PR.
