# RFC PERF-11: TypeScript run floor and host-operator cost under load

**Status:** Completed 2026-12-03 with the high-concurrency reliability and attribution gaps recorded.

**Priority:** **P1** for the credit decision adoption series. It decides whether application-owned
steps can run as TypeScript host operators in a latency-bound service.

**Owners:** `apps/benchmarks/typescript` (lanes), `sdk/typescript/packages/sdk` and
`sdk/typescript/packages/client` (session, PortBridge server), `apps/loopback` (loopback Host and
PortBridge client side), `engine/ports/src/port_bridge.rs`. The SDK owner reviews it.

**Source analysis:** [Credit decision engine adoption review](../analysis/credit-decision-engine-adoption.md)
(AD-01, integration options).

**Code baseline:** `d06dd1a0` (2026-11-29). Recheck the PortBridge request path and the TypeScript
result wait before implementation.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) session format;
[SDK-03](RFC-SDK-03-typescript-host-operators.md) host operators; the container runner from
[PERF-10](RFC-PERF-10-large-workflow-stateless-benchmark.md) WP6.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [SDK-03](RFC-SDK-03-typescript-host-operators.md), and the
[plugins guide](../features/17-plugins.md#public-contract). WP1 and WP2 are measurements and change
nothing. WP3 changes code only for causes WP2 attributes with evidence; each change keeps the
PortBridge v1 wire contract unless feature 24 review approves otherwise.

## Summary

An embedded decision service keeps some steps in the application: version protection, lookups
against the service's own stores, and calls through internal client libraries. SDK-03 runs those
steps as `APP.<area>:<operation>` host operators over the authenticated loopback PortBridge. The only
measurement is sequential: one call at a time, a constant 42 as input and output. It shows a
TypeScript `run` floor near 14 ms for a one-node workflow, whether the node is `core.mapping` or a
host operator. Nothing is known about concurrency, payload size, or workflows with many host
operator nodes.

This RFC measures the TypeScript run floor and host-operator round trip under load, attributes the
cost, and removes the causes it can prove.

## Completion record (2026-12-03)

PERF-11 is closed as an evidence-only performance characterization. B42/B43 lanes and
environment-gated stage markers are implemented; the full macOS matrix and a reduced one-sample
Linux cgroup-v2 matrix ran in both isolation modes. The RFC did not establish a safe service
capacity or SLA. The macOS high-concurrency cells include failed starts, and the Linux 2-vCPU
matrix records `ADAPTER_FAILED` at concurrency 256. These failures are not attributed to a proven
root cause.

- **WP1 — implemented, target miss recorded.** B42 measures the TypeScript `core.end` floor at
  concurrency 1 and 32, alongside a Rust SDK lane. B43 implements the 45-cell matrix across five
  concurrency levels, three payload sizes, and three operator-node counts. The full macOS matrix
  ran once per isolation mode; Linux cgroup-v2 ran one measured batch per cell. These observations
  are not independent repetitions.
- **WP2 — partial attribution.** The dirty measurement build captured SDK, start, PortBridge,
  handler, and terminal markers in one representative Linux cell per isolation. `timeline()`
  returned status code 3, so node-ready and commit boundaries could not be measured. The temporary
  Rust-side stderr markers used for the request/reply interval were removed after the architecture
  guard rejected production logging; the committed benchmark retains the TypeScript-side server
  entry/exit markers only. The single-cell traces do not prove which stage causes latency growth
  under load.
- **WP3 — no optimization applied.** No candidate cause was established, so changing waits,
  serialization, or PortBridge scheduling would be speculative. PortBridge v1 and host-operator
  contracts remain unchanged.
- **WP4 — guidance recorded** in the SDK README and the measurement report.

The observed high-concurrency errors and missing repeated runs mean the measurement-repeatability
and stage-attribution acceptance criteria remain unmet. This closure records that gap explicitly;
it does not claim the performance objective was achieved. See the
[PERF-11 measurement record](../analysis/measurements/2026-12-03-perf-11-b42-b43.md).

## Evidence

- SDK-03 B30 diagnostic run (dirty tree, diagnostic only): Graph `core.mapping` p50 14.117 ms,
  Graph host operator p50 13.688 ms, Code child call p50 264.366 ms, worker concurrency 2, one
  sequential caller.
- The clean SDK-02 session recorded mapping at p50 13.842 ms and the Code child at 262.628 ms.
- The stateless review attributed a 13–15 ms floor in the Rust path to two 10 ms polling loops;
  PERF-08 WP3 and WP4 replaced them with notification-driven receives and result signaling. Whether
  the TypeScript path's floor has the same cause has not been established.
- PERF-10 B41 (2026-11-30, [record](../analysis/measurements/2026-11-30-perf-10-typescript-b41.md))
  ran the decision workload at 50/s through `in_process` and `process` isolation at 1, 2, and
  4 vCPU. Overhead p99 ranged from 106.6 to 181.3 seconds in all six cells; the 2-vCPU
  `in_process` value is 178 seconds, not 178 ms. Percentiles include failures, and most failures
  are `RpcClientError` (for example 999 of 1,001 in that cell). These are overload results with RPC
  failures, not evidence of a TypeScript-specific CPU cost. Before WP3 changes the bridge, classify
  the RPC failures and compare one successful warm Rust and TypeScript call on equivalent
  configurations ([release performance analysis](../analysis/release-performance-bottlenecks.md)).
- Host operators run in the embedding process and are reached over PortBridge; the in-memory blob
  transfer store accepts transfers up to 16 MiB with 64 KiB–1 MiB chunks
  (`sdk/typescript/README.md`, `packages/client/src/blob-transfer.ts`).

## Goals and non-goals

Goals:

- Measure the TypeScript `run` floor for an empty workflow in `in_process` and `process` isolation,
  next to the Rust SDK floor on the same host.
- Measure host-operator round trip at 1, 8, 32, 128, and 256 concurrent executions, with 1, 10, and
  100 KB input and output, and with 1, 5, and 20 host-operator nodes per execution.
- Attribute the floor and the per-call cost to concrete stages.
- Remove attributed costs that do not require a contract change.

Non-goals:

- Sandboxing or isolating host operators.
- Changes to PortBridge authentication or to the host-operator descriptor contract.
- Code workflow call cost (SDK-02 owns it).

## Decided design

### WP1. Lanes

Add lanes B42 (`ts_run_floor`) and B43 (`ts_host_operator_load`) under
`apps/benchmarks/typescript`, with fixed workload digests, run on macOS and in the PERF-10
container runner at 2 vCPU. B42 measures a one-node `core.end` workflow sequentially and at 32
concurrent callers. B43 uses a handler that returns an object of the configured size and runs the
concurrency, payload, and node-count matrix above. Both record p50, p95, p99, throughput, Node or Bun
heap delta, process CPU of the parent and child Host, and the Rust lane B42-equivalent through the
Rust SDK for comparison.

### WP2. Attribution

Instrument one build (behind a benchmark-only feature or environment switch) with timestamps at:
SDK call entry, start request sent, Host start accepted, node ready, PortBridge request written,
handler entry and exit, PortBridge reply read, node committed, terminal signal, result returned to
the caller. Record the stage breakdown for B42 and B43 and state which stages grow with
concurrency or payload size.

### WP3. Fixes for attributed causes

For each stage that WP2 shows to dominate, open a sub-item with its own before and after pair. The
expected candidates, to be confirmed or rejected by WP2, are:

1. A fixed wait in the TypeScript result path that PERF-08 WP4 removed only for the Rust path.
2. Repeated JSON encoding and parsing of the same payload across the session, PortBridge, and Host.
3. Serialization of PortBridge calls through one connection or one handler queue.

Each accepted fix must keep cancellation, deadlines, and backpressure behavior, and must not change
the PortBridge v1 messages. A fix that needs a wire change stops and is proposed separately under
feature 24.

### WP4. Guidance

Record in the SDK README when a host operator is suitable in a latency-bound workflow, using the
measured per-call cost, and when to prefer a first-party connector in the `service` profile
([SDK-05](RFC-SDK-05-service-runtime-profile.md)).

## Validation

- Lane determinism: fixed digests; repeated runs within the session's reported spread.
- Each WP3 change: focused unit or integration tests for the touched path, the SDK-03 host-operator
  test suite, the managed stateless E2E suite, and a B42/B43 before and after pair.
- `./scripts/check.sh fast` for touched Rust packages, the TypeScript SDK test suites, and
  `./scripts/check.sh docs`.

## Compatibility and performance impact

WP1, WP2, and WP4 change no behavior. WP3 changes internal paths only; public SDK methods,
PortBridge messages, and host-operator descriptors stay the same.

## Risks and mitigations

- **Instrumentation distorts timing.** Instrumented runs are used for attribution only; latency
  results come from uninstrumented builds.
- **Bun and Node differ.** Lanes record the runtime and version; the session reports both when they
  differ materially.

## Rollback

Remove the lanes and instrumentation. Revert any WP3 change independently; each has its own pair of
measurements.

## References

- [`apps/benchmarks/typescript/host-operator-call.ts`](../../apps/benchmarks/typescript/host-operator-call.ts)
- [SDK-02](RFC-SDK-02-code-workflow-as-host-node.md), [SDK-03](RFC-SDK-03-typescript-host-operators.md)
- [PERF-08](RFC-PERF-08-stateless-execution-path.md)
