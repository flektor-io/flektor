# RFC CONC-01: Concurrency defaults, dependency limits, and controller signals

**Status:** implemented 2026-11-24 (WP1–WP5). WP6 remains gated pending the required measured load
campaign.

**Priority:** **P1** for the default, the dependency limits, and the signals; the controller (WP6)
is **gated**.

**Owners:** `engine/runtime` (admission, worker loop, adaptive controller, configuration registry),
`hosting` and `hosting/support` (capability bindings, Host composition), `engine/ports` (telemetry
catalog), `sdk/rust` (builder defaults), and `docs/features/21`, `22`.

**Source analyses:** [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
(SP-09 to SP-11, the concurrency and configuration section, and the controller design).

**Code baseline:** `1910b2b6` (2026-11-17). Recheck file and symbol names before editing.

**Dependencies:** [PERF-08](RFC-PERF-08-stateless-execution-path.md) WP1 provides the concurrent
baseline that the default and the controller are tuned from;
[OPS-01](RFC-OPS-01-operational-signals.md) adds metrics in the same catalog;
[CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md) owns limits policy;
[AUD-00](RFC-AUD-00-stateless-execution-audit.md) uses the bulkhead this RFC defines;
[CONC-00](RFC-CONC-00-runtime-locks-and-model-coverage.md) covers lock models.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), features 14, 21, and
22, and the source analysis. Metric labels are an explicit, low-cardinality catalog; dependency
names are bounded by the number of bindings and are allowed as labels, execution and tenant
identifiers are not. Flektor 1.0 is unpublished: removed keys and sections are removed, with no
alias.

## Summary

`worker.concurrency` limits in-flight deliveries (node activations) in one process. Managed Hosts
now derive a default from available parallelism, while bare engine configuration remains at one.
The former `adaptiveConcurrency` section and its observe-only gauge have been removed. The Host
capability registry now enforces a bounded static bulkhead per capability binding; providers declare
their ceiling, and reload validation rejects settings that exceed it. Queue age, admission wait,
dependency occupancy and latency, reservation occupancy, and process RSS are exported.

This RFC sets a hardware-derived default for managed Hosts, adds a Host-level limit per dependency
binding, removes the misleading section, adds the missing signals, and specifies, behind a gate,
the controller that would act on them.

## Evidence from the analysis

- `DEFAULT_WORKER_CONCURRENCY = 1`; registry range 1 to 4,096; dynamic with change class
  `immediate`; `FLEKTOR_WORKER_CONCURRENCY` applies only when the Host option is omitted
  ([`engine/runtime/src/config.rs`](../../engine/runtime/src/config.rs),
  [`sdk/rust/src/host/config.rs`](../../sdk/rust/src/host/config.rs)).
- Provider-driven reload applies only when the runtime was built with an explicit engine
  configuration or worker concurrency (`applies` in `sdk/rust/src/runtime/builder.rs`); Admin
  `ApplyConfig` always reaches the active worker.
- `AdaptiveConcurrency::observe` is called from `engine/runtime/src/engine/commit.rs` with commit
  latency and a conflict flag; the test
  `adaptive_concurrency_observations_never_resize_worker_admission` states the absence of effect;
  without a section the controller is disabled.
- `ConnectorLimitPolicy::admit` compares requested values with `connectors.<id>.*` ceilings
  ([`sdk/rust/src/host/connector_limits.rs`](../../sdk/rust/src/host/connector_limits.rs)).
- SQL: `PgPoolOptions` with default 8 connections (maximum 64) and a 5 s acquire timeout. Redis:
  an in-flight semaphore (default 32, maximum 256) over one multiplexed connection.

The HTTP provider uses the Host request ceiling of 64 concurrent calls. The managed worker default
uses the starting factor and bounds stated in WP1; WP6 remains gated until a load campaign shows
that static limits are insufficient.

## Goals and non-goals

Goals:

- A managed Host uses its machine without the operator setting a number.
- A slow or saturated dependency cannot consume every worker slot.
- An operator and an autoscaler can see queue age, admission wait, and per-dependency saturation.
- No configuration section implies control that does not exist.

Non-goals:

- Implementing the automatic controller now.
- Changing PostgreSQL pool sizing in infrastructure adapters.
- Replica scaling, which belongs to the deployment's orchestrator.

## Decided exclusions

- **No controller that acts without a measured baseline.** WP6 is specification only.
- **No dependency limit above its provider's pool.** The Host limit is a bulkhead in front of a pool,
  never a way to exceed it.
- **No per-execution or per-tenant metric labels.**

## Decided design

### WP1. Default concurrency for managed Hosts

When `worker.concurrency` is not set by an option, an environment value, or a configuration
provider, a managed Host (`Flektor::create`, the engine Host binary) resolves it to
`clamp(available_parallelism × 4, 4, 256)`. The factor and bounds are starting values chosen for
nodes that mostly wait on I/O; WP1 of PERF-08 measures them and the values are adjusted from the
result. The resolved value and its origin (`default-derived`) appear in effective configuration.
A bare `EngineRuntimeConfig` keeps `1` so unit tests and embedded engine users are unchanged.
`worker.receiveBatchSize` and `worker.idleReceiveWaitMs` keep their values; PERF-08 WP3 removes the
need to tune the latter.

### WP2. Per-dependency limit

`dependencies.<binding>.maxInFlight` and `dependencies.<binding>.acquireTimeoutMs` are accepted by
the configuration registry. The managed Host's SDK capability registry acquires a permit before
calling a provider and releases it after, including cancellation. The binding key is the canonical
capability name because connector profiles do not expose a separate binding alias. A wait that
exceeds the configured timeout fails with retryable `DEPENDENCY_SATURATED`, naming that capability;
the node's retry policy decides what happens. Each provider reports its ceiling (SQL profile pool
limit, Redis in-flight limit, or the HTTP request ceiling of 64); unspecified providers default to
one. Both settings are dynamic, and raising a limit above the registered provider ceiling is
rejected.

### WP3. Remove `adaptiveConcurrency`

Remove the `adaptiveConcurrency` configuration section, `AdaptiveConcurrencyConfig`, the
`Observation` call in the commit path, and the observe-only controller, together with the test that
documents its absence of effect. The gauge `adaptive_concurrency` is removed from the catalog. The
inputs it observed (commit latency and conflicts) remain available through the metrics WP4 lists.
A controller returns in WP6 under a name that states what it does.

### WP4. Signals

The catalog now includes these metrics with bounded, low-cardinality labels (the label is the
canonical capability name or a fixed class, never an execution or tenant identifier):

- `flektor_worker_queue_depth` and `flektor_worker_queue_oldest_age_seconds` for the job queue;
- `flektor_worker_admission_wait_seconds` (histogram) and `flektor_worker_inflight` (gauge);
- `flektor_dependency_inflight`, `flektor_dependency_acquire_wait_seconds`,
  `flektor_dependency_saturated_total`, `flektor_dependency_request_duration_seconds`, and
  `flektor_dependency_errors_total{class}` per capability;
- `flektor_result_reservations` (gauge) against `sessions.maxResultSessions`;
- `flektor_process_resident_bytes` sampled by the Host, so memory is observable next to load.

The observability snapshot and `docs/operations/alerts.yml` include starting alerts for queue age,
dependency saturation, and result-reservation occupancy.

### WP5. Reload clarity

Provider reload now applies to the worker whenever a provider is installed; the `applies` flag is
removed. Host status reports the active revision, dynamic keys, keys awaiting a drain, keys awaiting
a restart, and any pending-restart paths from registry change classes.

### WP6. Automatic controller (specified, gated)

Gate: PERF-08 WP1 and the WP4 signals exist, and at least one load campaign shows a static default
is insufficient. If the gate passes, add `admissionController`, a controller that adjusts the
worker admission limit, with this behavior:

- **Inputs:** end-to-end p95, queue oldest age, admission wait, CPU saturation, and per dependency
  latency, error rate, in-flight, and acquire wait.
- **Rule:** additive increase of one bounded step only when every input has been healthy for a full
  window; multiplicative decrease (initially 25%) on latency or error breach; bounded by configured
  minimum and maximum; hysteresis bands of 0.8 and 1.25 of the target; a cooldown in time and in
  samples.
- **Per dependency:** the same rule adjusts each dependency limit between 1 and its pool size.
- **Bursts:** a burst never raises a limit; the queue applies backpressure.
- **Failure:** a breaker per dependency freezes increases and sheds that dependency's work;
  missing signals return the controller to the static configured limits and report it.
- **Reporting:** every change is a metric and an entry in Host status with its reason and inputs.
- **Scope:** per process. Replica scaling is external, driven by queue age and CPU; a process never
  raises concurrency to compensate for a saturated dependency, and total pool size across replicas
  is replicas times the per-replica limit.

## Examples

These examples use canonical capability names as dependency keys.

Effective configuration on a 10-core machine with nothing set (WP1):

```json
{
  "worker.concurrency": { "value": 40, "origin": "default-derived", "mutability": "dynamic" }
}
```

A dependency limit for the SQL binding, below its pool of 8, and the error when saturated (WP2):

```json
{
  "dependencies": {
    "FLEKTOR.SQL:QUERY": { "maxInFlight": 6, "acquireTimeoutMs": 200 },
    "FLEKTOR.HTTP:REQUEST": { "maxInFlight": 64, "acquireTimeoutMs": 100 }
  }
}
```

```json
{
  "scope": "engine",
  "code": "DEPENDENCY_SATURATED",
  "category": "unavailable",
  "retryable": true,
  "node": "load_applicant",
  "details": { "dependency": "FLEKTOR.SQL:QUERY", "maxInFlight": 6, "waitedMs": 200 }
}
```

How a node's retry policy turns the saturation into a bounded wait instead of a failure:

```yaml
nodes:
  - id: "load_applicant"
    operation: "FLEKTOR.SQL:QUERY"
    retries:
      maxAttempts: 3
      backoffMs: 50
      retryOn:
        errorCodes:
          - "DEPENDENCY_SATURATED"
```

Starting alert rules (WP4):

```yaml
- alert: FlektorDependencySaturated
  expr: rate(flektor_dependency_saturated_total[5m]) > 0
  for: 5m
  labels: { severity: warning }
  annotations:
    summary: A dependency limit is rejecting work
    runbook: docs/operations/runbooks.md#dependency-saturation
- alert: FlektorQueueOldest
  expr: flektor_worker_queue_oldest_age_seconds > 5
  for: 2m
  labels: { severity: warning }
```

Reading the signals together, for the external autoscaler:

| Queue oldest age | Admission wait | Dependency saturated | Reading |
| --- | --- | --- | --- |
| High | High | No | Process is the limit: add replicas or concurrency |
| High | High | Yes | Dependency is the limit: do not add replicas; raise the dependency's capacity |
| Low | Low | Yes | A single dependency is throttling a minority of work |
| Low | Low | No | Healthy |

## Validation

- Default derivation: tests for 1, 2, 10, and 128 cores and for each override source; effective
  configuration reports the origin.
- Bulkhead: saturation returns `DEPENDENCY_SATURATED` after the timeout; a retry policy recovers;
  lowering a limit at run time applies to new acquisitions only; raising above the provider limit
  is rejected; a worker cancelled while waiting releases nothing it did not acquire.
- Removal: no reference to `adaptiveConcurrency` remains in the registry, the feature 21 table, the
  generated inventories, or the SDK option types; the generators and `./scripts/check.sh generated`
  pass.
- Signals: each metric is emitted under the conditions above and respects the label guard; the
  observability checker accepts the catalog; alert rules reference existing metrics.
- Reload: provider reload reaches the active worker for a default-built Host.
- Run `./scripts/check.sh contracts`, `generated`, `api`, `docs`, the observability check, and the
  full suite. The controller (WP6) has no validation until its gate passes.

### Implementation record (2026-11-24)

- Passing: `./scripts/check.sh fast flektor-sdk`, its `--no-default-features` variant, generated,
  API, docs, the benchmark target, and loopback binaries. Focused tests passed for dependency
  settings, provider-capacity reload validation, reload status classification, SDK permit behavior
  (including cancellation and expired deadlines), and the observability snapshot.
- The contracts command passed its 31 Python tests, native operator identity test, and 11 contract
  documentation tests, then stopped at the existing 521-line TypeScript authoring harness limit.
  TypeScript typecheck, configuration inventory, and observability validation report unrelated
  findings in untouched authoring/configuration/hosting files.
- The playground bin check is blocked by existing SDK authoring API mismatches in scenarios and
  tutorials. The full check and a direct architecture rerun stop at preexisting architecture
  inventory/source findings. Dependency advisory validation cannot acquire the Cargo advisory
  database lock in the read-only sandbox; bans, licenses, and sources pass. Exact-SHA CI evidence
  remains pending.

## Compatibility and performance impact

Changes a default, adds registry keys, an error code, and metrics; removes a configuration section
and a gauge. Raising the default concurrency changes load on dependencies, which is why WP2 ships
in the same release. The bulkhead adds one semaphore acquire per capability call, bounded by the
timeout. No effect is claimed before the PERF-08 baseline exists.

## Risks and mitigations

- **A higher default overloads a dependency.** The per-dependency limit defaults to the provider
  pool, and the signals make saturation visible before it becomes failures.
- **The derived default is wrong for CPU-bound workflows.** It is a starting value, configurable,
  and adjusted from measurement; the effective configuration shows its origin.
- **Operators relied on `adaptiveConcurrency`.** It never changed admission; the gauge it produced
  is replaced by the WP4 signals.
- **The gate for WP6 never opens.** That is an acceptable outcome; static limits with good signals
  may be enough.

## Rollback

WP1, WP2, WP4, and WP5 are independent and configurable. WP3 is a removal and is restored from
history if the controller returns.

## References

- [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
- [Concurrency and unsafe review](../analysis/concurrency-and-unsafe-review.md)
- [Feature 14: scheduling and concurrent execution](../features/14-scheduling-and-concurrent-execution.md)
- [Feature 21: configuration and deployment](../features/21-configuration-and-deployment.md)
- [OPS-01: operational signals](RFC-OPS-01-operational-signals.md)
- [PERF-08: stateless execution path](RFC-PERF-08-stateless-execution-path.md)
