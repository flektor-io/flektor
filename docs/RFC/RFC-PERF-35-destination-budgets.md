# RFC PERF-35 · Account for HTTP destination budgets on the critical path

**Proposed · P1 · M · HTTP provider and Host · Both**

[Workflow performance roadmap](README.md#workflow-performance-roadmap) · [Measurements and experiment protocol](workflow-performance-measurements.md)

## Problem and evidence

All B39 HTTP nodes share a loopback origin. The [provider](../../connectors/http/provider/src/provider/mod.rs)
defaults to 16 concurrent operations and 10 ms between start permissions per destination.
DestinationLimit waits for spacing before obtaining a semaphore permit. A configured
1 ms fixture delay excludes both waits. With m ready requests at an idle limiter, the
last time permission is at least (m − 1) × 10 ms away. Twelve requests per workflow
against a nominal 100 requests per second imply about 8.3 workflows per second through
one such budget before retries. This is a capacity bound, not a measured sustainable rate.

| Nodes | Requests | Default p50, ms | Loopback without spacing, ms |
| ---: | ---: | ---: | ---: |
| 40 | 6 | 108.4 / 107.5 | 31.4 / 32.3 |
| 80 | 12 | 201.3 / 201.8 | 71.1 / 73.3 |
| 160 | 24 | 391.4 / 388.1 | 175.8 / 174.7 |
| 320 | 48 | 771.5 / 769.8 | 492.3 / 574.7 |

The corresponding 40-node PostgreSQL control took 700 ms within the ordinary 654–734 ms
range. The experiment removes a policy on a synthetic server. It is not a safe production
speedup or evidence for changing a default.

## Ownership and boundaries

[IMP-13](RFC-IMP-13-effective-limits.md) owns effective settings. [PERF-31](RFC-PERF-31-execution-window.md) regulates
execution work, [PERF-34](RFC-PERF-34-output-ownership.md) payload size and [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md)
the final capacity campaign. Keep protocol-specific behavior in the HTTP provider.
Do not alter external service quotas or reinterpret a per-instance limit as fleet-wide.

## Experiment sequence

1. **First task** — Separate time waiting for destination spacing, concurrency, connection,
   first byte, body and retry delay. Use bounded metric dimensions without raw URLs,
   tenant identifiers, secrets or bodies. Follow the branch that actually releases the
   terminal join. Compare one origin with several genuinely independent services.
2. With a documented service quota, test finite rates and concurrency under simultaneous
   workflows. Include provider latency distributions, 429 responses, Retry-After,
   cancellation during permit waits and saturation. Preserve authorization, deadlines,
   egress restrictions, retry budgets and fairness.
3. If quota dominates, evaluate an explicit provider batch operation with per-item
   outcomes or reuse of identical authorized reads within one execution. Require an
   equivalence contract covering inputs, credentials, freshness, side effects, failure
   mapping and idempotency. B39 routes are distinct and cannot be coalesced. Use a
   separate fixture with valid repeated reads and one with unique requests.
4. Stop if the supplier cannot support fewer calls or higher authorized capacity.
   Report the capacity constraint and recommended sizing. Never bypass it by creating
   aliases or silently disabling spacing.

## Acceptance and rollback

Compare with identical allowed rates and independent clients. Require the shared threshold
in caller latency or work per successful execution, no quota violations, no duplicated
effects and no regression in neighboring tenants. Report requests per success and retry
counts. Keep current settings by default. Remove the optional batching path independently
of measurement and restore one request per operation.

## Campaign result

**REJECTED for bypass or coalescing.** The unpaced synthetic 80-node control
took 68.8 ms vs 202.6 ms with ordinary spacing. In short load runs increasing
workers at a fixed rate could worsen the queue. Routes are distinct. Preserve
provider quotas and require explicit equivalence before batching reads.

See the [campaign measurements and limitations](../analysis/workflow-performance-campaign.md#perf-35).

### Host experiment

**Keep existing quotas.** At 100 starts per second and 16 slots the synthetic 80-node
run spent about 1003 summed milliseconds waiting for spacing and the mutex versus 0.035
ms for permits. Semaphore wait became material at one slot with a 25 ms fixture.

See the [measurements and limits](../analysis/workflow-performance-integrated.md#perf-35).
