<a id="scheduling-y-ejecución-concurrente"></a>
# Scheduling, concurrency, and cancellation

See [timeouts, cancellation, and backpressure](#timeouts-deadlines-cancelación-y-backpressure)
for execution limits and cleanup.

<a id="resumen"></a>
## Summary

The runtime has virtual-queue and cron schedulers, admission/placement, workers, and flow-control
mechanisms. This is internal behavior and requires Host-injected ports for actual durability.

<a id="capacidades"></a>
## Capabilities

`FairScheduler` plans a `VQueueSnapshot` using deficits and `SchedulerPolicy`; it returns a
`SchedulingDecision` and a selection reason. `CronExpression` parses and finds the next/previous
instant, while `ScheduleState` pauses, resumes, marks triggers, and claims schedules. `FlowControl`
validates/evaluates concurrency keys, throttle, rate limit, debounce, and singleton controls.

The state-backed flow-control adapter scans ordered 128-key pages with `get_many` in
`release_execution` and `flush_debounce`, retaining compare-and-set writes per changed key. Redis
release batches script calls by `SCAN` page, and cache invalidation deletes at most 256 members per
command; the Redis integration test covers 5,000 leases and a 4,096-member cache index.

Cron evaluation advances through matching calendar fields in month/day/hour/minute order and uses
the reverse order for previous occurrences. Day-of-month and day-of-week retain their existing AND
semantics. The approximately 400-year horizon and timezone edge handling remain unchanged.

Placement uses `WorkerSelector`/`WorkerDescriptor` and `PlacementPort`; durable activations use an
intent, lease, receipt, completion, delivery retry, and fence. Active-active is not a core database
or leader choice: `EngineMembershipPort` provides the epoch/lease from the Host authority.
Host worker capacity is configured through typed `HostOptions`; its schema and source precedence
are documented in [configuration and deployment](21-configuration-and-deployment.md).

A worker applies two bounds to the activations it admits. `worker.concurrency` bounds the
activations that are running on the executor: each delivery holds one admission permit.
`worker.maxInFlightActivations` bounds every admitted activation, including those suspended on an
external call, so memory stays bounded; it defaults to `min(worker.concurrency × 8, 16384)`, and the
worker receives no new delivery while the bound is reached. An activation releases its permit while
a capability whose descriptor declares `awaitsExternal` is in progress (HTTP, cache, SQL, messaging,
S3, audit, and artifact capabilities declare this), and reacquires it before continuing. Remote
descriptors hold the permit when they omit the optional declaration. Reacquisition goes ahead of new deliveries,
ignores the emergency brake, and is not abandoned on cancellation. If a node timeout or cancellation
drops a call while the permit is released, the executor reacquires it before the result is
committed. The claim lease, its renewals, the cancellation token, and fencing stay with the
activation while it is suspended, and the execution lane is taken only inside the commit, so a
suspended activation holds no lane. Capabilities that compute in process keep the permit for the
whole call. Permit release applies to sequential execution: the inline body of a `for_each` or
`batch` node with `max_concurrency` above one runs without the release, so the activation holds
its permit for the whole parallel body. The permit is returned when the delivery ends, even if a
background task such as the claim heartbeat or an entity lock renewer still holds a clone of the
activation context.

Synchronous `WORKFLOW_CALL` children in the same in-process Host register a bounded one-shot
completion waiter so their parent can resume as soon as the child reaches a terminal state. The
waiter registry holds at most 16,384 entries; if notification is unavailable, the durable
suspension's timer remains the fallback. Remote or other-store calls poll at the configured
`workflowCallPollIntervalMs` Host option, which defaults to 250 ms and accepts 1–60,000 ms.

Detached `WORKFLOW_CALL` shadows use best-effort admission. A shadow reserves an idle worker slot
only when doing so cannot jump the normal FIFO queue or bypass the emergency brake. If no slot is
available, the caller records `started: false` with `HOST_SATURATED`; it does not wait for capacity.
Detached results are counted by `flektor_workflow_call_detached_total` with a bounded `result`
label.

The managed volatile queue schedules ready jobs by execution admission time and preserves enqueue
order among ready jobs of one execution. A ready job that waits longer than `worker.maxJobWaitMs`
is selected before younger work, so a continuously busy older execution cannot starve newer ones.
The bound defaults to 1,000 ms; delayed jobs start aging when their deadline arrives. This policy
applies to the in-memory queue. The in-memory queue indexes delayed jobs by due time per execution,
so a receive never walks timers that are not due and `earliest_due_at` does not depend on the number
of delayed jobs. Durable queue adapters keep their own ordering policy.

Workflow signal/update operations pass through bounded Host admission before reaching the durable
broker. `server.maxInflightMessagesPerWorkflow` and
`server.maxInflightMessagesPerScope` limit concurrent work per execution/run and scope; the durable
authority commits the receipt together with the corresponding event or result. The supported SDK
facades and their typed errors are documented in [protocols and communication](19-protocols-and-communication.md).

The readiness worklist `ReadyNodeSet` stores bits per node and advances a cursor by word. With
N nodes, W = ceil(N/64), R initial candidates, and E traversed dependency edges, the worklist and
its indexed queries cost O(R + W + E); all-entry uses R = N and therefore costs O(N + E). Each
consumed word is skipped once instead of restarting the bitset scan for every candidate. Tests
compare the incremental path with the full oracle on fan-out graphs, and the
`all_entry_readiness` lane in `authoring_benchmark` measures N=1,024, 2,048, and 4,096 on the real
planner. This is a workload definition and algorithmic bound, not a measured latency or capacity
claim; the lane has no release threshold.

```rust
use flektor_runtime::scheduling::CronExpression;

let cron = CronExpression::parse("0 * * * *").expect("valid cron");
assert!(cron.next_after(chrono::Utc::now).is_some);
```

This snippet depends on a private crate and wall-clock time only to show parsing; a durable decision
must fix the instant used by the runtime.

<a id="limitaciones-y-garantías"></a>
## Limitations and guarantees

There are fairness/deficits and limits, but no documented guarantee of global ordering or
exactly-once behavior. Concurrency can increase observable duplication of external effects; use
idempotency and fences. `InMemoryEngineMembership` is a deterministic reference, not a production
backend.

<a id="código-fuente-y-tests-relacionados"></a>
## Related source code and tests

- `engine/runtime/src/queue/{scheduler,backlog,status}.rs`.
- `engine/runtime/src/{scheduling,placement/mod,worker/mod,engine/membership}.rs`.
- `engine/runtime/src/worker/{loop,slot}.rs` and `engine/runtime/src/adapters/plugin/slot_release.rs`.
- `engine/host-api/src/domain/node/flow_control.rs`.
- `engine/host-api/src/{ports/vqueue,ports/placement,ports/membership,ports/worker_activation}.rs`.

<a id="timeouts-deadlines-cancelación-y-backpressure"></a>
## Timeouts, deadlines, cancellation, and backpressure

Time has two explicit sources: `NodeContext::now()` retains the transition's durable `now` for
replay, expressions, and decisions; `NodeContext::authority_now()` reads the live clock for leases,
expirations, and operational timeouts. Lock requests receive that timestamp explicitly, and tests
can inject an advanceable `FakeClock` without sleeps to test expirations. In-memory entity adapters
apply the same authority clock to expirations, claims, completions, cancellations, and outbox leases.

### Summary

Cancellation is cooperative and travels through contexts, ports, sidecars, and streams. Limits on
payload, duration, memory, CPU, frames, stream credit, and concurrency prevent an uncontrolled
operation from blocking the engine.

<a id="mecanismos-comprobados"></a>
### Verified mechanisms

| Scope | Mechanism |
| --- | --- |
| Node | `NodePolicies.timeout`, `CancelOn`, `NodeContext`, and `SuspendRequest`. |
| Plugin | `CancellationContext`, `ConnectorServices::deadline`, `ResourceLimits` (8 MiB payload, 64 MiB memory, 30 s default). |
| Sidecar | timeout/restart, payload limit, acknowledgements, and stream credits. |
| Worker | activation leases, renew/release, bounded queue, fence, and executor permits released during external capability waits. |
| Runtime | `tokio`, scheduler, port calls, claims, and shutdown grace. |

```rust
use flektor_sdk::plugins::api::{ConnectorServices, OperatorError};

fn preflight(services: &ConnectorServices) -> Result<(), OperatorError> {
    services.check_cancelled()
}
```

Call it before and after a capability. `check_cancelled` returns `cancelled` or
`deadline_exceeded`; it does not magically abort provider I/O. The handler and provider must respect
the context. During retry, cancellation/deadlines take precedence over the next attempt.

<a id="concurrencia-y-limpieza"></a>
### Concurrency and cleanup

The runtime uses Tokio and does not hold synchronous locks across `.await`. Scheduler and workers
use policies/capacity; `ForEachPlan` limits its concurrency. Sidecars must bound channels and
frames. Shell/Docker capture output within size limits and terminate processes on timeout, but
their effect semantics remain at-least-once under retry.

<a id="código-fuente-y-referencias"></a>
### Source code and references

- `plugins/api/src/api/neutral.rs`.
- `engine/host-api/src/domain/node/{definition,policies/mod}.rs`.
- `engine/host-api/src/ports/worker_activation.rs`.
- `plugins/host/README.md` and `transport/README.md`.
