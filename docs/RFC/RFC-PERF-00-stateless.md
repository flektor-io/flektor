# RFC PERF-00 · Performance review and experiment plan for Flektor

**Completed · Each companion RFC has a recorded result · Cross-component review · Source baseline `f7cc41135f87f3d1367f338f17684fb0dcea6b2e`**

## Decision requested

Start by measuring repeated work per committed graph transition and per released execution.
A long chain can repeatedly visit earlier outputs during planning, persistence and byte
accounting. A stream of short runs can instead pay for unrelated retained executions.
Separate these populations before choosing an optimization. The priorities below reflect
source evidence and breadth of exposure. Focused measurements now exist for selected RFCs;
no production bottleneck is asserted without the load, retention and platform evidence below.

## Reference path

1. [Rust session](../../sdk/rust/src/client/session.rs) implements `run_with_options` as
   start followed by result. [Host public benchmark](../../apps/benchmarks/benches/host_public_benchmark.rs)
   registers a definition once and calls `host.run` by workflow ID. A run with inline
   authoring takes additional resolution work in [Control](../../hosting/src/embedded_host/control/execution.rs).
2. Control negotiates feature decisions, handles execution identity and idempotency, checks
   pending cleanup, reserves admission and starts the selected registration. Keyless
   preview copies inside cleanup checks are conditional. [Host setup](../../hosting/src/embedded_host.rs)
   may serve a newly built runtime before using the read handle.
3. [The read handle](../../hosting/src/host/product/read_handle.rs) selects registry or
   loaded-definition paths. [Worker start](../../engine/runtime/src/worker/loop/start.rs)
   reaches [Runtime wiring](../../engine/runtime/src/engine/wiring.rs). Graph registrations
   enter graph execution. Extensions follow their owner. Compilation and validation caches
   already exist. Measure cold and warm execution separately.
4. [Completion dispatch](../../engine/runtime/src/engine/completion/policy.rs) distinguishes
   plain and chained work. [Reduction](../../engine/runtime/src/transition.rs) restores Core
   state, advances the graph and produces the next snapshot and effects. Count actual queue
   selections and commits rather than inferring one of each per node.
5. [Volatile journal](../../engine/runtime/src/local/volatile/execution/journal.rs) maintains
   execution views and retained bytes. Stateless here means process-local execution with
   the indicated volatile adapters. It still has admission limits, journal transitions,
   pending work and live obligations.
6. [Terminal monitoring](../../hosting/src/embedded_host/terminal_monitor.rs) resolves output,
   optionally audits, delivers or discards the result and handles release. Measure caller
   latency through delivery separately from the time until resources become reusable.

## Priorities and discriminating experiments

| Order | RFC | Variable to change while holding others fixed | Signal |
| --- | --- | --- | --- |
| 1 | [02 · Transition state](RFC-PERF-02-transition-state.md) | Prior outputs at fixed frontier | JSON copied and status visits per completion |
| 1 | [03 · Volatile accounting](RFC-PERF-03-volatile-accounting.md) | Unchanged input at fixed mutation size | Bytes traversed per commit |
| 1 | [08 · Cleanup](RFC-PERF-08-cleanup.md) | Unrelated live executions at fixed family size | Entry locks per release |
| 2 | [01 · Registered start](RFC-PERF-01-registered-start.md) | Definition size at fixed run input | Copies before receipt |
| 2 | [04 · Readiness](RFC-PERF-04-readiness.md) | Graph width and predecessor order | Empty words and formula leaves visited |
| 2 | [05 · Trace capture](RFC-PERF-05-trace-capture.md) | Policy and attempt count | Definition comparisons and temporary bytes |
| 2 | [07 · Terminal delivery](RFC-PERF-07-terminal-delivery.md) | Retention capacity and audit independently | Lock time and resolver calls |
| 3 | [06 · Timer selection](RFC-PERF-06-timer-selection.md) | Due backlog at fixed batch size | Sorted keys per delivery |
| Separate | [09 · Kernel](RFC-PERF-09-kernel.md) | Outstanding calls | Repeated input serialization |
| Separate | [10 · DataFrame](RFC-PERF-10-dataframe.md) | Schema width at fixed row count | Column comparisons |
| Separate | [11 · Worker queues](RFC-PERF-11-worker-queues.md) | Buffered depth | CPU and retained heap after drain |
| Separate | [12 · Recovery pages](RFC-PERF-12-batch-pagination.md) | Offset at fixed page size | Rows visited and buffers |

For a short synchronous mapping workflow, start with 01 and 07 alongside the cleanup
control. For long graphs with capture enabled, advance 05 to the first group. For waits
and retries isolate 06. Do not add projected savings from overlapping experiments.

## Measurement protocol

Use the existing public benchmark's `stateless_load` lane without allocation profiling
and `stateless_alloc` for a separate profiled execution. The accepted matrix is 10, 20
and 40 nodes crossed with 1024 and 65536 payload bytes. The fixture embeds the payload
in the first mapping, forwards it through subsequent outputs and ends with `core.end`.
The submitted event is empty. Increasing payload therefore changes definition, intermediate
data and result together. It cannot isolate input decoding or attribute a change to a
single layer. Larger graphs and independent input, output and topology variations in
the companion RFCs require new fixtures.

Record SHA, tree digest, build profile, features, machine, concurrency, offered rate,
limits, retention, tracing and audit configuration. Use identical seeds and alternate
baseline and candidate order across at least five independent pairs. Separate startup,
warm steady state, saturation and drain. Run long enough to cross several retention
windows or force capacity eviction in a controlled fixture. Report completed throughput,
rejections, timeouts, p50/p95/p99, CPU, allocated bytes, peak and post-drain memory,
plus each RFC's work counters. Keep payloads and execution IDs out of metric labels.

For each doubling report work(2n)/work(n) with raw counts. A ratio near four warrants
checking for a quadratic term. Confirm the branch and counter before attributing cause.
Compare one change at a time, then combine 02 and 03 to expose residual full traversals.
Use the [repository validation lanes](../../scripts/README.md) and the existing
[CQ-1 measurements](RFC-CQ-1-runtime-memory-ownership.md) as complementary evidence.
A microbenchmark alone cannot establish a public Host improvement.

## Current implementation record

The program ended on 2026-12-23. RFC 01 to 12 each have an implementation, or a measurement that led to
no change. RFC 11 still needs production depth telemetry before it can be reviewed again.

- [PERF-01](RFC-PERF-01-registered-start.md): registered graph start now moves the registration
  and document through the Host and Runtime paths; the measured latency does not change.
- [PERF-04](RFC-PERF-04-readiness.md): sparse frontier allocation and within-call `Any` branch
  reuse are implemented and covered by Core tests; persistent join counters were measured and not
  adopted.
- [PERF-05](RFC-PERF-05-trace-capture.md) is implemented; its record has the counters and tests.
- [PERF-06](RFC-PERF-06-timer-selection.md): due batches use bounded selection heaps over borrowed
  keys; measured against a full sort.
- [PERF-07](RFC-PERF-07-terminal-delivery.md): audited output reuse and retention indexes are
  implemented and measured by output size and by retention capacity.
- [PERF-09](RFC-PERF-09-kernel.md) is implemented with its benchmark and validation record.
- [PERF-10](RFC-PERF-10-dataframe.md) has Release measurements of the lookup strategies and of
  the whole execution, where schema validation takes less than 0.1 % of the time.
- [PERF-11](RFC-PERF-11-worker-queues.md) retains the existing queues because synthetic results
  do not show a consistent cross-runtime win; production depth and bridge measurements remain
  blocked by missing telemetry.
- [PERF-12](RFC-PERF-12-batch-pagination.md) retains numeric `OFFSET` semantics after the gap
  injection test; no query-plan comparison is eligible for the rejected public seek candidate.

- [PERF-02](RFC-PERF-02-transition-state.md): shared node outputs, status export, and touched-node
  synchronization are implemented and measured; the planner cache was not adopted.
- [PERF-14](RFC-PERF-14-planner-inputs.md): each reduction prepares its inputs once, and planners,
  node snapshots, and retry inputs share the event and the context; measured with large events.
- [PERF-17](RFC-PERF-17-durable-journal.md): PostgreSQL stores the changes of a transition
  instead of its complete view; measured for size, WAL, commits, and replay.
- [PERF-24](RFC-PERF-24-replay-memory.md): PostgreSQL replay decodes one row at a time; measured with
  small and large histories.
- [PERF-03](RFC-PERF-03-volatile-accounting.md) is implemented and measured.
- [PERF-08](RFC-PERF-08-cleanup.md): the root index was measured and not adopted.
- [PERF-13](RFC-PERF-13-timeline-facts.md): one pass reads the timeline facts; the projection of
  step 3 was not adopted.

## Release rule

Require exact output, errors, ordered effects, audit bytes, cancellation, limits and replay
where applicable. Require the proposed work counter to improve and the relevant latency,
throughput or memory benefit to exceed measured baseline variation. Report all failed runs
and fallback rates. If a gain disappears under realistic load or shifts cost to another
phase, retain the existing implementation. No RFC here authorizes changing public APIs,
persisted formats, security checks or durability guarantees.

## Findings outside the companion RFCs

### Membership lease lock convoy

The public Host lane stopped near 1,000 executions per second from four clients up, with worker
threads mostly idle. Two threads completed only 6 % more than one, and two separate processes
together completed about 50 % more than one process. Timing each segment of a node step isolated the
wait: with 16 clients a step took 1,360 µs instead of 175 µs, and nearly all of the increase was in
claiming (4.5 µs to 562 µs) and committing (27 µs to 590 µs).

Both paths check that the engine still holds its membership lease. The check reads a few fields, but
a Tokio mutex guarded the lease. That mutex is fair, so under contention each check waited for the
previous waiter to be woken and scheduled, and every execution in the process shared the queue. The
lease now sits behind a standard read-write lock whose access is limited to closures, so checks run
in parallel and no caller can hold the lock across an await.

Public Host `stateless_load`, saturated for 7 seconds, three alternating runs against commit
`6d1369fd2`:

| Workload | Clients | Throughput per second | p50 | p99 | CPU per execution |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 nodes, 1 KiB | 1 | 283 → 282 | 2.4 ms → 2.4 ms | 2.5 ms → 2.6 ms | 3.1 ms → 3.1 ms |
| 10 nodes, 1 KiB | 4 | 969 → 941 (−3 %) | 3.3 ms → 3.4 ms | 3.9 ms → 4.2 ms | 3.6 ms → 3.8 ms |
| 10 nodes, 1 KiB | 16 | 1,007 → 1,255 (+25 %) | 15.3 ms → 11.0 ms | 17.3 ms → 39.5 ms | 3.9 ms → 7.6 ms |
| 10 nodes, 1 KiB | 64 | 936 → 1,486 (+59 %) | 68.1 ms → 42.4 ms | 72.6 ms → 65.7 ms | 4.2 ms → 6.7 ms |
| 10 nodes, 1 KiB | 128 | 925 → 1,642 (+77 %) | 115 ms → 64 ms | 124 ms → 86 ms | 4.4 ms → 6.4 ms |
| 40 nodes, 64 KiB | 64 | 183 → 413 (+125 %) | 361 ms → 153 ms | 452 ms → 182 ms | 20.5 ms → 32.6 ms |

CPU per execution rises because steps now overlap, which suggests a further source of contention.
The p99 at 16 clients also rises. Neither cause is isolated.

### Requests failed above about 128 concurrent clients

With 256 clients about 65 % of the requests failed, and throughput fell from about 1,500 to 50 per
second. Two independent causes were confirmed.

**The gateway shared one gRPC connection.** The Connect JSON gateway forwarded every request to the
engine listener of the same process through one HTTP/2 connection, which allows 64 concurrent
streams. `TakeExecutionResult` keeps its stream until the execution ends, and `StartExecution` waits
up to 15 seconds for that result request to register. Once pending results used every stream, the
start requests that would complete them could not be sent. Raising only the stream limit removed the
collapse. The Host and the CLI local host now call the gRPC services directly, as the in-memory Host
already did, so the gateway has no stream limit of its own. `maxControlConnections` still bounds the
requests. The standalone `flektor-sdk-gateway` binary connects to a remote engine and keeps the
limit.

**A burst of new connections overflows the accept queue.** Each cold client opens two connections.
macOS caps the accept queue at 128 and refuses the excess within a few milliseconds. The SDK now
retries a refused connection up to six times over about 315 ms, because no byte of the request was
sent.

Public Host `stateless_load`, 10 nodes, 1 KiB, saturated for 5 seconds, mean of three alternating
runs against commit `68e99f3c4`:

| Clients | Throughput per second | Failed requests |
| ---: | ---: | ---: |
| 1 | 282 → 286 | 0 → 0 |
| 4 | 972 → 921 (−5 %) | 0 → 0 |
| 16 | 1,341 → 1,230 (noisy: 1,199 to 1,606 before) | 0 → 0 |
| 64 | 1,429 → 1,658 (+16 %) | 0 → 0 |
| 128 | 1,345 → 1,727 (+28 %) | 1.1 % → 0.06 % |
| 256 | 50 → 1,674 | 69 % → 0.1 % |
| 512 | 65 → 1,609 | 87 % → 0.5 % |

The remaining failures also come from the initial burst: macOS accepts the connection and then
resets it. The SDK reports them with an unknown outcome and does not retry, because the request may
have reached the Host.

### Four clients: no regression

Both tables above show a small loss with four clients (3 % and 5 %). Those runs always measured the
new version last. Nine more rounds with the order reversed gave 866 executions per second for commit
`6d1369fd2`, 887 for `68e99f3c4`, and 874 with the direct gateway, with a standard deviation of 35 to
47 per version. CPU per execution was 3.89 ms, 3.87 ms, and 3.76 ms. With 3, 5, and 6 clients the
current version completed 5 %, 3 %, and 2 % more than `6d1369fd2`. The loss was run order and noise.
Later comparisons should alternate which version runs first.
