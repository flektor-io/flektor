# RFC PERF-08: Stateless execution path

**Status:** WP1–WP6 implemented on 2026-11-23. WP3 adds notification-driven receives, delayed
in-memory scheduling, bounded start admission, and the `queue.capacity` runtime and HostOptions
contract (default 16,384; range 1,025–4,194,305). WP4 signals terminal results through the in-memory
store callback and retains polling only for stores without signals. WP5 memoizes definition and pin
digests by registry fingerprint. WP6 removes avoidable copies from reference materialization,
redaction, trace parsing, planner output, aggregation, and event emission. The benchmark fixture
links each mapping node to the next and to `core.end`; its workload revision is
`stateless-load-perf08-v2`. The final cumulative six-case load and DHAT records are in
[the macOS measurement session](../analysis/measurements/2026-11-23-perf-08-stateless-macos.md).
Compared with WP1, final cumulative p50 improved by 39.2–66.5%, throughput rose by 38.1–139.1%,
and peak RSS ranged from 82.3% lower to 27.2% higher. The runs remain overloaded and do not isolate
WPs 3–6. The validation record below includes the current local results and remaining blockers; CI
for the closing commit is pending. The compilation failures recorded below were from the 2026-11-18
Windows checkout and no longer reproduce in the current source: the focused benchmark test compiles
and passes on the current toolchain.

Validation attempts (2026-11-18):

```powershell
$env:CARGO_TARGET_DIR = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\perf08-windows-2026-11-18'
$env:PROTOC = 'C:\ProgramData\anaconda3\Library\bin\protoc.exe'
cargo test -p flektor-app-benchmarks --bin host_public_benchmark stateless_fixture --locked
```

The same command was attempted from the clean worktree at the commit above and from the shared
working tree. Neither invocation reached test execution. An initial run without `PROTOC` reproduced
Windows OS error 623; subsequent attempts used `libprotoc 33.5` at the owner's path. These are
historical attempts; the current macOS focused run passed on the clean measurement checkpoint.

`./scripts/check.sh docs` could not enter the suite because `scripts/internal/timing.sh` has CRLF
line endings in this Windows checkout (`\r: not found`). Its underlying checks passed when run
directly with the repository's local Python: `.tmp-tools/python3.exe
scripts/internal/check_doc_language.py` and `.tmp-tools/python3.exe
scripts/internal/check_doc_links.py` (2,450 links).

**Priority:** **P0**. It decides what the stateless Host guarantees about timeline, journal, and
replay before 1.0 freezes that behavior.

**Owners:** `engine/runtime` (volatile store, queue, scheduler, commit path, node run path),
`engine/application` (planner, validated-document cache), `engine/expressions` (environment),
`hosting` (embedded Host result delivery), `sdk/rust` (client), and `docs/features/09`, `15`, `16`.

**Source analyses:** [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
(SP-01 to SP-06, SP-08, SP-12) and [Memory usage review](../analysis/memory-usage-review.md)
(MEM-01, MEM-02, MEM-04 to MEM-10, MEM-12).

**Code baseline:** `1910b2b6` (2026-11-17). Recheck file and symbol names before editing.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) for the recording convention;
[PERF-02](RFC-PERF-02-durable-history-and-commit.md), which kept `before` views in the in-memory
store deliberately and is superseded for the stateless profile by WP2;
[CAP-00](RFC-CAP-00-resource-limits-and-backlog-policy.md) for the timeline cap and the queue
policy; [EVO-00](RFC-EVO-00-execution-pins-and-engine-upgrades.md) for the pin digest that WP5
memoizes; [AUD-00](RFC-AUD-00-stateless-execution-audit.md) for what replaces the retained history;
[PERF-09](RFC-PERF-09-persisted-payload-ownership.md) for the persisted-type changes this RFC avoids.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md), features 09, 15, and 24,
and both source analyses. Canonical hashing, replay, and persisted state are
compatibility-sensitive; this RFC keeps every digest and serialized byte identical. Never hold a
synchronous lock across `.await`. Flektor 1.0 is unpublished: behavior that changes here changes in
place, with no compatibility mode for the old stateless store.

## Owner decisions

- A stateless Host retains only the current view of an execution and returns its trace with the
  result. Per-transition history is not retained.
- Because of that, on a stateless Host the journal read, the replay export, and reset to a point
  are unavailable and return a stable error. Durable Hosts keep them.

## Summary

The default SDK Host is composed from `VolatileExecutionStore`, `VolatileJobQueue`, and
`InMemoryScheduler`, which were built as test fixtures. Every commit clones the whole execution
view about seven times, five of them under two process-wide mutexes, and stores a `before` and an
`after` view per transition until the execution is purged. Each execution's result is found by a
10 ms poll that clones the view under the same lock, and each node hop can wait for a 10 ms worker
poll of an empty queue. Every delivery re-canonicalizes and hashes the whole workflow document and
every operator descriptor. The planner restore and input resolution copy every node output again.
The queue holds 1,024 jobs and then fails.

Measured on one sequential caller: 15.1 ms for a single `core.end` node through the public SDK, and
43.9 ms for a 32-node chain at the runtime level. These are latencies, not capacity; no concurrent
measurement exists. This RFC replaces the fixture-grade pieces with a stateless profile built for
sustained load and removes avoidable copies from the node run path, without changing any result,
digest, or durable format.

## Evidence from the analyses

- Commit path: `commit_with_lane` and `commit_delta` in
  [`engine/runtime/src/engine/commit.rs`](../../engine/runtime/src/engine/commit.rs) and
  [`engine/runtime/src/local/volatile/execution/journal.rs`](../../engine/runtime/src/local/volatile/execution/journal.rs);
  `views` and `events` are two `Mutex` fields shared by every execution.
- Result delivery: `TerminalResultMonitor::run`
  ([`hosting/src/embedded_host/terminal_monitor.rs`](../../hosting/src/embedded_host/terminal_monitor.rs))
  with `TERMINAL_RESULT_POLL_INTERVAL = 10 ms`.
- Queue: `VolatileJobQueue::receive_batch` returns immediately and the worker sleeps
  `idleReceiveWaitMs` (10 ms); `push` fails at capacity 1,024 and `enqueue_after` ignores its delay
  ([`engine/runtime/src/local/volatile/job_queue.rs`](../../engine/runtime/src/local/volatile/job_queue.rs)).
- Hashing: `validate_execution_pins` and `ValidatedDocumentCache::get_or_validate` recompute the
  definition hash on every call.
- Copies: `node_outputs()`, `new_planner_for_view`, `restore_with_variables`,
  `referenced_values`, and `materialize_view_outputs_for_references` clone payload data.
- Measurements: the 2026-11-16 runs recorded in the stateless runtime review.

Not established: throughput under concurrency, whether the store locks are the first bottleneck,
view size for a realistic workflow, and node retry behavior on a stateless Host. WP1 measures the
first three before any other work package changes behavior.

## Goals and non-goals

Goals:

- Per-execution work does not serialize behind process-wide locks.
- Memory per in-flight execution is proportional to its current view, not to its history.
- A trivial workflow completes without any fixed polling delay.
- Per-activation CPU and allocation are linear in the data the node actually uses.
- A burst above the queue's capacity produces backpressure, not failed transitions.

Non-goals:

- Changing durable stores, their formats, or the PostgreSQL commit path.
- Changing `ExecutionView`'s serialized form or field types ([PERF-09](RFC-PERF-09-persisted-payload-ownership.md)).
- Audit of node activity ([AUD-00](RFC-AUD-00-stateless-execution-audit.md)).
- Concurrency defaults and dependency limits ([CONC-01](RFC-CONC-01-concurrency-limits-and-signals.md)).

## Decided exclusions

- **No replacement of `serde_json::Map`** or of canonical JSON ordering.
- **No persisted-event delta format.** That belongs to the durable path and was rejected in PERF-02.
- **No second code path for the old store.** The fixture store remains for unit tests under
  `testing`; the stateless profile uses the new one.
- **No change to per-execution lane serialization.** It is what makes a move-based commit safe.

## Decided design

### WP1. Concurrent baseline

Add a lane to the benchmark binaries, recorded under the PERF-00 convention, that drives one
managed Host through the public SDK with N concurrent callers and a fixed rate, for 10-, 20-, and
40-node workflows with 1 KiB and 64 KiB node outputs. It records throughput, p50, p95, p99, process
CPU time, and RSS at start, peak, and two seconds after load stops, and it does not wait by polling
the store. Also record allocation counts for one execution with completion signaled by notification
(`alloc-profile`). Every later work package cites a before and after pair from this lane.

### WP2. Stateless execution store

Add a stateless implementation of `ExecutionStore` for the in-memory profile:

- State is a 64-shard map from execution to one entry holding the current view. A fenced node
  commit locks its execution's claim shard and view entry; ordinary commits do not take a
  process-wide views or claims lock. Control-receipt transactions also take their receipt index
  lock. Auxiliary maps (claims, receipts, deliveries, flow-control releases, restart links) are
  indexed by execution so purge visits only that execution's records.
- A commit takes the entry's view out, applies the delta with `materialize_owned`, and stores the
  new view. It does not clone the old view or compute a `before` snapshot. One clone of the
  materialized view remains because `TransitionCommit` returns an owned `ExecutionView` while the
  store must retain its own copy. Changing that internal port contract would affect PostgreSQL and
  remote stores, so it stays outside WP2 unless measurements justify that broader change.
- No per-transition event is retained. The store keeps the trace inputs the result needs and the
  current view only. `before` is not computed.
- Reading a view returns a clone, as the port requires; internal callers that only inspect use
  `inspect_view`, which already exists.

Operations that need history return a stable `HISTORY_NOT_RETAINED` error on a stateless Host:
journal and timeline-by-sequence reads, replay export, reset to a point, and restart-from-boundary.
`GetExecutionTrace`, status, result, signal, and pause and cancel are unaffected. State this in
features 09, 15, and 16 and in the capability matrix.

### WP3. Queue and scheduler

Replace `VolatileJobQueue` in the stateless profile with a bounded queue that notifies waiting
consumers when a job is pushed, so `receive_batch` waits until work exists or the receive wait
elapses and no longer sleeps a fixed interval after an empty poll. `enqueue_after` schedules
through the in-memory scheduler and honors its delay. A full queue applies backpressure: admission
of new starts waits up to a bounded time and then returns a retryable `HOST_QUEUE_FULL`; a
transition of a running execution waits for capacity and is never failed because of fullness.
`queue.capacity` is a startup-only registry key with range 1,025–4,194,305 and default 16,384; the
HostOptions envelope exposes the same setting. The cross-field validator requires capacity to be
greater than `worker.concurrency` times the largest supported fan-out of 1,024 jobs.

### WP4. Result delivery by notification

Complete the result reservation from the commit that makes the execution terminal, using the
orchestrator's existing terminal callback, and remove the per-execution polling task from the
stateless path. Keep polling only for stores that cannot signal (remote `ExecutionStore`). The SDK
keeps one long-poll per `run`. Purge after the result is built, as today.

### WP5. Memoized digests and pins

Compute the definition digest, the validated-document cache key, and the expected pin set once per
`(registration digest, operator-registry fingerprint)` and reuse them for every delivery of that
workflow. `validate_execution_pins` compares the stored pins with the memoized expected set and
recomputes only when the registry fingerprint changes. Digests must be byte-identical to the
current output; add a test that compares memoized and recomputed values for every fixture workflow.
Coordinate with EVO-00, which changes the operator digest formula: memoize its result, not the old
one.

### WP6. Remove avoidable copies from the node run path

Each item is behavior-preserving and covered by a differential test against the previous output:

1. `materialize_view_outputs_for_references` returns the input view, or a `Cow`, when no output is a
   blob reference.
2. The claim reuses the view loaded for delivery when its revision matches, keeping fencing checks.
3. The planner borrows the claimed view for the activation instead of projecting `node_outputs()`,
   the variables twice, the event, and the context; it needs outputs only for nodes the compiled
   input plan references.
4. The expression environment looks outputs up by reference instead of taking a pre-built map.
5. `for_each` computes its aggregate by borrowing `results` and moves `failed` into the output.
6. Redaction returns the input unchanged when the plan has no rules or nothing matched, and compares
   keys without allocating a lowercase copy.
7. The Rust client keeps the trace it parsed in `call_result` instead of parsing it again.
8. `emit_event` receives the definition from callers that already hold the view instead of loading
   the view to find it.

## Examples

These examples describe the implemented stateless behavior.

The commit path before and after WP2, in pseudocode:

```rust,ignore
// Before: five clones under two process-wide mutexes
let before = views.get(&execution).cloned()?;
let view = delta.materialize(&before)?;          // clones `before` again
views.insert(execution, view.clone());
events.push(Event { before: Some(Arc::new(before.clone())), after: Arc::new(view.clone()), .. });

// After: no before-view clone, one execution entry plus its claim shard, no retained history
let mut entry = entries.lock(&execution)?;
let view = delta.materialize_owned(entry.take_view())?;
entry.put_view(view.clone()); // TransitionCommit owns its returned view
```

What a stateless Host answers after WP2:

| Operation | Stateless Host | Durable Host |
| --- | --- | --- |
| Start, result, status, signal, pause, cancel | Works | Works |
| `GetExecutionTrace` | Works while retained and in the result | Works |
| Timeline page by sequence | `HISTORY_NOT_RETAINED` | Works |
| `ExportReplay`, `ResetToPoint`, `RestartAsNew` from a boundary | `HISTORY_NOT_RETAINED` | Works |

```json
{
  "scope": "engine",
  "code": "HISTORY_NOT_RETAINED",
  "category": "unavailable",
  "retryable": false,
  "details": { "operation": "ExportReplay", "profile": "stateless" }
}
```

A burst against the bounded queue (WP3). Running executions continue; only the new start waits and
then fails with a retryable error:

```json
{
  "scope": "engine",
  "code": "HOST_QUEUE_FULL",
  "category": "unavailable",
  "retryable": true,
  "details": { "queueDepth": 16384, "capacity": 16384, "waitedMs": 250 }
}
```

The measurement lane (WP1), configured by environment like the existing benchmark lanes:

```sh
FLEKTOR_BENCH_LANE=stateless_load FLEKTOR_BENCH_NODES=20 FLEKTOR_BENCH_PAYLOAD_BYTES=1024 \
FLEKTOR_BENCH_CLIENTS=256 FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
  cargo run -p flektor-app-benchmarks --release --bin host_public_benchmark -- --output load.json
```

The Windows baseline uses a dedicated target directory. Run this loop in Git Bash; it performs the
six combinations `(FLEKTOR_BENCH_NODES, FLEKTOR_BENCH_PAYLOAD_BYTES) = (10,1024), (10,65536),
(20,1024), (20,65536), (40,1024), (40,65536)`:

```sh
for nodes in 10 20 40; do
  for payload in 1024 65536; do
    CARGO_TARGET_DIR=target/perf08 FLEKTOR_BENCH_LANE=stateless_load \
    FLEKTOR_BENCH_NODES="$nodes" FLEKTOR_BENCH_PAYLOAD_BYTES="$payload" \
    FLEKTOR_BENCH_CLIENTS=256 FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
      cargo run -p flektor-app-benchmarks --release --bin host_public_benchmark \
      -- --output "target/profiling/perf08/n${nodes}-p${payload}.json"
  done
done
```

Record one notification-completed allocation profile after the timing runs:

```sh
CARGO_TARGET_DIR=target/perf08 FLEKTOR_BENCH_LANE=stateless_alloc \
FLEKTOR_BENCH_NODES=20 FLEKTOR_BENCH_PAYLOAD_BYTES=1024 FLEKTOR_BENCH_CLIENTS=256 \
FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
FLEKTOR_DHAT_OUTPUT=target/profiling/perf08/stateless-alloc.json \
  cargo run -p flektor-app-benchmarks --release --features alloc-profile \
  --bin host_public_benchmark -- --output target/profiling/perf08/stateless-alloc-result.json
```

## Validation

Local validation (2026-11-23–24):

- Pass: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh docs` and `git diff --check`.
- Pass: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh api`, `generated`, and
  `sdk-features`. The SDK feature matrix passed every profile; authoring and graph authoring parity
  each ran one passing test.
- Pass: `cargo test -p flektor-runtime --lib hook_terminal_events_map_each_terminal_status --locked`
  (1 passed).
- Pass: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh plan`; the plan requires the
  full suite because this change updates the public API snapshot and versioned contract.
- Partial: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh contracts` validated the
  contract bundle and generated hashes, passed 31 script tests and 11 Rust documentation tests, and
  compiled all Rust targets in release mode. It then stopped because
  `sdk/typescript/packages/authoring/src/harness.ts` is 521 lines against the 300-line limit.
- Fail: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh` stops in architecture checks
  on repository findings outside this RFC, including stale inventories, inline workspace imports,
  clock calls, and real-sleep rules. The benchmark `println!` flagged there is unchanged from the
  baseline. `FLEKTOR_STABLE_PART=tests PATH=/Users/dylanbarbona/.local/bin:$PATH
  ./scripts/check.sh` reaches workspace compilation but stops in the unchanged SQL connector with
  four missing `OperatorDescriptor::resolved_effect` methods; zero workspace tests run.
- Fail: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh dependencies` reports the
  locked `chrono` advisory `RUSTSEC-2026-0543` and Wasmtime advisory `RUSTSEC-2026-0573`.
- Fail: `PATH=/Users/dylanbarbona/.local/bin:$PATH ./scripts/check.sh msrv` stops on the same SQL
  connector compile errors; the installed-SDK consumer fixture also has three `ExecutionStatus`
  versus `&str` mismatches.
- Fail: TypeScript package typecheck reports errors in client, core, and authoring sources. The
  focused `runtime-api.test.ts` command ran 19 tests (17 passed, 2 failed: terminal-status
  normalization and an RPC `INTERNAL` response).
- CI validation for the closing commit remains pending. Protobuf sources are unchanged, so
  `proto-breaking` was not run; the local Buf version is also 1.72 rather than the pinned 1.73.

- Store conformance: the existing `ExecutionStore` conformance suite runs against the new store;
  transitions, fencing, idempotency, claims, receipts, and purge behave as before for every
  operation except the history operations in WP2.
- Concurrency: a test with many executions committing in parallel asserts no cross-execution
  blocking beyond the per-execution lane, and a Loom model of the entry lock and purge race joins
  the existing shared models.
- Queue: capacity, backpressure, honored delay, and notification wakeup tests, including cancel
  during wait.
- Result delivery: completion without polling, cancellation, a result requested after completion,
  and purge-after-result ordering.
- Digest memoization: memoized and recomputed digests are equal for all fixtures; a registry change
  invalidates the memo.
- Differential tests for every WP6 item: identical results, traces, journals on durable Hosts,
  canonical bytes, and digests.
- WP1 before, WP2 after, and a final cumulative WP2–WP6 snapshot are recorded under the measurement
  convention. Separate after snapshots for WP3–WP6 were not captured, so the final performance
  changes cannot be attributed to individual work packages. The Windows WP1 attempt is blocked at
  compilation as recorded above; the macOS baseline and final snapshots are available.
- Run `./scripts/check.sh affected` for the owning packages, then `contracts`, `generated`, `api`,
  `docs`, and the full suite. Require non-zero test counts through `flektor-host-api`.

## Compatibility and performance impact

Changes behavior of the stateless profile (history operations unavailable, a new error code, a new
limits key), the capability matrix, and the feature guides. No serialized format, digest, protobuf
message, or durable behavior changes. Expected effects, to be confirmed by WP1: removal of the
10 ms fixed delays from single-node latency, throughput that scales with cores instead of
saturating on two mutexes, and resident memory per in-flight execution that no longer grows with
transitions. No effect is claimed before measurement.

## Risks and mitigations

- **A consumer relied on in-memory history.** Conformance tests that read `event.before` or the
  timeline of a stateless Host move to the durable store or the trace; the unavailable operations
  fail loudly rather than returning partial data.
- **A move-based commit loses state on a failed delta.** The entry keeps the previous view until the
  new one is installed, and a failed materialization puts it back; test the failure path.
- **Notification misses a completion.** The reservation is registered before start, and a completed
  execution answers immediately; test the race.
- **Memoized pins go stale.** The memo is keyed by the registry fingerprint and invalidated with it.

## Rollback

Each work package is independent. Before publication, revert a package or fall back to the
fixture store under `testing`. Nothing durable needs conversion.

## References

- [Stateless runtime performance and memory review](../analysis/stateless-runtime-performance-and-memory.md)
- [Memory usage review](../analysis/memory-usage-review.md)
- [Algorithmic performance review](../analysis/algorithmic-performance.md)
- [PERF-02: durable history and commit](RFC-PERF-02-durable-history-and-commit.md)
- [Feature 09: determinism, replay and durability](../features/09-deterministic-replay-and-durable-execution.md)
- [Feature 15: persistence and storage](../features/15-persistence-and-storage.md)
