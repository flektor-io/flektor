# Benchmark lanes

Rust benchmark binaries live in `benches/`. TypeScript SDK lanes live in `typescript/`.

## Record a reproducible measurement

Record the commit and worktree state, toolchain, target, features, profile, machine, exact command,
and workload digest. For a before-and-after comparison, use clean commits, the same release build
settings, the same machine, and the same workload. Record each phase, sample sizes, latency
percentiles, allocations or throughput as applicable, and the observed limits. Label a result from
an uncommitted candidate as candidate-only. Keep raw reports under `target/profiling/` and do not
compare timings from allocation-instrumented runs with uninstrumented runs.

The MATH-00 decimal lanes are opt-in with `--no-default-features --features decimal` on
`decimal_benchmark`. They report formula compilation, planned evaluation on fast and wide values,
and the existing `$math` evaluator on a shared formula. The `alloc-profile` feature supports a
separate DHAT run of either decimal evaluation lane.

## PERF-10 decision workload

The Rust B39/B40 lanes are `decision_load` and `decision_load_compact`. They generate the same
decision-shaped workload using a fixed seed, response size, node count, and revision. The report
contains both the serialized graph `digest` and a cross-SDK `workloadDigest` derived from those
shared inputs. The default is 120 nodes, 50 KiB responses, 50 executions/s, a bounded 100-client
pool, 60 seconds of warmup, and 600 seconds of steady load. A short local smoke is:

```sh
FLEKTOR_BENCH_LANE=decision_load FLEKTOR_BENCH_NODES=40 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 \
FLEKTOR_BENCH_CLIENTS=50 FLEKTOR_BENCH_WARMUP=0 \
FLEKTOR_BENCH_SECONDS=2 FLEKTOR_BENCH_VCPUS=1 \
cargo run --release --locked -p flektor-app-benchmarks \
  --features decision-workflow --bin decision_workflow_benchmark -- \
  --output target/profiling/perf10-rust-smoke.json
```

To measure the workflow circuit-breaker overhead, run the same B39 cell with
`FLEKTOR_BENCH_WORKFLOW_CIRCUIT_BREAKER=false` and then `true`. Both comparison variants declare
the same `finish` response node; the enabled variant also adds an empty
`workflow.policies.circuitBreaker` policy and uses the managed in-memory store. The report records
`workflowCircuitBreaker`, `workflowCircuitBreakerBenchmark`, and the definition digest. This
isolates runtime admission and recording overhead. It does not measure Redis network latency.

LANG-02's B39 comparison uses the same cell with `FLEKTOR_BENCH_WORKFLOW_ROUTER=false` and then
`true`. The routed cell registers two identical child versions and a parent that selects between
`1.0.0` and `2.0.0` with `$weightedPick` on the event seed, then returns the selected child's HTTP
response. `workflowRouter` and the parent definition digest identify the routed report; node count,
response size, rate, client pool, warmup, and measurement duration stay fixed for the pair. The
routed output carries the child execution reference so the benchmark can read the child's trace
after `run` returns; that trace read is post-processing and is excluded from end-to-end latency. A
short comparison smoke is:

```sh
FLEKTOR_BENCH_LANE=decision_load FLEKTOR_BENCH_NODES=40 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 \
FLEKTOR_BENCH_CLIENTS=50 FLEKTOR_BENCH_WARMUP=0 \
FLEKTOR_BENCH_SECONDS=2 FLEKTOR_BENCH_VCPUS=1 \
FLEKTOR_BENCH_WORKFLOW_ROUTER=true \
cargo run --release --locked -p flektor-app-benchmarks \
  --features decision-workflow --bin decision_workflow_benchmark -- \
  --output target/profiling/lang02-b39-router-smoke.json
```

Set `FLEKTOR_BENCH_LANE=decision_load_compact` for B40. Set `FLEKTOR_BENCH_CLIENTS` to a bounded
value between the offered rate and 512. Each rate tick offers one execution; the pool admits at most
that many in-flight calls. Ticks that reach a full pool are counted as rejected instead of building
an unbounded queue. The report includes offered, admitted, rejected, and completed counts, the
admission-window and drain durations, and the observed offer rate. End-to-end latency starts at
admission; the external component is the server-reported delay on the trace's HTTP critical path.
`FLEKTOR.DATA:VALIDATE` checks the decision event score, while each HTTP response's decoded score
is read from the terminal output and checked by the benchmark harness. The separate DHAT lane
profiles exactly one execution:

```sh
FLEKTOR_BENCH_LANE=decision_load_alloc \
FLEKTOR_DHAT_OUTPUT=target/profiling/perf10-decision-load.dhat \
cargo run --release --locked -p flektor-app-benchmarks \
  --features decision-workflow,alloc-profile --bin decision_workflow_benchmark -- \
  --output target/profiling/perf10-decision-load-alloc.json
```

The Linux cgroup-v2 runner builds the release image and records its image digest, CPU and memory
limits, kernel, cgroup CPU usage and throttling counters, and peak cgroup memory observed during the
measurement window. Its default is the reduced 2-vCPU smoke cell. Set
`FLEKTOR_BENCH_ARCH` to `x86_64` or `aarch64` to select the target runner; set the node, response,
rate, lane, warmup, and duration variables above to select another cell:

```sh
FLEKTOR_BENCH_ARCH=x86_64 ./apps/benchmarks/scripts/run-perf10-container.sh
```

B39 and B40 start the fault fixture in a separate child process. Use `fixtureProcess.cpuMillis`
to distinguish fixture CPU from the parent process, which includes both the managed Host and
the generator. The cgroup still accounts for both processes. B39, B40, and B41 report
successful-only latency and overhead alongside the original percentiles, all in nanoseconds.
Each measurement reports missing traces, missing external delays, incomplete critical paths,
and the cost of client post-processing. A measured offer rate more than 1% below the target
sets `generatorRateLimited`. The sustained-gate checker also treats a client-pool rejection ratio
of at least 1% as generator-limited, because those scheduled starts never reach the Host. The
measurement records parent-process RSS at 30-second intervals
and successful completions in each third of the admission window. Completions during drain are
excluded from those thirds. Its jemalloc build uses the same dynamically loadable TLS setting as
the Linux service profile. Run `python3 apps/benchmarks/scripts/check-sustained.py <report.json>`
to evaluate the 10% RSS range and 5% first-to-last-third throughput criteria for a window of at least
1,800 seconds. Without the PERF-15 `memory-diagnostics` feature, these measurements do not attribute
memory to individual runtime stores.
The sustained-gate checker has focused boundary tests; run them with
`python3 -m unittest discover -s apps/benchmarks/scripts -p 'test_check_sustained.py'`.

For the PERF-10 WP8 diagnostic sweeps, `FLEKTOR_BENCH_WORKER_CONCURRENCY` (1–4,096) sets the Host's
`worker.concurrency`, and `FLEKTOR_BENCH_RETAINED_PAYLOAD_BYTES` sets `limits.retainedPayloadBytes`.
Because the Host requires `queue.capacity` to exceed `worker.concurrency` times 1,024 jobs per
transition, the harness also sets `queue.capacity` to the larger of that minimum and the 16,384
default when it sets the concurrency. The runner forwards each variable only when it is set, so
unset variables keep the managed Host defaults. The JSON report records the configured values under `host.configured` and the values the
Host reports in its status under `host.effective`.

B39 sends every HTTP call to the fault server, a single origin, so the HTTP provider's per-origin
defaults (16 concurrent requests and a 10-ms minimum spacing between request starts, about 100
requests per second) apply to all calls together. For PERF-12 WP8 diagnostics,
`FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY` (1–256) and `FLEKTOR_BENCH_HTTP_DESTINATION_RPS` (0
disables spacing) override them by writing the connector profile's `flektor-http` provider settings
(profile contract `1.1.0`), which the Host applies to the HTTP provider it builds; the report
records the values under `host.httpDestination`, and the container runner forwards them when set.

PERF-21 stress suite (local only, never in CI or the full check). The B39 lane accepts any
`FLEKTOR_BENCH_RATE` from 1 to 256 and three settings that default to off:
`FLEKTOR_BENCH_RATE_SCHEDULE` (`seconds:rate` phases, for example `120:25,60:125,300:25`, at most 16
phases and 7,200 seconds; `FLEKTOR_BENCH_CLIENTS` must cover the peak rate), the fault server ratios
`FLEKTOR_BENCH_FAULT_ERROR_RATIO` and `FLEKTOR_BENCH_FAULT_SLOW_RATIO` (0–1, together at most 1; errors
are HTTP 500, slow responses wait `FLEKTOR_BENCH_FAULT_SLOW_MS`, default 2,000), and
`FLEKTOR_BENCH_STORE` (`volatile`, or `postgres` with the `postgres-state` feature and
`FLEKTOR_BENCH_POSTGRES_URL`, which composes a durable Host). `postgres` also honours
`FLEKTOR_BENCH_RESTART_AT_SECONDS` (stop admitting at that second, drain, close, rebuild the Host on the
same store, and report `restart`) and the diagnostic `FLEKTOR_BENCH_FLOW_STATE=memory` (tenant
flow-control state in memory, everything else on PostgreSQL; not a supported composition). A scheduled run adds `rateSchedule` and a
ten-second `timeSeries` to the measurement; every run reports `terminalAccounting` (admitted
executions with exactly one, no, or several terminal samples) and `externalCalls` (requests the
fault server served against the HTTP nodes per execution). The container runner takes
`FLEKTOR_BENCH_IMAGE_TAG` (so a campaign keeps its own image), `FLEKTOR_BENCH_SKIP_BUILD=1`, and
`FLEKTOR_BENCH_BUILD_ONLY=1`. `scripts/run_stress.py` runs the profiles (ramp, soak, spike, faults, and the
`durable` and `faults-durable` profiles, for which it starts a `postgres:16` container and resets its
schema before every step) and writes
`summary.json` and `summary.md` under the output directory:

```sh
python3 apps/benchmarks/scripts/run_stress.py run --output target/stress/<name> \
  --image-tag flektor-perf10:stress-<sha> --rounds 2
python3 apps/benchmarks/scripts/run_stress.py compare <baseline/summary.json> <candidate/summary.json>
```

B39 sends every call to one origin, so the HTTP provider's per-origin defaults (16 concurrent requests,
about 100 requests per second) cap throughput before the engine does: in the first campaign attempt
40 nodes broke at 15/s and 120 nodes at 5/s with `DEPENDENCY_SATURATED`. The suite therefore sets
`FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64` and `FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0`, as the
PERF-12 CPU guard does, so a breaking point reflects the Host and not that provider default.

The suite also uses the qualified PERF-12 cell: the `alloc-jemalloc` build and two client threads, so
the baseline matches the Linux service allocator. A first attempt with the system allocator and one
client thread sustained only 5/s at 120 nodes, against 10/s in the PERF-12 guard.

The maximum sustainable rate of a ramp is the highest step where successes per second reach 95% of
the offered rate, successful engine overhead p99 is below 200 ms, there are no Host errors, client
rejections are below 1%, and the container is throttled in at most 5% of periods. The ramp stops
one step after the first step that breaks. The driver stops when less than 50 GiB is free. The
comparison exits 1 when a profile's maximum is more than one step lower, its CPU per success exceeds
the baseline mean plus the spread between baseline rounds, a soak or fault check fails, or a spike
recovers more slowly. Its focused tests need no container:
`python3 -m unittest discover -s apps/benchmarks/scripts -p 'test_run_stress.py'`.

PERF-12 WP11's CPU regression guard uses the qualified aarch64 Linux 4-vCPU B39 cell: 120 nodes,
10-KiB responses, 10/s, 20 clients, two dedicated client threads, and jemalloc. It subtracts
`bench-client` thread CPU from parent-process CPU and compares the remaining Host-runtime upper
bound with the 0.1958 CPU-s/success baseline, allowing 20% run variation. The guard rejects a
different cell, client errors, rejected requests, or a generator shortfall. Run it with:

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 \
FLEKTOR_BENCH_NODES=120 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=10 FLEKTOR_BENCH_CLIENTS=20 \
FLEKTOR_BENCH_CLIENT_THREADS=2 FLEKTOR_BENCH_WARMUP=30 \
FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 \
FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 \
FLEKTOR_BENCH_SECONDS=180 FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc \
FLEKTOR_BENCH_PERF12_CPU_GUARD=1 \
./apps/benchmarks/scripts/run-perf10-container.sh
```

The baseline is a Docker Desktop LinuxKit diagnostic and the guard currently covers aarch64 only;
it is not a release-capacity or cross-architecture claim. Focused guard tests run with
`python3 -m unittest discover -s scripts/tests -p 'test_perf12_cpu_guard.py'`.

For the PERF-12 WP9 allocator comparison, the `alloc-jemalloc` feature installs jemalloc
(`tikv-jemallocator`) as the benchmark binary's global allocator on Linux; other targets keep the
system allocator. The report records the active allocator under `allocator`. It cannot be combined
with `alloc-count` or `alloc-profile`. The container runner builds the features named in
`FLEKTOR_BENCH_FEATURES` (default `decision-workflow`), for example
`FLEKTOR_BENCH_FEATURES=decision-workflow,alloc-jemalloc`.

PERF-10 WP10's compact 50-node reference sweep runs at 10, 25, then 50 offers/s under a 4-vCPU /
8-GiB cgroup limit, first with the system allocator and then with jemalloc. It stops each allocator
sweep when successful-engine-overhead p99 exceeds 200 ms or the load generator misses its target,
and keeps each full JSON report in `target/profiling/perf10-wp10/`:

```sh
./apps/benchmarks/scripts/run-perf10-wp10.sh
```

The runner uses the standard 60-second warmup and 600-second steady-state window. Set
`FLEKTOR_BENCH_WP10_OUTPUT_DIR` to change the raw-report directory; the `FLEKTOR_BENCH_WP10_WARMUP`
and `FLEKTOR_BENCH_WP10_SECONDS` variables can shorten local smoke runs.

### PERF-15 WP8 sustained memory attribution

Build the B39 binary with the narrow `memory-diagnostics` feature to include per-structure counts
in `process.memoryStructureSamples` every 30 seconds. The optional `jemalloc-stats` feature also
records allocator allocated, active, resident, mapped, and retained bytes in those samples. It
does not affect ordinary `alloc-jemalloc` campaigns. These features do not enable SDK `testing` or
its transition-history journal. Run the 120-node, 10-KiB, 25/s cell for at least 1,800 seconds in a
4-vCPU, 8-GiB Linux cgroup-v2 container:

```sh
docker build --platform linux/arm64 \
  --build-arg FLEKTOR_BENCH_FEATURES=decision-workflow,memory-diagnostics,jemalloc-stats \
  -f apps/benchmarks/Dockerfile.perf10 -t flektor-perf15-wp8 .
mkdir -p target/profiling/perf15-wp8
docker run --rm --platform linux/arm64 --cpus 4 --memory 8g \
  --mount "type=bind,src=$PWD/target/profiling/perf15-wp8,dst=/results" \
  --env FLEKTOR_BENCH_LANE=decision_load \
  --env FLEKTOR_BENCH_NODES=120 \
  --env FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
  --env FLEKTOR_BENCH_RATE=25 \
  --env FLEKTOR_BENCH_CLIENTS=25 \
  --env FLEKTOR_BENCH_HTTP_DESTINATION_CONCURRENCY=64 \
  --env FLEKTOR_BENCH_HTTP_DESTINATION_RPS=0 \
  --env FLEKTOR_BENCH_WARMUP=60 \
  --env FLEKTOR_BENCH_SECONDS=1800 \
  --env FLEKTOR_BENCH_VCPUS=4 \
  flektor-perf15-wp8 --output /results/perf15-wp8-1800s.json
```

Keep the RSS plateau and first-to-last-third success-throughput gates; a run used for the SDK-05
pre-release gate must also keep the generator-rate check passing. A short local smoke does not
replace the cgroup-v2 sustained run.

## SDK-05 PERF-08 service lanes

`Dockerfile.sdk05-perf08` builds the public Host benchmark with jemalloc and a separate DHAT binary
for a Linux cgroup-v2 environment. The root `.dockerignore` excludes Git history, local build
outputs, and JavaScript dependencies from the build context. Build the image and run the six
10/20/40-node by 1/64-KiB cells with 4 vCPUs and 8 GiB:

```sh
docker build --platform linux/arm64 -f apps/benchmarks/Dockerfile.sdk05-perf08 \
  -t flektor-sdk05-perf08 .
mkdir -p target/profiling/sdk05-perf08
for nodes in 10 20 40; do
  for bytes in 1024 65536; do
    docker run --rm --platform linux/arm64 --cpus 4 --memory 8g \
      --mount "type=bind,src=$PWD/target/profiling/sdk05-perf08,dst=/results" \
      --env FLEKTOR_BENCH_LANE=stateless_load \
      --env FLEKTOR_BENCH_NODES="$nodes" \
      --env FLEKTOR_BENCH_PAYLOAD_BYTES="$bytes" \
      flektor-sdk05-perf08 \
      --output "/results/perf08-${nodes}n-${bytes}b.json"
  done
done
```

The benchmark defaults to 500 offers/s, 256 clients, and 60 seconds. Run the DHAT binary separately
with `--entrypoint /usr/local/bin/host_public_benchmark_dhat` and
`FLEKTOR_BENCH_LANE=stateless_alloc`; do not use its allocation-instrumented timings as a load
measurement. Record the image digest, runtime target, profile, allocator, cell parameters, and raw
JSON checksums with any results.

The PERF-08 `host_public_benchmark` also selects jemalloc on Linux when built with
`alloc-jemalloc` and records the selection in its stateless load report. Run its DHAT
`alloc-profile` lane separately; that profiler installs its own global allocator.

When `decision_load` is built with `stage-metrics`, its report adds
`measurements[0].stagesPerExecution`: the runtime's campaign counters accumulated over the
steady-state window divided by completed executions. Under concurrent load the counters include
activations of executions still in flight at the window's edges, so the values approximate the cost
per execution.

The `decision_stages` lane serves PERF-12 WP1 stage attribution. It runs the full B39 graph
sequentially, one execution at a time, and reports end-to-end time, process CPU per execution, and
the runtime's campaign stage counters averaged per execution. Stage timers measure nested and
overlapping intervals (nodes in one layer run concurrently), so they attribute time between stages
of the same kind rather than adding up to the end-to-end time. It needs the `stage-metrics`
feature, which enables the runtime's campaign counters without the SDK `testing` feature. The
`campaign-metrics` feature adds `testing` for `activation_cost_benchmark`; with `testing`, the
volatile store records every transition with full before and after views, which adds CPU and
unbounded memory to B39 runs. Set the external latency to 1 ms to isolate engine work:

```sh
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 \
FLEKTOR_BENCH_STAGE_SAMPLES=50 FLEKTOR_BENCH_STAGE_WARMUP=5 \
cargo run --release --locked -p flektor-app-benchmarks \
  --features decision-workflow,stage-metrics --bin decision_workflow_benchmark -- \
  --output target/profiling/perf12-stages-120n.json
```

Set `FLEKTOR_BENCH_EVENT_PADDING_BYTES` to add records of about that many bytes to the start event.
No node reads them, so they show what the engine pays to carry a large event. The default is 0. The
event limit of 10,000 array items allows about 180,000 bytes.

Add the `alloc-count` feature to the same command to report `measurement.allocations`: bytes and
blocks allocated per execution and the peak live heap bytes during the measured executions. It
installs a counting global allocator that forwards to the system allocator and records no
backtraces, so it costs one set of relaxed atomic updates per allocation and leaves timings usable.
The counts are process-wide and include the in-process fault server. Use `alloc-profile` (DHAT) when
allocation call sites are needed; the two features are mutually exclusive.

PERF-14 gates these counts without a new allocator. `./scripts/check.sh perf-gates` (local only, about 23 minutes) runs `scripts/check_allocation_gate.py check` runs
the `decision_stages` lane with `alloc-count` at the sizes recorded in
`scripts/config/perf-gates.json` (40, 80, 160 and 320 nodes, 10-KiB responses, 1 ms latency) and
fails when blocks or bytes per execution exceed the baseline by more than the tolerance, when the workload
digest changes, or when the growth exponent between the first and last size exceeds the recorded one
by more than the slope tolerance. `record --rounds 2` rewrites the baselines from a clean tree; each
baseline change needs a measurement record. The lane supports 40, 50, 80, 120, 160, 320, 640 and
1000 nodes (the three larger sizes are the PERF-21 size curve); the gate uses 40, 80, 160 and
320 instead of the planned 10, 40 and 160 nodes, so its slope is the PERF-21 WP5 exponent from 40
to 320. It is a local suite, not a CI job.

B41 (`ts_decision_load`) runs the same workload manifest and bounded rate admission through the
TypeScript SDK with the SDK-05 `service` runtime profile. The connector operations use Host Operators
and the output records that adapter mapping and the selected `in_process` or `process` isolation.
Earlier B41 sessions used the `runtime` profile and PortBridge path; their session records describe
that historical execution path. The decimal operation uses exact BigInt minor units because the
current TypeScript runtime does not expose `$decimal`. From `sdk/typescript`, build the current native
runtime first, then run both isolation lanes:

```sh
FLEKTOR_FORCE_NATIVE_BUILD=1 bun run --cwd packages/sdk build:native-host
mkdir -p ../../target/profiling
for isolation in in_process process; do
  FLEKTOR_BENCH_ISOLATION="$isolation" FLEKTOR_BENCH_NODES=120 \
  FLEKTOR_BENCH_RESPONSE_BYTES=51200 FLEKTOR_BENCH_RATE=50 \
  FLEKTOR_BENCH_CLIENTS=100 FLEKTOR_BENCH_WARMUP=0 \
  FLEKTOR_BENCH_SECONDS=2 FLEKTOR_BENCH_VCPUS=2 \
  bun --preload ./scripts/test-engine-preload.ts \
    ../../apps/benchmarks/typescript/decision-load.ts \
    > "../../target/profiling/perf10-b41-${isolation}.json"
done
```

For clean Linux/cgroup-v2 B41 evidence, use the TypeScript container runner. It builds the native
runtime assets for the selected Linux architecture, applies the CPU and memory limits, and records
the image digest, cgroup CPU usage and throttling counters, process RSS samples, and cgroup memory
samples in the JSON result:

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_ISOLATION=process \
  ./apps/benchmarks/scripts/run-perf10-typescript-container.sh
```

The WP10 B41 counterpart uses the same node count, response size, rate, and 4-vCPU / 8-GiB limits
as the compact Rust reference, while retaining B41's full graph generator:

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_ISOLATION=in_process \
FLEKTOR_BENCH_NODES=50 FLEKTOR_BENCH_RESPONSE_BYTES=10240 \
FLEKTOR_BENCH_RATE=10 FLEKTOR_BENCH_CLIENTS=20 FLEKTOR_BENCH_VCPUS=4 \
  ./apps/benchmarks/scripts/run-perf10-typescript-container.sh
```

Set `FLEKTOR_BENCH_ISOLATION` to `in_process` or `process`; the other `FLEKTOR_BENCH_*` workload
variables are shared with the Rust runner. A normal Bun run is a functional smoke only and does not
provide cgroup-limited Linux evidence.

Typecheck the B41 source with the SDK workspace configuration from `sdk/typescript`:

```sh
bun x --no-install tsc -p ../../apps/benchmarks/typescript/tsconfig.json
```

Tier 1 pure-operator lanes require the optional `expressions` feature and cover text transformation,
exact scalar arithmetic, regex, encoding, hashing, collection predicates, object lookup, sorting,
date-time parsing and formatting, calendar duration addition, and zone conversion. Run the timing
lanes with:

```sh
FLEKTOR_BENCH_WARMUP=100 FLEKTOR_BENCH_ITERATIONS=1000 \
cargo run --release --locked -p flektor-app-benchmarks --features expressions \
  --bin expression_benchmark -- --output target/profiling/expression.json
```

For allocations, use `expressions,alloc-profile`, set `FLEKTOR_BENCH_ALLOC_LANE` to a lane name, and
set `FLEKTOR_DHAT_OUTPUT` to a separate file for each lane. The tier 1 lane names are `text_transform`,
`numeric`, `regex`, `encoding`, `hash`, `collection_predicate`, `object`, `collection`, and `sort_by`.
The report contains latency percentiles and workload digests; DHAT output contains allocation totals.
EXPR-03 adds `set`, `projected_aggregate`, `statistics`, `template`, `text_extended`,
`numeric_extended`, `object_extended`, `reduce`, and `table_format` lanes for its pure-operator
families. Use `FLEKTOR_BENCH_ALLOC_LANE` with each name to capture allocation totals.
Date-time lanes are `time_parse`, `time_compare`, `time_format`, `time_add`, and `time_zone`. These
lanes have no pass/fail performance threshold. Each date-time lane invokes `OperatorEvaluator`
directly with lower-case operator names and literal arguments, excluding name normalization, plan
compilation, and reference resolution. Use `FLEKTOR_BENCH_ALLOC_LANE` with each lane name to capture
operator allocation totals.

Run the managed Host Code workflow comparison from `sdk/typescript` with the workspace-pinned Bun
1.5.0 on `PATH` and the target-specific native runtime archive staged locally. Check `bun --version`
from this directory first; a shell that selects another Bun installation can produce a different
lane runtime:

```sh
FLEKTOR_FORCE_NATIVE_BUILD=1 bun run --cwd packages/sdk build:native-host
```

This packages the current target's runtime and testing profiles, writes the SDK manifest under
`packages/sdk/dist/bin`, and stages archives under `target/sdk-host-assets`. Run it from
`sdk/typescript`; `FLEKTOR_FORCE_NATIVE_BUILD=1` rebuilds the profiles from the current checkout.

```sh
mkdir -p ../../target/profiling
CARGO_TARGET_DIR=../../target/sdk02-bench-cargo \
FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=../../target/sdk-host-assets \
FLEKTOR_CACHE_DIR=../../target/sdk02-bench-cache \
FLEKTOR_BENCH_WARMUP=10 FLEKTOR_BENCH_ITERATIONS=100 \
bun --preload ./scripts/test-engine-preload.ts \
  ../../apps/benchmarks/typescript/code-workflow-call.ts \
  > ../../target/profiling/sdk-02-code-workflow-call.json
```

The lane compares one `core.mapping` node with one `WORKFLOW_CALL` to a
registered TypeScript Code workflow. Both share a terminal `core.end` node so
the measured value is observable. Host startup and registration are excluded
from samples. `heapUsedDeltaBytes` is the peak positive Bun heap delta around a
single measured run; it does not include Rust or native allocations.
The source checkout uses the SDK's standard test preload for Rust-owned JSON
utilities because generated Wasm bindings are not checked in; the measurement
records this runtime configuration.

The SDK-03 three-way comparison adds a constant-returning host operator to the same Graph mapping
and Code child call shapes. Run it with the same staged runtime archive and preload:

```sh
CARGO_TARGET_DIR=../../target/sdk03-bench-cargo \
FLEKTOR_NATIVE_RUNTIME_ASSET_DIR=../../target/sdk-host-assets \
FLEKTOR_CACHE_DIR=../../target/sdk03-bench-cache \
FLEKTOR_BENCH_WARMUP=10 FLEKTOR_BENCH_ITERATIONS=100 \
bun --preload ./scripts/test-engine-preload.ts \
  ../../apps/benchmarks/typescript/host-operator-call.ts \
  > ../../target/profiling/sdk-03-host-operator-call.json
```

The report includes p50/p95 and the same `heapUsedDeltaBytes` allocation proxy for all three lanes.
That proxy covers the Bun heap around each run and excludes Rust/native allocations; no threshold or
CI gate is defined.

The SQL connector lanes are opt-in with the `sql` feature and use a disposable PostgreSQL database
selected by `FLEKTOR_SQL_BENCH_DSN`. They measure a point query, a batch insert, a transaction, and
result streaming at 1, 16, and 256 calls/statements/rows. Run each lane once with statement cache
capacity `0` and once with `100`; each JSON record reports latency percentiles, logical round trips,
row counts, and the cache capacity. Host provider orchestration is excluded. The SQL database URL is
never written to the result file.

```sh
FLEKTOR_SQL_BENCH_DSN="$DATABASE_URL" \
FLEKTOR_BENCH_LANE=transaction FLEKTOR_BENCH_SIZE=16 \
FLEKTOR_BENCH_SQL_CACHE_CAPACITY=0 FLEKTOR_BENCH_WARMUP=5 \
FLEKTOR_BENCH_ITERATIONS=50 \
cargo run --release --locked -p flektor-app-benchmarks \
  --no-default-features --features sql --bin sql_benchmark -- \
  --output target/profiling/sql-transaction-cache-off.json
```

Repeat with `FLEKTOR_BENCH_SQL_CACHE_CAPACITY=100` to measure the cache-on case. For allocations,
build with `--features sql,alloc-profile`, set `FLEKTOR_BENCH_ALLOC_PROFILE=1` and
`FLEKTOR_DHAT_OUTPUT=target/profiling/sql-transaction-cache-off.dhat`; use the same lane, size, and
cache capacity. Keep DHAT runs separate from timing comparisons because the allocator profiler
changes latency.

The messaging B38 lanes compare the same 1 KiB messages through the Kafka provider's single and batch
capabilities at sizes 1, 16, and 64. Use a disposable loopback Kafka broker; the benchmark authorizes
that exact origin, creates and removes a one-partition topic, and uses plaintext. Run both commands
with the same size, warmup, and iteration counts:

```sh
FLEKTOR_MESSAGING_BENCH_BOOTSTRAP=127.0.0.1:9092 \
FLEKTOR_BENCH_LANE=single_publish FLEKTOR_BENCH_SIZE=64 \
FLEKTOR_BENCH_WARMUP=5 FLEKTOR_BENCH_ITERATIONS=50 \
cargo run --release --locked -p flektor-app-benchmarks \
  --no-default-features --features messaging --bin messaging_benchmark -- \
  --output target/profiling/messaging-single.json

FLEKTOR_MESSAGING_BENCH_BOOTSTRAP=127.0.0.1:9092 \
FLEKTOR_BENCH_LANE=batch_publish FLEKTOR_BENCH_SIZE=64 \
FLEKTOR_BENCH_WARMUP=5 FLEKTOR_BENCH_ITERATIONS=50 \
cargo run --release --locked -p flektor-app-benchmarks \
  --no-default-features --features messaging --bin messaging_benchmark -- \
  --output target/profiling/messaging-batch.json
```

The JSON reports messages per second and logical provider calls per sample: 64 for single publish and
one for batch. The provider does not expose librdkafka wire request counts. For allocation totals, run
each lane separately with `--features messaging,alloc-profile`,
`FLEKTOR_BENCH_ALLOC_PROFILE=1`, and its own `FLEKTOR_DHAT_OUTPUT`; do not use DHAT timing as a
comparison.

## PERF-11 TypeScript run floor and host-operator load

`typescript/ts-run-floor.ts` implements B42 and B43. B42 runs a single-node `core.end` workflow at
concurrency 1 and 32. B43 runs 45 cells: concurrency 1/8/32/128/256, payload 1/10/100 KiB, and
1/5/20 host-operator nodes, in both `in_process` and `process` isolation. The default per-cell
sample count is 256 with eight warmups. The benchmark records fixed workload and workflow digests,
latency percentiles, throughput, execution outcomes, heap delta, parent CPU, and child Host CPU/RSS.
It enables the Host admin service for setup, grants the benchmark tenant an explicit
`APP.BENCH:ROUNDTRIP` allow-set, then excludes this setup from the timed cells.

Run locally from `sdk/typescript` after preparing native Host runtime assets:

```sh
bun run build:native-host
FLEKTOR_NATIVE_RUNTIME_ASSET_DIR="$PWD/../../target/sdk-host-assets" \
FLEKTOR_BENCH_LANE=b43 FLEKTOR_BENCH_ISOLATION=in_process \
  bun --preload ./scripts/test-engine-preload.ts \
  ../../apps/benchmarks/typescript/ts-run-floor.ts \
  > target-perf11-b43-in-process.json
```

Select `b42` or `b43` with `FLEKTOR_BENCH_LANE`, and `in_process` or `process` with
`FLEKTOR_BENCH_ISOLATION`. `FLEKTOR_BENCH_SAMPLES` and
`FLEKTOR_BENCH_WARMUP_EXECUTIONS` set the cell counts. Attribution mode sets
`FLEKTOR_BENCH_ATTRIBUTION=1`; it intentionally narrows B43 to one representative cell and must
not be compared with uninstrumented timings.

`scripts/run-perf11-typescript-container.sh` runs both TypeScript lanes and the Rust B42 lane inside
a Linux cgroup-v2 Docker environment. `FLEKTOR_BENCH_ARCH` selects `aarch64` or `x86_64`,
`FLEKTOR_BENCH_VCPUS` selects 1/2/4 vCPUs (with 2/4/8 GiB memory), and
`FLEKTOR_BENCH_OUTPUT_DIR` selects the artifact directory. It records the source tree and image
digests, runs the matrices, then captures representative attribution traces. The 2026-12-03 record
documents a reduced single-batch Linux matrix and its missing timeline stages; high-concurrency
failures and single-run results do not support a capacity or SLA claim.

## PERF-17 kernel short suite

`cargo run --release -p flektor-core --features kernel --example kernel_benchmark` runs the Rust
lanes of the Flektor Kernel short suite: compile (chain and branch-join at 10, 50 and 200 nodes),
pure runs, application operations through the convenience runner, pending fan-out at 1, 8, 32 and
64 calls with forward and reverse completion, payload mapping at 1, 10 and 100 KiB, and 1, 2, 4
and 8 concurrent runs of one compiled definition. It builds only `flektor-core` and its shared
dependencies, takes about eight seconds, and checks every batch's output outside the timed section.
`FLEKTOR_KERNEL_BENCH_BATCHES` (default and minimum 5) and `FLEKTOR_KERNEL_BENCH_OUTPUT` (a file
instead of stdout) configure the suite. `FLEKTOR_KERNEL_BENCH_ACCOUNTING_MODE` labels paired
baseline or candidate reports; set it only when the corresponding accounting implementation is
compiled. The pending lane reports derived counts for repeated input serialization and pending-order
comparisons. It does not measure the TypeScript/Wasm boundary, allocations, retained memory or CPU
time.

`./scripts/check.sh kernel-suite` wraps it for local use: it first checks that the Cargo graph of
`flektor-core` with `kernel` (and `kernel-bindings` for Wasm with `isolation --wasm`) contains no
first-party package beyond `flektor-contracts` and `flektor-plugin-sdk`, always rebuilds the example
through `cargo run` so a prebuilt artifact is never reused, and rejects a report with a missing
lane, fewer than five batches, a different workload revision, or a missed five-minute target.
`cargo test -p flektor-core --features kernel --example kernel_benchmark` checks that a deliberately
wrong expected output is rejected.

## PERF-21 in-flight curve

`inflight_curve_benchmark` (feature `campaign-metrics`) builds a volatile-durable Host with
per-organization tenant quotas, holds K executions in flight on `wait_event` (default K of 0, 1,000,
10,000, `FLEKTOR_BENCH_INFLIGHT=0,1000,10000,30000` for the wider curve), and times
`FLEKTOR_BENCH_PROBES` sequential one-node probe workflows (default 200). It reports admission and
end-to-end p50 and p99, probes per second, and the time per block of 1,000 held starts.
`FLEKTOR_BENCH_MAX_CONCURRENT` lowers the organization's execution quota to show that held
executions count against it.

`cargo run --release -p flektor-app-benchmarks --bin kernel_allocation_benchmark --features
kernel-alloc` reports blocks, bytes and peak live bytes per kernel run (chain and branch-join at 10,
50 and 200 nodes) under the benchmark-only counting allocator. It lives in this package because the
allocator's `unsafe` is permitted only here, so its build graph is the full benchmark graph, not the
isolated kernel graph.
