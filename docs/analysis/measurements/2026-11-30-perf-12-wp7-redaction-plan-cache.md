# Measurement: PERF-12 WP7 B39 compiled redaction plan per definition

- Commits: before `4494035c7c4579d8a7c09894ca9fad17c54bec49`, after
  `8254ea6382fe7c7126d006082d61dc20c7c06c2a` (dirty: false for all runs)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 logical cores, macOS 27.0.1, run directly on the host (no container
  and no cgroup limit)
- Features: `decision-workflow,campaign-metrics`
- Phase: before and after

Both binaries ran the `decision_stages` lane on the full B39 graph with 10-KiB responses, 1-ms
external latency, 5 warmup executions, and 50 sequential executions per size. Before and after
runs alternated at each size in one session. Workload digests match the PERF-12 WP1 record (for
example `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557` at 120 nodes).


> **Note (2026-11-30):** these runs used the harness `campaign-metrics` feature, which also enabled
> `flektor-sdk/testing`; the volatile store then records every transition with full before and after
> views, which inflates CPU, view-clone, and commit costs. See the
> [stage timers under load record](2026-11-30-perf-12-wp8-stage-timers-under-load.md).

## Command

```sh
FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=120 \
FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 \
FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 \
FLEKTOR_BENCH_STAGE_SAMPLES=50 FLEKTOR_BENCH_STAGE_WARMUP=5 \
target/release/decision_workflow_benchmark --output target/profiling/perf12-wp7-after-120n-10k.json
```

The CPU profile used a separate build with `CARGO_PROFILE_RELEASE_STRIP=none` and
`CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`, 200 executions, and the macOS sampler attached for
30 seconds at a 1-ms interval, as in the WP1 record.

## Results

| Nodes | CPU ms/exec before | after | Change | p50 ms before | after | p95 ms before | after | `redactionNanos` ms before | after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 69.7 | 51.7 | −26% | 73.2 | 73.4 | 75.4 | 75.2 | 3.4 | 0.1 |
| 80 | 195.1 | 125.0 | −36% | 143.2 | 144.7 | 145.4 | 148.2 | 11.5 | 0.1 |
| 120 | 387.4 | 219.4 | −43% | 222.3 | 214.6 | 258.0 | 217.7 | 25.7 | 0.1 |
| 160 | 641.0 | 323.5 | −50% | 362.6 | 285.8 | 398.1 | 289.7 | 47.1 | 0.2 |

Scaling slope k (40 → 160 nodes): CPU per execution 1.60 before and 1.32 after; end-to-end p50
1.15 before and 0.98 after; p95 1.20 before and 0.97 after. The per-execution lane wait
(`laneWaitNanos`) fell from 1,615 ms to 927 ms at 120 nodes and from 3,486 ms to 1,769 ms at 160.

End-to-end time at 40 and 80 nodes does not change because sequential runs on 18 cores are bound
by the graph's critical path and the 1-ms external calls, not by CPU. CPU per execution is the
measure that predicts the PERF-10 4-vCPU cells, where CPU is the bound.

### CPU profile at 120 nodes after the change

| Category | Share before (WP1) | Share after |
| --- | ---: | ---: |
| Redaction: definition map and plan per call | 34.4% | 0.1% |
| Other engine job handling | 14.0% | 18.1% |
| View clone on load | 10.1% | 17.3% |
| Planner build and restore | 8.4% | 16.0% |
| Store commit (other) | 6.3% | 11.1% |
| Output materialization | 3.7% | 7.0% |
| Runtime, allocator, and Tokio (unattributed) | 6.4% | 6.1% |
| Retained-payload accounting | 3.0% | 5.9% |
| Tenant activation admit and release | 4.1% | 5.8% |

On-CPU samples: 37,963 before and 17,527 after. Shares after the change are of a smaller total, so
the remaining categories did not grow in absolute terms; CPU per execution in the profiled run was
236.6 ms.

## Interpretation

- Sharing the compiled redaction plan per definition removes redaction from the profile and cuts
  CPU per execution by 43% at 120 nodes and 50% at 160. The CPU slope falls from 1.60 to 1.32,
  still super-linear.
- The next candidates by share at 120 nodes are view clone on load (17.3%), planner build and
  restore (16.0%), and store commit (11.1%), which correspond to PERF-12 WP2 and WP3 and PERF-13
  WP2–WP4.
- These are single runs per size on the macOS host. The PERF-10 B39 container cell at 120 nodes
  has not been rerun, so the effect on throughput and p99 under the 4-vCPU cgroup is not yet
  measured.

Raw files: `target/profiling/perf12-wp7-{before,after}-{40,80,120,160}n-10k.json`,
`target/profiling/perf12-wp7-profile-run-120n.json`, and
`target/profiling/perf12-wp7-sample-120n-10k.txt`.

Verdict: improved.
