# Measurement: PERF-12 B39 120-node container cell profile and allocator A/B

- Commit: `bb842c6a745a1a642f1a38a39bf98c0f2a99abb4` (dirty: false); runtime code matches
  `8254ea63` (PERF-12 WP7)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: diagnosis after WP7; single runs

These runs explain why the 4-vCPU container cell costs 0.98 s of CPU per 120-node execution while
the same load on the macOS host costs 0.35 s
([host record](2026-11-30-perf-12-b39-120n-load-profile.md)). Workload digest:
`sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557`.

## Profiling image

The runs used an ad hoc image derived from `apps/benchmarks/Dockerfile.perf10`, not committed, with
three changes: the build keeps the symbol table (`CARGO_PROFILE_RELEASE_STRIP=none`,
`CARGO_BUILD_JOBS=4`; line-table debug info exhausted the Docker VM's memory during thin LTO), the
runtime stage installs `linux-perf` (6.1.192), `procps`, and `libjemalloc2`, and the entry point is
cleared. Image ID: `sha256:208816cdddc86745b516751bcf838db268ebd0908d7745456fbc2c59805e32c9`.
Containers ran with the harness limits (`--cpus 4 --memory 8g`), the B39 environment (120 nodes,
10-KiB responses, default 80/200/300-ms external latency, 25 offers/s, 25 clients, seed 39), a
60-second warmup, and a 180-second steady-state window. The profiled run added `--privileged`.

## Commands

```sh
# CPU profile: 20 s at 199 Hz from the 90th second, DWARF unwinding with 16-KiB stack copies.
perf record -F 199 --call-graph dwarf,16384 -p "$pid" -o /results/perf12-container.data -- sleep 20

# Allocator A/B: identical binary and environment; the second run preloads jemalloc.
decision_workflow_benchmark --output /results/perf12-alloc-ab-glibc-120n.json
LD_PRELOAD=/usr/lib/aarch64-linux-gnu/libjemalloc.so.2 \
  decision_workflow_benchmark --output /results/perf12-alloc-ab-jemalloc-120n.json
```

## Results

### CPU profile with glibc malloc

7,953 samples. The run reached 3.135 successes/s and 0.753 s of CPU per admitted execution while
profiled. Stacks are truncated at 16 KiB, so inclusive shares are lower bounds.

| Inclusive pattern | Share |
| --- | ---: |
| glibc `malloc`, `free`, `realloc`, and their unsymbolized internals | 70.3% |
| `ExecutionView` clone | 15.5% |
| Hosting `TerminalResultMonitor::run` | 23.0% |
| `FlektorRuntime::read_handle` (clones the registered workflow maps) | 10.0% |
| `ExecutionJournalStore::load` | 10.2% |
| `commit_delta` | 7.2% |
| Tenant activation admit and release | 6.3% |
| Redaction | 0.1% |

The leaves are dominated by the allocator: 53% of samples end in unsymbolized glibc code, mostly
called from `malloc` (1,762 samples) and `free` (810); `malloc` and `cfree` symbols are another
13%; lock-contention symbols (`try_to_wake_up` 5.7%, `__lll_lock_wake_private` and
`__lll_lock_wait_private` 2.4%) follow. The allocating callers are deep clones of
`BTreeMap<String, Value>` (13.5% of samples) and drops of the same structures (11.0%), from
`ExecutionView` clones on load, `TimelineEntry` vectors, and `WorkflowDocument` clones in
`read_handle`.

### Allocator A/B

| Allocator | Admitted | Success / error | Success/s | Engine overhead p50 / p95 / p99 ms | CPU s per execution | Cores used | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| glibc malloc (default) | 533 | 525 / 8 | 2.886 | 7,845 / 10,017 / 11,267 | 0.883 | 2.59 | 1,385 |
| jemalloc via `LD_PRELOAD` | 723 | 700 / 23 | 3.855 | 5,887 / 6,564 / 7,318 | 0.334 | 1.33 | 1,404 |

Errors are `ADAPTER_FAILED` in both runs. The jemalloc run recorded 11 throttled periods.

## Interpretation

- In the container, glibc malloc accounts for most of the CPU. With the same binary and load,
  jemalloc cuts CPU per execution by 62% (0.883 s to 0.334 s), raises success throughput by 34%,
  and lowers p99 engine overhead from 11.3 s to 7.3 s, at the same peak RSS. CPU per execution then
  matches the macOS host (0.349 s), which explains the host and container gap.
- With jemalloc the cell uses 1.33 of 4 cores and still rejects most offers, as on the host: once
  allocation cost is removed, waiting on shared state (PERF-12 WP8) bounds latency.
- Allocation volume remains the root cost: 1.3 GiB and 10.3 M blocks per 120-node execution (WP1).
  Deep clones of `ExecutionView` and of the registered workflow maps are the largest allocating
  callers in this profile.
- `TerminalResultMonitor::run` reaches at least 23% of samples. Each loop iteration calls
  `read_handle`, which clones the Host's `workflows` and `versioned_workflows` maps of
  `WorkflowDocument`, and loads a full execution view. How often the monitor wakes during an
  execution was not measured; it should be counted before changing it.
- These are single 180-second runs, and the profiling image is not the committed PERF-10 image.

Raw files: `target/profiling/perf12-container-profile-run-120n.json`,
`target/profiling/perf12-container.data`, `target/profiling/perf12-container-script.txt`,
`target/profiling/perf12-alloc-ab-glibc-120n.json`, and
`target/profiling/perf12-alloc-ab-jemalloc-120n.json`.

Verdict: confirmed that glibc allocation cost explains the container's extra CPU per execution;
shared-state waits bound latency once it is removed.
