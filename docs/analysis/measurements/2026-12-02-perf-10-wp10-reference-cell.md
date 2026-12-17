# Measurement: PERF-10 WP10 compact reference cell

**Status:** Complete for WP10. Both Rust allocators pass at 10/s and exceed the p99 budget at
25/s, so both 50/s steps were correctly skipped. The B41 `in_process` cell used the `service`
profile and passed its rate and p99 gates; its RSS continued rising throughout the window, so no
memory plateau was demonstrated.

## Source and environment

- Source commit: `cc962cafdea049ca0f203a1a88a23119473d634a` (`dirty: false`)
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, release profile,
  `aarch64-unknown-linux-gnu`; `decision-workflow` feature
- Host: Apple M5 Pro running Docker Desktop LinuxKit; Debian 12 container, kernel
  `6.12.76-linuxkit`, Linux aarch64, cgroup v2
- Container limit: 4 vCPU and 8 GiB (`cpu.max` `400000 100000`, `memory.max` `8589934592`)
- Host configuration: effective worker concurrency 16; retained-payload limit 256 MiB; no CPU
  throttled periods in the 10/s cell
- Workload: compact B39, 50 requested nodes (23 generated nodes after compact mapping nodes are
  removed), 10,240-byte HTTP responses, seed 39, workload digest
  `sha256:d257f5f3d8a2b6d79f3262e6446df75f0e015f55015aa77015415adeb27b1b50`
- Each cell uses a 60-second warmup and 600-second steady-state offer window.
- The B41 counterpart is full graph (50 nodes, not compact), has workload digest
  `sha256:4dab8c043d546dfade7b16f25323d8e93234c882eddb54976cc62b5f31c2512f`, and uses the SDK
  `service` profile with `in_process` isolation; TypeScript Host Operators still use SDK PortBridge.

## Command

```sh
FLEKTOR_BENCH_WP10_OUTPUT_DIR=/private/tmp/flektor-perf10-wp10-results \
  ./apps/benchmarks/scripts/run-perf10-wp10.sh
```

The driver runs 10, 25, then 50 offers/s for each allocator and stops an allocator sweep when
successful engine-overhead p99 exceeds 200 ms or the generator cannot sustain the requested rate.
The full JSON reports are kept under the ignored `target/profiling/perf10-wp10/` directory. The
driver wrote the original files to `/private/tmp/flektor-perf10-wp10-results/`; they were copied
verbatim into the profiling directory for this record.

The completed system-allocator cells used container image IDs `sha256:aa08675643ec7e4b6592604b17620c2f520c84633bdbd52accab6d3f59124f80`
at 10/s and `sha256:2b92ac679d0cbafe75a92d80363012b2c2c00eed218eb8ecbf7b68540e30cec2` at 25/s.
The jemalloc cells used image IDs `sha256:e6869faabbebc4b14d290ff074acb32816d14558ba98c589fa6a10f5f51db77c`
at 10/s and `sha256:cceb773d00fdb33a059daf60517c4086ba65ab8ed26b3d68910017e3df4aa3ef` at 25/s.
The B41 image ID was `sha256:8b86de28d76465837732f63948b60a343f67ac2e942334a9c71cecd31950d5df`.

## First-run results

| Allocator | Target / actual offers/s | Admitted / rejected | Successes / errors | Successes/s | CPU s/success | Engine overhead p50 / p95 / p99 ms | Process RSS start / peak / stop MiB | Generator limited | Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| System | 10 / 10.000 | 6,000 / 0 | 6,000 / 0 | 9.996 | 0.0689 | 65.2 / 96.3 / 104.7 | 280.1 / 676.8 / 676.8 | No | Meets the rate and p99 gates |
| System | 25 / 24.990 | 8,215 / 6,779 | 211 / 8,004 | 0.350 | 7.9528 | 5,055.5 / 5,588.9 / 5,720.6 | 385.2 / 907.6 / 907.6 | No | Overloaded; p99 exceeds the 200-ms budget |
| jemalloc | 10 / 10.000 | 6,000 / 0 | 6,000 / 0 | 9.996 | 0.0491 | 64.9 / 97.4 / 105.4 | 322.2 / 692.8 / 691.1 | No | Meets the rate and p99 gates |
| jemalloc | 25 / 25.000 | 9,579 / 5,421 | 1,095 / 8,484 | 1.816 | 0.6459 | 4,190.8 / 4,537.8 / 4,699.9 | 396.4 / 955.8 / 941.3 | No | Overloaded; p99 exceeds the 200-ms budget |

The B41 full-graph run used clean commit `2b07e7b8964f657412f8a8e5fe4086622abe06a7`, Bun 1.4.4,
Node v26.3.0, a 10/s target, 20 clients, and the same container limits. It offered 6,000 requests;
all 6,000 completed successfully at 9.996/s. Successful engine-overhead p50/p95/p99 was
24.5/41.0/49.0 ms, with zero missing traces, external delays, or incomplete critical paths. The
cgroup used 385.903 CPU-seconds (0.0643 CPU-seconds per success), with no throttling. Bun RSS was
645.7/1,389.7/1,385.2 MiB at start/peak/stop; cgroup memory was 712.2/1,500.1/1,495.5 MiB.
Both series contain 21 samples from 0 to 600 seconds and continue rising at the last sample; the
cell does not demonstrate an RSS plateau. Raw JSON SHA-256:
`63d332caf6bef87d20fabede119cc2221ae23bfdb8255c334112b63be59163dc`.

## Three-run Rust repetitions

Two further clean repetitions ran the Rust allocator ladder from source commit
`2b07e7b8964f657412f8a8e5fe4086622abe06a7` (`dirty: false`). The Rust workload generator and
benchmark code match the first run at `cc962cafdea049ca0f203a1a88a23119473d634a`; the later source
commit adds the B41 service-profile and RSS instrumentation. Each repetition used the same workload
digest, 60-second warmup, and 600-second offer window. The output files are preserved verbatim under
`target/profiling/perf10-wp10/` as `perf10-wp10-{system,jemalloc}-{10,25}rps-repeat-{2,3}.json`.

The repeated sweep commands were:

```sh
FLEKTOR_BENCH_WP10_OUTPUT_DIR=/private/tmp/perf10-wp10-repeat-2 \
  ./apps/benchmarks/scripts/run-perf10-wp10.sh
FLEKTOR_BENCH_WP10_OUTPUT_DIR=/private/tmp/perf10-wp10-repeat-3 \
  ./apps/benchmarks/scripts/run-perf10-wp10.sh
```

The table reports medians across three runs per allocator and rate. CPU cost is cgroup CPU time per
successful execution, including the benchmark and fixture processes; RSS is process RSS at the
start, peak, and stop of the offer window.

| Allocator | Target / actual offers/s | Successes / errors | Successes/s | CPU s/success | Engine overhead p50 / p95 / p99 ms | RSS start / peak / stop MiB | Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| System, 10/s | 10 / 10.000 | 6,000 / 0 | 9.996 | 0.0638 | 67.1 / 99.9 / 108.5 | 283.5 / 675.1 / 675.1 | Meets rate and p99 gates |
| System, 25/s | 25 / 25.000 | 244 / 8,278 | 0.405 | 6.6980 | 4,831.4 / 5,373.6 / 5,553.6 | 385.4 / 926.1 / 926.1 | Overloaded; p99 exceeds 200 ms |
| jemalloc, 10/s | 10 / 10.000 | 6,000 / 0 | 9.996 | 0.0493 | 67.6 / 102.0 / 111.2 | 322.4 / 681.2 / 677.7 | Meets rate and p99 gates |
| jemalloc, 25/s | 25 / 25.000 | 1,095 / 8,544 | 1.816 | 0.6675 | 4,190.8 / 4,537.8 / 4,699.9 | 396.5 / 956.2 / 941.7 | Overloaded; p99 exceeds 200 ms |

All six 10/s runs completed 6,000 requests without errors and with no generator shortfall. Median
cgroup CPU per success was 0.0638 seconds with the system allocator and 0.0493 seconds with
jemalloc (22.7% lower in this three-run sample). Both allocators reached p99 above five seconds at
25/s; their successful-only percentiles are overload observations, not sustainable latency. The
highest tested rate meeting the 200-ms p99 budget remains 10/s. `ceil(83 / 9.996)` estimates 9
Hosts for either allocator; this is a workload estimate, not a capacity claim. The final RSS sample
rose by 10–20 MiB in the last 30 seconds of each 10/s run, so the repeated cells do not establish an
RSS plateau.

## x86_64 architecture smoke

An x86_64 Linux functional smoke ran on the Apple M5 Pro Docker Desktop host under architecture
emulation. It used the clean source commit `2b07e7b8964f657412f8a8e5fe4086622abe06a7`, 40 nodes,
10-KiB responses, 10 offers/s, a 1-vCPU / 2-GiB cgroup, no warmup, and a 2-second steady-state
window. The x86_64 release binary completed all 20 requests without errors and reported the expected
`x86_64-unknown-linux-gnu` target. Actual offered rate was 9.997/s, successful throughput was
8.567/s, and successful engine-overhead p99 was 311.9 ms. The short emulated run misses the rate and
p99 gates and is architecture smoke evidence only; it is not native x86_64 performance
characterization. The raw report is ignored at
`target/profiling/perf10-x86-emulated-smoke.json`, SHA-256
`efc19356bcc9f9bbc22b953245594732542794fd72743654161e63fb6b8400f1`.
