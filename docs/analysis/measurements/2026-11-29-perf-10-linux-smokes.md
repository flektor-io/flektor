# Measurement: PERF-10 B39/B40 clean Linux characterization

- Commit: `0fe1f6a5a96086f4707dfe63581d521a6b91df8c` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit, 18 logical host CPUs; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: current Linux characterization

These are one-run smokes for the reduced PERF-10 workload, not the full matrix. All three raw JSON
records are under the ignored `target/profiling/` directory. Their commit, workload, and graph
digests match; each records `git.dirty: false`, cgroup v2, and its configured CPU and memory limit.

## Commands

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=1 \
  ./apps/benchmarks/scripts/run-perf10-container.sh

FLEKTOR_BENCH_ARCH=aarch64 \
  ./apps/benchmarks/scripts/run-perf10-container.sh

FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_VCPUS=4 \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

Each run used 120 nodes, 51,200-byte responses, 50 target offers/s, 100 clients, a 60-second
warmup, and 600 seconds of steady-state admission. The 1-, 2-, and 4-vCPU limits map to 2, 4, and
8 GiB. All cases use workload digest
`sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9` and graph digest
`sha256:52167d7a3b4f432b6febe0173c85ddbdec9843d0ee99682e153038ce5feca923`.

## Results

| vCPU / memory | Actual offer rate/s | Offered | Admitted | Rejected | Completed: success / error | Throughput success/s | Engine overhead p50 / p95 / p99 ms | Peak RSS MiB | cgroup throttled periods / ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 / 2 GiB | 27.74 | 16,644 | 513 | 16,131 | 474 / 39 | 0.671 | 117,404.9 / 230,753.2 / 231,315.5 | 1,425 | 4,151 / 2,328.6 |
| 2 / 4 GiB | 33.37 | 20,022 | 980 | 19,042 | 721 / 259 | 1.082 | 59,345.2 / 118,882.1 / 121,999.9 | 1,775 | 68 / 122.2 |
| 4 / 8 GiB | 39.13 | 23,480 | 1,254 | 22,226 | 1,096 / 158 | 1.704 | 46,573.1 / 78,547.3 / 87,359.0 | 2,002 | 0 / 0 |

Every run was overloaded: it rejected most offers and included request failures. The actual offer
rate also fell below the target while the CPU was saturated. The 4-vCPU case improved the p99
overhead relative to 1 and 2 vCPU, but its 87.4-second p99 remains far above the 200-ms goal. These
percentiles include failed requests and describe overload, not sustainable capacity. Error codes
were `ADAPTER_FAILED` at 1 vCPU; `ADAPTER_FAILED` and `HOST_MEMORY_PRESSURE` at 2 vCPU; and
`ADAPTER_FAILED`, `HOST_MEMORY_PRESSURE`, and one `INTERNAL` at 4 vCPU.

Verdict: the reduced workload does not demonstrate the adoption target on any tested CPU limit.
This is a single aarch64 Rust cell per CPU limit, not three repetitions. The remaining node, response,
rate, x86_64, and TypeScript measurement dimensions and repetitions remain pending.
The workflow validator checks the decision event score; decoded HTTP response scores are checked by
the harness because the current connector graph rules do not allow HTTP output to feed
`FLEKTOR.DATA:VALIDATE` directly.

## B40 compact graph, 2 vCPU / 4 GiB

- Commit: `b93f7c206102c92417bda74db7e4b3f5542147c4` (dirty: false)
- Image: `sha256:1353d6ae95067a379a15535bac008d47a1410933feaea5fa67534d1beda0b0b2`
- Workload: 120 requested nodes, 55 actual nodes, 51,200-byte responses, 50 target offers/s,
  100 clients, 60-second warmup, 600-second steady state
- Workload digest: `sha256:ae2ee1b4b9f470fc04c974b77dce262d24899ece119d830ccff664df16ac02ca`
- Graph digest: `sha256:c37de9d22db393ed546befbead4efe1bba666aa1ee9742f35f941b7dce3f41f2`

| Actual offer rate/s | Offered | Admitted | Rejected | Completed: success / error | Throughput success/s | Engine overhead p50 / p95 / p99 ms | Peak RSS MiB | cgroup throttled periods / ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 46.73 | 28,041 | 1,689 | 26,352 | 1,407 / 282 | 2.203 | 29,928.7 / 57,406.9 / 58,411.4 | 1,018 | 0 / 0 |

This compact cell also remained overloaded, with `ADAPTER_FAILED` and `HOST_MEMORY_PRESSURE`
errors. Its p99 overhead of 58.4 seconds misses the 200-ms goal. The raw JSON is in the ignored
`target/profiling/perf10-aarch64-2vcpu-compact.json` file; this measurement is a single run and does
not establish sustainable capacity.

## B40 compact graph CPU sweep

- Source commits: `b93f7c206102c92417bda74db7e4b3f5542147c4` for 2 vCPU and
  `69e14e7bf2c3f9662505bd043fe49d2274318b9d` for 1 and 4 vCPU (all dirty: false; the latter is a
  documentation-only descendant with the same benchmark code)
- Shared workload digest: `sha256:ae2ee1b4b9f470fc04c974b77dce262d24899ece119d830ccff664df16ac02ca`
- Shared graph digest: `sha256:c37de9d22db393ed546befbead4efe1bba666aa1ee9742f35f941b7dce3f41f2`
- Workload: 120 requested nodes, 55 actual nodes, 51,200-byte responses, 50 target offers/s,
  100 clients, 60-second warmup, 600-second steady state

| vCPU / memory | Image digest | Actual offer/s | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Engine overhead p50 / p95 / p99 ms | Peak RSS MiB | Throttled periods / ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 1 / 2 GiB | `sha256:816eecc6843c53b5e9b38dc24832938f7f21fcb5473f8491a0d949adb29aafa8` | 45.16 | 27,096 | 1,438 | 25,658 | 911 / 527 | `ADAPTER_FAILED` 25; `HOST_MEMORY_PRESSURE` 502 | 1.402 | 43,209.4 / 86,868.2 / 107,646.6 | 885.3 | 3,057 / 2,778.0 |
| 2 / 4 GiB | `sha256:1353d6ae95067a379a15535bac008d47a1410933feaea5fa67534d1beda0b0b2` | 46.73 | 28,041 | 1,689 | 26,352 | 1,407 / 282 | `ADAPTER_FAILED` 47; `HOST_MEMORY_PRESSURE` 235 | 2.203 | 29,928.7 / 57,406.9 / 58,411.4 | 1,018.0 | 0 / 0 |
| 4 / 8 GiB | `sha256:48a37131ecfa54e4e8df58e4775da4c98e708743ed4b572574d15899071b6c6b` | 49.68 | 29,809 | 3,012 | 26,797 | 2,262 / 750 | `ADAPTER_FAILED` 143; `HOST_MEMORY_PRESSURE` 607 | 3.622 | 19,109.4 / 34,339.8 / 35,254.5 | 1,210.8 | 0 / 0 |

All three cells remained overloaded. The best compact p99 is 35.3 seconds at 4 vCPU, and that cell
still rejected 26,797 of 29,809 offers and reported 750 errors. Raw JSON files are ignored under
`target/profiling/`: `perf10-b40-aarch64-1vcpu.json`,
`perf10-aarch64-2vcpu-compact.json`, and `perf10-b40-aarch64-4vcpu.json`.

The PERF-10 Rust benchmark test command
`cargo test --locked -p flektor-app-benchmarks --features decision-workflow --bin decision_workflow_benchmark`
passed 10 tests on clean source commit `69e14e7bf2c3f9662505bd043fe49d2274318b9d`. It includes
deterministic generation, shared Rust/TypeScript workload digest, external critical-path timing, and
full/compact output equivalence across 100 seeded inputs.
