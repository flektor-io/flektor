# Measurement: PERF-10 B39 minimum workload CPU sweep

- Commit: `c6f287cb131e81845caad8cf9499336b234512cd` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-unknown-linux-gnu`, profile release
- Machine: Apple M5 Pro host running Docker Desktop LinuxKit, 18 logical host CPUs; Debian 12 container, kernel `6.12.76-linuxkit`
- Features: `decision-workflow`
- Phase: minimum defined B39 workload characterization

These single-run measurements use the smallest workload dimensions defined by PERF-10: 40 nodes,
10,240-byte responses, 25 target offers/s, and 100 clients. Each cell used a 60-second warmup and
600 seconds of steady-state admission. The 1-, 2-, and 4-vCPU limits map to 2, 4, and 8 GiB. All
raw JSON records are under the ignored `target/profiling/` directory. They record
`git.dirty: false`, cgroup v2, and the configured CPU and memory limits.

- Workload digest: `sha256:74ccac3ba8e676a24d7d2e85e52dff9c91de18ac71b10ccf5829c68e30814316`
- Graph digest: `sha256:87c4d899e4450c23cc2e63fd349f0a32e814174e91404b5790996865d6e2b4b9`

## Commands

```sh
FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_NODES=40 \
  FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 \
  FLEKTOR_BENCH_CLIENTS=100 FLEKTOR_BENCH_VCPUS=1 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf10-b39-aarch64-1vcpu-40n-10k-25s.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh

FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_NODES=40 \
  FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 \
  FLEKTOR_BENCH_CLIENTS=100 FLEKTOR_BENCH_VCPUS=2 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf10-b39-aarch64-2vcpu-40n-10k-25s.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh

FLEKTOR_BENCH_ARCH=aarch64 FLEKTOR_BENCH_NODES=40 \
  FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 \
  FLEKTOR_BENCH_CLIENTS=100 FLEKTOR_BENCH_VCPUS=4 \
  FLEKTOR_BENCH_OUTPUT=target/profiling/perf10-b39-aarch64-4vcpu-40n-10k-25s.json \
  ./apps/benchmarks/scripts/run-perf10-container.sh
```

An initial command using rate 1 was rejected by the benchmark's input validation and produced no
measurement; 25/s is the lowest supported rate and was used for these rows.

## Results

| vCPU / memory | Image digest | Actual offer/s | Offered | Admitted | Rejected | Success / error | Errors by code | Success/s | Drain s | Engine overhead p50 / p95 / p99 ms | Peak RSS MiB | Throttled periods / ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 / 2 GiB | `sha256:923146c201c4c3769540535c4766edff497ba82526f4f00dc6b32e3ff04bde66` | 23.376 | 14,027 | 2,239 | 11,788 | 2,239 / 0 | — | 3.6496 | 13.44 | 29,954.780 / 34,666.212 / 35,208.039 | 728.5 | 3,305 / 3,186.2 |
| 2 / 4 GiB | `sha256:fc451f6fed307f2807807a7166f506244cefed36453fac259baca9abe076e318` | 23.878 | 14,327 | 3,401 | 10,926 | 3,326 / 75 | `ADAPTER_FAILED` 73; `INTERNAL` 2 | 5.43999 | 11.3947 | 17,966.194 / 24,044.861 / 25,770.281 | 913.5 | 0 / 0 |
| 4 / 8 GiB | `sha256:cd7e1e836c58322eaaf5296200a51037b2253601605bbfb2f87e8938ad8825e8` | 23.913 | 14,348 | 5,804 | 8,544 | 5,065 / 739 | `ADAPTER_FAILED` 739 | 8.34889 | 6.6663 | 8,330.649 / 14,239.414 / 14,858.204 | 1,172.8 | 0 / 0 |

All cells were overloaded: they rejected most offers, and actual offer rate fell below the target.
Success throughput rose from 3.65/s to 8.35/s across the CPU limits, while p99 overhead improved
from 35.2 seconds to 14.9 seconds. Each p99 remains far above the 200-ms goal. The percentile
includes failed requests and describes overload, not sustainable capacity. This is one run per CPU
limit, not the three repetitions specified by the full campaign.

Raw JSON files: `target/profiling/perf10-b39-minimum-aarch64-1vcpu.json`,
`target/profiling/perf10-b39-minimum-aarch64-2vcpu.json`, and
`target/profiling/perf10-b39-minimum-aarch64-4vcpu.json`.

Verdict: the minimum defined B39 workload does not demonstrate the adoption target on any tested
CPU limit. Other node counts, response sizes, rates, architectures, repetitions, and external
response connector validation remain pending.
