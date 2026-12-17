# Measurement: PERF-12 WP2 shared commit handle

**Status:** Evaluated and rejected on 2026-12-14. In two interleaved B39 repetitions, the shared
handle candidate lowered throughput by 9.35%, raised CPU per success by 10.87%, and raised p95/p99
engine overhead by 19.3%/17.9%. The temporary implementation was removed; no performance or
capacity improvement is claimed.

## Source and environment

- Baseline source: clean commit `35ba18dd8acb90e120c6e930dadcf075d06eb85a`; candidate source:
  the same commit with the temporary shared-handle change in a dirty working tree.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`; target `aarch64-unknown-linux-gnu`.
- Container: Debian 12, Linux ARM64, cgroup v2, 4 vCPU, 8 GiB, jemalloc, Docker Desktop 29.3.1
  on an Apple M5 Pro.
- Lane: `decision_load`, 120 nodes, 51,200-byte responses, seed 39, 25/s target, 50 clients,
  60-second warmup, 600-second measurement, HTTP destination concurrency 64 and no request-rate
  limit. All runs used workload digest
  `sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9`.
- Run order: candidate, baseline, candidate repeat, baseline repeat. No run reported errors or a
  generator rate limit.

## Results

CPU per success is process CPU divided by successful executions. Latency values are successful
engine-overhead percentiles.

| Source | Throughput/s | CPU s/success | p50 s | p95 s | p99 s | Peak RSS MiB | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Candidate 1 | 15.491 | 0.23170 | 2.872 | 3.422 | 3.676 | 1501.0 | 0 |
| Baseline 1 | 16.940 | 0.21088 | 2.648 | 2.779 | 3.134 | 1504.9 | 0 |
| Candidate 2 | 16.023 | 0.22416 | 2.815 | 3.023 | 3.168 | 1506.5 | 0 |
| Baseline 2 | 17.826 | 0.20030 | 2.508 | 2.623 | 2.671 | 1504.8 | 0 |
| Candidate mean | 15.757 | 0.22793 | 2.843 | 3.223 | 3.422 | 1503.7 | 0 |
| Baseline mean | 17.383 | 0.20559 | 2.578 | 2.701 | 2.902 | 1504.9 | 0 |

The candidate mean throughput is 9.35% lower and mean CPU per success is 10.87% higher. The
candidate also has 10.3% higher p50, 19.3% higher p95, and 17.9% higher p99 engine overhead, while
peak RSS is effectively unchanged. Both repetitions show the same direction; these results do not
justify retaining an additional shared-handle contract and copy-on-write view storage.

The candidate repetitions varied by 3.4% in throughput and the baseline repetitions by 5.1%.
Although the baseline itself varied, the candidate was slower in both interleaved pairs and its
mean CPU and latency were worse. The candidate therefore failed promotion.

## Candidate correctness and compatibility checks

The temporary change kept the public `Txn.snapshot: ExecutionView` field unchanged. The focused
Runtime test passed 1/1, verifying that the volatile store and commit result shared the same `Arc`
and that a later claim mutation did not modify the previously returned snapshot. The Runtime and
Contracts fast checks passed, and the public API snapshot check passed after the internal Runtime
transaction handle was separated from the public `Txn` type. Correctness did not establish a
performance benefit.

## Reproducibility

Raw reports are in `target/profiling/` and are intentionally not committed:

| Report | SHA-256 |
| --- | --- |
| `perf12-wp2-b39-120n-50k-candidate-1.json` | `44c1e4ca3496c63239ffa2256a8f0e247f4b2e7efa1d9f5f10b42a824a4ee260` |
| `perf12-wp2-b39-120n-50k-baseline-1.json` | `1587762443a34fdb003a5e8aa50a3d88b504382c4600d131725ede1a97a13339` |
| `perf12-wp2-b39-120n-50k-candidate-2.json` | `daba0e28b06feb54da5842cad293010679fcdd993fd42bcc8717ef31bf27e1bb` |
| `perf12-wp2-b39-120n-50k-baseline-2.json` | `f71a3f9ab4283353a4497d5785bc683f9fd0d754928b376e747fd216a24d1972` |

The candidate image ID was
`sha256:1661361a7cf2dbd1d8c2dc11c9a2f9da29e9600c09cfbdd6bf18e44b8736bfdb`; the clean baseline
image ID was `sha256:2bf88eda8593a9f37ea7b36e7e1c3cbfc0eb3aae7fa6c4522c6c2d6971f83aa2`.

