# Measurement: PERF-12 WP5 step 2 (incremental retained-payload accounting)

**Status:** Evaluated and rejected on 2026-12-14. A four-cell B39 comparison at 120 nodes and
50-KiB responses showed no measurable throughput or CPU-per-success improvement. The candidate
implementation was removed; WP5 step 1 remains landed. No performance or capacity gain is claimed.

## Source and environment

- Base commit: `35ba18dd8acb90e120c6e930dadcf075d06eb85a`.
- Baseline source: clean archive of the base commit; candidate source: dirty working tree containing
  the temporary WP5 step-2 implementation.
- Toolchain: `rustc 1.100.1 (20ddd0171 2026-11-25)`; target `aarch64-unknown-linux-gnu`.
- Container: Debian 12, Linux ARM64, cgroup v2, 4 vCPU, 8 GiB, jemalloc, Docker Desktop 29.3.1
  on an Apple M5 Pro.
- Lane: `decision_load`, 120 nodes, 51,200-byte responses, seed 39, 25/s target, 50 clients,
  60-second warmup, 600-second measurement, HTTP destination concurrency 64 and no request-rate
  limit. Every run used workload digest
  `sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9`.
- Run order: candidate, baseline, candidate repeat, baseline repeat. The load generator was not
  rate-limited and all four runs reported zero errors.

## B39 comparison

CPU per success is process CPU divided by successful executions. Latency columns are successful
engine-overhead percentiles. The two-repeat means show the candidate 1.3% lower in throughput and
1.2% higher in CPU per success; both differences are within observed run-to-run variation.

| Source | Throughput/s | CPU s/success | p50 s | p95 s | p99 s | Peak RSS MiB | Errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Candidate 1 | 16.705 | 0.21381 | 2.644 | 3.085 | 3.340 | 1498.1 | 0 |
| Baseline 1 | 16.694 | 0.21397 | 2.670 | 2.998 | 3.145 | 1501.3 | 0 |
| Candidate 2 | 17.282 | 0.20663 | 2.572 | 2.883 | 3.073 | 1499.1 | 0 |
| Baseline 2 | 17.732 | 0.20158 | 2.493 | 2.760 | 3.368 | 1501.3 | 0 |
| Baseline mean | 17.213 | 0.20778 | 2.582 | 2.879 | 3.257 | 1501.3 | 0 |
| Candidate mean | 16.994 | 0.21022 | 2.608 | 2.984 | 3.207 | 1498.6 | 0 |

The observed throughput range within the candidate is 3.4%; the baseline range is 6.0%. The
candidate's mean end-to-end CPU per successful execution did not improve, and peak RSS was
effectively unchanged. This evidence does not justify retaining the additional accounting state or
its update paths.

## Native qualification

Before the B39 comparison, the temporary implementation was measured in the native
`decision_stages` lane at 25/s, 25 clients, 50 samples after five warmups, and 1-ms HTTP latency.
These candidate-only stage rows are diagnostic; they have no paired baseline and do not establish an
effect:

| Nodes | Response bytes | Workload digest | Store commit ms | CPU ms | End-to-end p50 ms | End-to-end p95 ms | Commits | Conflicts |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 120 | 51,200 | `sha256:18f1022f3df0d15aa4cc45a3b6be9206022bb1f0aa291b4148d2fa2fe02662e9` | 16.657 | 190.70 | 215.156 | 218.402 | 120 | 0 |
| 120 | 102,400 | `sha256:cf5ba4de23ec361413922b91cee8778c82f2c5dc183e7d7ea8882fef0ee317f7` | 16.567 | 187.20 | 215.272 | 218.148 | 120 | 0 |
| 160 | 51,200 | `sha256:e68f5878353228d69cbeffeabbc7bdf3c28aa6d4c8822cc5f8d1e07be2ef37eb` | 24.405 | 285.02 | 285.896 | 289.263 | 160 | 0 |
| 160 | 102,400 | `sha256:46832cfd230e8d4bc5e3401afefd2e4e716a10cd4fd608114e21590dc6567b9b` | 25.393 | 291.62 | 284.470 | 287.523 | 160 | 0 |

The temporary implementation passed the focused volatile suite (42 tests), the Runtime library
suite (1,211 passed, 1 ignored), and a 1,000-seed retained-byte differential test before removal.
The tests established accounting correctness for that candidate, not a performance benefit.

## Reproducibility

The raw reports are under `target/profiling/` and are intentionally not committed:

| Report | SHA-256 |
| --- | --- |
| `perf12-wp5-step2-b39-120n-50k-baseline.json` | `ad610f39d1fd5a606edff27aabf2605e39d51242ead1db6168e0d3ae7b8aa085` |
| `perf12-wp5-step2-b39-120n-50k-candidate.json` | `0a2cafc6d61f88882ce9f92a056c48b294778156ce37b3a66c36dac7378f9040` |
| `perf12-wp5-step2-b39-120n-50k-candidate-repeat-2.json` | `21bb5519108a8ecb3d21137d131000542824f2ee33732985b3b0ddd2f4d35d27` |
| `perf12-wp5-step2-b39-120n-50k-baseline-repeat-2.json` | `2f9e9364f53c298a214b622a390a4e71685fdf978ccc2fec215cf68ab6a7ea0e` |

The container runner was invoked with `decision_load`, 120 nodes, 51,200 response bytes, seed 39,
25/s, 50 clients, 60-second warmup, 600-second measurement, and `--cpus 4 --memory 8g`; candidate
and baseline were each repeated once. The candidate image digest was
`sha256:b6be96e57d85b43648eb737ef38ea01a3bc31538ac3e30e04463c0dadfe24e01`; baseline image digest
was `sha256:2bf88eda8593a9f37ea7b36e7e1c3cbfc0eb3aae7fa6c4522c6c2d6971f83aa2`.

