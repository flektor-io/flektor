# Measurement: PERF-21 WP1 workflow-size curve (`decision_stages` and B39 `decision_load`)

- Commit: `2fad45621` (dirty: false).
- Toolchain: rustc 1.100.1 (20ddd0171 2026-11-25). In-process lane: `aarch64-apple-darwin`, release.
  B39 cell: `aarch64-unknown-linux-gnu` in the PERF-10 container, image `flektor-perf10:size-2fad45621`.
- Machine: Apple M5 Pro, macOS; Docker Desktop VM with 18 CPUs and about 7.65 GiB.
- Features: in-process lane `decision-workflow,stage-metrics,alloc-count`; container cell
  `decision-workflow,alloc-jemalloc`, 4 vCPU, two client threads, destination limits lifted.
- Commands:
  `FLEKTOR_BENCH_LANE=decision_stages FLEKTOR_BENCH_NODES=<n> FLEKTOR_BENCH_RESPONSE_BYTES=10240 FLEKTOR_BENCH_RATE=25 FLEKTOR_BENCH_CLIENTS=25 FLEKTOR_BENCH_HTTP_P50_MS=1 FLEKTOR_BENCH_HTTP_P95_MS=1 FLEKTOR_BENCH_HTTP_P99_MS=1 FLEKTOR_BENCH_STAGE_SAMPLES=20 FLEKTOR_BENCH_STAGE_WARMUP=3 decision_workflow_benchmark --output <file>`
  and, for the container cell, `run-perf10-container.sh` with `FLEKTOR_BENCH_RATE=1 FLEKTOR_BENCH_CLIENTS=2 FLEKTOR_BENCH_WARMUP=20 FLEKTOR_BENCH_SECONDS=60 FLEKTOR_BENCH_VCPUS=4`.
- Phase: baseline curve (no before/after claim). Two rounds, interleaved over the sizes. The sizes
  are short samples (20 measured executions per cell, seed 39, 10 240-byte responses, 1 ms external
  latency), chosen to keep the run short; rerun with more samples before a claim that depends on a
  small difference.

The generator accepts 320, 640 and 1000 nodes since this revision. At 1000 nodes the workflow has
more than 128 HTTP nodes, which exceeded the fault server's route cap; the cap is now 512.

## In-process lane (means of two rounds)

| Nodes | End-to-end p50 ms | CPU ms per execution | Blocks per execution | Bytes per execution (MB) | Peak live (MB) | Persist stage ms (summed) | Readiness candidates |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 75 | 106 | 877 165 | 154 | 44 | 204 | 128 |
| 120 | 260 | 487 | 4 556 879 | 737 | 118 | 2 322 | 469 |
| 320 | 1 417 | 2 164 | 23 381 485 | 3 632 | 300 | 29 805 | 1 301 |
| 640 | 4 933 | 6 255 | 78 184 695 | 12 302 | 540 | 113 994 | 2 618 |
| 1000 | 10 523 | 13 042 | 178 212 305 | 28 128 | 818 | 256 104 | 4 107 |

Round-to-round difference at 1000 nodes: CPU 12.99 versus 13.09 s (0.8%), bytes 0.08%, wall time 8.6%
(10 087 and 10 958 ms). At 320 nodes the wall time differs by 31% between rounds (1 225 and 1 610 ms)
and the CPU by 11%, so wall time at that size is noisy; the allocation counts differ by 0.2%.

Stage timers overlap between concurrent nodes, so the persist column is a sum over the
execution's commits, not a share of wall time.

## Fitted exponents, `cost = a·N^k`

| Quantity | k, 40–1000 | k, 40–320 | k, 320–1000 |
| --- | ---: | ---: | ---: |
| CPU per execution | 1.49 | 1.45 | 1.57 |
| Allocated bytes | 1.62 | 1.52 | 1.79 |
| Allocated blocks | 1.65 | 1.58 | 1.78 |
| End-to-end p50 | 1.56 | 1.41 | 1.76 |
| Peak live bytes | 0.91 | 0.92 | 0.88 |
| Persist stage time | 2.26 | 2.39 | 1.89 |

The exponents rise with size, so the fit over the whole range understates the cost at 1000 nodes.
Memory held is close to linear; allocation and CPU are super-linear. The persist stage, the commit
path of the state store, grows fastest: about 250 s of summed stage time per execution at 1000
nodes against 0.2 s at 40. The readiness counters grow linearly (4 107 candidates against 128, a
32-fold increase for 25 times the nodes).

## B39 cell in the container (1 execution/s, 4 vCPU, two rounds)

| Nodes | Successes (of 60 s) | Rejections | CPU s per success | Engine overhead p50 / p99 ms | RSS peak MiB | Throttled |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 60, 60 | 0, 0 | 0.050, 0.057 | 21.9 / 31.2 and 21.2 / 30.0 | 222, 217 | 0 |
| 120 | 60, 60 | 0, 0 | 0.186, 0.252 | 33.6 / 51.5 and 38.4 / 66.1 | 453, 434 | 0 |
| 320 | 60, 60 | 0, 0 | 1.006, 0.900 | 531.7 / 729.9 and 457.6 / 613.4 | 962, 943 | 0 |
| 1000 | 13, 12 | 47, 48 | 8.525, 8.843 | 8 175 / 9 061 and 8 753 / 9 626 | 840, 797 | 0 |

The fitted exponent of CPU per success between 40 and 320 nodes is 1.38. At 1000 nodes the cell does
not sustain even 1 execution per second: only about 0.2 per second complete and the client rejects
about 80% of the offers, with no CPU throttling. The execution is latency-bound (about 8 s of engine
overhead), not CPU-bound, so the ceiling at this size is below the first step of the PERF-21 ramp.
Under the breaking-point rule, 320 nodes already fails the 200 ms engine-overhead p99 limit at 1/s
(614 and 730 ms), so its maximum sustainable rate is below the first PERF-21 ramp step.

## Workload digests

| Nodes | Digest |
| ---: | --- |
| 40 | `sha256:74ccac3ba8e676a24d7d2e85e52dff9c91de18ac71b10ccf5829c68e30814316` |
| 120 | `sha256:b6c6541c26ed06ecf83b618d7fae22833839f7149661c1eaf7923e587c8f4557` |
| 320 | `sha256:1b1046f3722ca3cdd758fe8f68dc74adbec6104b6ff4c589ad2986127be8b48f` |
| 640 | `sha256:158e575758a42e46c931827e8da7c257b12a5cf6085cdc17e9d0dd963923660e` |
| 1000 | `sha256:328932cd6ef8f955cf603eed8065caec53d1acc75cf8ec577e360ddabc661322` |

Verdict: curve recorded; CPU and allocation scale with k between 1.5 and 1.8, and the persist
stage with k near 2. This supports the cost model of the
[workflow and concurrency analysis](../workflow-and-concurrency-scaling.md): a term that grows
faster than the node count sits in the commit path.

Notes: 20 measured executions per in-process cell and 60 s per container cell are short. The counts
are process-wide and include the in-process fault server. The in-process rows are macOS and the
container rows are Linux with jemalloc, so their absolute numbers are not comparable.
