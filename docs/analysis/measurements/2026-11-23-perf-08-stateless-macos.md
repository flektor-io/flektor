# Measurement: PERF-08 stateless load and allocation

- Commit: `0f2b4e7b3654bcbe8e9d3affed8043832c79536e` (dirty: false; isolated measurement checkpoint)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 physical / 18 logical cores, 51.54 GB RAM, macOS 27.0.1
- Features: `graph` for timing; `graph,alloc-profile` for DHAT
- Phase: before

The checkpoint is descended from clean implementation HEAD `561bb6b54c5b14c189594323ec362757da6c2baf` and contains only the PERF-08 benchmark-fixture correction: explicit sequential edges to `core.end`, plus workload revision `stateless-load-perf08-v2`. No runtime implementation changed. The corrected fixture test passed (1 test). All six load runs used 256 clients, 500 offered requests/s, and a 60-second load.

## Commands

Timing matrix (run sequentially from the clean measurement worktree):

```sh
for nodes in 10 20 40; do
  for payload in 1024 65536; do
    env CARGO_TARGET_DIR=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/perf08-macos-2026-11-23 \
      FLEKTOR_BENCH_LANE=stateless_load FLEKTOR_BENCH_NODES="$nodes" \
      FLEKTOR_BENCH_PAYLOAD_BYTES="$payload" FLEKTOR_BENCH_CLIENTS=256 \
      FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
      FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph \
      cargo run -p flektor-app-benchmarks --release --bin host_public_benchmark \
      -- --output "/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf08/n${nodes}-p${payload}.json"
  done
done
```

Allocation profile (separate process; DHAT timing is not used for latency comparisons):

```sh
env CARGO_TARGET_DIR=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/perf08-macos-2026-11-23 \
  FLEKTOR_BENCH_LANE=stateless_alloc FLEKTOR_BENCH_NODES=20 \
  FLEKTOR_BENCH_PAYLOAD_BYTES=1024 FLEKTOR_BENCH_CLIENTS=256 \
  FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
  FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph,alloc-profile \
  FLEKTOR_DHAT_OUTPUT=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf08/stateless-alloc.json \
  cargo run -p flektor-app-benchmarks --release --features alloc-profile \
  --bin host_public_benchmark \
  -- --output /Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf08/stateless-alloc-result.json
```

## Timing results

| Lane | Size (nodes / output bytes) | p50 ns | p95 ns | alloc bytes | alloc blocks | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `stateless_load` | 10 / 1,024 | 559,487,625 | 1,510,118,167 | — | — | `sha256:972cdc4c49b6542934aef7e24ecb49c6a18700f920e49e25efdbce8e2a03036d` |
| `stateless_load` | 10 / 65,536 | 2,260,748,000 | 2,930,244,541 | — | — | `sha256:800fc69e74f7992f377518e04ce9578ba37b0ef69e50f7d89eb8242b4bcdf041` |
| `stateless_load` | 20 / 1,024 | 2,238,496,834 | 3,896,329,916 | — | — | `sha256:a6d1a64af6acce0ec261a27d7dff79b874a429b847349674ddd2cc3b62346b2e` |
| `stateless_load` | 20 / 65,536 | 6,248,586,875 | 8,114,122,708 | — | — | `sha256:ae892531f4e6a20503640d207117bcd7cc0c5fa651be15111f0f018efddb9eca` |
| `stateless_load` | 40 / 1,024 | 6,274,646,833 | 12,055,509,083 | — | — | `sha256:51268bcce3888cace90d253af4517308d339eecc2d10fce79c2025bc78ed0b23` |
| `stateless_load` | 40 / 65,536 | 22,265,583,250 | 29,031,341,792 | — | — | `sha256:3e807cbffb39ae996d8f1b24c3eeba4aa5ecfb4b11bf6be27c9003e9ce973df4` |
| `stateless_alloc` | 20 / 1,024 | — | — | 132,322,691 | 727,285 | `sha256:a6d1a64af6acce0ec261a27d7dff79b874a429b847349674ddd2cc3b62346b2e` |

DHAT reports total allocations for the single execution completed through the public SDK notification path. The six timing records contain no allocation profile.

## Load, CPU, and memory observations

| Nodes / bytes | p99 ns | Throughput calls/s | Submitted / successful / failed | Process CPU ms (start / stop / +2 s) | RSS bytes (start / peak / +2 s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 / 1,024 | 1,652,008,833 | 338.09 | 20,286 / 7,592 / 12,694 | 233 / 161,482 / 162,928 | 35,291,136 / 3,148,611,584 / 3,168,387,072 |
| 10 / 65,536 | 2,982,062,584 | 121.17 | 7,270 / 4,977 / 2,293 | 229 / 171,216 / 175,711 | 50,823,168 / 4,880,416,768 / 4,930,715,648 |
| 20 / 1,024 | 4,305,981,458 | 115.28 | 6,917 / 3,425 / 3,492 | 236 / 157,162 / 162,057 | 38,191,104 / 4,932,583,424 / 5,032,230,912 |
| 20 / 65,536 | 8,232,039,458 | 44.85 | 2,691 / 1,991 / 700 | 252 / 173,453 / 179,015 | 80,642,048 / 12,959,416,320 / 13,034,881,024 |
| 40 / 1,024 | 12,375,864,959 | 42.80 | 2,568 / 1,251 / 1,317 | 258 / 169,466 / 174,372 | 46,956,544 / 8,096,268,288 / 8,138,326,016 |
| 40 / 65,536 | 34,286,350,875 | 14.85 | 891 / 717 / 174 | 297 / 207,647 / 213,228 | 183,664,640 / 30,494,752,768 / 30,382,882,816 |

The generator offered approximately 30,000 requests per run. The 256-client cap, target rate, and observed completion time limited submitted work; failures are included in latency percentiles. The rows therefore characterize overload behavior on this host and are not sustainable-capacity claims.

Scaling slope k, using p50 across 10, 20, and 40 nodes:

- 1,024-byte outputs: `k = 1.744` (quadratic-like).
- 65,536-byte outputs: `k = 1.650` (super-linear).

Verdict: confirmed for this Mac workload: under a fixed 500 requests/s offered load, latency grows super-linearly and a portion of submitted calls do not produce the expected result. The before profile is a local comparison point only; the after run must use this same machine, toolchain, features, node/payload digests, and workload revision.

Raw JSON and DHAT output remain under ignored `target/profiling/perf08/`.

## Final cumulative snapshot (WP2–WP6)

- Source revision: the dirty working tree based on `561bb6b54c5b14c189594323ec362757da6c2baf`, after WP2–WP6 and the benchmark result-preservation fix. This is a cumulative result; it does not isolate WP3, WP4, WP5, or WP6.
- Toolchain, target, host, workload revision, node/payload combinations, offered rate, and duration: same as WP1. Each case used a fresh release process, 256 clients, a 500 requests/s offer, and 60 seconds of load. The workflow digests match the WP1 records.
- The initial final-matrix attempt for 40 / 65,536 bytes completed load but host shutdown returned an error and discarded the metrics. The harness now writes the measured result and records shutdown success; the rerun completed with `hostCloseSucceeded: true`. Five other final-matrix commands exited successfully before that harness fix.
- The unprivileged loopback startup attempt was blocked by sandbox networking and produced no sample; the same command succeeded with local-listener permission. These are execution notes, not benchmark samples.

| Nodes / bytes | p50 ns | p95 ns | p99 ns | Throughput calls/s | Submitted / successful / failed | Process CPU ms (start / stop / +2 s) | RSS bytes (start / peak / +2 s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 / 1,024 | 193,830,250 | 837,255,250 | 973,567,417 | 466.76 | 28,006 / 11,965 / 16,041 | 234 / 101,674 / 102,031 | 34,766,848 / 3,137,961,984 / 3,145,023,488 |
| 10 / 65,536 | 827,150,500 | 1,514,529,166 | 1,571,041,959 | 289.74 | 17,385 / 8,514 / 8,871 | 214 / 109,802 / 111,189 | 43,532,288 / 3,478,536,192 / 3,503,063,040 |
| 20 / 1,024 | 750,484,417 | 2,060,288,000 | 2,401,944,542 | 253.83 | 15,230 / 5,680 / 9,550 | 207 / 98,054 / 98,877 | 35,815,424 / 6,273,204,224 / 6,312,542,208 |
| 20 / 65,536 | 3,470,666,250 | 4,421,103,584 | 4,482,712,291 | 78.10 | 4,686 / 3,497 / 1,189 | 213 / 120,623 / 124,705 | 52,920,320 / 4,779,851,776 / 4,895,719,424 |
| 40 / 1,024 | 3,533,147,292 | 6,596,481,167 | 6,695,556,541 | 67.17 | 4,030 / 2,309 / 1,721 | 229 / 97,272 / 100,372 | 37,617,664 / 8,140,554,240 / 8,304,787,456 |
| 40 / 65,536 | 13,536,583,042 | 14,385,869,292 | 14,954,176,417 | 23.10 | 1,386 / 1,216 / 170 | 290 / 170,561 / 176,304 | 70,811,648 / 5,392,351,232 / 5,467,799,552 |

The final separate one-execution DHAT run recorded 54,876,619 allocated bytes in 299,772 blocks. The WP1 allocation run recorded 132,322,691 bytes in 727,285 blocks; WP2 recorded 124,560,700 bytes in 686,711 blocks. The final total is 58.5% below WP1 and 55.9% below WP2. The profiled run is a single notification-completed public SDK execution; its timing is not used for load comparisons.

Against WP1, final cumulative p50 improved by 39.2–66.5% and throughput rose by 38.1–139.1% across the six cases. Peak RSS ranged from 82.3% lower to 27.2% higher. All six runs still included unsuccessful requests under the 500 requests/s offered load. Treat these as local overload measurements, not sustainable-capacity claims or per-WP attribution.

Raw final JSON and DHAT output remain under ignored `target/profiling/perf08/final/`.

## After WP2

- Commit: `561bb6b54c5b14c189594323ec362757da6c2baf` (`dirty: true`; PERF-08 WP2 source changes were present in the measured working tree).
- Toolchain, target, host, features, workflow revision, and workload parameters: same as the before run.
- The six load runs each used a fresh process and registered Host. Their workflow digests match the corresponding before-run digests.
- The first sandboxed startup could not bind the embedded loopback listener. The same run succeeded with local-listener permission; no timing sample from the failed startup was recorded.

| Nodes / bytes | p50 ns | p95 ns | p99 ns | Throughput calls/s | Submitted / successful / failed | Process CPU ms (start / stop / +2 s) | RSS bytes (start / peak / +2 s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 / 1,024 | 991,021,208 | 1,656,893,958 | 1,752,268,042 | 248.16 | 14,890 / 7,844 / 7,046 | 235 / 166,884 / 168,963 | 34,471,936 / 1,047,117,824 / 1,053,507,584 |
| 10 / 65,536 | 2,392,674,709 | 2,989,595,708 | 3,029,845,625 | 111.97 | 6,718 / 5,059 / 1,659 | 220 / 190,739 / 193,687 | 44,433,408 / 1,381,449,728 / 1,388,806,144 |
| 20 / 1,024 | 3,197,135,458 | 4,281,253,459 | 4,488,142,792 | 87.18 | 5,231 / 3,492 / 1,739 | 229 / 165,477 / 169,076 | 35,454,976 / 2,134,835,200 / 2,166,046,720 |
| 20 / 65,536 | 7,653,913,542 | 8,092,257,584 | 8,192,013,125 | 38.87 | 2,332 / 2,036 / 296 | 230 / 208,022 / 214,996 | 57,344,000 / 2,079,014,912 / 2,099,560,448 |
| 40 / 1,024 | 9,427,362,209 | 12,832,374,834 | 12,894,203,875 | 28.80 | 1,728 / 1,374 / 354 | 260 / 183,426 / 189,345 | 37,617,664 / 2,139,947,008 / 2,212,937,728 |
| 40 / 65,536 | 23,519,226,792 | 24,494,084,916 | 24,652,280,541 | 15.38 | 923 / 843 / 80 | 300 / 256,748 / 264,672 | 74,579,968 / 3,254,943,744 / 3,281,682,432 |

The separate one-execution DHAT run recorded 124,560,700 allocated bytes in 686,711 blocks, compared with 132,322,691 bytes in 727,285 blocks before WP2. Its timing is not used for the latency comparison.

Peak RSS fell by 56.7–89.3% across the six load cases. The latency and throughput result is mixed: p50 increased for all cases (5.6–77.1%), throughput fell for five cases (7.6–32.7%) and rose 3.6% for 40 nodes / 64 KiB. At 10–40 nodes with 1 KiB outputs, throughput fell 24.4–32.7%. The workload is overloaded at a 500 calls/s offer, so these numbers describe this host's overload behavior rather than sustainable capacity. WP2 reduces retained memory as intended, but its lock and map changes have not established the expected throughput improvement; subsequent package measurements must keep this tradeoff visible.

Raw JSON and DHAT output remain under ignored `target/profiling/perf08/`.
