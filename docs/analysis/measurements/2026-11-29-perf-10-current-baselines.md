# Measurement: PERF-10 current PERF-08 baseline

- Commit: `2834d8f435771f2116bcd976128c4ce77eff19ee` (dirty: false; archived clean snapshot)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 physical / 18 logical cores, 51.54 GB RAM, macOS 27.0.1
- Features: `graph`
- Phase: current baseline after PERF-09

The source was exported with `git archive` from the clean baseline commit to
`/private/tmp/perf10-perf08-baseline`, separate from the dirty working tree. The six rows reuse the
PERF-08 workload revision, sizes, digests, 256 clients, 500 offered calls/s, and 60-second load
window. Raw JSON remains in the ignored `target/profiling/perf10-perf08-current/` directory.

## Command

Run sequentially from the archived source snapshot:

```sh
for nodes in 10 20 40; do
  for payload in 1024 65536; do
    env CARGO_TARGET_DIR=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/perf10-perf08-current-build \
      FLEKTOR_BENCH_LANE=stateless_load FLEKTOR_BENCH_NODES="$nodes" \
      FLEKTOR_BENCH_PAYLOAD_BYTES="$payload" FLEKTOR_BENCH_CLIENTS=256 \
      FLEKTOR_BENCH_RATE=500 FLEKTOR_BENCH_SECONDS=60 \
      FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph \
      cargo run -p flektor-app-benchmarks --release --bin host_public_benchmark \
      -- --output "/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf10-perf08-current/n${nodes}-p${payload}.json"
  done
done
```

## Timing and outcome

| Lane | Nodes / output bytes | p50 ms | p95 ms | p99 ms | Throughput calls/s | Successful / failed | Process CPU ms | Peak RSS bytes | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| `stateless_load` | 10 / 1,024 | 11.186 | 20.628 | 27.728 | 499.998 | 15,772 / 14,228 | 101,677 | 630,423,552 | `sha256:972cdc4c49b6542934aef7e24ecb49c6a18700f920e49e25efdbce8e2a03036d` |
| `stateless_load` | 10 / 65,536 | 11.399 | 28.623 | 38.580 | 499.992 | 15,020 / 14,980 | 169,686 | 993,984,512 | `sha256:800fc69e74f7992f377518e04ce9578ba37b0ef69e50f7d89eb8242b4bcdf041` |
| `stateless_load` | 20 / 1,024 | 1,740.664 | 2,997.168 | 3,290.271 | 144.750 | 4,948 / 3,737 | 241,900 | 2,819,832,576 | `sha256:a6d1a64af6acce0ec261a27d7dff79b874a429b847349674ddd2cc3b62346b2e` |
| `stateless_load` | 20 / 65,536 | 1.229 | 1.358 | 661.732 | 491.040 | 230 / 29,233 | 51,364 | 748,519,424 | `sha256:ae892531f4e6a20503640d207117bcd7cc0c5fa651be15111f0f018efddb9eca` |
| `stateless_load` | 40 / 1,024 | 8,099.268 | 9,381.980 | 9,723.094 | 35.932 | 1,932 / 224 | 258,084 | 3,616,800,768 | `sha256:51268bcce3888cace90d253af4517308d339eecc2d10fce79c2025bc78ed0b23` |
| `stateless_load` | 40 / 65,536 | 1.277 | 1.418 | 88.313 | 473.138 | 135 / 28,254 | 61,817 | 873,381,888 | `sha256:3e807cbffb39ae996d8f1b24c3eeba4aa5ecfb4b11bf6be27c9003e9ce973df4` |

The final PERF-08 session recorded nonlinear p50 scaling under this offered rate. This current rerun
still has overloaded rows. Failure latency is included in the percentiles: fast failed requests pull
the 20-node / 64-KiB and 40-node / 64-KiB p50 below 2 ms even though nearly all completed calls
failed. The endpoint p50 slope is `k = 4.750` for 1-KiB outputs and `k = -1.579` for 64-KiB outputs;
the latter is an overload/failure artifact. Do not interpret either slope as clean scaling evidence
or sustainable capacity.

The six workload digests match the PERF-08 final snapshot. The raw records report successful Host
shutdown for all cases. No DHAT run was repeated: this session reruns only the PERF-08 timing matrix.
