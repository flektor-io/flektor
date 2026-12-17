# Measurement: PERF-09 view_clone, journal_clone

- Commit: `ce935d34d6535f206605ae11a7f219dc26a7d466` (dirty: false; isolated implementation checkpoint)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 physical / 18 logical cores, 51.54 GB RAM, macOS 27.0.1
- Features: `graph` for timing; `graph,alloc-profile` for DHAT
- Phase: after

This clean isolated checkpoint contains the PERF-09 implementation and benchmark. It was measured
on the same host, with the same toolchain, feature sets, workload revision, and logical fixture
digests as the [before session](2026-11-24-perf-09-payload-ownership-before.md).

## Commands

Timing matrix (100 warmups and 500 measured clones per lane):

```sh
for pair in "view_clone 1024" "view_clone 65536" "journal_clone 100" \
  "journal_clone 10000" "journal_clone 100000"; do
  read -r lane size <<EOF
$pair
EOF
  env CARGO_TARGET_DIR=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target \
    FLEKTOR_BENCH_REPO=/private/tmp/perf09-after \
    FLEKTOR_BENCH_LANE="$lane" FLEKTOR_BENCH_SIZE="$size" \
    FLEKTOR_BENCH_WARMUP=100 FLEKTOR_BENCH_ITERATIONS=500 \
    FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph \
    cargo run --release --locked -p flektor-app-benchmarks --features graph \
      --bin payload_ownership_benchmark -- \
      --output "/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf09-after/${lane}-${size}-timing.json"
done
```

Allocation matrix (separate process, one warmup and one clone; DHAT timings are excluded):

```sh
for pair in "view_clone 1024" "view_clone 65536" "journal_clone 100" \
  "journal_clone 10000" "journal_clone 100000"; do
  read -r lane size <<EOF
$pair
EOF
  env CARGO_TARGET_DIR=/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target \
    FLEKTOR_BENCH_REPO=/private/tmp/perf09-after \
    FLEKTOR_BENCH_LANE="$lane" FLEKTOR_BENCH_SIZE="$size" \
    FLEKTOR_BENCH_WARMUP=1 FLEKTOR_BENCH_ITERATIONS=1 \
    FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph,alloc-profile \
    FLEKTOR_DHAT_OUTPUT="/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf09-after/${lane}-${size}.dhat.json" \
    cargo run --release --locked -p flektor-app-benchmarks \
      --features graph,alloc-profile --bin payload_ownership_benchmark -- \
      --output "/Users/dylanbarbona/Desktop/Proyectos/flektor-io/flektor/target/profiling/perf09-after/${lane}-${size}-alloc.json"
done
```

## Results

| Lane | Size | p50 ns | p95 ns | clone alloc bytes | clone alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `view_clone` | 1,024 output bytes | 1,583 | 1,625 | 14,851 | 56 | `sha256:b339d181dde2f8e4c51491918690251b95e61daec963de3f7c9f9463c980f9eb` |
| `view_clone` | 65,536 output bytes | 834 | 875 | 14,851 | 56 | `sha256:ba14a324b136407aabaa9330c323389e0f24daa4c3bb5297a585e0a9cf2d0823` |
| `journal_clone` | 100 commands | 458 | 500 | 1,163 | 14 | `sha256:a11daaf3dac4dfb5fb726936f124713bd0c7873a3c25610c3c823c9bccc67d32` |
| `journal_clone` | 10,000 commands | 167 | 209 | 1,163 | 14 | `sha256:687999729c48beb2f14260f5717fbf812985d388dbff5e5e3949c22b5e353cea` |
| `journal_clone` | 100,000 commands | 208 | 209 | 1,163 | 14 | `sha256:e118fefa3a7b53097a73bb7cfc8dbe2d53c5b3ee9e34cad76822a976235640f4` |

The clone allocation columns are the DHAT allocation counter delta around one clone. The process
totals also include fixture construction; they and peak live bytes are shown separately:

| Lane / size | process total bytes / blocks | peak live bytes | retained heap before clone |
| --- | ---: | ---: | ---: |
| `view_clone` / 1,024 | 322,994 / 1,069 | 133,464 | 85,861 |
| `view_clone` / 65,536 | 11,331,081 / 1,073 | 5,668,504 | 3,498,501 |
| `journal_clone` / 100 | 1,977,841 / 7,323 | 1,622,526 | 68,836 |
| `journal_clone` / 10,000 | 179,457,923 / 671,126 | 153,275,910 | 5,265,360 |
| `journal_clone` / 100,000 | 1,886,680,500 / 6,705,369 | 1,544,633,190 | 65,196,368 |

The view payload totals and serialized view sizes are unchanged from the before session: 20,480 /
1,310,720 payload bytes and 26,497 / 1,316,737 serialized bytes. Journal payload totals and logical
digests also match. Serialized journal view sizes are 20,750, 1,772,152, and 17,792,153 bytes; the
persisted shape now has one typed journal instead of the legacy duplicated generic JSON fixture.

Scaling slope `k = log(t2/t0) / log(n2/n0)`, calculated from p50: `view_clone k = -0.154`
(1,024–65,536 output bytes); `journal_clone k = -0.114` (100–100,000 commands). Across the sampled
sizes, clone allocations fell by 70.7–98.9% for views and 99.8–99.9998% for journals. The 20-node
linear view still retains all outputs: 19 of 20 have no future consumer at completion, and the
terminal output supplies the response.

Verdict: improved. View clones share immutable payloads, and journal clone allocation remains
constant across the measured sizes. This only measures clone cost; Code worker request serialization
and transport still process the full replay history. Raw JSON and DHAT files remain under ignored
`target/profiling/perf09-after/`.
