# Measurement: PERF-09 view_clone, journal_clone

- Commit: `77065a11ac3689944f1d1a9c7ce8b0bdbe9928d2` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `aarch64-apple-darwin`, profile release
- Machine: Apple M5 Pro, 18 physical / 18 logical cores, 51.54 GB RAM, macOS 27.0.1
- Features: `graph` for timing; `graph,alloc-profile` for DHAT
- Phase: before

The benchmark source and workload revision (`payload-ownership-perf09-v1`) were copied into an
isolated benchmark crate. Its `flektor-sdk` dependency points at a clean checkout of the commit
above. The recorded digest covers the logical fixture: serialized view bytes for `view_clone`, and
commands, notifications, opaque state bytes, and cursor for `journal_clone`. That lets the journal
fixture retain the same digest when its persisted owner changes.

## Commands

Timing matrix (100 warmups and 500 measured clones per lane):

```sh
for pair in "view_clone 1024" "view_clone 65536" "journal_clone 100" \
  "journal_clone 10000" "journal_clone 100000"; do
  read -r lane size <<EOF
$pair
EOF
  env CARGO_TARGET_DIR=/private/tmp/perf09-target \
    FLEKTOR_BENCH_REPO=/private/tmp/perf09-baseline \
    FLEKTOR_BENCH_LANE="$lane" FLEKTOR_BENCH_SIZE="$size" \
    FLEKTOR_BENCH_WARMUP=100 FLEKTOR_BENCH_ITERATIONS=500 \
    FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph \
    cargo run --release --locked --manifest-path \
      /private/tmp/perf09-baseline-bench/Cargo.toml -- \
      --output "/private/tmp/perf09-baseline-results/${lane}-${size}.json"
done
```

Allocation matrix (separate process, one warmup and one clone; DHAT timings are excluded):

```sh
for pair in "view_clone 1024" "view_clone 65536" "journal_clone 100" \
  "journal_clone 10000" "journal_clone 100000"; do
  read -r lane size <<EOF
$pair
EOF
  env CARGO_TARGET_DIR=/private/tmp/perf09-target \
    FLEKTOR_BENCH_REPO=/private/tmp/perf09-baseline \
    FLEKTOR_BENCH_LANE="$lane" FLEKTOR_BENCH_SIZE="$size" \
    FLEKTOR_BENCH_WARMUP=1 FLEKTOR_BENCH_ITERATIONS=1 \
    FLEKTOR_BENCH_PROFILE=release FLEKTOR_BENCH_FEATURES=graph,alloc-profile \
    FLEKTOR_DHAT_OUTPUT="/private/tmp/perf09-baseline-dhat/${lane}-${size}.dhat.json" \
    cargo run --release --locked --manifest-path \
      /private/tmp/perf09-baseline-bench/Cargo.toml --features alloc-profile -- \
      --output "/private/tmp/perf09-baseline-dhat/${lane}-${size}.json"
done
```

## Results

| Lane | Size | p50 ns | p95 ns | clone alloc bytes | clone alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `view_clone` | 1,024 output bytes | 4,041 | 4,125 | 50,769 | 125 | `sha256:b339d181dde2f8e4c51491918690251b95e61daec963de3f7c9f9463c980f9eb` |
| `view_clone` | 65,536 output bytes | 17,958 | 18,375 | 1,341,009 | 125 | `sha256:ba14a324b136407aabaa9330c323389e0f24daa4c3bb5297a585e0a9cf2d0823` |
| `journal_clone` | 100 commands | 42,917 | 51,417 | 673,553 | 2,632 | `sha256:a11daaf3dac4dfb5fb726936f124713bd0c7873a3c25610c3c823c9bccc67d32` |
| `journal_clone` | 10,000 commands | 4,518,792 | 6,003,667 | 60,509,153 | 260,032 | `sha256:687999729c48beb2f14260f5717fbf812985d388dbff5e5e3949c22b5e353cea` |
| `journal_clone` | 100,000 commands | 67,125,208 | 70,064,750 | 604,469,153 | 2,600,032 | `sha256:e118fefa3a7b53097a73bb7cfc8dbe2d53c5b3ee9e34cad76822a976235640f4` |

The clone allocation columns are the DHAT allocation counter delta around one clone. The whole
profile process also built the fixture. DHAT process totals and peak live bytes therefore appear
separately:

| Lane / size | process total bytes / blocks | peak live bytes | retained heap before clone |
| --- | ---: | ---: | ---: |
| `view_clone` / 1,024 | 404,527 / 1,273 | 169,166 | 85,645 |
| `view_clone` / 65,536 | 13,993,095 / 1,277 | 6,994,446 | 3,498,285 |
| `journal_clone` / 100 | 4,671,770 / 15,295 | 1,990,928 | 742,924 |
| `journal_clone` / 10,000 | 406,576,750 / 1,450,833 | 183,562,112 | 65,114,076 |
| `journal_clone` / 100,000 | 4,208,304,176 / 14,500,855 | 1,846,899,392 | 673,568,668 |

The view fixture has 20 nodes and 20 outputs (19 have no future consumer at completion); its payload
totals are 20,480 bytes and 1,310,720 bytes. Serialized view sizes are 26,497 and 1,316,737 bytes.
Journal payload totals are 18,515, 1,769,915, and 17,789,915 bytes; serialized view sizes are
43,204, 3,546,008, and 35,586,010 bytes.

Scaling slope `k = log(t2/t0) / log(n2/n0)`, calculated from p50: `view_clone k = 0.359`
(1,024–65,536 output bytes); `journal_clone k = 1.065` (100–100,000 commands).

Verdict: confirmed the pre-change deep-copy cost. The view clone allocation grows with payload size;
the journal clone is linear over the measured range. The profile is a local comparison point on one
host. Raw JSON and DHAT files remain under ignored `/private/tmp/perf09-baseline-results/` and
`/private/tmp/perf09-baseline-dhat/`.
