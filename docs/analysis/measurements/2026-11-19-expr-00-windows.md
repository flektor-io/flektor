# Measurement: EXPR-00 B01-B06

- Commit: `6af0e69c9f837316ce235051cc54a9fb05d00f96` (dirty: false)
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, target `x86_64-pc-windows-msvc`, profile `release`
- Machine: AMD Ryzen 7 7700X 8-Core Processor, 8 cores / 16 threads, 29,698,949,120 bytes RAM (27.7 GiB), Windows 10 Pro 26H2 build 26300.9974
- Features: default expression profile for timing; `--no-default-features --features expressions,alloc-profile` for DHAT allocation runs
- Command:

  ```powershell
  $env:CARGO_TARGET_DIR = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\expr-before-target'
  $env:FLEKTOR_BENCH_WARMUP = '100'
  $env:FLEKTOR_BENCH_ITERATIONS = '1000'
  cargo run --release --offline --manifest-path target\profiling\expr-harness-before\Cargo.toml --bin expression_benchmark -- --output target\profiling\expr-before-timing.json
  ```

- Phase: before

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| scalar | 1 | 300 | 300 | 212,000 | 6,000 | `sha256:a69703bcf6237b33f4e725b64da23c87aff37b3099433d4e9e2f064ecc19bb1c` |
| text | 1 | 400 | 400 | 246,000 | 10,000 | `sha256:f56636c6fb58f3713747b872c6a2e70a3794632723e393f8c44ae7d7fda3a467` |
| collection | 256 | 176,900 | 307,700 | 573,827,000 | 5,127,000 | `sha256:e0b5757ef5c6b7f64a2c03ab236ad9ff6eea0428aacb2685163bd05565284a2d` |
| mixed | 64 numbers + 256 items | 50,500 | 83,600 | 183,894,000 | 1,377,000 | `sha256:3bb8f272c4338d322c3477449926646f53d9471037bbe0cd364a9034514eb7ea` |
| folded | 1 | 800 | 900 | 434,000 | 14,000 | `sha256:1716d2427f677c930b22a09bc5b1bb7b1573a9437b6e6236121bf334fbde839d` |
| budget_overhead control | 1 | 500 | 500 | 212,000 | 6,000 | `sha256:223cc947e331707e15aa0c2d3a388ce771a2b633c39df97f8b82efb535bf714c` |

Allocation totals come from separate DHAT process runs, one process per lane, with the same warmup and
iteration settings. The release timing run passed all fixtures. The baseline commit is the clean
baseline named by EXPR-00; the external harness uses the benchmark source added by this RFC and only
calls APIs present at that baseline.

Verdict: the baseline is retained as historical evidence. WP8 after timing and allocation runs are
deferred under the session direction to omit performance work. A clean build of the historical
implementation candidate could not be reproduced because its clean checkout fails on unresolved
`BatchRecovery*` facade exports before the benchmark runs. No after timings, allocation comparison, or
performance claim is made. The `budget_overhead` row is a control lane; this API has no evaluator mode
without budget checks, so the row does not isolate budget-check cost.

Command to resume WP8 if performance measurement returns to scope:

```powershell
$env:CARGO_TARGET_DIR = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\expr-after-target'
$env:FLEKTOR_BENCH_WARMUP = '100'
$env:FLEKTOR_BENCH_ITERATIONS = '1000'
cargo run --release --offline --manifest-path target\profiling\expr-harness-after\Cargo.toml --bin expression_benchmark -- --output target\profiling\expr-after-timing.json
```

Allocation runs use the same command with `--no-default-features --features expressions,alloc-profile`
and one invocation per lane, setting `FLEKTOR_BENCH_ALLOC_LANE` and `FLEKTOR_DHAT_OUTPUT` to the
lane-specific values under `target/profiling/`.
