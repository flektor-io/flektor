# Measurement: MATH-00 decimal math lanes

- Commit: `83462522d3a18f3932548da249b6fd697180e672` (dirty: false at execution)
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, target `x86_64-pc-windows-msvc`, profile `release`
- Machine: AMD Ryzen 7 7700X, 16 logical processors, 29,698,949,120 bytes RAM, Windows 10 Pro 26H2 (build 26300)
- Features: `decimal`; allocation runs used `decimal,alloc-profile`
- Phase: after
- Workload digest: `sha256:c96f2d0233e670aca2ff64b0d5d5229437fabff65a48c14783ab0377a4aa8078`

## Commands

The release benchmark was built from the task worktree at the commit above with
`CARGO_TARGET_DIR=target/math00-benchmark-release`:

```powershell
cargo build --offline --release -p flektor-app-benchmarks --bin decimal_benchmark --no-default-features --features decimal
cargo build --offline --release -p flektor-app-benchmarks --bin decimal_benchmark --no-default-features --features decimal,alloc-profile
```

The committed checkout's `engine/ports/src/ports/mod.rs` has a pre-existing `BatchRecovery*`
reexport mismatch with the `Batch*` definitions, so the release build could not compile its
`flektor-host-api` dependency from a pristine checkout. For compilation only, the temporary worktree
used the current local reexport correction from that file. The file and the lockfile were restored to
the MATH-00 commit before running the executable; the run reported `dirty: false`. This correction
only changes type reexports and does not alter expression evaluation or benchmark code.

Timing run, from `target/math00-benchmark`, with the worktree clean:

```powershell
$env:FLEKTOR_BENCH_WARMUP = '1000'
$env:FLEKTOR_BENCH_ITERATIONS = '10000'
$env:FLEKTOR_BENCH_FEATURES = 'decimal'
& C:\Users\dylan\Desktop\Proyectos\flektor\target\math00-benchmark-release\release\decimal_benchmark.exe --output C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-19-math00-windows-after.json
```

Allocation runs used separate processes after the plan was compiled:

```powershell
$env:FLEKTOR_BENCH_WARMUP = '100'
$env:FLEKTOR_BENCH_ITERATIONS = '100'
$env:FLEKTOR_BENCH_FEATURES = 'decimal,alloc-profile'
$env:FLEKTOR_BENCH_ALLOC_LANE = 'evaluate_fast_decimal'
$env:FLEKTOR_DHAT_OUTPUT = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-19-math00-alloc-fast.json'
& C:\Users\dylan\Desktop\Proyectos\flektor\target\math00-benchmark-release\release\decimal_benchmark.exe --output C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\unused-alloc-fast.json
$env:FLEKTOR_BENCH_ALLOC_LANE = 'evaluate_wide_decimal'
$env:FLEKTOR_DHAT_OUTPUT = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\2026-11-19-math00-alloc-wide.json'
& C:\Users\dylan\Desktop\Proyectos\flektor\target\math00-benchmark-release\release\decimal_benchmark.exe --output C:\Users\dylan\Desktop\Proyectos\flektor\target\profiling\unused-alloc-wide.json
```

## Results

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `compile_fast_formula` | n/a | 600 | 600 | n/a | n/a | `c96f2d02…a8078` |
| `evaluate_fast_decimal` | n/a | 600 | 700 | 0 | 0 | `c96f2d02…a8078` |
| `evaluate_wide_decimal` | n/a | 2,700 | 2,700 | 0 | 0 | `c96f2d02…a8078` |
| `evaluate_existing_math` | n/a | 700 | 1,000 | n/a | n/a | `c96f2d02…a8078` |

The fast decimal addition and existing `$math` addition both use `a + b`; their observed p50 values
were 600 ns and 700 ns respectively. The 100 ns difference is one reported timing tick and does not
support a performance claim. The wide lane measures `a * b / 1e38` at precision 38. The RFC sets no
threshold and adds no CI gate.

WP0 representation spike results (ns/op; each candidate reported zero allocations):

| Candidate | add | mul | div | round | sqrt |
| --- | ---: | ---: | ---: | ---: | ---: |
| `i128` fast path | 1.08 | 1.09 | 6.90 | 9.08 (scale 6) | 476.07 |
| local fixed `I256` | 1.85 | 4.93 | 424.21 | 455.91 (scale 20) | 118,339.97 |
| `ethnum::I256` | 1.80 | 2.74 | 11.80 | 10.03 (scale 20) | 7,669.43 |

The comparison selected the `i128` fast path plus `ethnum::I256` for wide operations. The spike is a
candidate micro-workload and does not claim broad cross-library performance.

Raw artifacts are stored in ignored `target/profiling/`:

| Artifact | SHA-256 |
| --- | --- |
| `2026-11-19-math00-windows-after.json` | `8216eddf3059a185e185a8a057faed182a2ed0451082a8037a4005ef2602d9cd` |
| `2026-11-19-math00-alloc-fast.json` | `ee434f3f87ba7f6afa58b4fa6fb4db8163f93ad9b5cfa07684fc9e91806a2eda` |
| `2026-11-19-math00-alloc-wide.json` | `591dcd2a85bdbc98aa3c9eb8bad16b2edbb34f09bd5ebc45a98dc07a2a4787b8` |

Verdict: the implementation meets the expected zero-allocation result after compilation. The timing
lanes are recorded without a threshold-based verdict.
