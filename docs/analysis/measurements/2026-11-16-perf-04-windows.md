# Measurement: PERF-04 B12, B17-B19

- Commit: `25263842f97aa63b124482d0c36559294eb37013` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `x86_64-pc-windows-msvc`, release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `campaign-metrics` for timing; `campaign-metrics,alloc-profile` for DHAT
- Phase: after

## Commands

Timing binaries were built in a dedicated target directory from a clean archive checkout of the implementation commit:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf04-after-timing'
$env:GIT_DIR='.git'
$env:GIT_WORK_TREE='target/perf04-after-source-2526384'
$env:GIT_INDEX_FILE='target/perf04-after-2526384.index'
cargo build --jobs 1 -p flektor-app-benchmarks --release --locked --bin activation_cost_benchmark --bin runtime_benchmark --features campaign-metrics
~~~~

Each timing invocation used release, warmup 3, five measured iterations, and features `campaign-metrics`. The exact matrix driver was:

~~~~powershell
$root=(Resolve-Path .).Path
$env:GIT_DIR=Join-Path $root '.git'
$env:GIT_WORK_TREE=Join-Path $root 'target/perf04-after-source-2526384'
$env:GIT_INDEX_FILE=Join-Path $root 'target/perf04-after-2526384.index'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$outDir=Join-Path $root 'target/profiling/perf04-after'
$cases=@(
  @{Bin='activation_cost_benchmark';Lane='attempt_materialization';Sizes=@(128,1024,8192)},
  @{Bin='activation_cost_benchmark';Lane='chain_execution';Sizes=@(16,256)},
  @{Bin='runtime_benchmark';Lane='broker_select';Sizes=@(1,16,256)},
  @{Bin='runtime_benchmark';Lane='metrics_emit';Sizes=@(1,4,16)}
)
foreach ($case in $cases) {
  $bin=Join-Path $root "target/perf04-after-timing/release/$($case.Bin).exe"
  foreach ($size in $case.Sizes) {
    $env:FLEKTOR_BENCH_LANE=$case.Lane
    $env:FLEKTOR_BENCH_SIZE=[string]$size
    $output=Join-Path $outDir "after-$($case.Lane)-$size.json"
    & $bin --output $output
    if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: $($case.Lane) size $size" }
  }
}
~~~~

The allocation binaries were built separately so DHAT did not affect timing:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf04-after'
$env:GIT_DIR='.git'
$env:GIT_WORK_TREE='target/perf04-after-source-2526384'
$env:GIT_INDEX_FILE='target/perf04-after-2526384.index'
cargo build --jobs 1 -p flektor-app-benchmarks --release --locked --bin activation_cost_benchmark --bin runtime_benchmark --features campaign-metrics,alloc-profile
~~~~

The four allocation profiles ran in separate processes with `campaign-metrics,alloc-profile`. The driver used the same Git environment and output directory as the timing matrix, plus this case list:

~~~~powershell
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$cases=@(
  @{Bin='activation_cost_benchmark';Lane='attempt_materialization';Size=8192;Warmup=0;Iterations=1;Name='b17-attempt_materialization-8192'},
  @{Bin='runtime_benchmark';Lane='broker_select';Size=256;Warmup=0;Iterations=1;Name='b18-broker_select-256'},
  @{Bin='runtime_benchmark';Lane='metrics_emit';Size=16;Warmup=0;Iterations=1;Name='b19-metrics_emit-16'},
  @{Bin='activation_cost_benchmark';Lane='chain_execution';Size=256;Warmup=3;Iterations=5;Name='b12-chain_execution-256'}
)
foreach ($case in $cases) {
  $bin=Join-Path $root "target/perf04-after/release/$($case.Bin).exe"
  $env:FLEKTOR_BENCH_LANE=$case.Lane
  $env:FLEKTOR_BENCH_SIZE=[string]$case.Size
  $env:FLEKTOR_BENCH_WARMUP=[string]$case.Warmup
  $env:FLEKTOR_BENCH_ITERATIONS=[string]$case.Iterations
  $output=Join-Path $outDir "$($case.Name)-alloc-run.json"
  $env:FLEKTOR_DHAT_OUTPUT=Join-Path $outDir "$($case.Name).dhat.json"
  & $bin --output $output
  if ($LASTEXITCODE -ne 0) { throw "Allocation profile failed: $($case.Name)" }
}
~~~~

B17, B18, and B19 requested warmup 0 and one measured iteration; the parser normalizes zero to its default of 3, confirmed by the before and after JSON records. B12 used warmup 3 and five measured iterations. B12's DHAT capture took approximately five minutes.

The segmented B12 check launched 16 fresh `activation_cost_benchmark.exe` processes for size 256, each with warmup 3 and one measured iteration. Working set was sampled every 20 ms:

~~~~powershell
$root=(Resolve-Path .).Path
$env:GIT_DIR=Join-Path $root '.git'
$env:GIT_WORK_TREE=Join-Path $root 'target/perf04-after-source-2526384'
$env:GIT_INDEX_FILE=Join-Path $root 'target/perf04-after-2526384.index'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$env:FLEKTOR_BENCH_LANE='chain_execution'
$env:FLEKTOR_BENCH_SIZE='256'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$bin=Join-Path $root 'target/perf04-after-timing/release/activation_cost_benchmark.exe'
$segmentDirectory=Join-Path $root 'target/profiling/perf04-after/b12-chain_execution-256-segments'
$peakWorkingSets=@()
for ($segment=1; $segment -le 16; $segment++) {
  $outputPath=Join-Path $segmentDirectory ('segment-{0:D2}.json' -f $segment)
  $process=Start-Process -FilePath $bin -ArgumentList @('--output',$outputPath) -PassThru
  $peakWorkingSet=0L
  do {
    $process.Refresh()
    if (-not $process.HasExited) { $peakWorkingSet=[Math]::Max($peakWorkingSet,$process.WorkingSet64) }
    Start-Sleep -Milliseconds 20
  } while (-not $process.HasExited)
  if ($process.ExitCode -ne 0) { throw "Segment $segment exited with $($process.ExitCode)" }
  $peakWorkingSets += [pscustomobject]@{Segment=$segment;PeakWorkingSetBytes=$peakWorkingSet}
}
$peakWorkingSets | Export-Csv -NoTypeInformation -Encoding utf8 -Path (Join-Path $segmentDirectory 'working-set.csv')
~~~~

The before command requested warmup 0, but the benchmark parser rejects zero and records the default of 3; the after run matches that effective setting.

## Timing results

All 11 timing records are clean on this commit and match the corresponding PERF-00 workload digest.

| Lane | Size | p50 ns | p95 ns | Alloc bytes | Alloc blocks | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| B17 `attempt_materialization` | 128 | 6,500 | 6,600 | — | — | `sha256:d8ad42a89e9b00a4a635a49bb16741b593741016d15eccf7f9eaaf6937251223` |
| B17 `attempt_materialization` | 1,024 | 43,200 | 43,600 | — | — | `sha256:9588235830be68ac0f84a03ee39904542db63eae4228b505f56cb2fe6f3a5624` |
| B17 `attempt_materialization` | 8,192 | 454,600 | 457,500 | 412,305,133 | 2,396,201 | `sha256:21777692fd5b06c0764fcc9a65700eca230a8155732fe68b2d708401a725f4c2` |
| B12 `chain_execution` | 16 | 31,957,800 | 33,556,700 | — | — | `activation-cost-chain_execution-16` |
| B12 `chain_execution` | 256 | 1,638,111,100 | 1,666,264,500 | 89,089,590,551 | 507,267,674 | `activation-cost-chain_execution-256` |
| B18 `broker_select` | 1 | 7,700 | 7,900 | — | — | `sha256:975342f1b7fdfce79608889ad7885e38e8b5f6f4f6c9fa7fcba4512907956507` |
| B18 `broker_select` | 16 | 8,600 | 8,700 | — | — | `sha256:1dba31e9076a8d9ec1310927e38344499659ccba2a6aee1d6fdbb164c6d5f926` |
| B18 `broker_select` | 256 | 22,400 | 36,800 | 2,288,345 | 6,250 | `sha256:3c29abc05e7868f0ef48ee8e1381055033c558b4460cc23c18a0e9cc9310c60c` |
| B19 `metrics_emit` | 1 | 3,168,800 | 3,425,300 | — | — | `sha256:0f8a19f847653c08e6fc6569fe902634df5ffb695537a6360143fd1e17e34e01` |
| B19 `metrics_emit` | 4 | 871,200 | 883,500 | — | — | `sha256:a0afb44390a1c01bfed2cac12580128c61a9bb36b1569cc15c1cd3ff1c2c8702` |
| B19 `metrics_emit` | 16 | 869,400 | 932,900 | 8,784,467 | 329,575 | `sha256:c9f6a1d57c29e69b5099aa13213f6f6eea13c85311bf82dd8d943836dc7d672e` |

## Before/after allocation comparison

DHAT reports process-wide allocated bytes and blocks. The records use the same benchmark features and workload definitions as PERF-00.

| Lane | Before bytes / blocks | After bytes / blocks | Change |
| --- | ---: | ---: | --- |
| B17 `attempt_materialization` 8,192 | 412,146,012 / 2,412,662 | 412,305,133 / 2,396,201 | +0.04% bytes, -0.68% blocks |
| B18 `broker_select` 256 | 86,636,202 / 12,625 | 2,288,345 / 6,250 | -97.36% bytes, -50.50% blocks |
| B19 `metrics_emit` 16 | 8,784,699 / 329,575 | 8,784,467 / 329,575 | no meaningful change |
| B12 `chain_execution` 256 | 88,814,387,922 / 505,786,340 | 89,089,590,551 / 507,267,674 | +0.31% bytes, +0.29% blocks |

B17's process-wide profile does not meet the RFC's 50% allocation-reduction target. The 8,192-node fixture is constructed before the measured attempt, and DHAT covers that setup along with the operation, so these totals do not isolate per-attempt allocations. No aggregate allocation reduction is claimed; the focused tests verify the no-secret and secret paths preserve their results.

The B19 lane installs `CountingRecorder` through `metrics::with_local_recorder`; it does not exercise `OtlpMetricsRecorder`, `SeriesKey`, or the OTLP registry path described by E4. The before record (3,130,700 ns at one thread; 8,784,699 bytes and 329,575 blocks at 16 threads) therefore does not establish the finding. WP3 was rejected before implementation, as required by the RFC's measurement rule.

## Scaling and segmented B12

| Lane | Before slope k | After slope k | Verdict |
| --- | ---: | ---: | --- |
| B17 `attempt_materialization` | 1.02 | 1.02 | p50 at size 8,192 improved 11.21%; allocation target not met |
| B18 `broker_select` | 0.77 | 0.19 | p50 at 256 workers fell from 1,961,900 ns to 22,400 ns (87.6x lower); target met |
| B19 `metrics_emit` | -0.35 | -0.47 | rejected because the before lane does not measure the OTLP path |
| B12 `chain_execution` | 1.45 | 1.42 | no material change; B12 is retained as context for PERF-02 |

The 16 fresh-process B12 segments all passed commit, clean-tree, digest, size, and activation-count checks (256 nodes, 257 activations). The median and p95 per-segment p50 values were 1,587,148,300 ns and 1,695,622,700 ns; per-activation values were 6,175,674 ns and 6,597,753 ns. Peak working set was 1,388,261,376 bytes. PERF-00 recorded 1,596,192,200 ns / 1,683,462,400 ns per segment and 1,388,281,856 bytes peak working set.

The weighted-edge golden test verifies the unchanged desugared result for 64 arms. The readiness tests verify differential behavior, an 8,192-node chain, and deterministic cycle selection; these are correctness checks rather than timing campaigns.

Raw JSON and DHAT files, plus the B12 segment records and `working-set.csv`, are under the ignored `target/profiling/perf04-after/` directory.
