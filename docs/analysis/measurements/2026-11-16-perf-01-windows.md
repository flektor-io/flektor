# Measurement: PERF-01 Windows after, B01-B06

- Commit: `2159e86d3c2b1a4ad661d6d50f61279e68b82a98` (dirty: false for all records)
- Before commit: `f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `x86_64-pc-windows-msvc`, release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `campaign-metrics` for timing; `campaign-metrics,alloc-profile` for DHAT
- Phase: after
- Raw JSON and DHAT files: ignored `target/profiling/perf01-after/`

## Commands

The WinGet `protoc.exe` failed to start with Windows error 623. The Anaconda Protobuf 29.3 binary
worked when selected through `PROTOC`.

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf01-benchmarks'
$env:PROTOC='C:\ProgramData\anaconda3\Library\bin\protoc.exe'
cargo build --locked --release -p flektor-app-benchmarks --bin domain_benchmark --features campaign-metrics
~~~~

Timing used `FLEKTOR_BENCH_PROFILE=release`, warmup `3`, iterations `5`, and feature set
`campaign-metrics`. The executable was
`target/perf01-benchmarks/release/domain_benchmark.exe`. Each row below was run in a separate
process with these variables and its own `--output` file:

~~~~powershell
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$env:FLEKTOR_BENCH_LANE='<lane>'
$env:FLEKTOR_BENCH_SIZE='<size>'
target/perf01-benchmarks/release/domain_benchmark.exe --output target/profiling/perf01-after/timing/<lane>-<size>.json
~~~~

Allocation runs used a separate build and process for each lane, with warmup `0`, iterations `1`,
and feature set `campaign-metrics,alloc-profile`. The result JSON and DHAT output for each lane are
under `target/profiling/perf01-after/allocations/`.

~~~~powershell
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$env:FLEKTOR_DHAT_OUTPUT='target/profiling/perf01-after/allocations/<lane>-<size>.dhat.json'
target/perf01-benchmarks/release/domain_benchmark.exe --output target/profiling/perf01-after/allocations/<lane>-<size>.json
~~~~

## Timing results

Every row has `git.dirty=false` and its workload digest matches the PERF-00 before row for the same
lane and size.

| Lane | Size | p50 ns | p95 ns | Workload digest |
| --- | ---: | ---: | ---: | --- |
| `aggregate_count` | 1,000 | 26,100 | 26,200 | `sha256:5454ab09fc37cd4b5cea8510132f481c1f4adfb07ac3da35605b069e1d4d5f92` |
| `aggregate_count` | 10,000 | 174,000 | 182,000 | `sha256:10dff0d0f84c9be15393d2045608bdeac96d2a117b72ebe4dd985f8ad973d716` |
| `aggregate_distinct_unique` | 500 | 238,500 | 273,800 | `sha256:f1997d0aa53a56b13299d575bfbe91de5b8db76a0c207f01c28a9ed4190c87b2` |
| `aggregate_distinct_unique` | 2,000 | 1,546,300 | 1,571,500 | `sha256:0af2ed16749f0587937028f3d3a14973f60ffdc75aa37fab83a916a984301dae` |
| `aggregate_distinct_unique` | 8,000 | 6,960,900 | 7,130,400 | `sha256:bfa311422d1675c1efc8f11cd3d57ad57ae0931a3966dda6846935d7e94db78f` |
| `aggregate_distinct_duplicates` | 500 | 193,200 | 194,600 | `sha256:550ac4257a752336b3942d964b6ea26645461763e0aad5d054b66b03846a605f` |
| `aggregate_distinct_duplicates` | 2,000 | 1,077,400 | 1,117,000 | `sha256:014d5a923f21b35707a4f0666583c68987e757f82429a7643494cbed30aac3eb` |
| `aggregate_distinct_duplicates` | 8,000 | 5,010,200 | 5,604,800 | `sha256:e695097ad26fed33239229b7637020047aa3b5a0f410271001b13af3a2264af1` |
| `aggregate_sort_nested` | 1,000 | 12,817,400 | 13,581,200 | `sha256:1df1b0c443701d30ab0c61be352641e3fca8781974cb9b14a3afc5262f4a851a` |
| `aggregate_sort_nested` | 4,000 | 67,489,300 | 70,120,800 | `sha256:b802a6e07428a887e366b5d471fbe9499af6015b6db60613118b243bfed53a5d` |
| `aggregate_sort_nested` | 10,000 | 176,869,300 | 187,433,200 | `sha256:cea94565ad4086037ef829aea97ef7f182fb3dff172ba28136fd20be267264a1` |
| `schema_unique_items` | 200 | 24,000 | 24,300 | `sha256:e4a7edd25fef8d708ca500ecf71b15b53b353ac470c18b090a36ba1ac1ce1496` |
| `schema_unique_items` | 800 | 135,600 | 166,900 | `sha256:7e33a7d4139f8865b8d9af2d55928d82fa0d8a59e4cc7ebe0f5eac0d53bd7337` |
| `schema_unique_items` | 3,000 | 561,600 | 567,400 | `sha256:f4c84e4196b9ab64de7582792aea72cf74e05bcf5532ba0987ba82761c21261a` |
| `schema_pattern_properties` | 16 | 21,300 | 21,500 | `sha256:a52407ca320179d19b8502390e3bd1444ab9336f6e0ba84ee1f8ee2afc7c5896` |
| `schema_pattern_properties` | 64 | 85,100 | 158,900 | `sha256:f4c7dbcf5cbe08a247449006ada95923d409df7480075abfaa7b0a8808191ed1` |
| `schema_pattern_properties` | 256 | 337,000 | 341,900 | `sha256:c4c623014c46703446fd622f31f7ee3dd0f02970384b802ae3ee896f5649028d` |

## Allocation results

DHAT totals are cumulative allocations, not peak live bytes or latency. The `aggregate_count`
workload uses an array literal, so the expression resolver's source-value clone remains in this
measurement after the selected-value vector was removed.

| Lane | Size | Before bytes | After bytes | Before blocks | After blocks |
| --- | ---: | ---: | ---: | ---: | ---: |
| `aggregate_count` | 10,000 | 3,366,946 | 1,270,502 | 1,879 | 1,856 |
| `aggregate_distinct_unique` | 8,000 | 90,378,526,092 | 51,931,178 | 640,161,882 | 321,867 |
| `aggregate_distinct_duplicates` | 8,000 | 208,173,902 | 30,258,980 | 1,468,801 | 189,124 |
| `aggregate_sort_nested` | 10,000 | 6,467,985,828 | 814,236,468 | 46,577,980 | 5,361,883 |
| `schema_unique_items` | 3,000 | 2,508,653 | 2,971,479 | 16,860 | 22,865 |
| `schema_pattern_properties` | 256 | 300,777 | 274,253 | 4,499 | 2,467 |

## Slopes and verdicts

Slopes use the first and last p50 values and sizes. Before values are from the PERF-00 Windows
session; after values are from this session.

| Lane | Before k | After k | Result |
| --- | ---: | ---: | --- |
| B01 `aggregate_count` | 0.80 | 0.824 | p50 at 10,000 improved from 304,300 ns to 174,000 ns. Allocation bytes fell 62.27%, below the 80% target; the item-selection vector and item clones are gone, while the benchmark's literal-source clone remains. |
| B02 `aggregate_distinct_unique` | 2.01 | 1.217 | Meets both targets: k < 1.3 and 8,000-item p50 improved from 8,724,989,900 ns to 6,960,900 ns (about 1,253x lower). |
| B03 `aggregate_distinct_duplicates` | 1.04 | 1.174 | Rejected as an independent finding because the before slope is below 1.2. The shared WP1 implementation also lowers the 8,000-item p50 from 20,809,800 ns to 5,010,200 ns. |
| B04 `aggregate_sort_nested` | 1.14 | 1.140 | Meets both targets: 10,000-item p50 improved about 5.84x and allocation blocks fell 88.49%. |
| B05 `schema_unique_items` | 2.00 | 1.164 | Meets the slope target and the 3,000-item lane completes. Its benchmark validator uses the existing 10,000,000-step workload override; a separate test validates 5,000 unique values with the default 1,000,000-step limit. |
| B06 `schema_pattern_properties` | 1.01 | 0.996 | Meets both targets: 256-property p50 fell 8.30% and allocation blocks fell 45.17%. |

The B05 and B06 prescribed workloads contain no `$ref`, so WP4d reference-token caching was omitted.
No public API, canonical bytes, hashes, persisted state, contract fixtures, or fingerprint values
changed. `serde_json/preserve_order` focused tests passed for the new expression and schema hashing.

## Validation blockers

- `./scripts/check.sh api` and the one full `./scripts/check.sh` attempt stopped at the known Windows
  D17 assembler error: an include path is reported as not being a workspace file, with both paths
  redacted. Pending on Linux: `./scripts/check.sh api` and `./scripts/check.sh`.
- `./scripts/check.sh contracts` and `./scripts/check.sh generated` ran but failed on checked-in
  source/generated digest drift, including the authoring schema (`sha256:6ee1d2a1028fa75fbac29dcd0b3e0bff725811c1eb7334ada16614c927dbcd3d` expected versus
  `sha256:bd1aeb400694425bc3a9d559c53f78daa51f7fa4c1230fb8598e22064fef1d32` generated) and other
  generated contract metadata. These artifacts were not changed because PERF-01 does not authorize
  contract regeneration.
- `cargo fmt --all -- --check` reports the workspace's Unix newline expectation against this Windows
  checkout. The eight changed Rust files pass focused `rustfmt --check` with Windows newline style.
  Pending on Linux: `cargo fmt --all -- --check`.
- The release benchmark build initially selected the WinGet `protoc.exe`, which failed with Windows
  error 623. Rebuilding with Anaconda `libprotoc 29.3` succeeded; all 17 timing records and six DHAT
  records have the final commit SHA and `dirty=false`.

## Exact matrix invocations

These are the PowerShell loops used for the lane-size process invocations above.

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf01-benchmarks'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$exe=(Resolve-Path 'target/perf01-benchmarks/release/domain_benchmark.exe').Path
$outDir='target/profiling/perf01-after/timing'
$matrix=@(@{Lane='aggregate_count';Sizes=@(1000,10000)},@{Lane='aggregate_distinct_unique';Sizes=@(500,2000,8000)},@{Lane='aggregate_distinct_duplicates';Sizes=@(500,2000,8000)},@{Lane='aggregate_sort_nested';Sizes=@(1000,4000,10000)},@{Lane='schema_unique_items';Sizes=@(200,800,3000)},@{Lane='schema_pattern_properties';Sizes=@(16,64,256)})
foreach($case in $matrix){$env:FLEKTOR_BENCH_LANE=$case.Lane; foreach($size in $case.Sizes){$env:FLEKTOR_BENCH_SIZE=[string]$size; $out=Join-Path $outDir ("{0}-{1}.json" -f $case.Lane,$size); & $exe --output $out; if($LASTEXITCODE -ne 0){throw "Benchmark failed: $($case.Lane) size $size (exit $LASTEXITCODE)"}}}
~~~~

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf01-benchmarks'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$exe=(Resolve-Path 'target/perf01-benchmarks/release/domain_benchmark.exe').Path
$outDir='target/profiling/perf01-after/allocations'
$profiles=@(@{Lane='aggregate_count';Size=10000},@{Lane='aggregate_distinct_unique';Size=8000},@{Lane='aggregate_distinct_duplicates';Size=8000},@{Lane='aggregate_sort_nested';Size=10000},@{Lane='schema_unique_items';Size=3000},@{Lane='schema_pattern_properties';Size=256})
foreach($item in $profiles){$env:FLEKTOR_BENCH_LANE=$item.Lane; $env:FLEKTOR_BENCH_SIZE=[string]$item.Size; $stem="{0}-{1}" -f $item.Lane,$item.Size; $env:FLEKTOR_DHAT_OUTPUT=Join-Path $outDir ($stem+'.dhat.json'); $result=Join-Path $outDir ($stem+'.json'); & $exe --output $result; if($LASTEXITCODE -ne 0){throw "Allocation profile failed: $stem (exit $LASTEXITCODE)"}}
~~~~
