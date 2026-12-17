# Measurement: PERF-03 B08-B11

- Commit: a7cc23a61db217b142336356d05d6f273d1c6abb (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target x86_64-pc-windows-msvc, release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `campaign-metrics` for timing; `campaign-metrics,alloc-profile` for DHAT
- Phase: after

## Commands

The release binary was built in the dedicated target directory on D:. `campaign-metrics` matches
the PERF-00 timing feature set.

~~~~powershell
$env:CARGO_TARGET_DIR='D:\flektor-perf03-target'
$env:PROTOC='C:\ProgramData\anaconda3\Library\bin\protoc.exe'
cargo +1.97.1 build --release -p flektor-app-benchmarks --features campaign-metrics --bin replay_benchmark --locked
~~~~

The timing matrix used warmup 3 and five measured iterations. Each case was run in a separate
process and wrote one raw JSON record under the ignored `target/profiling/perf-03-windows-raw/`
directory.

~~~~powershell
$raw = 'target/profiling/perf-03-windows-raw'
New-Item -ItemType Directory -Force -Path $raw | Out-Null
$bin = 'D:\flektor-perf03-target\release\replay_benchmark.exe'
$env:FLEKTOR_BENCH_PROFILE = 'release'
$env:FLEKTOR_BENCH_FEATURES = 'campaign-metrics'
$env:FLEKTOR_BENCH_WARMUP = '3'
$env:FLEKTOR_BENCH_ITERATIONS = '5'
$lanes = @(
  @{Id='b08'; Lane='replay_validate'; Variable='FLEKTOR_BENCH_EVENT_COUNT'; Sizes=@(100,1000,10000)},
  @{Id='b10'; Lane='replay_cursor_forward'; Variable='FLEKTOR_BENCH_EVENT_COUNT'; Sizes=@(100,1000,10000)},
  @{Id='b11'; Lane='replay_state_size'; Variable='FLEKTOR_BENCH_SIZE'; Sizes=@(10,100,1000)},
  @{Id='b09'; Lane='replay_append'; Variable='FLEKTOR_BENCH_SIZE'; Sizes=@(50,200,800)},
  @{Id='b09'; Lane='replay_append_from'; Variable='FLEKTOR_BENCH_SIZE'; Sizes=@(50,200,800)}
)
foreach ($laneSpec in $lanes) {
  foreach ($size in $laneSpec.Sizes) {
    $env:FLEKTOR_BENCH_LANE = $laneSpec.Lane
    $env:FLEKTOR_BENCH_SIZE = '0'
    $env:FLEKTOR_BENCH_EVENT_COUNT = '0'
    [Environment]::SetEnvironmentVariable($laneSpec.Variable, [string]$size, 'Process')
    $out = Join-Path $raw "$($laneSpec.Id)-$($laneSpec.Lane)-$size.json"
    & $bin --output $out
    if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: $out ($LASTEXITCODE)" }
  }
}
~~~~

The allocation profile was a separate process with warmup 0 and one measured iteration:

~~~~powershell
$env:CARGO_TARGET_DIR='D:\flektor-perf03-target'
$env:PROTOC='C:\ProgramData\anaconda3\Library\bin\protoc.exe'
cargo +1.97.1 build --release -p flektor-app-benchmarks --features campaign-metrics,alloc-profile --bin replay_benchmark --locked
$env:FLEKTOR_BENCH_LANE='replay_validate'
$env:FLEKTOR_BENCH_EVENT_COUNT='10000'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$env:FLEKTOR_DHAT_OUTPUT='target/profiling/perf-03-windows-raw/b08-replay_validate-10000.dhat.json'
& 'D:\flektor-perf03-target\release\replay_benchmark.exe' --output target/profiling/perf-03-windows-raw/b08-replay_validate-10000-alloc.json
~~~~

## Timing

| Lane | Size | p50 ns | p95 ns | alloc bytes | alloc blocks | workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `replay_validate` | 100 | 105300 | 106600 | — | — | `sha256:a58d4f58e78b76bc863c5d2a4e40c1ec4b353599b9d034443d6ce332a1041c95` |
| `replay_validate` | 1000 | 938300 | 969700 | — | — | `sha256:cdca00fb7d020add86e6faa973cdeb6c6c9005188779677d8d43c85ff6738b2c` |
| `replay_validate` | 10000 | 8829600 | 9028700 | 163851846 | 2082355 | `sha256:29d5300a81316b09ef4d47c0f186d755685451407d4ee7bd8e96cd6f687dd944` |
| `replay_cursor_forward` | 100 | 175700 | 182100 | — | — | `sha256:a58d4f58e78b76bc863c5d2a4e40c1ec4b353599b9d034443d6ce332a1041c95` |
| `replay_cursor_forward` | 1000 | 1756100 | 1850600 | — | — | `sha256:cdca00fb7d020add86e6faa973cdeb6c6c9005188779677d8d43c85ff6738b2c` |
| `replay_cursor_forward` | 10000 | 17675300 | 19334100 | — | — | `sha256:29d5300a81316b09ef4d47c0f186d755685451407d4ee7bd8e96cd6f687dd944` |
| `replay_state_size` | 10 | 714000 | 740300 | — | — | `sha256:59659c042538fc0264d330cb99372cd2c41adb5a04485496428f700d9df7bdd2` |
| `replay_state_size` | 100 | 2220200 | 2280300 | — | — | `sha256:287c6017b2301899af7779b07ae0376f6fb4db7a44784f605267a77bf48dae77` |
| `replay_state_size` | 1000 | 10513700 | 11144400 | — | — | `sha256:14646c388b7c6a060e747d689fe73bd31f523792ea6f4329f0bc07dfcbdba79b` |
| `replay_append` | 50 | 1123200 | 1153100 | — | — | `sha256:a03f549831ec57d044f6c327df61d5e3b9f531a470238d5b26117f09f7403a3b` |
| `replay_append` | 200 | 14013700 | 15933500 | — | — | `sha256:831981911672af28909807601c197fdab7ed705a1bcd4c5048882d5d3602b17d` |
| `replay_append` | 800 | 208463000 | 222320800 | — | — | `sha256:6b5d6435cf19d29b2db5125ddf0ee5fc3507b3c3c75b96a59e398281f9412cc7` |
| `replay_append_from` | 50 | 203900 | 219100 | — | — | `sha256:a03f549831ec57d044f6c327df61d5e3b9f531a470238d5b26117f09f7403a3b` |
| `replay_append_from` | 200 | 813400 | 870400 | — | — | `sha256:831981911672af28909807601c197fdab7ed705a1bcd4c5048882d5d3602b17d` |
| `replay_append_from` | 800 | 3144900 | 3262800 | — | — | `sha256:6b5d6435cf19d29b2db5125ddf0ee5fc3507b3c3c75b96a59e398281f9412cc7` |

All timing records have `git.dirty=false`, commit `a7cc23a61db217b142336356d05d6f273d1c6abb`,
and matching PERF-00 workload digests for existing lanes. The new `replay_append_from` lane has the
same event digests as `replay_append`.

## Scaling and verdict

Scaling slope `k = log(t2/t0) / log(n2/n0)`:

| Lane | Sizes | Before k | After k | Verdict |
| --- | --- | ---: | ---: | --- |
| B08 `replay_validate` | 100–10000 events | 0.99 | 0.962 | Improved; p50 at 10,000 events is 4.29x lower |
| B10 `replay_cursor_forward` | 100–10000 events | 1.01 | 1.001 | Improved; p50 at 10,000 events is 4.45x lower |
| B11 `replay_state_size` | 10–1000 state entries | 0.77 | 0.584 | Improved; p50 is lower at all three sizes |
| B09 `replay_append` | 50–800 events | 1.92 | 1.884 | Quadratic-like growth remains; documented `append` still replays history |
| B09 `replay_append_from` | 50–800 events | n/a | 0.987 | Improved; below the `k < 1.3` target |

The B08 DHAT run reports 163,851,846 total allocated bytes in 2,082,355 blocks, versus 820,023,922
bytes and 7,062,509 blocks before. This is an 80.0% reduction in bytes and a 70.5% reduction in
blocks. DHAT distorts latency and its sample was not used for timing comparisons. The B11 total
still grows with state size because each persisted hash covers the complete state; the patch
application term no longer converts the whole state through `Value`.

The dedicated target was 2.23 GiB after the campaign. Raw JSON and DHAT output remain under the
ignored `target/profiling/perf-03-windows-raw/` directory.

## Pending validation

The Windows API generator command `./scripts/sync_generated.sh --write --only api` and
`./scripts/check.sh api` stopped in `flektor-assemble` with D17's
`include path ... is not a workspace file` error and produced no snapshot changes. The Windows
generated suite passed authoring semantic artifacts, then failed with
`schema is missing registry key listeners.engine.maxConnections`. The full `./scripts/check.sh`
passed the disk guard and stopped at the same D17 assembler error. The docs suite passed its
language and 1,852-link checks. Run the API generator, review its diff, then run
`./scripts/check.sh api`, `./scripts/check.sh generated`, and `./scripts/check.sh` on Linux.
