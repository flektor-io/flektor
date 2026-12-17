# Measurement: PERF-05 B20-B23 Windows after session

- Commit: `054fc0adf7ca5b54da610ecba9913f9d422ca60f` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `x86_64-pc-windows-msvc`, profile release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `postgres-integration` for B23; B20-B22 after timing was not available
- Phase: after (partial)

## Before rows and pending after measurements

Before values come from the [PERF-00 Windows baseline](2026-11-16-perf-00-windows.md), commit
`f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a`. B21's before workload did not inject storage latency.

| Lane | Size | Before p50 ns | Before p95 ns | After p50 ns | After p95 ns | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| B20 `stream_credit` | 64 | 56,500 | 56,800 | pending | pending | `sha256:16bb21d79c82001f333843b89964abcdbbcee3ab7c74351d2e798feef07ecdc9` |
| B21 `flow_control_release` | 10,000 | 76,666,446,500 | 78,039,268,300 | pending | pending | `sha256:2575a7ea6113be0402d30e3a67971cf10003620ae0d1d5904c3a5e136f3fc152` |
| B22 `entity_inbox` | 10,000 | 983,300 | 1,002,700 | pending | pending | `sha256:1bd27652c8b626a8d6672d90f0ae69e95c1e4e9975c05d9d89ca680e6e9e5603` |
| B23 `outbox_lease` | 1 | 1,224,000 | 1,957,800 | 1,414,200 | 2,186,500 | `sha256:d6e9516357a86d3b0713779ce77f5869ad9af6d9a99ba9cb5f87385437c3d9c4` |
| B23 `outbox_lease` | 64 | 19,111,000 | 19,838,300 | 2,809,000 | 2,964,100 | `sha256:e8a042d0ebf490ca7687e92bdae35d8e5e6f4083a3a627e2cfa8207b5d6770f5` |
| B23 `outbox_lease` | 1,000 | 279,051,100 | 303,791,200 | 63,175,800 | 66,155,800 | `sha256:222644da12adf525f3ce04eb3f2955473bf6b50cc90e2c2c66f410ca697a8aa8` |

For B23, the 1-job p50 is 0.87x the before latency (15.5% slower); 64 jobs is 6.80x faster and
1,000 jobs is 4.42x faster. The scaling slope across 1, 64, and 1,000 jobs is `k=0.786` before
and `k=0.550` after. The set-based update is verified separately by the statement-counting
PostgreSQL integration test.

B20, B21, and B22 after timing remain pending on Windows. Building the benchmark binary reaches a
workspace build script that invokes `protoc`; the only installed executable is
`C:\Users\dylan\AppData\Local\Microsoft\WinGet\Packages\Google.Protobuf_Microsoft.Winget.Source_8wekyb3d8bbwe\bin\protoc.exe`,
and even `protoc.exe --version` exits with Windows error 623 (system DLL relocation). No after
measurement is claimed. B21 also needs a matched 1 ms latency-injected before/after fixture: its
existing before lane uses an in-memory store without injected latency. The focused WP2 test does
pass and asserts one `get_many` call per page and zero individual `get` calls.

## B23 command and raw output

The campaign ran in a clean worktree at the implementation commit, with five measured iterations
for each batch size:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf05-validation'
$env:FLEKTOR_TEST_SERVICES='1'
$env:FLEKTOR_BENCH_LANE='outbox_lease'
$env:FLEKTOR_BENCH_ITERATIONS='5'
cargo test --jobs 1 --locked --release -p flektor-infrastructure-storage-postgres --test postgres_measurements -- --ignored --nocapture
~~~~

The test fixture places `available_at` one minute before the wall clock so a newly started Docker
container does not exclude prepared jobs while its clock catches up. Raw accepted JSON is under
`target/profiling/perf05-b23-after-final.raw.jsonl`. The dedicated
`target/perf05-validation` build tree measured 20.66 GiB after the campaign.

## Validation status

- Focused Windows test commands passed for all six WPs. The Redis suite passed 21 tests, the
  PostgreSQL outbox suite passed 4 tests, the scheduler suite passed 11 tests, and the entity
  filter passed 38 tests; the focused differential and batching tests each passed 1 test.
- `./scripts/check.sh docs` passed and checked 1,725 local Markdown links.
- `./scripts/check.sh api` did not run its API checks because `cargo-public-api 0.52.0` is not
  installed. The script printed the prerequisite command
  `cargo install cargo-public-api --version 0.52.0 --locked`; the tool was not installed.
- `./scripts/check.sh` passed the disk guard and then failed at SDK assembly after 6 seconds,
  reproducing DEV-00's Windows D17 failure in `flektor-assemble`.
- Full validation remains pending on Windows: `./scripts/check.sh` after resolving D17, and
  `./scripts/check.sh api` after installing the pinned `cargo-public-api` tool.

## Pending Windows commands

After installing a Windows-compatible `protoc.exe`, the exact pending B20/B22 timing commands
are:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf05-validation'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$env:FLEKTOR_BENCH_LANE='stream_credit'
foreach ($size in 8,64,512) { $env:FLEKTOR_BENCH_SIZE="$size"; cargo run --jobs 1 --locked --release -p flektor-app-benchmarks --features campaign-metrics --bin stream_runtime_benchmark -- --output "target/profiling/perf05-b20-after-$size.json" }
$env:FLEKTOR_BENCH_LANE='entity_inbox'
foreach ($size in 100,1000,10000) { $env:FLEKTOR_BENCH_SIZE="$size"; cargo run --jobs 1 --locked --release -p flektor-app-benchmarks --features campaign-metrics --bin runtime_benchmark -- --output "target/profiling/perf05-b22-after-$size.json" }
~~~~

B21's 20x p50 criterion remains unverified until both baseline and after runs use a matched 1 ms
`get`/`get_many` latency fixture. The existing before lane has no such fixture, and the present
structural test does not substitute for that timing result. Do not compare the existing B21 before
timing with an injected-latency after run.

Verdict: B23 improved for batches of 64 and 1,000; B20/B22 after timing and B21's latency target
remain pending. The before B21 lane confirms super-linear behavior (`k=2.10`) but does not satisfy
the RFC's injected-latency comparison, so it is neither accepted nor rejected on the 20x target.
