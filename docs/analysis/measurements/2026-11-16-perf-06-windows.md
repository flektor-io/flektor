# Measurement: PERF-06 B24–B27

- Commit: `d58bba2b3b1dba75c0347ccd5334f8849755eacf` (clean worktree for B27, `dirty: false`)
- Toolchain: `rustc 1.97.1`, target `x86_64-pc-windows-msvc`, release benchmark; Bun 1.4.4
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `campaign-metrics` for B25/B26; no Cargo features for B27
- Command: `bun target/profiling/perf06-b27-text.ts` from clean worktree `target/perf06-wt`
- Phase: before/after differential for WP7; B24–B26 after measurements not available

## Before results and rejection

| Lane | Size | p50 ns | p95 ns | Alloc bytes | Workload digest | Result |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| B24 `plugin_index_validate` | 100 packages | 284,900 | 287,400 | — | `sha256:87430e4270df340dec5aa3166535e95f5ff8b9cdfe69f246c6825f5377846798` | PERF-00 before |
| B24 `plugin_index_validate` | 1,000 packages | 9,368,800 | 9,555,300 | — | `sha256:2d656f313dcca2e6564b1c78f7855334f7328fe789ea35f8d7eb52dc309a925a` | PERF-00 before |
| B24 `plugin_index_validate` | 8,000 packages | 443,560,400 | 445,311,200 | 136,193,903 | `sha256:3f579b9caa202b8f1219b97f00bf41b35200a7341182d37849d4e5dbdb527ea5` | PERF-00 before |
| B25 `decision_table_invoke` | 10,000 rules | 50,162,300 | 54,346,400 | 483,269,697 | `sha256:8efd5df277c82175be3c6737b91452270336b49e358f038c858de0a0b6a96c1a` | PERF-00 before |
| B26 `graphql_size_check` | 64 MiB | 34,650,200 | 35,063,000 | 537,052,929 | `sha256:74431b03c7f4bd58603df90bf190d2e0aeca5865b51df6ea992875d08bd2fbf9` | PERF-00 before |

B24 slope from the first and last sizes is `k=1.68`, below the RFC's `k>=1.7` trigger. WP1's
version-map optimization is rejected. Its after target (`k<1.3` and 50x lower p50) is not pursued.

## B27 supplemental text/JSON comparison

| Kind | Before p50 ns | Before p95 ns | After p50 ns | After p95 ns | Before encoded bytes per rejection | After encoded bytes per rejection |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `utf8` 16 MiB | 2,029,600 | 3,000,100 | 1,200 | 2,800 | 16,777,216 | 0 |
| `json` 16 MiB string field | 2,473,500 | 4,785,500 | 1,076,000 | 2,314,700 | 16,777,232 | 0 |

- Workload digest: `sha256:b66e43eb063ccfaa656f796ce3e0763734b565c9c5f89533a5beee0394029493`
- Baseline source: `f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a`; implementation: `d58bba2b3b1dba75c0347ccd5334f8849755eacf`.
- One warmup and five measured calls per implementation/kind. `TextEncoder.encode` was instrumented and its returned bytes counted directly. Both versions return the same `RangeError` message.
- Raw JSON: `target/profiling/perf06-b27-text-after-vs-before.json`; runner: `target/profiling/perf06-b27-text.ts`.
- The original PERF-00 B27 oversized lane used a `bytes` field and reported 33,600 ns. It does not exercise UTF-8/JSON encoding and is not used for this comparison.
- `heapUsed` was not treated as an allocation count because typed-array backing stores may be accounted outside the managed heap. The direct encoder-call counter confirms that the encoded copy is absent after rejection.

## Pending Windows validation

The B25/B26 release build and the HTTP/DataFrame package tests stop while building generated protocol
code: the installed WinGet `protoc.exe` exits with Windows error 623. Re-run from the implementation
commit after a compatible `protoc` is available:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf06-rust-after'
$env:PROTOC='C:\Users\dylan\AppData\Local\Microsoft\WinGet\Packages\Google.Protobuf_Microsoft.Winget.Source_8wekyb3d8bbwe\bin\protoc.exe'
cargo test --jobs 1 --locked -p flektor-connector-http-provider
cargo test --jobs 1 --locked -p flektor-connector-dataframe-provider
cargo build --jobs 1 --locked --release -p flektor-app-benchmarks --bin domain_benchmark --features campaign-metrics
~~~~

The build command above was attempted with `CARGO_TARGET_DIR=target/perf06-rust-after` and the same
`PROTOC` path; it stopped while compiling `flektor-transport`. Both package test commands also stop
before compiling the owning crate at the `flektor-plugin-host` build script with error 623.

After the build, reproduce B25 and B26:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf06-rust-after'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_LANE='decision_table_invoke'
$env:FLEKTOR_BENCH_SIZE='10000'
.\target\perf06-rust-after\release\domain_benchmark.exe --output target/profiling/perf06-b25-after.json
$env:FLEKTOR_BENCH_LANE='graphql_size_check'
$env:FLEKTOR_BENCH_SIZE='67108864'
.\target\perf06-rust-after\release\domain_benchmark.exe --output target/profiling/perf06-b26-after.json
~~~~

WP2's 80% allocation reduction has no resolver allocation lane in the existing benchmark driver;
its differential test passes, but the numeric target is not claimed. WP5's 30% digest-time reduction
has not been measured because its package test is blocked at the protocol build. No custom allocator,
unsafe code, or dependency was added just for these measurements.
`bun run test` and `bun run typecheck` from `sdk/typescript/packages/wasm` also remain pending: the
workspace has no installed `ajv` or `tsc`, and `bun install --frozen-lockfile` failed with
`EBADF` while creating Bun's temporary directory. The dependency-free four-case differential test
passed under Bun 1.4.4 with `bun test target/profiling/perf06-envelope.test.ts` (4 passed).

## Validation commands

- `cargo test --jobs 1 --locked -p flektor-plugin-manager`: 120 passed.
- `cargo test --jobs 1 --locked -p flektor-connector-decision-table`: 21 passed.
- `cargo test --jobs 1 --locked -p flektor-connector-reconcile`: 23 passed.
- `bun test target/profiling/perf06-envelope.test.ts`: 4 passed, 10 assertions.
- `cargo test --jobs 1 --locked -p flektor-connector-http-provider`: blocked before tests by the
  `flektor-plugin-host` build script; installed WinGet `protoc.exe` exits with error 623.
- `cargo test --jobs 1 --locked -p flektor-connector-dataframe-provider`: blocked before tests by
  the same `protoc.exe` error 623.
- `bun run test` from `sdk/typescript/packages/wasm`: 0 passed; preload cannot find
  `ajv/dist/2020.js`.
- `bun run typecheck` from `sdk/typescript/packages/wasm`: no installed `tsc` binary.
- `bun install --frozen-lockfile` from `sdk/typescript`: failed with `EBADF` accessing the
  temporary directory.

Repository validation:

- `./scripts/check.sh docs`: passed; permanent documentation language and 1,728 local links.
- `./scripts/check.sh api`: stopped because `cargo-public-api 0.52.0` is absent.
- `./scripts/check.sh contracts`: failed on existing authoring/schema/contract digest drift and the
  digest for `transport/src/contract_bundle.rs`; the mismatch was already recorded during PERF-02.
- `./scripts/check.sh`: disk guard passed; SDK assembly stopped at D17 because an include path is
  outside the workspace. The exact redacted assembler message is unchanged from DEV-00.
- `git diff --check`: passed.
