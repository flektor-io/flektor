# Measurement: EVO-00 pin validation

- Before commit: `2287a62da07f977fe61db09e45a728bf36c83cbe` (dirty: false; temporary clean baseline worktree).
- After commit: `731ab24545b415aadaf882dec4a191b5840d5905` (dirty: false).
- Toolchain: `rustc 1.97.1 (8bab26f4f 2026-07-14)`, target `x86_64-pc-windows-msvc`, release profile.
- Machine: AMD Ryzen 7 7700X, 16 logical processors, 27.7 GiB reported RAM, Windows 11 build 26300.
- Features: `campaign-metrics`.
- Before command (PowerShell): `$env:CARGO_TARGET_DIR = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\evo-pin-validation'; $env:PROTOC = 'C:\ProgramData\anaconda3\Library\bin\protoc.exe'; $env:FLEKTOR_BENCH_PHASE = 'before'; $env:FLEKTOR_BENCH_ITERATIONS = '1000'; $env:FLEKTOR_BENCH_SIZE = '256'; cargo test -p flektor-runtime --features campaign-metrics execution_pin_validation_campaign_reports_instrumented_cost --release --lib -- --ignored --nocapture` (1 test passed).
- After command (PowerShell): `$env:CARGO_TARGET_DIR = 'C:\Users\dylan\Desktop\Proyectos\flektor\target\evo-pin-validation'; $env:PROTOC = 'C:\ProgramData\anaconda3\Library\bin\protoc.exe'; $env:FLEKTOR_BENCH_PHASE = 'after'; $env:FLEKTOR_BENCH_ITERATIONS = '1000'; $env:FLEKTOR_BENCH_SIZE = '256'; cargo test -p flektor-runtime --features campaign-metrics execution_pin_validation_campaign_reports_instrumented_cost --release --lib -- --ignored --nocapture` (1 test passed; stdout/stderr captured in `target/profiling/evo-00-after.log`).

| Phase | Lane | Size | Iterations | Mean ns/call | p50 ns/call | p95 ns/call | Metric total ns | Alloc bytes | Alloc blocks | Workload digest |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Before | `pinsValidationNanos` | 256 nodes | 1,000 | 2,085 | 2,038 | 2,316 | 2,085,000 | — | — | `sha256:02ad2034cc8a4f6bb46ffc00fac13d0fd4c639ffa01c954e43af5d6dc2d297a6` |
| After | `pinsValidationNanos` | 256 nodes | 1,000 | 2,991 | 2,942 | 3,426 | 2,991,400 | — | — | `sha256:02ad2034cc8a4f6bb46ffc00fac13d0fd4c639ffa01c954e43af5d6dc2d297a6` |

Verdict: confirmed. The structural compatibility check does not compile schemas on the delivery path. Mean validation cost increased by 43.5% (0.906 microseconds per call); the RFC sets no latency threshold. Total campaign wall time was 593,953,100 ns before and 583,393,600 ns after and is not used as the per-call metric.

Notes: The before worktree used baseline `e863c4db` with the measurement harness and a local copy of the current `execution_control.rs` needed to compile its existing dependency-error pause path. That helper is outside the measured pin-validation path. The after worktree was the implementation commit above. Both runs used the same workload digest, target, feature, toolchain, and machine. Raw JSON: `target/profiling/evo-00-before.json` and `target/profiling/evo-00-after.json`.
