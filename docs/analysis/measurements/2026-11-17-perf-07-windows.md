# Measurement: PERF-07 Windows host artifacts (WP0)

- Commit: `51f470d1ce5f533fc82c8c4e7b7c110012365979` (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target `x86_64-pc-windows-msvc`, profile release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: `runtime` for the bridge; default features for `flektorctl`; `opt-level = "s"` bridge treatment
- Phase: before

## Commands

Commands ran from an x64 Visual Studio 2022 Developer environment with `PROTOC` set to the repository's
installed `protoc.exe`. Each Cargo build used its own ignored target directory:

```powershell
$env:CARGO_TARGET_DIR='target/profiling/perf-07-windows-target'
cargo +1.97.1 run -p flektor-assemble --locked -- --out target/assembled
cargo +1.97.1 build -p flektor-app-loopback --lib --no-default-features --features runtime --release --locked
cargo +1.97.1 build -p flektor-app-cli --bin flektorctl --release --locked

$env:CARGO_TARGET_DIR='target/profiling/perf-07-windows-opt-s'
cargo +1.97.1 build -p flektor-app-loopback --lib --no-default-features --features runtime --release --locked --config 'profile.release.opt-level="s"'
```

The profile graph counts used the current checkout and the RFC's `cargo tree` package-name method:

```powershell
cargo +1.97.1 tree -p flektor-sdk --no-default-features --features graph --locked --edges normal --prefix none
cargo +1.97.1 tree -p flektor-sdk --no-default-features --locked --edges normal --prefix none
```

The release tool installation was also attempted with `cargo +1.97.1 install cargo-bloat --version 0.12.1 --locked`
and `--offline`; crates.io DNS failed, and the pinned package was not in the local registry cache.

## Measurements

| Artifact | Bytes | Notes |
| --- | ---: | --- |
| `flektor_host_loopback.dll`, `runtime`, Windows MSVC release | 58,753,024 | Raw host binary; archive not produced |
| `flektor_host_loopback.dll`, `runtime`, `opt-level = "s"` | 40,747,008 | Raw host binary; 30.65% smaller than the release-profile DLL |
| `flektorctl.exe`, default release features | 61,967,360 | Cargo release profile sets `strip = "symbols"`; archive not produced |
| `flektor-sdk` crate | not measured | Assembler failure below; no assembled manifest to package |
| `flektor-plugin-sdk` crate | not measured | Assembler failure below; the existing budget was left unchanged |
| TypeScript SDK npm tarball | not measured | Build was incomplete; see rejected dry run below |
| Shared-core Wasm | not measured | `wasm-bindgen-cli 0.2.130` is unavailable locally |
| `flektorctl` crate composition (`.text`) | not measured | Pinned `cargo-bloat 0.12.1` is unavailable locally |

The current Windows `graph` dependency tree has 199 unique package names; the no-feature tree has 114.
Use the current `graph` count as the comparison for the `authoring` profile rather than carrying forward
the review-machine totals quoted in E1.

## Blockers and evidence limits

- `cargo run -p flektor-assemble --locked -- --out target/assembled` compiled and ran, then exited 1 with
  `assembly failed: include path in <redacted> is not a workspace file: <redacted>` (D17). The RFC's two
  assembled `cargo package` commands were not run because their manifests were not emitted.
- `cargo bloat` installation failed because `index.crates.io` did not resolve; the offline retry reported
  that `cargo-bloat = 0.12.1` was not in the local registry. No crate-attribution or `.text` composition is
  inferred from the EXE size.
- `bun run build` stopped when the SDK package task could not find
  `sdk/typescript/.generated/wasm`. `bun run generate:wasm` then exited 1 because the required
  `wasm-bindgen-cli 0.2.130` is not installed. `npm pack --dry-run --json --ignore-scripts`, run after that
  failed build, reported 29,210 bytes / 298,087 unpacked bytes across only five files. This incomplete
  package is rejected and is not a baseline.
- The Windows CLI executable exceeds 25 MiB, but the 30% `.text` attribution condition for WP2 could not
  be evaluated. WP2 is therefore not triggered or rejected; it remains unevaluated pending the pinned
  composition report.
- The six-target release dry run and archive measurements require the target runners. No hard-ceiling
  budgets were changed. The `opt-level = "s"` result is recording-only and does not change release config.

Verdict: the Windows bridge and CLI host binaries were measured; the size treatment reduced the bridge
DLL by 30.65%. Package, Wasm, and CLI composition evidence remains pending on a runner with the missing
assembler/tooling and target matrix.
