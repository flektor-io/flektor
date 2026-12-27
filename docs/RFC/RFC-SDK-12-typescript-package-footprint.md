# RFC SDK-12: TypeScript SDK package footprint before the first npm publication

**Historical status:** The selected SDK-12 implementation and Linux target measurements are recorded at frozen source commit `7bc881b5bed77d8dad63a32a8d5d63bccaaf525f`. That snapshot's catalog had 84 target artifacts; its pending-build counts and measurements below are historical. The 0.1.0 publication matrix has since been updated to six targets and 87 connector package/target variants. No package was published from that frozen snapshot.

**Current 0.1.0 publication scope:** The release matrix is macOS arm64 (`aarch64-apple-darwin`),
Linux x64 and arm64 GNU, Linux x64 and arm64 musl, and Windows x64 (`x86_64-pc-windows-msvc`). All
Linux targets are built in Docker on the M5 MacBook: manylinux 2.28 for GNU and Alpine for musl. The
SDK publishes six native runtime packages; the connector catalog contains 87 package/target
variants. macOS Intel and Windows ARM64 are excluded. Manual build
branches start from the same release tag SHA, and their ignored output directories are copied into
`dev` for assembly without merging or committing binaries. No GitHub Actions workflow is used for
this release. The measurements and work-package entries below describe the earlier frozen source
snapshot and are not current release evidence.
with the recommendation of each row of the [decision table](#owner-decisions): D1 per-platform
`@flektor-io/runtime-*` packages as `optionalDependencies`; D2 Option A, the thin process Host
launcher; D3 Brotli quality 11 with window 24; D4 the deflate ZIP stays the attested GitHub release
asset and the npm payload is derived from the same verified files; D5 the Wasm slimming gate
(semantic parity and at least 0.5 MB gzip). This RFC does not authorize publishing any package,
changing registry or repository settings, or adding a workflow or job. Every release-workflow edit it
names modifies an existing step; each one is an owner review item. The owner also asked on
2026-12-18 that macOS and Linux payloads can be built on the owner's MacBook (Linux through Docker)
and the Windows payload later on the owner's x64 Windows PC; this is WP11 and decision D6. For
`aarch64-pc-windows-msvc` the owner chose, on the same date, to take the target out of the first
release scope (WP12), so the first release has six native targets, six runtime packages and seven
npm package names. The remaining open point of D6 is the owner's acceptance of the evidence the
owner path does not produce.

**Owners:** `scripts/release/` and `scripts/internal/` (packaging and size gates), `sdk/typescript/`
(package, loader, checks, Wasm scripts), `apps/loopback/` (process Host launcher and C ABI),
`engine/core/` (conditional Wasm gating), `.github/workflows/release.yml` (existing steps only),
`docs/features/33-native-core-bridge.md`, `docs/releasing/`.

**Code baseline:** clean frozen commit `7bc881b5bed77d8dad63a32a8d5d63bccaaf525f`. macOS arm64 and Linux builds used this source revision. Documentation updates below are follow-up records and do not alter the measured SDK or connector binaries.

**Dependencies:** the selected implementation has no remaining code dependencies. Connector publication still needs artifacts for 14 macOS x86_64 and 26 Windows variants, a valid production release-key certificate, and the production signatures. The catalog/sidecar version mismatch is resolved by aligning the catalog with the workspace and embedded version `0.1.0`; see the [connector footprint report](SDK-12-connector-footprint-measurements.md). This RFC reopens two decisions recorded on `main`; see [Relationship to earlier decisions](#relationship-to-earlier-decisions).

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [ARCHITECTURE.md](../../ARCHITECTURE.md) (WP4 adds a package and a
new `unsafe` owner), [feature 24](../features/24-versioning-compatibility-and-contracts.md) (C ABI,
manifests, generated artifacts and release assets are contracts),
[feature 33](../features/33-native-core-bridge.md), [`scripts/README.md`](../../scripts/README.md) and
the [release documentation](../releasing/README.md). Run `git status --short` first.

Several files that this RFC edits already carry uncommitted owner changes (release workflow,
`scripts/internal/artifact_sizes.py`, `generate_sboms.py`, `release_versions.py`, their tests, the SDK
check scripts, `package.json` files, `docs/features/33-native-core-bridge.md`, `docs/releasing/*`,
the SDK README and `contracts/1.0.0/*`). Preserve those changes: start each work package from the
committed state of the file, and do not stash, reset or force past another author's edits.

Implement one work package (WP) per commit with its tests, in the order of the
[implementation plan](#implementation-plan-ordered). A WP whose recorded "before" measurement does
not show the behavior this RFC claims is closed as not adopted: edit its status here instead of
implementing it. Native and Wasm builds are large; use a dedicated `CARGO_TARGET_DIR`, record its size,
and keep at least 30 GiB of free disk during builds, per the owner's updated instruction.

## Summary

The first TypeScript package is designed to embed one universal native archive per released target
(seven in the current inventory, six after WP12) inside the single `@flektor-io/sdk` tarball. Only one
target is staged locally and it already weighs 52.9 MB packed, so the real tarball is estimated at 290
to 340 MB for seven targets (250 to 290 MB for six) against a 512 MiB ceiling, and every consumer would
download every platform to use one. Measurements show four independent causes:

1. **All platforms in one tarball.** A consumer needs one of the embedded archives.
2. **Two copies of the engine per platform.** The shared library (used by `in_process`) and the process
   Host executable (used by `process`) each link the whole engine statically (64.5 MB and 55.6 MB).
3. **Weak compression.** ZIP/deflate gives 23.3 MB for a library that Brotli packs into 14.0 MB, and
   the Node built-ins decompress it in 133 ms.
4. **Redundant or unstripped assets.** The authoring Wasm module is built and shipped twice with
   identical content, the macOS library is unstripped (13 MB of symbols), and the packed tarball
   omits `dist/bin/flektor.js`, the file that `bin.flektor` points at.

The proposal has thirteen work packages:

| WP | Change | Measured or estimated effect | Risk |
| --- | --- | --- | --- |
| WP0 | Baseline, budget discrepancy, owner decisions | evidence only | none |
| WP1 | Keep `dist/bin/flektor.js` in the tarball and test it | bug fix | low |
| WP2 | One authoring Wasm module instead of two | -4.2 MB raw, -1.4 MB gzip (measured) | low |
| WP3 | Strip and re-sign the macOS library | -13 MB raw, -1.8 MB deflated (measured) | low |
| WP4 | One engine copy per platform (process Host launcher) | archive about -51% deflated, -70% with WP5 (measured inputs) | medium: new C ABI minor, new `unsafe` owner |
| WP5 | Brotli payload instead of ZIP/deflate | 42.3% smaller than the measured deflate library (macOS arm64) | medium: loader and manifest change |
| WP6 | One npm package per platform as `optionalDependencies` | 290-340 MB to about 18 MB per install (estimate) | medium: reverses an owner decision, 7 package names (SDK plus six runtime packages) |
| WP7 | Authoring Wasm slimming (conditional) | unmeasured, gated at 0.5 MB gzip | medium: semantic parity |
| WP8 | Native build profile tuning (conditional) | unmeasured, gated at 5% | medium: performance |
| WP9 | JS bundle (deferred) | at most about 0.3 MB gzip | low |
| WP10 | Lock the gains in size budgets and docs | regression guard | low |
| WP11 | Build macOS and Linux payloads on the owner's MacBook and the Windows x64 payload on the owner's Windows PC, then assemble and publish from the MacBook | no size effect; no GitHub-hosted runner needed | medium: reduced release evidence |
| WP12 | First release scope of six native targets: `aarch64-pc-windows-msvc` leaves the first release | one payload and one package fewer | medium: Windows ARM64 users have no local native runtime in 0.1.0 |

## Evidence

All numbers are from macOS arm64 unless stated. "Measured" means taken from a command in
[Appendix A](#appendix-a-reproducing-the-measurements). "Estimated" means derived from measured inputs.

### E1: the package today

- `@flektor-io/sdk` is not on the registry (`npm view @flektor-io/sdk` returned 404 on 2026-12-18),
  so there is no published baseline.
- `npm pack --dry-run --json` with one of seven targets staged: **52,932,201 bytes packed, 65,937,839
  unpacked, 123 files** (measured).
- Estimated full tarball: 7 archives of 40.6 MB (feature 33 measurement, other build) to 47.8 MB
  (this tree) plus 5.1 MB of other files, which is **290 to 340 MB** (estimated). With the six targets
  of WP12 the same estimate is 250 to 290 MB. The owner-approved hard ceiling is 512 MiB
  (536,870,912 bytes) in `scripts/config/size-budgets.json`.

| `dist/` group | Raw | Gzip |
| --- | --- | --- |
| Native archive, one target (`flektor-native-host-aarch64-apple-darwin-universal.zip`) | 47,800,863 | already compressed |
| Wasm, three modules | 12,913,332 | about 4.23 MB |
| `.js` (ESM) | 2.09 MB | 382 KB |
| `.cjs` | 2.08 MB | 375 KB |
| `.d.ts` / `.d.cts` | 379 KB / 366 KB | 78.5 KB / 74.7 KB |

All JavaScript and type files together are about 0.91 MB gzip; they are not the problem.

### E2: what is inside one native archive

| File | Bytes | Note |
| --- | --- | --- |
| `libflektor_host_loopback.dylib` | 64,496,384 | unstripped, 81,868 symbols, `__LINKEDIT` 13.4 MB; loaded by `koffi` for `in_process` |
| `flektor-engine-host` | 55,621,616 | stripped, 242 symbols; spawned for `process` isolation |
| `bridge-manifest.json`, `provenance.json`, `THIRD-PARTY-NOTICES.txt`, `LICENSE` | under 2 KB each | |

Both large files statically contain the whole engine. The TypeScript SDK spawns the executable with
exactly one argument, `__managed-loopback-host` (`sdk/typescript/packages/sdk/src/native-host-process.ts`),
which calls `flektor_host_loopback::run_process_host()` (`apps/loopback/src/process_host.rs`). That
entry point is an `rlib` API and is not exported from the `cdylib`. The executable also contains the
managed SDK Host mode and the full service mode, which the TypeScript package never uses.

### E3: compression

Node 24.23.0, library only, stripped copy of 51,558,480 bytes:

| Codec | Bytes | vs deflate | Compress | Decompress |
| --- | --- | --- | --- | --- |
| deflate level 9 (today's ZIP method) | 23,264,826 | baseline | 1.0 s | 85 ms |
| Brotli quality 11, window 24 | 14,040,610 | -39.6% | 82.2 s | 133 ms |
| zstd level 19 | 16,838,128 | -27.6% | 11.7 s | 57 ms |

CLI tools, earlier pass (stripped library 51,258,880 bytes, executable 55,621,616 bytes), MB:

| Codec | Library | Executable | Sum |
| --- | --- | --- | --- |
| gzip -9 | 22.07 | 23.95 | 46.02 |
| xz -9e, 192 MiB dictionary | 12.84 | 14.13 | 26.97 |
| Brotli 11, window 24 | 13.74 | 15.16 | 28.90 |
| zstd -22 --long=27 | 15.02 | 16.49 | 31.51 |

`zstd --patch-from` with the library as reference packs the executable to 12.86 MB, so the two
binaries share almost no compressible bytes. A compressor cannot remove the duplicated engine; only WP4
can. `xz` is not available in Node, so it is excluded. The `engines` floor is Node 22.13.0 and the
zlib zstd API is absent from that floor (the first version that has it must be checked before any floor
change), so Brotli is the only codec that is both better than deflate and available everywhere
supported.

### E4: where the native code size is

`__text` of the library is 39.6 MB. Attribution by Rust v0 symbol markers (approximate, assigns
monomorphized code to the first non-std crate in the symbol):

| Crate | `__text` MB | Share |
| --- | --- | --- |
| `flektor_contracts` | 8.67 | 21.9% |
| `flektor_runtime` | 7.76 | 19.6% |
| `flektor_host` | 5.70 | 14.4% |
| `serde_json` | 2.01 | 5.1% |
| `serde_core` | 1.82 | 4.6% |
| `flektor_core` | 1.56 | 3.9% |
| `serde` | 1.00 | 2.5% |
| `tokio`, `h2`, `rustls`, `tonic`, `redis`, `sqlx_postgres` | 0.35 to 0.61 each | about 2.9 MB together |

First-party crates are about 66%. The HTTP, cache, Redis and telemetry providers are about 1.4 MB
(3.5%), so splitting profiles into separate payloads has no measured justification (see
[Relationship to earlier decisions](#relationship-to-earlier-decisions)). Unwind data
(`__eh_frame`, `__gcc_except_tab`, `__unwind_info`) is about 6.4 MB, but `panic = "abort"` is excluded
(WP8). The size of `flektor_contracts` is a hypothesis of derive-generated code; `cargo bloat` and
`cargo llvm-lines` have not been run on it.

### E5: the Wasm modules

| Module | Bytes | Code | Data | Built from |
| --- | --- | --- | --- | --- |
| `flektor_sdk_shared_core_wasm_bg.wasm` | 4,201,685 | 2,305,037 | 1,886,940 | `flektor-sdk-wasm-authoring`, `release-size` |
| `decision-table/flektor_decision_table_wasm_bg.wasm` | 4,201,683 | n/a | n/a | the same package and flags |
| `kernel/flektor_kernel_wasm_bg.wasm` | 4,509,964 | 2,611,868 | 1,886,125 | `flektor-core --no-default-features --features decimal,kernel-bindings` |

- `sdk/typescript/scripts/generate-wasm.ts` and `generate-decision-table-wasm.ts` run the same
  `cargo build --package flektor-sdk-wasm-authoring --profile release-size`, then `wasm-bindgen`
  and `wasm-opt`, and differ only in the output module name. The two outputs differ by two bytes.
- `install-engine.ts` loads the decision-table module only for `compare_definitions` and
  `analyze_decision_table_coverage`; both functions are exported by the same crate
  (`sdk/wasm-authoring/src/lib.rs`) and therefore by the shared-core module as well. Loading is lazy
  in both cases.
- Every module has about 1.89 MB of data, of which about 338 KB is printable text (operation catalog
  JSON, error catalog, panic-location paths). The rest are binary tables. `flektor-core`'s `full`
  feature enables `chrono-tz` and `regex`, which `decimal` inherits.
- Local panic-location strings embed absolute `/Users/<user>/.cargo/...` paths.
- The local kernel module is 4.5 MB raw against a recorded hard ceiling of 1,572,864 raw and 614,400
  gzip bytes (`wasm/kernel` in `scripts/config/size-budgets.json`). Either the ceiling is stale or the
  local build is not the release build; WP0 resolves which.

### E6: the missing `dist/bin/flektor.js`

- `packages/sdk/package.json` declares `bin.flektor` as `./dist/bin/flektor.js`, and `tsdown.config.ts`
  builds the `bin/flektor` entry.
- `scripts/release/package_native_hosts.py` ends by calling `shutil.rmtree(dist/bin)` and writing only
  `dist/bin/manifest.json` (lines 457 to 460). In the local `bun run build` order the packaging step
  runs after tsdown, so the executable is deleted.
- The packed file list from `npm pack --dry-run --json` contains `dist/bin/manifest.json` and no
  `dist/bin/flektor.js` (measured).
- `check-sdk-tarball.ts` only requires `dist/bin/manifest.json`, and `smoke-installed-package.mjs`
  never runs the executable, so no check would catch it. The order of these steps inside the release
  workflow has not been verified; WP1 starts by checking it.

### E7: not measured

Linux and Windows archive sizes; the effect of Rust profile changes; decompression on slow disks;
the Wasm gains of WP7; the effect of WP4 on process Host start time; package-manager behavior of
`optionalDependencies` for the supported matrix. Each has an acceptance gate below.

## Relationship to earlier decisions

These are recorded on `main` and are readable with `git show main:<path>`; they are not in the `dev`
tree.

| Decision | Source | Effect of this RFC |
| --- | --- | --- |
| Per-platform npm packages through `optionalDependencies` | `docs/RFC/RFC-SDK-08-typescript-native-runtime-packages.md` (2026-11-29) | Superseded by SDK-11 before this RFC. WP6 reinstates a variant, without the removed network download fallback. |
| Universal tarball with all targets embedded; exactly two first-party package names; hard ceiling 512 MiB | `docs/RFC/RFC-SDK-11-universal-typescript-runtime-package.md` (2026-12-11, owner decision) | **Reversed by D1.** Its glibc and macOS floors, target checks, bridge identity, archive verification, and "no network at startup" remain in force. |
| One native Host profile; no profile split | `docs/RFC/RFC-PERF-07-distribution-footprint.md` exclusion 1 (reopen only with an over-40 MiB compressed archive whose `cargo bloat` attributes 30% to crates a stateless host does not call) | The archive now exceeds 40 MiB but E4 attributes 3.5% to providers. **Stays closed.** |
| `panic = "abort"` not adopted for native artifacts | PERF-07 exclusion 5 | **Unchanged.** `opt-level = "s"` is a recording-only experiment there; WP8 runs it with gates. |
| No action on shrinking the shared-core Wasm | PERF-07 exclusion 6 (module was 1.6 MB raw) | The module is now 4.2 MB and shipped twice. WP2 removes the duplicate; WP7 reopens shrinking, conditionally. |
| `koffi` is small, keep it | PERF-07 exclusion 3 | Unchanged (1.9 MB installed). |

## Goals and non-goals

Goals:

- **G1.** A first install on one platform downloads at most 25 MB (target about 18 MB), instead of the
  estimated 290 to 340 MB.
- **G2.** The base `@flektor-io/sdk` tarball is at most 6 MiB.
- **G3.** Each platform package is at most 20 MiB (target about 15 MB).
- **G4.** No regression of `in_process` or `process` isolation, offline operation after install,
  verification of every executed byte against pinned digests, deterministic replay, or the stable
  error codes.
- **G5.** The cold-cache `flektor runtime prepare` time on macOS arm64 grows by at most 0.5 s (the
  recorded baseline comes from WP0).
- **G6.** All six payloads can be built without GitHub-hosted runners: macOS and Linux on the
  owner's MacBook, Windows x64 on the owner's Windows PC, and assembled and published from the
  MacBook with the same integrity checks as the workflow path (WP11).

Non-goals:

- `panic = "abort"`, nightly `-Z build-std`, or a global `opt-level = "z"`.
- Splitting the native payload by profile or connector.
- Changing the public TypeScript or Rust API, any wire format, persisted state, digest, or canonical
  serialization.
- Removing CommonJS, `koffi`, or the `process` isolation mode.
- Publishing, creating registry packages, or editing registry settings (owner actions).

## Owner decisions

| ID | Decision | Recommendation | Needed by |
| --- | --- | --- | --- |
| D1 | Reverse the SDK-11 rule of "one first-party npm package name": publish the `@flektor-io/runtime-*` packages as public `optionalDependencies` of the SDK: seven packages (8 names) as confirmed, amended on 2026-12-18 by the scope decision of D6 to six packages (7 names). | Adopt. It is the largest user-facing gain and the only one that scales with more targets. | WP6 |
| D2 | Process Host architecture: **A** thin launcher that loads the library (new ABI minor, new `unsafe` owner), **B** child Node process that loads the library through `koffi`, **C** keep two engines. | A; B only if the owner rejects a new `unsafe` owner. | WP4 |
| D3 | Payload codec: Brotli (built in everywhere supported) or zstd (raises the Node floor). | Brotli quality 11, window 24. | WP5 |
| D4 | Release asset format: keep the deflate ZIP as the attested GitHub release asset and derive the npm payload from the same verified inner files, or replace ZIP everywhere. | Keep the ZIP; no change to the release-evidence chain. | WP5 |
| D5 | Wasm slimming is adopted only if semantic parity gates pass and the saving is at least 0.5 MB gzip. | Adopt the gate; no commitment to the change. | WP7 |
| D6 | Requested by the owner on 2026-12-18: build macOS and Linux payloads on the MacBook (Linux in Docker) and the Windows x64 payload on the Windows PC (x64, confirmed), and publish version 0.1.0 from the MacBook through this owner-machine path instead of the `VALIDATE` and `PUBLISH` workflow. Decided the same day: `aarch64-pc-windows-msvc` leaves the first release scope (WP12). Open point: acceptance of the evidence the owner path does not produce (see WP11). | Adopt WP11 as designed; record the evidence acceptance before assembly. | WP11, WP12 |

## Decided design

### WP0. Baseline, budget discrepancy and decisions

Changes (evidence only, no behavior change):

1. Run `python3 scripts/internal/artifact_sizes.py --profile release` over the staged artifacts and
   record the result in a "Baseline record" table appended to this RFC: tarball, archive, library,
   process Host and Wasm sizes per target that exists.
2. Resolve the `wasm/kernel` budget: rebuild the kernel module with the release commands
   (`bun scripts/generate-wasm-kernel.ts`) and compare it with 1,572,864 raw and 614,400 gzip bytes.
   If the ceiling is stale, change it in WP10 with the measurement; do not edit it here.
3. Record the cold-cache `flektor runtime prepare` time (empty `FLEKTOR_CACHE_DIR`, current target,
   each profile) and the process-mode readiness time of `Flektor.create` with `isolation: 'process'`.
   These are the baselines for G5 and for WP4.
4. Record Linux and Windows archive sizes from the owner's builds. D6 supersedes the original
   `VALIDATE`-matrix source: Linux and Windows values are deferred to the owner-machine build
   records in WP11.
5. Record D1 to D5 in the Status paragraph.

Done when: every table row is filled with a measured value or explicitly deferred to the owner-machine
build records in WP11.

### WP1. Preserve `dist/bin/flektor.js`

Changes:

- `scripts/release/package_native_hosts.py`: replace the `shutil.rmtree` of `dist/bin` with creating
  the directory if absent and replacing only `manifest.json`.
- `sdk/typescript/scripts/check-sdk-tarball.ts`: assert that every path in `package.json` `bin` exists
  in the extracted tarball. After the consumer install it already performs, run the installed
  `flektor runtime prepare` for the current target with a temporary `FLEKTOR_CACHE_DIR` and require
  exit code 0.
- `sdk/typescript/scripts/smoke-installed-package.mjs`: run the installed executable once.
- Verify the order of `bun run build`, the packaging step and `npm pack` in
  `.github/workflows/release.yml` (`validate` and `native-sdk-smokes` jobs); if the release order
  already preserves the file, record that and keep the other changes.
- Test in `scripts/tests/test_package_native_hosts.py`: staging into a directory that already has
  `dist/bin/flektor.js` leaves it unchanged and replaces `manifest.json`.

Done when: `npm pack --dry-run --json` lists `dist/bin/flektor.js`; deleting that file makes
`check:tarball` fail.

Compatibility: none (packaging defect). Rollback: revert the commit.

### WP2. One authoring Wasm module

Changes:

- `sdk/typescript/packages/sdk/src/install-engine.ts`: route `compare_definitions` and
  `analyze_decision_table_coverage` through the shared-core module that `utilities()` already loads;
  delete `authoringUtilities()`. Loading stays lazy.
- Delete `sdk/typescript/scripts/generate-decision-table-wasm.ts` and
  `check-decision-table-wasm.ts`; remove their `package.json` scripts (`generate:wasm:decision-table`,
  `check:wasm:decision-table`, `test:wasm:decision-table`), the call in the SDK `build` script, the
  decision-table copy in `scripts/package-wasm.ts`, and the references in `check-wasm.ts`,
  `check-packaged-wasm.ts`, `test-engine-wasm-preload.ts` and `turbo.json`. Find every reference with
  `rg -n "decision-table|decision_table_wasm|wasm-decision-table" sdk/typescript scripts .github docs`.
- Remove the decision-table module from the Wasm size inputs of the release workflow and from
  `scripts/internal/artifact_sizes.py` and its test if they enumerate it.
- Run `./scripts/check.sh contracts` and `generated`: if `contracts/1.0.0/sdk-abi.json` or
  `sdk/metadata/generated/generated-manifest.json` list the removed module, regenerate them.

Tests: the existing authoring tests in `packages/authoring/src/__tests__/authoring.test.ts` and
`scripts/test-engine-wasm-preload.ts` exercise both functions and must pass unchanged. Before deleting
the generator, run both modules over those test inputs once and compare outputs byte for byte.

Effect: -4,201,683 bytes raw and about -1.39 MB gzip (measured), once, independent of target count.

Compatibility: no public API change; the `dist/wasm/decision-table/` path is internal.
Rollback: revert the commit.

### WP3. Strip and re-sign the macOS library

The packager forces `CARGO_PROFILE_RELEASE_STRIP=none` for `*-apple-darwin`
(`scripts/release/package_native_hosts.py` lines 120 to 121 and `.github/workflows/release.yml` line 281).
The reason is not documented. The probable cause (unverified) is that stripping after the linker's
ad-hoc signature invalidates it, and arm64 macOS refuses to load code with an invalid signature.

Measured alternative: `strip -x` followed by `codesign --force --sign -` kept all 16 exported symbols
(15 `flektor_*` plus the BLAKE3 portable helper), `codesign --verify` passed, and a `dlopen` through
Python `ctypes` returned ABI major 2 from `flektor_loopback_host_abi_version()`.

Changes:

- Remove the `strip = none` override for macOS in the packager and in the release workflow step.
- Add a packager method that, for `*-apple-darwin` only, runs `strip -x`, then
  `codesign --force --sign -`, then `codesign --verify --strict`, then loads the library and checks
  the ABI major, and fails closed on any error. Other targets keep the configured strip profile
  (`test_non_macos_bridge_build_preserves_the_configured_strip_profile` stays valid).
- Tests in `scripts/tests/test_package_native_hosts.py` with an injected command runner: the sequence
  is strip, sign, verify, load; a failing verify aborts packaging.

Effect: -13.2 MB raw per darwin library and -13 MB in the user's cache (measured); -1.8 MB in the
deflated archive (measured).

Done when: the macOS `native-sdk-smokes` job loads the stripped library for all three profiles.
Compatibility: none. Rollback: restore the override.

### WP4. One engine copy per platform

Today the process Host executable duplicates the engine that the library already contains (E2, E3).

**Option A (recommended): thin launcher.**

- New private package `apps/process-launcher` (binary `flektor-process-host`), `publish = false`,
  depending only on a dynamic-loading crate. It accepts exactly `__managed-loopback-host`, resolves
  the library by name from its own canonicalized executable directory (never from the environment or
  `PATH`), loads it, checks `flektor_loopback_host_info` reports ABI major 2 and minor at least 4, and
  calls the new entry point. Any failure writes one line to stderr and exits non-zero.
- New export in `apps/loopback/src/ffi.rs`:
  `int32_t flektor_loopback_process_host_run(out_error)`. It builds its own Tokio runtime, runs
  `run_process_host()` with the inherited standard input and output (the managed protocol
  `flektor.loopback-host.v1` is unchanged), contains panics with the existing `ffi_guard` (status 4
  and error buffer), and follows the buffer ownership rule of the other exports.
- ABI 2.3 to 2.4 (compatible addition): update `FLEKTOR_LOOPBACK_HOST_ABI_MINOR`,
  `contracts/1.0.0/native-bridge-abi.json`, `apps/loopback/include/flektor_loopback_host.h`, the ABI
  table in feature 33, and regenerate the TypeScript constants (`bun run generate`). The TypeScript
  SDK raises its required minor to 4; this is safe because the SDK and its runtime payload ship in
  lockstep (exact pin in WP6).
- The launcher is the one place outside `ffi.rs` and `sandbox_linux.rs` that needs `unsafe`
  (dynamic loading). The architecture reason is that the only alternative is a second 55 MB copy of
  the engine in every platform payload. Add it to the `unsafe` owner allowlist in
  `scripts/internal/check_architecture.py`, to `AGENTS.md`, and to the guard tests in
  `scripts/tests/test_check_architecture.py`, documenting pointer ownership, lifetime, nullability and
  panic containment as AGENTS.md requires. Update `ARCHITECTURE.md`, the package inventory, SBOM
  inputs (`scripts/internal/generate_sboms.py`), `deny.toml` if the loader crate needs a license entry,
  and `scripts/config/change-classes.json`.
- Linux musl: build the launcher with `-C target-feature=-crt-static` like the library and the
  existing executable (a static musl binary cannot load a shared library). Windows: load by absolute
  path. GLIBC symbol-version checks apply to the launcher as to the other binaries.
- Name and manifest: the TypeScript payload ships `flektor-process-host[.exe]` instead of
  `flektor-engine-host[.exe]`. Update `processHost` in `sdk/metadata/inventory/native-host-support.json`,
  `bridge-manifest.json` (filename, length, SHA-256), the loader constant, and the checks that name the
  executable (`check-sdk-tarball.ts`, `native-host-package.ts`, the release workflow's native build
  steps and `build_native_host_alpine.sh`/`build_native_host_glibc.sh`). `FLEKTOR_ENGINE_HOST_BIN`
  keeps accepting a full `flektor-engine-host`. The Rust SDK (`sdk/rust/src/client/builder.rs`,
  `hosting/src/managed_host_process.rs`) and the container deployment keep the full
  `flektor-engine-host`; they are not changed.
- Cache layout: the library and the launcher share one digest-keyed directory under
  `native-runtimes/<sdkVersion>/<profile>/<target>/<librarySha256>/` with fixed file names, and the SDK
  verifies both digests before spawning. Make this explicit in `native-runtime.ts`.
- Guard against regression: the packager fails if the launcher is larger than 2 MiB.

**Option B (fallback): child Node process.** The SDK spawns `process.execPath` with a small bundled
entry that loads the library through `koffi` and calls the same new export. It needs the ABI minor but
no new package and no new `unsafe`. Costs: about a Node baseline of extra resident memory and start
time for each process Host, and it assumes the parent is Node (Bun or Deno parents have a different
`process.execPath`).

**Option C: keep two engines.** The archive stays at about 107 MB raw per target.

| Dimension | A | B | C |
| --- | --- | --- | --- |
| Archive per target (raw) | about 52 MB | about 52 MB | about 107 MB |
| New `unsafe` owner | yes (launcher) | no | no |
| Extra process memory | negligible | a Node baseline | none |
| Isolation | separate OS process | separate OS process | separate OS process |
| Contract change | ABI 2.4 | ABI 2.4 | none |

Tests: an integration test next to `apps/loopback/tests/managed_process.rs` that starts the launcher
against the built library and runs the readiness, command and shutdown frames; the conformance suite
`sdk/typescript/packages/sdk/src/__tests__/host.conformance.test.ts` for both isolation modes; the
`contract_documentation` test; `scripts/tests/run_musl_sdk_smoke.sh`; and the benchmark baseline from
WP0 for process-mode readiness (no regression above 50 ms).

Effect: archive from about 107 MB to about 52 MB raw, 47.8 MB to about 23 MB deflated, about 14.4 MB
with WP5 (measured inputs; launcher size estimated below 1 MB).

Compatibility: additive C ABI minor; private launcher protocol unchanged. Rollback: revert the WP4
commits before WP5 and WP6 build on it; after publication the minor cannot be unpublished.

### WP5. Brotli payload

Design (D3, D4). The npm payload is a directory of individually compressed files, with no container:

```
runtime/
  manifest.json                         per-target manifest
  payload/
    libflektor_host_loopback.<ext>.br
    flektor-process-host[.exe].br
    bridge-manifest.json
    provenance.json
```

- The packager (`scripts/release/package_native_hosts.py`) compresses each large file with Brotli
  quality 11 and window 24, producing the payload from the same verified inner files that go into the
  deflate ZIP. The ZIP remains the attested GitHub release asset and a build input of
  `scripts/internal/release_candidate_digests.py` (D4). The packager asserts that the SHA-256 of every
  decompressed payload file equals the corresponding file inside the ZIP.
  Compression is performed by a Node helper script invoked by the packager (Python has no Brotli in
  its standard library), in parallel over files; it adds no workflow step.
- The SDK manifest entry records, per file: compressed bytes, compressed SHA-256, uncompressed bytes,
  and uncompressed SHA-256 (which equals `librarySha256` and `processHostSha256`). Bump the manifest
  `schemaVersion` (currently 6) and update the schema, the TypeScript types and every checker that
  parses it (`native-host-package.ts`, `check-sdk-tarball.ts` lines around 237 and 262,
  `check-native-runtime-packages.ts`). Determine in WP0 whether the manifest is a versioned contract
  under feature 24 and follow its gate if it is.
- Loader: new `native-runtime-payload.ts` verifies the compressed digest, then calls
  `brotliDecompressSync(data, { maxOutputLength: declaredBytes })`, verifies the uncompressed digest,
  and publishes atomically to the digest-keyed cache exactly as today. The declared size must not
  exceed `MAX_RUNTIME_ASSET_BYTES` (512 MiB). With no ZIP left to read, delete
  `native-runtime-archive.ts` (the custom ZIP reader and its `inflateRawSync` path) and its tests,
  which removes its attack surface. `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` now names a directory in the
  payload layout, and the packager produces it for local staging.
- The payload is produced once per release candidate and pinned by digest; byte-reproducibility of
  Brotli output across Node versions is not claimed.

Tests: unit tests for truncated input, wrong digest, output larger than declared, and path traversal in
names; `native-runtime.test.ts` rewritten for the payload; `flektor.test.ts` for
`runtime prepare`; the cold-cache baseline from WP0 for G5.

Effect: -39.6% on the library (measured); decompression 133 ms (measured).

Compatibility: SDK manifest schema bump (private to the package unless WP0 finds otherwise); release
ZIP and `native-host-manifest.json` unchanged. Rollback: revert the commit before WP6.

### WP6. One npm package per platform

Design (D1). `@flektor-io/sdk` stays the only entry point; six of the seven existing staging packages
become public and are listed as exact-version `optionalDependencies` (WP12 removes the seventh,
`-win32-arm64-msvc`, from the first release):

`@flektor-io/runtime-darwin-arm64`, `-linux-x64-gnu`, `-linux-arm64-gnu`, `-linux-x64-musl`,
`-linux-arm64-musl`, `-win32-x64-msvc`.

Package changes:

- Runtime packages (`sdk/typescript/packages/runtime-*/package.json`): remove `private: true`, keep the
  `os`, `cpu` and `libc` selectors, `main: runtime/manifest.json` and
  `files: [LICENSE, THIRD-PARTY-NOTICES.txt, runtime]`, add the publish access setting the release step
  uses. The packager already writes the manifest and assets there; it now writes the WP5 payload.
- SDK `package.json`: add `optionalDependencies` pinned to the SDK version (the workspace links them
  locally because versions match); stop copying payloads into `dist/native-host/`. Keep
  `dist/bin/manifest.json` (digests of every payload file). The SDK-pinned digests mean a runtime
  package of the wrong version or content is rejected, so the SDK keeps pinning exact bytes.
- Lockstep versions: extend `scripts/internal/release_versions.py` and
  `scripts/internal/release-manifests.json` so the seven versions and the six pins cannot drift.
- Checks: `check-native-runtime-packages.ts` currently requires empty `optionalDependencies`; invert it
  to require exactly the inventory's `npmPackage` set at the SDK version and forbid any other
  `@flektor-io/*` dependency. Update `check-package-visibility.ts` (seven public packages, the rest
  private), `check-sdk-tarball.ts` (the SDK tarball must contain no payload; add a runtime-tarball
  check that packs each runtime package and compares file list, sizes and digests with
  `dist/bin/manifest.json`), `check-sdk-package.ts` and `check-dts-baselines.ts` if their baselines
  list packages.

Loader (`native-host-package.ts`, `native-runtime.ts`):

1. Resolution order: an explicit `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR`; otherwise the installed package
   for the detected target (`require.resolve('<name>/package.json')` from the SDK location); otherwise
   a typed failure. No network fallback, no use of another libc's package.
2. `resolveNativeArchivePath` currently confines assets to `<assetRoot>/../native-host`; generalize it
   to confine them to the selected package's own `runtime/payload` directory.
3. A missing package reuses the existing missing-runtime-asset error code with a new documented
   `details.reason` value and a remediation message (reinstall without `--omit=optional`, or set
   `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR`). No new error code unless feature 24 requires one.
4. `Flektor.connect` and every import that does not start a local Host load nothing native, so a
   remote-only install can use `--omit=optional` and stay at the base size.

Release workflow (existing steps only; owner review):

- `validate`: where `npm pack` runs for the SDK (around line 591), also pack the six runtime packages
  into `target/release-artifacts/typescript/`.
- `scripts/internal/release_candidate_digests.py`: the candidate set is seven tarballs plus the native
  assets; update its tests.
- `native-sdk-smokes`: install the SDK tarball together with the runtime tarball for the smoke target
  (`npm install <sdk.tgz> <runtime.tgz>`). An `optionalDependencies` entry that is missing in the
  registry is skipped silently by npm, so the smoke must install the runtime explicitly, and a second
  assertion must run the SDK with the runtime package present.
- `publish-npm`: for each runtime package, verify the validated digest, skip if the same version
  and digest already exist in the registry (idempotent resume), publish; after `npm view` confirms all
  six, publish the SDK last. Publishing the SDK first would make installs succeed with no native
  runtime.

Owner actions (outside this RFC): reserve the six names in the `@flektor-io` organization and
confirm the team can publish public scoped packages; publish each new package once manually, since npm
Trusted Publishing is configured per existing package (verify this at implementation time), then
configure Trusted Publishing for all seven; update `docs/releasing/1.0-manual-registry-publication.md`
and `1.0-manual-runbook.md` (currently written for one package) with the seven-package order.

Package-manager matrix, run at least once before release (evidence deferred to the smoke job and manual
runs): npm, pnpm, Yarn, Bun on macOS arm64, Linux x64 glibc, Linux arm64 glibc (container), Linux x64
musl (Alpine) and Windows x64. Include `npm ci` with a lockfile created on another OS,
`--omit=optional`, `--ignore-scripts`, `npm install --os --cpu --libc` for cross-platform images, and
a manager that ignores the `libc` field (it installs both Linux packages; selection still follows the
detected libc, costing only disk).

Docs: SDK README (the "universal tarball" paragraphs), feature 33 (distribution table and the
paragraph about the embedded archive), `native-host-support.json` `sdkPackages.typescript.packaging`,
`docs/features/README.md` synchronization.

Effect: an install is about 3.7 MB base plus one platform package (estimated 14.4 MB), about 18 MB.

Compatibility: SDK public API unchanged; install-time behavior changes before the first publication, so
there is no consumer migration. Rollback before publication: revert. After publication versions are
immutable; fix forward with a patch version.

### WP7. Authoring Wasm slimming (conditional, D5)

Constraints discovered in the code: `chrono-tz` is used by the date and time operators
(`engine/core/src/expressions/operators/date_time.rs`, which also exports
`TIME_ZONE_DATABASE_VERSION`), and `regex` compiles patterns in `tier1.rs` and `extended/text.rs`. The
kernel module evaluates expressions and must stay equivalent to the native engine (feature 33
equivalence evidence), so it keeps both. Only the authoring module may drop them, and only if no
authoring entry point evaluates those operators or compiles patterns.

Procedure:

1. Attribute the authoring module's bytes by crate (`twiggy` or `wasm-opt --metrics`) and record the
   share of time-zone data, regex tables and embedded JSON.
2. If a saving of at least 0.5 MB gzip is possible, add an additive `flektor-core` feature that excludes
   time-zone data from the authoring build while keeping the operator registry and catalog complete;
   evaluation under that build returns a typed "unavailable in this build" error.
   `regex-lite` is not a drop-in: its dialect differs, so it is excluded unless authoring never
   compiles patterns.
3. Embedded JSON minification must not change canonical bytes or digests of the operation catalog
   (`sdk-abi.json`); do it at embed time or not at all. The gain (about 340 KB raw) is below the
   0.5 MB gate on its own.
4. Add `--remap-path-prefix` to the Wasm build environment to remove absolute paths from panic
   locations (reproducibility, small size gain), and test `lto = "fat"` for the `release-size` profile.

Gates: a golden authoring corpus (all existing authoring fixtures) is byte-identical before and after;
a test fails if an authoring entry point reaches a time-zone operator evaluation; `./scripts/check.sh
contracts` and `generated` pass. Otherwise close WP7 as not adopted with the measurement, in the style of
PERF-07.

### WP8. Native build profile tuning (conditional)

Experiments, each in its own dedicated target directory, on
`flektor-app-loopback --lib --no-default-features --features universal` release builds:

1. `[profile.release.package.<crate>] opt-level = "s"` for cold crates (E4: `flektor-contracts`,
   `flektor-host` provider paths, `sqlx`, `tonic`).
2. `lto = "fat"` in place of thin LTO.
3. `cargo bloat --crates` and `cargo llvm-lines` on `flektor-contracts` to test the derive-bloat
   hypothesis; a source-level fix (for example fewer generic serde instantiations) beats a profile change.

Adoption gate: at least 5% smaller stripped library, no regression beyond noise (threshold 3% median) on
the relevant `apps/benchmarks` lanes, replay conformance and `./scripts/check.sh` green. Excluded:
`panic = "abort"` (the C ABI contains panics with `catch_unwind`, and an abort in `in_process` mode
kills the Node process), nightly `-Z build-std` (the toolchain is pinned in `rust-toolchain.toml`,
MSRV 1.95.0), and a global `opt-level = "z"`.

### WP9. JavaScript bundle (deferred)

All JavaScript and types are about 0.91 MB gzip (E1), so the ceiling for any JS change is about 0.3 MB.
Candidates are `minify` in `tsdown.config.ts`, declaring `ajv` as a dependency instead of bundling it,
and ESM-only. ESM-only conflicts with the documented CommonJS and ESM invariant in that file, and
minification makes unsourcemapped stack traces unreadable. Not adopted unless WP10's measurement shows
the base package above G2.

### WP10. Lock the gains

- `scripts/config/size-budgets.json`: lower `npm/@flektor-io/sdk` `tarballBytes` from 536,870,912 to a
  ceiling derived from the measured post-WP6 value (proposal: 8 MiB), add one entry per runtime package
  (proposal: 24 MiB each), tighten `wasm/sdk`, fix `wasm/kernel` per WP0, and tighten the per-target
  `bridge/<target>/universal` limits (currently 128 MiB raw and 64 MiB gzip) from Linux and Windows
  evidence. Extend `scripts/internal/artifact_sizes.py` to discover the runtime tarballs and update
  `scripts/tests/test_artifact_sizes.py`.
- Keep the guard of WP4 (launcher at most 2 MiB; the payload has exactly one engine-sized file).
- Update `docs/features/33-native-core-bridge.md`, the SDK README, `docs/releasing/*`, and
  `docs/features/README.md`; run `./scripts/check.sh docs`.
- Fill the closure record in this RFC with measured results and unresolved gaps.

### WP11. Owner-machine build and assembly (D6)

Today the release builds run in the `native-hosts` matrix of `release.yml` on GitHub-hosted runners
(`macos-15`, `ubuntu-24.04`, `ubuntu-24.04-arm`, `windows-2025`, `windows-11-arm`). The owner wants to
build the macOS and Linux payloads on the MacBook, the Windows payloads later on a Windows PC, and
assemble and publish everything from the MacBook. The assembly side already exists:
`scripts/release/package_native_hosts.py` accepts prebuilt per-target inputs (`FLEKTOR_BRIDGE_LIBRARIES`
and `FLEKTOR_PROCESS_HOSTS` map a target to a file, or the `target/native-host-artifacts/...` layout is
searched) and `FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES=1` rejects an assembly with a missing target. What
is missing is repeatable builds outside CI, a transfer and verification format, and a procedure.

| Target | Where | What is needed |
| --- | --- | --- |
| `aarch64-apple-darwin` | MacBook, native | The packager's own local build (WP3 applies). |
| `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl` | MacBook, Docker, native arm64 images | The existing Docker scripts with the changes below. |
| `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl` | MacBook, Docker, emulated amd64 on Apple Silicon | Same scripts. Build time and the Docker Desktop emulation setting are not measured; WP0 records them. |
| `x86_64-pc-windows-msvc` | Windows PC (x64, confirmed), native MSVC toolchain | The Windows steps of the `native-hosts` job, reproduced from the workflow when implementing. |
| `aarch64-pc-windows-msvc` | Not built for 0.1.0 | Out of the first release scope (WP12, point 4). |

Design:

1. **Frozen commit.** Create the clean release commit (and the tag the release runbook requires)
   before building anything. Every machine builds from a clean checkout of that exact commit, never
   from a working tree with uncommitted changes, with `FLEKTOR_SOURCE_REVISION` set to its full SHA and
   the toolchain pinned in `rust-toolchain.toml` (1.100.1). The revision is embedded in each binary
   and in `provenance.json`, so payloads built from different commits cannot be mixed.
2. **Linux on the MacBook.** `build_native_host_glibc.sh` needs `RUNNER_TEMP`, which is unset
   outside GitHub Actions and aborts the script under `set -u`; give it a documented local default.
   Both Linux scripts write build output into `target/` of the checkout through a bind mount: add an
   environment setting for the build root (default unchanged) so builds can use an external drive or a
   Docker volume, and avoid the slow bind mount. Keep the `bridge_lifecycle` test the Alpine script
   runs. Run the targets one at a time and record each build directory's size. After each Linux build
   run `scripts/release/check_glibc_floor.py` exactly as the workflow does.
3. **Windows on the PC.** Build `x86_64-pc-windows-msvc` natively with the same pinned toolchain and
   the same commands as the workflow, from the same commit. Docker on the MacBook cannot build it
   (Windows containers do not run on Docker Desktop for Mac) and the repository has no cross-compile
   path, so a cross build from the MacBook is out of scope.
4. **Windows ARM64.** `aarch64-pc-windows-msvc` builds natively on `windows-11-arm` in CI, and the
   owner's PC is x64: it could cross-compile the target with the MSVC ARM64 toolset but could not
   run the bridge tests or the smoke on the result. The owner chose on 2026-12-18 to take the target
   out of the first release scope (WP12) instead of shipping an unexecuted payload or building in a
   Windows 11 ARM virtual machine. The owner path therefore needs only the six remaining targets, and
   the x64 PC is needed only for `x86_64-pc-windows-msvc`.
5. **Build record.** Each machine writes a `build-record.json` next to its binaries with the commit
   SHA, `rustc -vV`, target, host OS and architecture, Docker image digest for Linux, the command
   line, and the SHA-256 and size of the library and launcher. A new
   `scripts/release/native_build_record.py` writes and verifies it. The assembler refuses a payload
   whose files do not match its record or whose commit differs from the release commit.
6. **No builder paths in published bytes.** Binaries and Wasm built locally embed absolute paths
   such as `/Users/<name>/.cargo/...` (measured: hundreds of such strings in the local binaries), which
   would publish the owner's account name and directory layout. Pass
   `--remap-path-prefix` for the checkout, `CARGO_HOME` and the Rust home through `RUSTFLAGS` in the
   packager and in both Docker scripts, apply the same to the Wasm build environment in
   `sdk/typescript/scripts/generate-wasm*.ts`, and make the assembler fail if any payload or Wasm
   file contains a builder home directory recorded in its build record.
7. **Transfer and assembly.** Copy each target's binaries and record to the MacBook (any medium; the
   SHA-256 values in the record are verified on arrival). On the MacBook run the packager with
   `FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES=1`, WP5 compression and the WP6 packing, then `check:tarball`
   and the size gate. Because the SDK carries only digests of the payloads, assembly can be repeated
   whenever all six exist.
8. **Evidence that replaces the matrix smokes.** For Linux, install the packed SDK and the matching
   runtime tarball in a clean container of each libc and architecture (a glibc and an Alpine Node image,
   both `linux/arm64` and `linux/amd64`) and run `smoke-installed-package.mjs` for the three profiles.
   Run the same smoke on the Windows PC for x64, and on the MacBook for macOS. Run the full
   `./scripts/check.sh` on the MacBook.
9. **Publication timing.** Build early if useful, but publish nothing until all six payloads exist
   for the frozen commit: npm versions are immutable and the SDK pins the digest of every payload, so
   an early publication of some runtime packages is safe only if the commit is final, and the SDK is
   published last in every case. Publishing the SDK with a platform missing from the registry would
   install silently without a runtime on that platform.
10. **One path per version.** The release guides state that the manual procedure and the workflow
    cannot publish different artifacts under the same version or tag. If version 0.1.0 is published
    through this path, it does not get the workflow's signed release inventory, run identity, SBOM
    subjects generated in CI or hosted-runner smokes; the owner accepts that explicitly (D6). Whether
    `scripts/internal/generate_sboms.py` and the third-party notice generation run locally is
    verified in this WP, and any evidence they cannot produce is listed in the closure record. Later
    versions can use the workflow again.

Tests: unit tests for `native_build_record.py` (mismatched commit, digest, missing file, builder path
found); a test that the Docker scripts run with `RUNNER_TEMP` unset; a packager test that assembling
with one target missing fails under `FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES=1`.

Compatibility: no public API, ABI or manifest change; local release scripts and procedure only.
Rollback: revert; the workflow path is untouched.

Scope: WP11 covers the npm packages only (the SDK and the runtime packages). The `flektorctl`
archives, the connector plugin assets, the SBOMs and the GitHub release assets stay in the workflow
path and are outside this RFC (open question 11).

### WP12. First release scope of six native targets (D6)

Decision of 2026-12-18: `aarch64-pc-windows-msvc` leaves the first release, as `x86_64-apple-darwin`
already does (`release: false`). The owner's Windows PC is x64 and no Windows ARM64 build and smoke
environment is planned for the owner-machine path. The release guides forbid reducing the matrix
silently, so the reduction is an explicit scope change recorded here, in the first-release scope
block and in feature 33.

The `release` flag in `sdk/metadata/inventory/native-host-support.json` is already the single source
for the target list of `package_native_hosts.py` (`TARGETS`), the `release.yml` matrices and manifest
checks, `generate_sboms.py`, `check_license_manifests.py`, `check_first_release_scope.py` and
`check-native-runtime-packages.ts`, so the change is small:

- Set `release: false` on the `aarch64-pc-windows-msvc` inventory entry and remove its `npmPackage`
  (the Intel macOS entry is the precedent).
- Remove the target from the first-release scope block in `docs/releasing/README.md`;
  `check_first_release_scope.py` compares that block with the inventory. Update
  `scripts/tests/test_first_release_scope.py` if it encodes the list.
- Delete the private staging package `sdk/typescript/packages/runtime-win32-arm64-msvc` and its
  `bun.lock` entries. No runtime package exists for the Intel macOS exclusion either.
- Remove the target from `NATIVE_BRIDGE_SUPPORTED_TARGETS` in
  `sdk/typescript/packages/sdk/src/native-host-package.ts` and from
  `sdk/metadata/conformance/native-bridge-conformance.json`, as for Intel macOS, so the SDK reports
  the stable `NATIVE_BRIDGE_TARGET_UNSUPPORTED` error naming the target. Update
  `libraryFileName` tests accordingly and add a check that the constant equals the inventory's
  released targets. If the constant is part of a public API baseline, run the TypeScript API
  update flow for the change.
- Update `docs/features/33-native-core-bridge.md` ("seven publication targets" becomes six, with the
  Windows ARM64 exclusion stated next to the Intel macOS one), `docs/features/README.md`, the SDK
  README (supported platforms), `scripts/tests/test_artifact_sizes.py` and
  `scripts/config/size-budgets.json` where they list the bridge target.
- Not touched: connector plugin assets (`plugins/manager/publication-catalog.json`,
  `hosting/src/plugin_manager/bootstrap.rs`), the `flektorctl` target list in the workflow, and
  `about.toml`. They are separate publication artifacts; whether they also drop Windows ARM64 is
  open question 11.

User-visible effect for 0.1.0: on Windows ARM64 `Flektor.connect` to a remote Host works, and local
Host startup fails with `NATIVE_BRIDGE_TARGET_UNSUPPORTED` naming `aarch64-pc-windows-msvc`. An
x64 Node process running under emulation on Windows ARM64 is expected to select the x64 runtime
package; that configuration is not verified and not supported, and the SDK README says so.

Re-entry: a later release restores the target by flipping the flag back, recreating the runtime
package and running a Windows ARM64 build and smoke (a `windows-11-arm` runner or a Windows 11 ARM
virtual machine). The owner may reserve the name `@flektor-io/runtime-win32-arm64-msvc` together
with the other names to keep it available; that is an owner registry action, not required for 0.1.0
(open question 8).

Tests: the existing first-release-scope, SBOM, license-manifest, packager and size-budget tests
must pass with six targets; a packager test asserts that the manifest has exactly six targets times
three profiles; the SDK test asserts `NATIVE_BRIDGE_TARGET_UNSUPPORTED` for the excluded target.

Compatibility: no ABI, wire or persisted change. The package set shrinks by one name and one payload.
Rollback: revert the flag and the removals above.

## Implementation plan (ordered)

| Phase | Work | Notes |
| --- | --- | --- |
| A | WP0, WP1, WP2, WP3 | Independent; any order; one commit each. WP1 first so later edits to the same scripts start clean. |
| B | WP4, then WP5 | WP5 after WP4 so the payload has its final contents. Needs D2 and D3, D4. |
| C | WP12, then WP6 | WP12 first, so the inventory's `npmPackage` set that WP6 checks already has six entries. WP6 needs D1 and the WP5 layout; the owner prepares the registry in parallel. |
| C | WP11 | Needs D6. Build wrappers, path remapping and build records can start after WP3; the final assembly needs WP6, WP12 and a frozen release commit. |
| D | WP7, WP8 | Conditional and independent; close as not adopted if a gate fails. WP9 only if needed. |
| E | WP10 | Last, from measured values. |

## Projected effect

Estimates from the measured macOS arm64 inputs. Linux and Windows will differ (Linux uses jemalloc and
different codegen); WP0 and WP10 replace these with CI numbers.

| After | Payload per target | SDK tarball with all 7 targets (about one payload fewer with the 6 targets of WP12) | Single-platform install |
| --- | --- | --- | --- |
| Today | 40.6 to 47.8 MB | 290 to 340 MB | same |
| WP2 | same | about -1.4 MB | same |
| WP4 (deflate) | about 23.5 MB | about 168 MB | same |
| WP5 only (two engines, Brotli) | about 29.5 MB | about 210 MB | same |
| WP4 and WP5 | about 14.4 MB | about 105 MB | same |
| WP6 (per-platform packages) | about 14.4 MB | not applicable | **about 18 MB** (3.7 base + 14.4) |

### Baseline record (WP0)

Measured on the owner's macOS arm64 machine from the current pre-WP2 staging artifacts. The native
archive contains one library and one process Host; its archive, library, Host, npm tarball and Wasm
sizes are recorded separately below. `artifact_sizes.py` measured four artifacts and reported 104
release artifacts as missing because this was a one-target staging set, not a full release assembly.
The other five in-scope native targets are deferred to their owner-machine build records in WP11;
`aarch64-pc-windows-msvc` is excluded from 0.1.0 by WP12.

| Artifact | Raw bytes | gzip bytes | Brotli bytes | Evidence |
| --- | ---: | ---: | ---: | --- |
| `aarch64-apple-darwin` native ZIP | 47,800,863 | 47,676,872 | — | `artifact_sizes.py`, staged release ZIP |
| `aarch64-apple-darwin` native library | 64,496,384 | 23,853,323 | — | extracted from the staged ZIP |
| `aarch64-apple-darwin` process Host | 55,621,616 | — | — | extracted from the staged ZIP |
| `@flektor-io/sdk` npm tarball | 52,937,204 | — | — | `npm pack`, one native target |
| shared-core authoring Wasm | 4,201,685 | 1,376,268 | 975,212 | `artifact_sizes.py` |
| duplicate decision-table authoring Wasm | 4,201,683 | 1,376,244 | — | `gzip.compress(level=9, mtime=0)` |
| Kernel Wasm | 4,509,964 | 1,481,319 | 1,052,569 | `artifact_sizes.py`; generated SHA-256 `fb1742803ba3565b7360d82207f0fa604f2d12311a0364cc91a579d8675da5b3` |

Cold-cache timings on `aarch64-apple-darwin`, each with a fresh empty `FLEKTOR_CACHE_DIR` and
without `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR`:

| Operation | Time | Result |
| --- | ---: | --- |
| `flektor runtime prepare --profile runtime` | 303.0 ms | exit 0 |
| `flektor runtime prepare --profile service` | 297.1 ms | exit 0 |
| `TestSession.start` using the testing profile | 957.3 ms | exit 0 |
| `Flektor.create({ isolation: 'process' })` readiness | 805.7 ms | passed after allowing the local loopback bind |

The pinned release-size Kernel Wasm generation command reproduced the checked-in distribution file
byte for byte (`cmp` passed); its SHA-256 is the value above. The 1,572,864-byte raw and 614,400-byte
gzip ceilings are stale, not evidence of a different local build. Their replacement remains WP10.
The build used `CARGO_TARGET_DIR=target/sdk12-wp0-wasm` (562 MiB); free space stayed at 72 GiB.

`python3 scripts/internal/artifact_sizes.py --profile release --output-dir
/private/tmp/flektor-sdk12-artifacts` wrote its report for the four available artifacts and exited 1:
the staged set lacks the other 104 expected release artifacts, and the Kernel exceeds the existing
hard ceilings. This report is baseline evidence, not a passing release-size gate. The available
source tree's HEAD was `f7b09ad055413767798c7d634f6e31e71438e7e9`; owner-machine builds and final
assembly evidence belong to WP11.

## Test plan and commands

General (before finishing each WP):

- `./scripts/check.sh plan` to list owners and compiling owners, `./scripts/check.sh fast <package>`
  while iterating, `./scripts/check.sh affected [--docs] <package>...`, then `./scripts/check.sh`.
- `./scripts/check.sh docs` after changing this file or any permanent Markdown;
  `git diff --check`; `./scripts/check.sh evidence` for the head SHA and `tree_digest` in the final
  report.
- Public API, contract, generated, dependency or TypeScript-facing changes also run
  `./scripts/check.sh api`, `contracts`, `generated`, `dependencies` and `msrv` as feature 24 requires;
  script changes run `./scripts/check.sh scripts`.

Per area:

- Python: `python3 -m unittest discover -s scripts/tests -p 'test_package_native_hosts.py' -v`, and the
  same for `test_artifact_sizes.py`, `test_release_workflow.py`, `test_generate_sboms.py`,
  `test_check_architecture.py` and `test_first_release_scope.py`.
- TypeScript, from `sdk/typescript`: `bun run check:packages`, `check:native-packages`, `check:sdk`,
  `check:tarball`, `check:dts`, `check:bundle-graph`, `check:wasm:package`, `check:wasm:kernel:package`,
  `typecheck`, `test`, and `test:conformance`. `check:tarball` needs the staged native payloads; with
  fewer than all targets it covers only the staged ones, and the all-target form
  (`FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES=1`) is deferred to the release `validate` job.
- Rust: `cargo test -p flektor-app-loopback --test contract_documentation --locked` and
  `--test managed_process`.
- Sizes: `python3 scripts/internal/artifact_sizes.py --profile release --check` over the staged
  artifacts.
- Every test command must report a non-zero test count in the final report; a command that ran zero
  tests is not coverage.

CI evidence for the exact SHA (cross-target builds, the package-manager matrix on Linux and Windows,
the registry order) is pending until the release `VALIDATE` run; a queued, stale or skipped run is
"pending", never "passed".

## Acceptance criteria

| WP | Criterion | Status |
| --- | --- | --- |
| WP0 | Baseline table filled; `wasm/kernel` discrepancy resolved or recorded; decisions D1 to D5 recorded | Verified locally; macOS arm64 and Linux GNU target package sizes are recorded in the Mac/Linux addendum; Windows remains deferred |
| WP1 | `dist/bin/flektor.js` is in the packed file list; `check:tarball` fails without it; installed `flektor runtime prepare` exits 0 | Verified locally on macOS arm64 |
| WP2 | `dist/wasm/decision-table/` is gone; authoring tests pass unchanged; saving of at least 4.2 MB raw recorded | Verified locally; 4,201,683 raw bytes and 1,406,548 npm tarball bytes saved |
| WP3 | macOS library at most 52 MB; `codesign --verify --strict` passes; all 15 `flektor_*` exports present; smoke passes for the three profiles | Verified locally on macOS arm64 |
| WP4 | One engine-sized file per payload; launcher at most 2 MiB; process-mode readiness regression at most 50 ms; conformance passes in both isolation modes on macOS and one Linux target | Verified on macOS arm64: 357,168-byte launcher; five fresh-cache readiness trials had an 844.7 ms median (+39.0 ms vs. 805.7 ms baseline); both isolation modes passed. Linux SDK builds and native validation passed; the Linux installed Node consumer conformance smoke remains unrun because its Koffi package is not available in the offline cache and npm registry access is excluded. Windows launcher behavior remains deferred to the PC. |
| WP5 | Payload verified by two digests and a bounded decompression; zero ZIP reader code in the SDK; cold-cache regression at most 0.5 s | Verified on macOS arm64: both hashes and bounded decompression pass; no SDK ZIP reader references remain; cold `runtime prepare` took 215.4 ms vs. 303.0 ms baseline (-87.6 ms). |
| WP6 | SDK tarball at most 6 MiB; each runtime tarball at most 20 MiB; install on the matrix works or exclusions are documented; publish order proven by the workflow test | Implemented and macOS-checked: SDK 3,836,283 bytes, Darwin runtime 13,855,585 bytes; npm and pnpm installed-tarball smokes pass. Linux SDK/runtime tarballs were measured, but the Linux installed Node consumer smoke is blocked by unavailable offline Koffi metadata; Windows package-manager validation is deferred. Bun and Yarn smokes remain incomplete. Registry actions remain with the owner. |
| WP7 | Adopted only with at least 0.5 MB gzip saving and the parity gates; otherwise closed as not adopted with data | Conditional; gate not run |
| WP8 | Adopted only with at least 5% saving and no benchmark regression; otherwise closed as not adopted with data | Conditional; gate not run |
| WP10 | Budgets lowered from evidence; docs synchronized; closure record filled | Partially implemented from available evidence: SDK, Darwin runtime, SDK Wasm, Kernel Wasm, and Darwin bridge ceilings are tightened. Linux and Windows bridge ceilings and the full release report await their target artifacts. |
| WP11 | Six payloads from at least two machines assembled at one commit with `FLEKTOR_REQUIRE_ALL_NATIVE_BRIDGES=1`; every digest matches its build record; no builder home path in any payload or Wasm file; Linux payloads pass the glibc floor and the installed smoke in matching containers; Windows x64 passes the smoke on the PC; the evidence the owner path does not produce is recorded in the closure record | macOS arm64 and Linux GNU x86_64/arm64 release artifacts were built from the frozen commit; Linux glibc floor and SDK build validations passed. Full six-target assembly still awaits Windows x64. Linux installed Node consumer smoke is unrun because the required Koffi package is not cached offline and npm registry access is excluded. Windows smoke is deferred to the PC. |
| WP12 | The inventory, the first-release scope block, feature 33, the SDK constant and the conformance file agree on six released targets; `check_first_release_scope.py` and the packager manifest check pass with six; Windows ARM64 local Host startup returns `NATIVE_BRIDGE_TARGET_UNSUPPORTED` and a remote connection still works; the staging package is gone | Implemented and source-matrix checked: six targets agree across inventory, release scope, SDK, conformance, and packager target selection; unsupported-target and scope tests pass. A six-artifact assembled manifest remains pending WP11. |

### macOS and Linux completion addendum — 2026-12-18

This addendum supersedes the earlier interim status entries below for the Mac/Linux build matrix.

- The SDK native artifacts were built and validated on macOS arm64, Linux GNU x86_64/arm64, and Linux musl x86_64/arm64 from frozen commit `7bc881b5bed77d8dad63a32a8d5d63bccaaf525f`. The official manylinux builder verified the glibc 2.28 floor. Windows x64 build and smoke remain deferred to the owner's PC.
- The SDK npm tarball measured 3,836,283 bytes compressed and 13,973,040 bytes unpacked. Runtime tarballs measured 13,855,585/13,865,307 bytes for macOS arm64, 17,007,517/17,035,622 bytes for Linux x86_64 GNU, and 15,170,947/15,200,732 bytes for Linux arm64 GNU; runtime packages were also produced for both Linux musl targets. Mac installed-tarball smokes passed for runtime, service, and testing profiles. Linux release artifacts and SDK validations completed; a Linux Node consumer install smoke was not run because its platform dependency packages were not cached, and npm registry access was outside the authorized scope.
- Connector release-profile measurements for all 15 catalog connectors are in the [connector footprint report](SDK-12-connector-footprint-measurements.md), with exact binary and archive bytes in the [CSV](SDK-12-connector-footprint-measurements.csv). It covers macOS arm64 and both available Linux GNU targets. Windows is excluded. Shell has no macOS variant; the connector catalog defines no Linux musl artifact.
- The connector catalog now uses the provider workspace version `0.1.0`. The publisher checks each provider Cargo package name and version against the official catalog, and still rejects any sidecar whose embedded package ID, version, namespace, permissions, or descriptors differ. The report records 44 archives generated with that aligned catalog from the frozen build artifacts; the filtered preview index is incomplete and unsigned, so it is not publishable.
- The release workflow and publisher establish GitHub Releases as the versioned package asset host. The automated workflow separately deploys the signed index pair to GitHub Pages. The Host now checks the latest GitHub Release index first and retains Pages as a fallback. A [manual GitHub CLI publication procedure](../releasing/manual-plugin-publication.md) documents full-catalog packaging, offline-key signing, provenance and checksum upload, immutable tag handling, and anonymous HTTPS download verification without Actions.
- The catalog declares 84 package/target pairs. The 44 measured artifacts cover macOS arm64 and both Linux GNU targets. Fourteen macOS x86_64 artifacts still need an Intel macOS builder; all 26 Windows artifacts remain pending the owner's Windows PC. The catalog declares no Linux musl target. The [asset inventory](SDK-12-plugin-publication-assets.csv) contains 176 expected release assets: 84 package archives, 84 SBOMs, six publication metadata assets, and the two signed-inventory assets. It records exact size and hash for the 44 measured archives and explicit pending reasons for every unavailable asset. Syft is not installed in this MacBook environment, and Docker daemon access is denied in this session, so SBOM assets were not generated or schema-validated. `publish_plugin_packages.py --check --for-release` passes when run with Homebrew OpenSSL 3. macOS system LibreSSL 3.3.6 cannot verify the Ed25519 certificate and reports a misleading trust-root mismatch; the manual release guide now pins the required OpenSSL implementation. Artifact signing still requires the corresponding release private key in approved secure storage.
- Free disk during release builds remained above the owner's 30 GiB floor. Recorded minima were 39.60 GiB for the macOS sidecars, 55.16 GiB for Linux x86_64, and 55.89 GiB for Linux arm64. Docker Desktop was restored to its 8 GiB memory setting after the temporary build-capacity increase.
- The 44-archive local package preview and the manual release procedure were prepared; no GitHub Release or GitHub Pages deployment was created. No npm registry request was made. Historical implementation entries below record the state when each entry was written; this addendum is the current Mac/Linux status.

### Implementation record

#### WP1 — 2026-12-18

- Replaced deletion of `dist/bin/` with a manifest-only copy, added packed `bin` target checks, exercised the installed `flektor runtime prepare` command with a temporary cache, and made the installed-package smoke run the CLI help entry.
- The one-target macOS arm64 tarball measured 52,932,201 bytes and 123 files before the fix, with no `dist/bin/flektor.js`. After the bundle was generated, it measured 52,937,204 bytes and 127 files; `dist/bin/flektor.js` was 6,666 bytes and appeared in the packed file list.
- Passed: `python3 -m unittest discover -s scripts/tests -p 'test_package_native_hosts.py' -v` using `sdk/python/.venv/bin/python` (13 tests); `bun run --cwd packages/sdk typecheck`; `node --check sdk/typescript/scripts/smoke-installed-package.mjs`; `node sdk/typescript/packages/sdk/dist/bin/flektor.js --help`; and `git diff --check` before the RFC record update.
- Passed: `npm pack --dry-run --json` with an isolated npm cache; `FLEKTOR_SDK_TARBALL_OFFLINE=1 FLEKTOR_NATIVE_RUNTIME_ASSET_DIR="$PWD/../../target/sdk-host-assets" FLEKTOR_CACHE_DIR=/private/tmp/flektor-sdk12-smoke-cache bun run check:tarball` (nine session scenarios); and `smoke-installed-package.mjs` for runtime, service, and testing profiles. The localhost smokes required elevated execution because the default sandbox denied loopback sockets.
- The conformance checker built its host in the repository's default `target/`, which grew from 6.4 GiB to 11 GiB; free space remained at least 74 GiB. No native release or Wasm build was run for WP1. The release matrix and other target evidence remain deferred to CI.

#### WP2 — 2026-12-18

- Before removing the second module, called both generated bindings with the same 17 inputs and compared their raw JSON result strings byte for byte: three decision-table fixtures, all 13 definition-diff fixtures, and the decision-table case in `authoring.test.ts` matched.
- Routed both functions through the existing lazy shared-core loader, removed the duplicate generator and checker, and removed the duplicate scripts and package copy. Updated the contract helper and the two generated-file/component guides. The SDK package checker now requires the old `decision-table` directory to be absent and exercises both APIs from the shared module.
- `bun run test:wasm` passed: generated the shared-core module with checksum `99216f0ea9697c6e83e3eee71812b78d0c79e20f220c0605947cfe17dae69d80`; `check-wasm.ts` reported 22 semantic and three decision-table fixtures passing. `bun run --cwd packages/authoring test` passed all 25 tests; SDK `typecheck` passed.
- The SDK bundle and Wasm packaging completed. Its native-host packaging step first failed because the supplied fixture paths were relative to the TypeScript workspace rather than the repository root; rerunning `package-native-host.ts` with absolute fixture paths staged the local Mac artifact successfully. `bun run check:wasm:package` then passed all three decision-table and 13 definition-diff fixtures, and confirmed `dist/wasm/decision-table/` is absent.
- `npm pack --dry-run --json` measured 51,530,656 bytes and 121 files, down from WP0's 52,937,204 bytes and 127 files: 1,406,548 compressed tarball bytes saved. The package contains the shared-core Wasm and no decision-table module file. Cross-target size evidence remains deferred to WP11.

#### WP3 — 2026-12-18

- Removed the macOS `strip=none` override. The packager now runs `strip -x`, ad-hoc `codesign`, strict signature verification, and a Python `ctypes` load that checks ABI major 2. The release workflow runs the same helper on the macOS native builder before artifact upload; later non-macOS assembly and smoke jobs require the prepared-artifact flag.
- On a copied macOS arm64 library, postprocessing reduced the binary from 64,496,384 to 51,258,896 bytes (13,237,488 saved). Its ZIP fell from 47,800,863 to 46,018,847 bytes (1,782,016 saved). `codesign --verify --strict` passed; `nm -gU` retained all 15 `flektor_*` exports and the BLAKE3 portable helper; `ctypes` loaded the library, returned ABI version 2, and `flektor_loopback_host_info` returned the expected 1.0.0 contract, universal profile, and full capabilities.
- Added injected-runner tests for strip/sign/verify/load order and fail-closed behavior on signature verification failure. The workflow test confirms processing precedes upload and the later packager jobs declare the prepared-artifact input.
- After building the local Koffi native addon, installed-tarball `smoke-installed-package.mjs` passed for runtime, service, and testing profiles. The offline tarball check also passed its nine session scenarios with the stripped library. The first tarball attempt used the current repository SHA with a fixture binary built from `7db5ff1b5d4fe3df3981702d4e6349415492cbfc`; staging with that binary's recorded source revision corrected the fixture mismatch.

#### WP0 — 2026-12-18

- Recorded one macOS arm64 native archive, its library and process Host, the one-target SDK tarball, and both authoring Wasm modules. Five in-scope non-macOS native targets remain deferred to the owner's WP11 machine builds; Windows ARM64 is out of 0.1.0 under WP12.
- `python3 scripts/internal/artifact_sizes.py --profile release --output-dir /private/tmp/flektor-sdk12-artifacts` measured four available artifacts and exited 1 because 104 expected release artifacts were not staged and the Kernel exceeded its active hard ceilings. The report is retained outside the repository.
- `bun sdk/typescript/scripts/generate-wasm-kernel.ts` with pinned Binaryen 133 and a dedicated `CARGO_TARGET_DIR` reproduced the checked-in Kernel Wasm byte for byte. Its 4,509,964 raw bytes and 1,481,319 gzip bytes exceed the stale 1,572,864 and 614,400 limits; WP10 will update budgets from final release evidence. The generated file SHA-256 is `fb1742803ba3565b7360d82207f0fa604f2d12311a0364cc91a579d8675da5b3`.
- Cold-cache runtime prepare took 303.0 ms (runtime), 297.1 ms (service), and 957.3 ms (`TestSession.start`, testing profile). Process-mode `Flektor.create` readiness took 805.7 ms after enabling localhost binds for the smoke. Each used an empty cache and the local macOS target.
- D1 to D5 were already recorded in the status and owner-decision sections. D6 changes the target-size evidence source from the old release workflow matrix to owner-machine records in WP11.

#### Phase A validation — 2026-12-18

- `./scripts/check.sh` passed on the workspace with debug symbols disabled and incremental compilation off to control disk use. The test phase required elevated local socket access; the sandbox otherwise denied loopback binds.
- `./scripts/check.sh docs`, `./scripts/check.sh semver`, `./scripts/check.sh dependencies`, and `./scripts/check.sh proto-breaking` passed. The SemVer comparison was skipped because Flektor 0.1.0 is not published.
- `./scripts/check.sh api` and `./scripts/check.sh generated` stop on the existing `flektor-contracts` public API snapshot missing two metrics APIs present in unchanged source at the base revision. No baseline files were changed.
- `./scripts/check.sh contracts` stops when the Wasm generator cannot find the repository-pinned Binaryen 133 executable. Earlier contract checks in that suite passed; the host has no Binaryen 133 installed.
- `./scripts/check.sh msrv` passes independent package checks but fails the SDK four-MiB current-thread stack test with a stack overflow on Rust 1.95.0. The same focused test reproduces the failure; it is deferred as an existing test issue.

#### WP4 — 2026-12-18

- Added private `apps/process-launcher` (`flektor-app-process-launcher`) and the additive `flektor_loopback_process_host_run` export. The launcher resolves the sibling library, checks ABI 2.4, and starts the existing `flektor.loopback-host.v1` protocol. The release payload contains the 51,308,384-byte library and a 357,168-byte launcher (well below the 2 MiB guard); one engine-sized file remains per target.
- Updated the ABI descriptor, C header, contract bundle and generated TypeScript ABI constants. The SDK native package manifest is schema 7; the C ABI descriptor and the inner release ZIP manifest remain at their own contract schema versions. Release workflow steps now build and include the launcher, including the non-static musl setting. Each named workflow edit remains an owner review item; no workflow was run or published from this local work.
- Passed: `cargo test -p flektor-app-loopback --test contract_documentation --locked` (11 tests), `cargo test -p flektor-app-process-launcher --test managed_process --locked` (1 test), and SDK Host conformance (15 tests, 97 expectations) on macOS arm64 in both isolation modes. The local process launcher protocol test required loopback permission and passed. Linux conformance and Windows `windowsHide`/console behavior remain pending.
- Process-mode `Flektor.create({ isolation: 'process' })` readiness was measured five times with an empty, separate `FLEKTOR_CACHE_DIR` each time, with `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` unset so the installed runtime-package fallback was exercised: 844.7, 794.3, 791.0, 845.3, and 890.9 ms. Median 844.7 ms is 39.0 ms above the WP0 baseline of 805.7 ms, within the 50 ms gate. A preliminary explicit-staging run had high machine variance and was excluded from this gate result.

#### WP5 — 2026-12-18

- Added a Node Brotli helper (quality 11, window 24) and package-native payload generation. The ZIP stays the attested release input. The schema 7 SDK package manifest records compressed and uncompressed sizes and SHA-256 values per file; the loader verifies both digests, caps decompression at 512 MiB, validates metadata and identity, and writes verified output atomically into the digest-keyed cache. The SDK ZIP reader and `inflateRawSync` path were removed.
- Resolved open question 4: `dist/bin/manifest.json` is private package metadata used by the SDK loader and package checks, not a versioned contract under feature 24. Its schema 7 bump is gated by loader, native-package and installed-tarball checks; the bridge descriptor and release ZIP contracts retain their existing schemas.
- For `aarch64-apple-darwin`, the library payload is 13,752,919 compressed bytes for 51,308,384 uncompressed bytes, 42.3% smaller than the WP0 deflate-compressed library (23,853,323 bytes). The process launcher payload is 129,872 bytes. The unchanged release ZIP is 22,257,895 bytes. The one-target SDK tarball is 17,713,729 bytes (27,824,582 unpacked; 124 files), down from the WP0 52,937,204-byte tarball; WP6 will remove native bytes from the SDK package.
- `flektor runtime prepare --profile runtime` from an empty cache took 215.4 ms against the 303.0 ms WP0 baseline, a decrease of 87.6 ms. `bun run check:tarball` passed against an offline installed consumer, verified runtime preparation, and ran the ESM/CommonJS import and session scenarios. `bun run check:native-packages` and `bun run check:sdk` passed; `rg` confirmed no archive reader, ZIP inflater or archive-resolution references remain in SDK source or scripts.
- Passed after WP5: TypeScript `typecheck` (23 Turbo tasks), 33 focused SDK runtime/CLI/Host tests, SDK conformance (15 tests, 97 expectations), `bun run test:conformance` (1 test, 4 expectations), package visibility, declaration baseline, bundle graph and both packaged Wasm checks. Python suites passed: package-native-hosts (16), SBOM generation (11), release workflow (29), architecture (52), artifact-size helper (9) and first-release scope (6).
- `bun run test` completed 191 SDK tests: 177 passed, 13 were skipped and one pre-existing `host.e2e.test.ts` case failed because closing an in-process Host with its minimum 1 ms timeout exceeded that deadline. The focused test reproduced `EMBEDDED_SHUTDOWN_TIMEOUT`; no Phase B source change was made to this unrelated timeout behavior. The release-size `--check` also remains blocked by the one-target staging set (104 expected artifacts absent) and the WP0 Kernel Wasm ceiling discrepancy; final cross-target size evidence belongs to WP10/WP11.
- `npm pack --dry-run --json` initially used the owner's npm cache and failed on root-owned cache files; rerunning with an isolated `/private/tmp` cache succeeded and produced the size above.

#### WP4–WP5 validation follow-up — 2026-12-18

- `./scripts/check.sh docs` passed: 690 Markdown links, 11 Rust documentation snippets, and doctests for `flektor-sdk` (3) and `flektor-plugin-sdk` (2). `git diff --check` passed.
- `./scripts/check.sh api` and `./scripts/check.sh generated` both stop at the existing `flektor-contracts` snapshot mismatch for `processed_rows_swept` and `processed_row_sweep_failed`; the snapshot is unchanged and was not regenerated. Earlier generated-source, operation-catalog, schema, contract-bundle and manifest-digest checks passed before the API baseline comparison.
- `./scripts/check.sh contracts` passed its 33 Python contract checks and generated contract comparisons, then stopped because pinned Binaryen 133 is unavailable for the Wasm kernel generator.
- `./scripts/check.sh dependencies` passed bans, licenses and source checks after adding an explicit version to the launcher's test-only path dependency. Advisory checking fails on newly reported `RUSTSEC-2026-0691`, `RUSTSEC-2026-0692` and `RUSTSEC-2026-0693` for the unchanged Wasmtime 48.0.11 graph. No advisory exception or dependency upgrade was added.
- `./scripts/check.sh msrv` passed the Rust 1.95 toolchain and workspace check; the cluster integration suite passed 20 tests with 3 ignored. The workspace suite then failed at `test_session_build_and_run_fit_a_four_mib_current_thread_runtime` with a stack overflow. Independent package checks passed for plugin SDK, Contracts, Core, Runtime, Host and Rust SDK. Launcher tests passed (2 unit tests and 1 managed-process integration test).
- After the manifest-path dependency correction, `bun run check:native-packages`, `bun run check:sdk` and `bun run check:tarball` passed. The installed tarball smoke prepared the native runtime and passed ESM/CommonJS imports and session scenarios.
- After the final launcher package name was propagated into the release workflow, `python3 scripts/tests/test_release_workflow.py` passed 29 tests and `python3 scripts/tests/test_package_native_hosts.py` passed 16 tests.
- Free disk reached a minimum of 34 GB during the MSRV test-profile build and never fell below the requested 30 GB floor. To restore margin before final documentation checks, `CARGO_TARGET_DIR=/private/tmp/flektor-sdk12-phase-b-target cargo clean` removed 34.4 GiB; free disk then returned to 65 GB. The RFC's 50 GB build buffer was briefly below target during the test build.

#### Phase C owner deferral — 2026-12-18

- The owner requested that Windows-specific build and smoke work be left for the Windows PC. The subsequent Phase C implementation below applies the six-target first-release scope and the package split on macOS. Windows x64 build evidence remains pending on the PC.

#### WP11 Linux build preparation — 2026-12-18

- Prepared the glibc and Alpine Docker wrappers for MacBook use without running a cross-target build. `RUNNER_TEMP` now falls back to `TMPDIR` and `/tmp`; `FLEKTOR_NATIVE_BUILD_ROOT` selects an external host directory mounted at `/native-build`, and compiler flags remap the checkout, Cargo, and Rustup paths. The musl installed-package smoke uses the same build-root setting. Windows build and smoke steps remain untouched. Build records, the frozen-commit assembly, Linux size measurements, glibc-floor checks, and container smokes remain pending.

#### WP11 Docker capacity recheck — 2026-12-18

- The initial read-only `docker image ls --format '{{.Repository}}:{{.Tag}}'` and `docker system df` showed 16 existing images (17.37 GB), 542.8 MB of reclaimable images, 51.98 GB of volumes (39.81 GB reclaimable), and 5.132 GB of build cache (4.773 GB reclaimable). `df -h /` showed 56 GiB free. The default sandbox denied access to the Docker socket; the inventory succeeded under reviewed escalation.
- Then ran `docker pull --platform linux/arm64 rust:1.100.1-alpine`. It completed with digest `sha256:68c96a48cf7f805dc474b7f73379b03b79753d9894bf35d2fbdfa5c59b06e8b0`; Docker reports the image at 1.36 GB. The immediate `df -h /` result was 57 GiB free. A fresh `docker system df` reported 17 images / 18.73 GB, 1.899 GB reclaimable, 51.98 GB of volumes / 39.81 GB reclaimable, and 3.087 GB of build cache / 2.728 GB reclaimable. Pinned manylinux images and the other required Linux builder variants remain absent.
- No Linux build, Docker prune, or Cargo clean was run. With only 7 GiB above the required 50 GiB build floor, the available space does not establish that pulling the remaining images and compiling the Linux targets can preserve the floor. The checkout is also dirty, so the RFC's frozen-source-SHA assembly condition is unmet. Linux release builds remain stopped.

#### WP6 and WP12 implementation — 2026-12-18

- Published-package source is now six target-specific public `@flektor-io/runtime-*` packages at the exact SDK version, declared as optional dependencies. The SDK tarball contains only its profile manifest and pins the compressed and uncompressed payload digests. The loader prefers an explicitly selected staging directory; otherwise it resolves only the package for the current OS/architecture/libc and rejects a missing or mismatched package without a network fallback. A missing package reports the existing `NATIVE_BRIDGE_LIBRARY_MISSING` code with `details.reason: runtime_package_missing` and install guidance.
- Removed Windows ARM64 from the 0.1.0 release target, SDK target constant, conformance matrix, first-release scope, size budgets, and staging workspace. Windows ARM64 local Host selection remains an explicit unsupported-target error; remote `Flektor.connect` remains available. The inventory, SDK, conformance file, and packager matrix test agree on six targets and 18 logical profile entries.
- Updated the release workflow's existing steps to pack and validate all runtime tarballs, explicitly install the matching runtime tarball in clean SDK smokes, and publish the six runtime packages before the SDK. No GitHub Actions job was added. The workflow edits are release-owner review items; no first-party package was published and no registry configuration was changed.
- `npm pack` on macOS arm64 measured the SDK tarball at 3,834,897 bytes (3.66 MiB) and its Darwin runtime tarball at 13,884,119 bytes (13.24 MiB); their combined install is 17,719,016 bytes (16.9 MiB). Both are below the new 6 MiB and 20 MiB hard ceilings. These values do not measure the Linux or Windows packages.
- The offline installed-tarball smoke passed with the SDK and explicit Darwin runtime tarballs: ESM and CommonJS root imports work without the runtime present, the Kernel subpath works, and `flektor runtime prepare` plus the conformance scenarios work after the runtime package is installed. Native package checks validated six public runtime packages and the SDK pins; visibility checks validated seven public packages.
- Passed after the implementation: focused SDK TypeScript compile; Host/runtime tests (32 tests, 131 assertions); Python native-host packaging (25), artifact-size (11), first-release-scope (7), release workflow (29), release candidate digest (8), and release-version (17) tests; `bun run check:native-packages`, `check:packages`, and `check:sdk`; and `FLEKTOR_SDK_TARBALL_OFFLINE=1 bun run check:tarball` (nine conformance scenarios). The tarball smoke needed elevated localhost binding permission. A default-cache `npm pack` failed on a root-owned npm cache; repeating with an isolated `/private/tmp` cache succeeded. An early first-release-scope invocation without `PYTHONPATH=scripts/internal` failed to import its helper; it passed with the correct path.
- Workspace `bun run typecheck` did not complete: its build dependency unexpectedly rebuilt the native bridge, so it was interrupted with 53 GiB free after 21 of 22 Turbo tasks. The focused SDK `tsc` command passed. `./scripts/check.sh scripts` was also interrupted while `test_connector_guide_example_builds_outside_the_monorepo` compiled a quickstart. The check had emitted test failures before the disk guard stopped it; it has no final test-count summary and is not passing evidence. Free space briefly reached 49 GiB. The interrupted quickstart's exact 1.4 GiB temporary checkout was removed after confirming no Cargo processes remained; no repository `target/` directory was cleaned. Current free disk is approximately 51 GiB, so further builds remain stopped.
- The complete six-target release assembly and package-manager/host matrix were not produced. The current checkout is dirty, so WP11's frozen-commit requirement is unmet. Docker is reachable with reviewed access; `rust:1.100.1-alpine` for linux/arm64 was pulled and verified, but pinned manylinux and other required builder variants remain absent. No Docker build was started. The Windows x64 runtime build and smoke remain explicitly deferred to the PC.

#### WP10 measured budget update — 2026-12-18

- Tightened the base SDK hard ceiling to 6 MiB and each runtime package ceiling to 20 MiB; the measured macOS Darwin packages pass. Tightened the measured SDK and Kernel Wasm ceilings with headroom for future growth, corrected the stale Kernel budget, and set a measured Darwin bridge ceiling. Linux and Windows bridge limits remain unchanged until those platform artifacts are measured.
- `artifact_sizes.py --profile release` measured five local artifacts: the Darwin bridge library (51,308,384 bytes; 22,097,229 gzip), SDK Wasm (4,201,685 bytes; 1,376,268 gzip; 975,212 Brotli), Kernel Wasm (4,509,964 bytes; 1,481,319 gzip; 1,052,569 Brotli), SDK tarball (3,834,897 bytes), and Darwin runtime tarball (13,884,119 bytes). The report still lists 108 expected release artifacts as missing, so it is evidence for the available local outputs and does not pass the full release size gate.
- `twiggy` and `wasm-opt` are not installed, so the authoring-Wasm attribution and WP7 gate were not run. WP8 requires isolated native Rust profile builds and benchmark comparisons; those were not started in this dirty checkout. Root `target/` was preserved. WP7/WP8 remain conditional gates, not adopted changes.

#### WP6 macOS package-manager follow-up — 2026-12-18

- The macOS arm64 installed-package smoke passed for all three profiles (`runtime`, `service`, `testing`) with both npm 11.21.3 and pnpm 11.17.0. Each consumer installed the local SDK and Darwin runtime tarballs offline and used the already available `@koromix/koffi-darwin-arm64` package as a local path dependency; npm ran `npm install --offline --no-audit --no-fund --omit=optional --cache ...`, and pnpm ran `pnpm add --offline --no-optional --ignore-scripts --store-dir ...`. This validates the package-manager tarball and SDK runtime path; the Koffi prebuild was supplied locally so the tests did not depend on its install script.
- A normal npm consumer install with `--omit=optional` omitted Koffi's platform prebuild and fell back to compiling Koffi. That build failed at link time with unresolved Node-API and libuv symbols on Node 22.23.4 and 24.23.0. An initial offline install also stopped before installation because `@bufbuild/protobuf` metadata was absent from the isolated npm cache. A later dependency fetch populated the cache; no Flektor package was published and no npm configuration was changed.
- `COREPACK_ENABLE_NETWORK=0 corepack yarn --version` could not run because Yarn was not cached and Corepack had network access disabled. Bun's offline consumer attempts could not resolve the SDK's registry dependencies from its local cache (`no cached manifest`); no successful Bun or Yarn smoke is claimed. The connector-size phase will not access the npm registry.
- After this record update, `./scripts/check.sh docs` passed (690 Markdown links, 11 Rust documentation snippets, and SDK/plugin-SDK doctests: 3 and 2); `git diff --check` and `bash -n scripts/release/build_native_host_glibc.sh scripts/release/build_native_host_alpine.sh scripts/tests/run_musl_sdk_smoke.sh` passed. `python3.12 scripts/tests/test_package_native_hosts.py` passed 25 tests. Disk remained above the 50 GiB build floor at 56 GiB free; no build was started.

## Compatibility and contract impact

| Surface | Change | Gate |
| --- | --- | --- |
| TypeScript and Rust public API | None | `check:dts`, `./scripts/check.sh api` |
| C ABI | One additive export, ABI 2.3 to 2.4 (WP4, Option A or B) | feature 24, `native-bridge-abi.json`, header, `contract_documentation` |
| SDK manifest (`dist/bin/manifest.json`) | Private package `schemaVersion` 6 to 7, per-file payload digests (WP5) | Loader, native-package and installed-tarball checks; not a feature 24 contract |
| `bridge-manifest.json` | Process Host filename and digest (WP4) | loader checks, `check-sdk-tarball.ts` |
| Release ZIP and `native-host-manifest.json` | Same structure; the executable inside is the launcher | `release_candidate_digests.py` tests |
| npm package set | 1 public name to 7: the SDK and six runtime packages (D1, WP12) | `check-package-visibility.ts`, owner registry actions |
| Supported native targets of 0.1.0 | Seven to six: Windows ARM64 excluded, as Intel macOS | inventory, scope block, feature 33, SDK README |
| Environment | `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` names a payload-layout directory; no new variable | `native-runtime.test.ts` |
| Errors | No new code; one new documented `details.reason` | feature 33 typed errors |
| Wasm file set | `dist/wasm/decision-table/` removed | `sdk-abi.json`, generated manifest |
| Wire, persisted state, digests, canonical serialization, replay | None | not touched |

## Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| npm skips a failed optional dependency silently, so an install can succeed with no runtime | Typed error with remediation; explicit runtime install in the smoke; publish runtime packages first and the SDK last; post-publish smoke |
| Partial publication of seven packages | Idempotent resume by version and digest; the SDK is published only after `npm view` shows all six runtime packages; versions are immutable, so fix forward |
| Lockfiles and cross-OS or multi-arch images | Package-manager matrix; document `--os --cpu --libc` and each manager's supported-architectures setting; `FLEKTOR_NATIVE_RUNTIME_ASSET_DIR` for air-gapped installs |
| A manager ignores the `libc` field | Selection follows the detected libc; the cost is disk only |
| More packages widen the supply-chain surface | Exact pins, SDK-pinned payload digests, per-package Trusted Publishing, scope ownership and 2FA |
| New `unsafe` owner and dynamic loading portability (musl, Windows search path, macOS signatures) | Absolute-path load from the launcher's own directory; dynamic musl build; ad-hoc signing in WP3; smoke on every platform; fall back to Option B |
| Panic across the new export | `ffi_guard`, exercised by a test that forces a panic |
| Decompression cost and memory | 133 ms and a 16 MiB window measured; `maxOutputLength` bound; G5 gate |
| Brotli output differs between Node versions | The payload is built once per candidate and pinned by digest |
| Strip or signing errors on macOS | Verify, load and ABI check fail closed in the packager |
| Wasm gating changes semantics | Kernel keeps both crates; golden corpus parity; close as not adopted on any difference |
| Profile tuning slows hot paths | Benchmark gate; no `panic = "abort"` |
| Linux and Windows sizes differ from the macOS extrapolation | WP0 and WP10 use CI numbers; budgets are set from evidence |
| Concurrent owner edits to the same files | Start from committed state; no stash, reset or forced merge |
| Payloads built on different machines at different commits | Frozen release commit; the assembler checks every build record against it |
| Locally built binaries publish the owner's account name and paths | Path remapping in every build plus an assembler scan that fails on a builder home directory |
| The owner path produces less evidence than the signed workflow | D6 records the acceptance; local container smokes, glibc floor check and full `check.sh` replace what they can; the rest is listed in the closure record |
| Emulated amd64 Linux builds are slow or exhaust disk and memory | Sequential builds, a configurable build root on an external drive or Docker volume, and measured times from WP0 |
| Windows ARM64 users have no local native runtime in 0.1.0 | Stable `NATIVE_BRIDGE_TARGET_UNSUPPORTED` error, remote `Flektor.connect` unaffected, supported platforms stated in the SDK README, re-entry path in WP12 |

## Rollback

| WP | Rollback |
| --- | --- |
| WP1, WP2, WP3, WP10 | Revert the commit; independent |
| WP4 | Revert before WP5 and WP6 build on it; the launcher package, the export and the ABI record go together |
| WP5 | Revert before WP6; the ZIP release asset was never removed |
| WP6 | Before publication revert the commits; after publication fix forward with a patch release |
| WP7, WP8 | Revert; each is behind its own gate |
| WP11 | Revert; local scripts only, the workflow path is untouched |

## Open questions

1. Why does the macOS build force `strip = none`? Repository history has no record. WP3 settles it
   experimentally.
2. Why were the two authoring Wasm modules separated? Loading is lazy for both, so WP2 preserves lazy
   loading; confirm no consumer depends on the separate file.
3. Can Trusted Publishing be configured before a package's first publication? Verify with the npm
   documentation when D1 is accepted.
4. Resolved in WP5: `dist/bin/manifest.json` is private package metadata consumed by the SDK loader and package checks; it is not a versioned contract under feature 24.
5. Does `windowsHide` and console-subsystem behavior differ for the launcher on Windows? Test in WP4.
6. Which first Node release has zlib zstd? Needed only if D3 changes.
7. Is the `wasm/kernel` ceiling stale? WP0.
8. When does `aarch64-pc-windows-msvc` return (a later 0.1.x or 0.2.0 release), with which build
   environment (a `windows-11-arm` runner or a Windows 11 ARM virtual machine), and does the owner
   reserve the name `@flektor-io/runtime-win32-arm64-msvc` now? The target is out of 0.1.0
   (decided 2026-12-18, WP12).
9. Does Docker Desktop on the MacBook run `linux/amd64` images fast enough (emulation setting and
   total build time for both x64 Linux targets)? WP0 measures it.
10. Do `scripts/internal/generate_sboms.py` and the third-party notice generation run outside CI, and
    which release evidence cannot be produced locally? WP11 point 10.
11. Which publication artifacts besides the npm packages (the `flektorctl` archives, the connector
    plugin assets and their `plugins/manager/publication-catalog.json` entries, the SBOMs, the
    GitHub release assets) are produced by the workflow, and do any of them still list Windows ARM64
    for 0.1.0? WP11 scope note and WP12.

## Appendix A: reproducing the measurements

```bash
cd sdk/typescript/packages/sdk && npm pack --dry-run --json
cp libflektor_host_loopback.dylib /tmp/lib && strip -x /tmp/lib
codesign --force --sign - /tmp/lib && codesign --verify --strict /tmp/lib
node bench.js /tmp/lib stripped-dylib
```

`bench.js` compresses the file with `zlib.deflateRawSync` (level 9), `brotliCompressSync` (quality 11,
window 24, size hint) and `zstdCompressSync` (level 19), times each compression and decompression with
`process.hrtime.bigint()`, and prints bytes and milliseconds as JSON. Section sizes of the Wasm modules
come from parsing the section headers of each `.wasm` file; crate attribution parses Rust v0 symbol
names from `nm` output. These helper scripts are not kept in the repository; WP0 may add the ones it
still needs under `scripts/internal/`.

## Appendix B: file index per work package

| WP | Main files |
| --- | --- |
| WP1 | `scripts/release/package_native_hosts.py`, `sdk/typescript/scripts/check-sdk-tarball.ts`, `sdk/typescript/scripts/smoke-installed-package.mjs`, `scripts/tests/test_package_native_hosts.py` |
| WP2 | `sdk/typescript/packages/sdk/src/install-engine.ts`, `sdk/typescript/scripts/{generate,check}-decision-table-wasm.ts`, `package-wasm.ts`, `check-wasm.ts`, `check-packaged-wasm.ts`, `test-engine-wasm-preload.ts`, `sdk/typescript/package.json`, `packages/sdk/package.json`, `turbo.json`, `scripts/internal/artifact_sizes.py` |
| WP3 | `scripts/release/package_native_hosts.py`, `.github/workflows/release.yml`, `scripts/tests/test_package_native_hosts.py` |
| WP4 | `apps/loopback/src/ffi.rs`, `apps/loopback/include/flektor_loopback_host.h`, `contracts/1.0.0/native-bridge-abi.json`, new `apps/process-launcher`, `scripts/internal/check_architecture.py`, `AGENTS.md`, `ARCHITECTURE.md`, `sdk/metadata/inventory/native-host-support.json`, `sdk/typescript/packages/sdk/src/{native-host-process,native-host-package,native-runtime}.ts`, `scripts/release/build_native_host_{alpine,glibc}.sh` |
| WP5 | `scripts/release/package_native_hosts.py`, `sdk/typescript/packages/sdk/src/native-runtime-archive.ts` (deleted), new `native-runtime-payload.ts`, `native-host-package.ts`, `sdk/typescript/scripts/check-sdk-tarball.ts` |
| WP6 | `sdk/typescript/packages/runtime-*/package.json`, `packages/sdk/package.json`, `sdk/typescript/scripts/check-{native-runtime-packages,package-visibility,sdk-tarball}.ts`, `.github/workflows/release.yml`, `scripts/internal/{release_candidate_digests,release_versions}.py`, `scripts/internal/release-manifests.json`, `docs/releasing/*`, `sdk/typescript/packages/sdk/README.md` |
| WP7 | `sdk/typescript/scripts/generate-wasm.ts`, `engine/core/Cargo.toml`, `engine/core/src/expressions/operators/date_time.rs` |
| WP8 | root `Cargo.toml`, `apps/benchmarks` |
| WP10 | `scripts/config/size-budgets.json`, `scripts/internal/artifact_sizes.py`, `scripts/tests/test_artifact_sizes.py`, `docs/features/33-native-core-bridge.md`, `docs/features/README.md` |
| WP11 | `scripts/release/build_native_host_{glibc,alpine}.sh`, `scripts/release/package_native_hosts.py`, `scripts/release/check_glibc_floor.py`, new `scripts/release/native_build_record.py` and its test, `sdk/typescript/scripts/generate-wasm*.ts`, `docs/releasing/*` |
| WP12 | `sdk/metadata/inventory/native-host-support.json`, `docs/releasing/README.md`, `scripts/tests/test_first_release_scope.py`, `sdk/typescript/packages/runtime-win32-arm64-msvc` (deleted) and `sdk/typescript/bun.lock`, `sdk/typescript/packages/sdk/src/native-host-package.ts` and its tests, `sdk/metadata/conformance/native-bridge-conformance.json`, `scripts/config/size-budgets.json`, `scripts/tests/test_artifact_sizes.py`, `docs/features/33-native-core-bridge.md`, `docs/features/README.md`, `sdk/typescript/README.md` |

## References

- [`scripts/release/package_native_hosts.py`](../../scripts/release/package_native_hosts.py)
- [`scripts/config/size-budgets.json`](../../scripts/config/size-budgets.json)
- [`scripts/internal/artifact_sizes.py`](../../scripts/internal/artifact_sizes.py)
- [`scripts/internal/release_candidate_digests.py`](../../scripts/internal/release_candidate_digests.py)
- [`sdk/metadata/inventory/native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json)
- [`.github/workflows/release.yml`](../../.github/workflows/release.yml)
- [`sdk/typescript/packages/sdk/package.json`](../../sdk/typescript/packages/sdk/package.json)
- [`sdk/typescript/packages/sdk/tsdown.config.ts`](../../sdk/typescript/packages/sdk/tsdown.config.ts)
- [`sdk/typescript/packages/sdk/src/native-runtime.ts`](../../sdk/typescript/packages/sdk/src/native-runtime.ts)
- [`sdk/typescript/packages/sdk/src/native-runtime-payload.ts`](../../sdk/typescript/packages/sdk/src/native-runtime-payload.ts)
- [`sdk/typescript/packages/sdk/src/native-host-package.ts`](../../sdk/typescript/packages/sdk/src/native-host-package.ts)
- [`sdk/typescript/packages/sdk/src/native-host-process.ts`](../../sdk/typescript/packages/sdk/src/native-host-process.ts)
- [`sdk/typescript/packages/sdk/src/install-engine.ts`](../../sdk/typescript/packages/sdk/src/install-engine.ts)
- [`sdk/typescript/scripts/check-sdk-tarball.ts`](../../sdk/typescript/scripts/check-sdk-tarball.ts)
- [`sdk/typescript/scripts/check-native-runtime-packages.ts`](../../sdk/typescript/scripts/check-native-runtime-packages.ts)
- [`apps/loopback/src/ffi.rs`](../../apps/loopback/src/ffi.rs)
- [`apps/loopback/src/process_host.rs`](../../apps/loopback/src/process_host.rs)
- [`apps/loopback/src/bin/flektor-engine-host.rs`](../../apps/loopback/src/bin/flektor-engine-host.rs)
- [`engine/core/Cargo.toml`](../../engine/core/Cargo.toml)
- [`docs/features/33-native-core-bridge.md`](../features/33-native-core-bridge.md)
- [`docs/features/24-versioning-compatibility-and-contracts.md`](../features/24-versioning-compatibility-and-contracts.md)
- [`docs/releasing/README.md`](../releasing/README.md)
