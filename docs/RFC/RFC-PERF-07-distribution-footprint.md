# RFC PERF-07: Distribution footprint baseline and the authoring profile

**Status:** Complete 2026-12-06 with evidence gaps recorded; this closes the footprint proposal and
does not approve a release-size claim. WP0 is committed as `c637d70`; WP1 is committed as
`a028018`. The Windows `authoring` profile meets its dependency-closure target (123 packages versus
199 for `graph`, 38.19% fewer), and both parity tests pass. The current SDK-10 budget includes the
PERF-07 hard ceiling for `wasm/kernel` (1,572,864 raw bytes and 614,400 gzip/Brotli bytes), but no
kernel artifact has been measured against it. A clean cross-target release baseline and clean
Plugin SDK remeasurement remain unavailable. WP2's Windows `.text` attribution was not measured, so
its numeric trigger is unresolved and no CLI split was made. The later `./scripts/check.sh api` run
recorded by SDK-10 passes; the generated, scripts, MSRV, full-suite, and Linux release validations
remain pending as described below. These gaps are closed as evidence limitations, not as successful
artifact-size results.

**Owners:** `sdk/rust` (features), `scripts/` (size tooling, product-profile checks),
`.github/workflows/release.yml`, `apps/cli` (conditional work package).

**Source analysis:** [Distribution footprint review](../analysis/distribution-footprint.md).

**Code baseline:** commit `c76ccb205c49fdd56b41ddc8d603dbca69f18f1b`, clean tree. Measurements
quoted below were taken on the review machine (macOS arm64) from the tree at that commit; they are
labelled with how they were obtained.

**Dependencies:** [PERF-00](RFC-PERF-00-measurement-baseline.md) (recording convention, lane B28).
Independent of PERF-01..06.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [feature 24](../features/24-versioning-compatibility-and-contracts.md)
(Rust feature names and defaults are compatibility-sensitive; release assets are contracts),
[`scripts/README.md`](../../scripts/README.md), and the closed 1.0 audit RFC on SDK distribution
(`RFC-1.0-04`, removed from the tree; read it with
`git show bac5b384:docs/RFC/RFC-1.0-04-sdk-distribution-and-bootstrap.md`).
This RFC does not authorize publishing or changing release configuration; it changes source,
tooling and documentation only. Run `git status --short` first. One commit per work package (WP).

## Summary

The review proposed several size reductions without measuring them. Checking each against the
source shows that most of them either are already in place or would reverse a recorded 1.0
decision. What remains is:

- WP0: produce the missing measurement baseline and close two reporting gaps.
- WP1: add one additive Rust SDK feature, `authoring`, which removes about 38% of the
  dependency closure for consumers that only author and validate workflows. This is measured and
  compile-verified.
- WP2: a conditional, numerically gated feature split of the `flektorctl` package.

Everything else in the review is closed as **not adopted**, with the reason and the evidence
below.

## Evidence (verified at the baseline commit)

### E1: the default SDK profile is broad; a narrower one compiles

[`sdk/rust/Cargo.toml`](../../sdk/rust/Cargo.toml): `default = ["graph"]`;
`graph = ["full", "host", "protocol", "egress", "plugin-manager", "remote-url", "schedules-tz",
"yaml"]`. Heavy connectors (`dataframe`, `python`, `messaging`, `ssh`, ...) are separate opt-in
features, so `graph` is not the all-features build.

Measured on the review machine with the lockfile and `--offline`:

- `cargo check -p flektor-sdk --no-default-features --features full,yaml --locked --offline`:
  exit 0.
- `cargo check -p flektor-sdk --no-default-features --features
  full,remote-url,schedules-tz,yaml --locked --offline`: exit 0.
- Unique `name vX.Y.Z` entries in `cargo tree -p flektor-sdk --no-default-features --features
  <set> -e normal --prefix none`: `graph` 285; `full,remote-url,schedules-tz,yaml` 176;
  no features 164. The difference between `graph` and the second set is 76 crate names, including
  `tonic`, `tonic-prost`, `prost`, `axum`, `hyper`, `hyper-util`, `h2`, `reqwest`, `rustls`,
  `rustls-webpki`, `tokio-rustls`, `tower`, `tower-http`, `tar`, `zstd`, `zstd-sys`,
  `flektor-transport` and `flektor-plugin-manager`. (The closed audit tracker entry for H63
  (`git show bac5b384:docs/RFC/v1-audit-tracker.md`) records 199 and 115 package names for the same `graph` and
  no-default sets with a different counting method; the relative size of the two sets is
  consistent.)

The implemented `authoring` feature was measured on Windows MSVC after commit `a028018`: 123 unique
package names versus 199 for `graph`, 76 fewer (38.19%). The pinned `sysinfo` dependency is present
in `graph` and absent from `authoring`. See the [Windows after measurement](../analysis/measurements/2026-11-17-perf-07-authoring-windows.md).

`sysinfo` (version 0.40.1 in the lockfile) is in the `graph` closure and absent from the
`authoring` closure (checked with `cargo tree ... | grep ^sysinfo` on macOS). The compilation review
measured a 21.6 s `windows` crate unit on Windows reached through `flektor-sdk -> sysinfo -> windows`;
an authoring-only Windows consumer would not compile it. That Windows effect is **not measured here**
and belongs to the [DEV-00](RFC-DEV-00-dev-loop-measurement.md) baseline (scenarios D08/D09).

The SDK feature matrix is enumerated in
[`scripts/internal/check_sdk_features.sh`](../../scripts/internal/check_sdk_features.sh) (a
`for feature in graph graph-code code testing ...` loop plus default, no-default and all-features
checks) and the provider-free profile rules are in
[`scripts/internal/check_sdk_product_profiles.py`](../../scripts/internal/check_sdk_product_profiles.py)
(`PROFILES = (ProductProfile("flektor-sdk", "graph", False), ("flektor-sdk", "graph-code", True),
("flektor-app-loopback", "runtime", True, True))` and a `FORBIDDEN_PACKAGE` regex). Public API
snapshots are `api/public-api/flektor-sdk/{default,no-default-features,all-features}.txt`.

### E2: there is one native Host profile by recorded decision, not by omission

`sdk/metadata/inventory/native-host-support.json` declares `"profiles": ["runtime"]`; the packager
(`scripts/release/package_native_hosts.py`) builds `--no-default-features --features <profile>`
for each inventory profile, so the packaging side is already profile-driven. The constraints that
fix a single profile are contract-level: `ComponentRuntimeProfile` has the single variant
`Runtime` (`plugins/manager/src/plugin_manager/project.rs`) and appears in the
`component-project.schema.json`, `component-lock.schema.json` and `authoring.schema.json`
contracts; the TypeScript SDK hard-codes `NATIVE_BRIDGE_PROFILE = 'runtime' as const` and requires
`manifest.profiles.length === 1` (`sdk/typescript/packages/sdk/src/native-host-package.ts`);
`check_sdk_product_profiles.py` is documented as verifying "the single native runtime product";
the size budgets and the release tarball gate require one entry per target/profile. The loopback
`runtime` feature is `graph-code + plugin-host + postgres + secret-env + secret-file`
(`apps/loopback/Cargo.toml`); none of `dataframe`, `python`, `messaging`, `ssh` is in it.

### E3: heavy providers are already outside the default installs

The only connector archives in the size budget are `plugin/flektor-{http,s3,sql,shell,docker}`
(`scripts/config/size-budgets.json`). `dataframe`, `python` and `messaging`/Kafka are Rust SDK
features not enabled by `graph`, and are not part of the loopback `runtime` profile. The review's
recommendation to move them to components has no effect on any default install.

### E4: `koffi` is small

`du -sh sdk/typescript/node_modules/koffi` on the review machine reports 1.9 MiB. It is a hard
dependency of `@flektor-io/sdk` (`packages/sdk/package.json` `dependencies`) and is imported at
module top in `src/native-bridge.ts`, reached only from `native-host.ts` and
`native-host-lifecycle.ts`. The package already exposes a remote-only `./connect` subpath export.

### E5: size evidence that exists locally

- `target/package/flektor-sdk-1.0.0.crate`: 3,255,534 bytes (budget
  `rust/flektor-sdk` mode `measured`, limit 3,349,193 plus the 2% `toleranceRatio`).
- `target/package/flektor-plugin-sdk-1.0.0.crate`: 109,329 bytes (budget `rust/flektor-plugin-sdk`
  mode `measured`, limit 96,476; with tolerance 98,405). **This file is above its budget.** It
  carries a 19:36 timestamp from a local run and its provenance (which commit, which packaging
  command) is unknown; it may not reflect `HEAD`.
- From the review document (not re-measured here): packaged shared-core Wasm 1,618,327 bytes raw,
  558,696 gzip, 413,270 Brotli; npm tarball 1,135,596 bytes, 4,828,329 unpacked, 95 files.
- No native bridge library, `flektorctl` binary or plugin archive exists in the tree.

### E6: reporting gaps in the release workflow

[`release.yml`](../../.github/workflows/release.yml) runs
`cargo bloat --release --crates -n 40 --package flektor-app-loopback --lib --no-default-features
--features runtime --target x86_64-unknown-linux-gnu` for the native bridge, and
`wasm_size_report.py` for the Wasm module. There is no composition report for `flektorctl`
(`cargo build --package flektor-app-cli --bin flektorctl ... --release --locked`). The
`flektor-app-cli` package ships four binaries (`flektorctl`, `flektor-server`,
`flektor-sdk-gateway`, `flektor-conformance-host`) from one dependency set that enables
`protocol, postgres, plugin-host, plugin-manager, host-support, http, secret-env, secret-file`
plus `flektor-provider-aws-s3` and `flektor-provider-http`. The budgets for the bridge and CLI are
`hard-ceiling` values (128 MiB raw / 64 MiB gzip for each bridge; 256 MiB for each CLI archive).

## Decided exclusions (not adopted)

1. **Additional native Host profiles** (analysis: "TypeScript local runtime has one broad native
   profile"). E2 shows the single profile is part of the 1.0 contracts and tooling, and there is no
   measured size to justify reversing it. Not adopted. A future RFC may reopen it only with WP0
   data showing a bridge archive over 40 MiB compressed whose `cargo bloat` attributes at least
   30% to crates that a stateless Graph host does not call, together with an explicit contract
   change plan (schema enum, `ComponentRuntimeProfile`, TypeScript constants, inventory,
   budgets, release matrix).
2. **Moving DataFrame, Python, Kafka to components** (analysis: "Heavy providers should stay
   optional all the way to installation"). E3: already not part of default installs. Not adopted.
3. **Separating `koffi` / local-native code from the TypeScript package** (analysis: finding 5).
   E4: 1.9 MiB measured. Not adopted. Reopen only if `koffi` grows past 10 MiB installed.
4. **Splitting the NestJS subpath.** It is already an optional peer-dependency subpath; the
   analysis itself de-prioritizes it. Not adopted.
5. **Native `release-size` / `panic = "abort"`** (analysis finding 6). The native bridge is an FFI
   boundary that relies on panic containment (`apps/loopback/src/ffi.rs` wraps host operations in `catch_unwind`;
   `panic = "abort"` removes unwinding and makes that containment ineffective). `panic = "abort"` is not adopted for native artifacts.
   An `opt-level = "s"` experiment is a recording-only task in WP0.
6. **Shrinking the shared-core Wasm module.** 1.6 MB raw is far below its ceiling and about 0.56 MB
   gzip; no action until an npm measurement shows it dominates a download.
7. **Changing the SDK default (`graph`).** Defaults are compatibility-sensitive (feature 24);
   WP1 is additive.

## Decided design

### WP0. Baseline and reporting

0a. **Composition report for `flektorctl`.** In `release.yml`, next to the existing `cargo bloat`
for the loopback bridge, add (same pinned `cargo-bloat`, same artifact directory):

```yaml
cargo bloat --release --crates -n 40 --package flektor-app-cli --bin flektorctl \
  --target x86_64-unknown-linux-gnu > target/size-inputs/composition/flektorctl-crates.txt
```

and ensure `target/size-inputs/` is already uploaded (it is, as `release-size-inputs`). Extend the
size report consumer if it enumerates composition files (read `scripts/internal/artifact_sizes.py`
`--profile release` to see how `composition/` inputs are used and add `flektorctl-crates.txt` where
`native-crates.txt` is referenced). Update the workflow tests
(`scripts/tests/test_artifact_size_workflows.py`) to assert the new step exists.

0b. **Measure.** On a machine with a clean checkout of one commit, run the commands in the
"Baseline procedure" below and record sessions in `docs/analysis/measurements/` per PERF-00 D4
(lane B28). Required rows: `flektor-sdk` and `flektor-plugin-sdk` crates (`cargo package`
exactly as the release workflow does), `@flektor-io/sdk` (`npm pack --dry-run --json
--ignore-scripts` after a fresh SDK build), shared-core Wasm (`wasm_size_report.py`), native bridge
for the host triple with `runtime`, `flektorctl` for the host triple, and for comparison the same
bridge built with `[profile.release] opt-level = "s"` (via `--config
'profile.release.opt-level="s"'`, never committed).

0c. **Resolve the Plugin SDK budget discrepancy (E5).** Rebuild `flektor-plugin-sdk` with the
release workflow's command at the baseline commit. If the clean result is at or below
98,405 bytes, record that the stale local file was the cause and do nothing else. If it is above,
the measured budget in `scripts/config/size-budgets.json` is stale: update
`baselineRevision` and `limitsBytes.tarballBytes` for `rust/flektor-plugin-sdk` to the new measured
value, in the same commit as the measurement session file, and state the cause (for example the
commits since the baseline revision that grew the package).

0d. **Budget policy.** After the first clean full release dry run (all six targets), convert the
`hard-ceiling` entries for `bridge/*/runtime` and `cli/*` to `mode: "measured"` with limits equal
to the measured bytes (the `toleranceRatio` of 0.02 already applies). Keep the hard ceilings as
separate archive-integrity limits only if `artifact_sizes.py` supports two limit kinds in one
entry; otherwise keep ceilings for `plugin/*`, `wasm/sdk`, and `npm/*` unchanged and convert only
bridge and CLI. This step requires real artifacts and is performed by whoever runs the release
dry run; do not guess numbers.

### WP1. `authoring` Rust SDK feature

In `sdk/rust/Cargo.toml` add

```toml
authoring = ["full", "remote-url", "schedules-tz", "yaml"]
```

(the set that `graph` adds on top of `full`, minus `host`, `protocol`, `egress`,
`plugin-manager`). This set is chosen so that document validation behaves like `graph`: the three
retained features are pure-Rust document and schedule features (the removed 76 crates are
network, serialization-transport and archive stacks). `graph` and `default` are unchanged; the
feature is additive.

The feature excludes the SDK-level `host`, `protocol`, `egress`, and `plugin-manager` implications.
The SDK's unconditional `flektor-hosting` and `flektor-hosting-support` dependencies still enable
their internal `host` features; changing that existing dependency wiring is outside WP1, so the new
profile does not remove every Host implementation crate.

Required changes (all in one commit, because the checks cross-reference each other):

1. `sdk/rust/Cargo.toml`: the feature line above.
2. `scripts/internal/check_sdk_features.sh`: add `authoring` to the feature loop (after `graph`).
3. `scripts/internal/check_sdk_product_profiles.py`: add
   `ProductProfile("flektor-sdk", "authoring", False)` to `PROFILES`, and extend
   `check_profile` so that for `authoring` the package-name set must additionally exclude
   `^(?:tonic|axum|hyper|reqwest|rustls|prost|tar|zstd|flektor-transport|flektor-plugin-manager)`
   (add a per-profile `extra_forbidden` field to `ProductProfile`, default empty). Update
   `scripts/tests/test_sdk_product_profiles.py` accordingly (it has 7 tests today).
4. `sdk/rust/src/README.md`: add `authoring` to the feature list near
   "Feature names, defaults, implications, and public re-exports are compatibility-sensitive" with
   one sentence explaining authoring/validation without the SDK-level Host, protocol, egress, or
   plugin-manager features. Document that it is a consumer build-size/compile-time choice and does
   not shrink the `.crate` download; mention the unconditional internal Host dependency accurately.
   Also update the SDK guide (`docs/features/` entry that lists SDK features: search
   `rg -n "graph-code" docs/features docs/getting-started docs/guides`) and
   `docs/features/README.md` only if it lists feature names.
5. A parity test `sdk/rust/tests/authoring_profile_parity.rs` compiled under both `graph` and
   `authoring` (`#![cfg(feature = "authoring")]` is not usable because `graph` implies the same
   public items; instead gate nothing and run it under both features in the suite): it loads every
   file matching `contracts/1.0.0/fixtures/authoring-*.json|yaml` (read the directory listing;
   skip `authoring-invalid-yaml` handling as the fixtures' own tests do), validates each through the
   public authoring API (`flektor_sdk::authoring`), and compares the `Report` serialized JSON to a
   golden file `sdk/rust/tests/fixtures/authoring-parity.golden.json` generated once from the
   `graph` build. Add both runs to `check_sdk_features.sh`:
   `cargo test -p flektor-sdk --no-default-features --features authoring --test
   authoring_profile_parity --locked` and the same with `--features graph`.
6. The assembler (`scripts/assemble/`) emits the published `flektor-sdk` crate manifest from the
   development package; confirm the new feature is carried over by running
   `cargo run -p flektor-assemble --locked -- --out target/assembled` and inspecting
   `target/assembled/flektor-sdk/Cargo.toml`, then `python3
   scripts/internal/check_single_rust_package.py --skip-assemble`.
7. API snapshots: `./scripts/check.sh api` must show **no diff** for `default.txt` and
   `no-default-features.txt`; `all-features.txt` should not change because `authoring` adds no
   items. If any snapshot changes, stop and investigate before regenerating.

Do not change `default`, `graph`, or any existing feature's contents. Document the profile as a
**consumer build-size and compile-time** choice; it does not shrink the `.crate` download (the
package include list carries the full source tree; E1/analysis).

### WP2. `flektorctl` composition split (conditional, numerically gated)

Trigger (decided, evaluated by the person implementing it from the WP0 report): proceed only if
`flektorctl-crates.txt` shows that crates reachable only from local-server, PostgreSQL migration or
component-preparation commands (the `sqlx*`/`flektor-infrastructure-storage-postgres`,
`flektor-plugin-host`/`wasmtime`/`flektor-plugin-sandbox-linux`, `flektor-plugin-manager`/`tar`/`zstd`
groups) account for at least 30% of the `.text` size of the release `flektorctl` **and** the
stripped release binary exceeds 25 MiB. Otherwise record the report, mark this WP "not triggered" in
this RFC's status, and stop.

If triggered: in `apps/cli/Cargo.toml` introduce features that gate the corresponding modules with
`#[cfg(feature = "...")]` at their declaration in `apps/cli/src/lib.rs` and command registration in
`apps/cli/src/commands/mod.rs` (`local.rs` and `operations/` for the Host and migrations,
`commands/components.rs` and `commands/plugin.rs` for components):

```toml
[features]
default = ["local-host", "postgres-ops", "components"]
local-host = ["flektor-sdk/host-support", ...]
postgres-ops = ["flektor-sdk/postgres"]
components = ["flektor-sdk/plugin-host", "flektor-sdk/plugin-manager"]
```

`default` keeps today's behavior, so release builds are unchanged and the full operations binary
remains available; the remote-control client is `--no-default-features` plus `protocol`. Command
help for a missing feature must not be silently dropped: return a typed error naming the feature
(exit code and message pinned by CLI documentation drift `generate_cli_docs.py --check`, which must be
re-run and its generated docs updated with `./scripts/sync_generated.sh --write --only cli`). Do not
publish a second binary under a new name in this RFC.

## Baseline procedure (WP0b)

Record the exact commands and outputs per PERF-00 D4. Use the release workflow's commands so the
numbers are comparable:

```sh
# Rust crates (as release.yml does; replicate its --config patch for the plugin SDK)
cargo run -p flektor-assemble --locked -- --out target/assembled
cargo +1.97.1 package --manifest-path target/assembled/flektor-plugin-sdk/Cargo.toml --locked --no-verify --allow-dirty
cargo +1.97.1 package --manifest-path target/assembled/flektor-sdk/Cargo.toml --locked --no-verify --allow-dirty \
  --config 'patch.crates-io.flektor-plugin-sdk.path="<absolute path>/target/assembled/flektor-plugin-sdk"'
# npm
(cd sdk/typescript && bun run build) && (cd sdk/typescript/packages/sdk && npm pack --dry-run --json --ignore-scripts)
# Wasm
python3 scripts/internal/wasm_size_report.py <flektor_sdk.wasm> --json out.json --markdown out.md --require-attribution
# Native bridge and CLI (host triple)
cargo build -p flektor-app-loopback --lib --no-default-features --features runtime --release --locked
cargo build -p flektor-app-cli --bin flektorctl --release --locked
cargo bloat --release --crates -n 40 -p flektor-app-loopback --lib --no-default-features --features runtime
cargo bloat --release --crates -n 40 -p flektor-app-cli --bin flektorctl
# Consolidated report over whatever was staged
python3 scripts/internal/artifact_sizes.py --profile release --output-dir <dir>
```

Read `scripts/internal/artifact_sizes.py --help` and `scripts/README.md` first; adjust the
`--profile`/input staging to the tool's actual contract. A full six-target baseline needs the six
runners and cannot be produced on one machine; record only what was produced and mark the rest
"not measured".

## Implementation plan (ordered)

1. WP0a, then WP0b/0c on any machine that can build the artifacts (record outcomes).
2. WP1 (one commit).
3. WP2 only if triggered.
4. Update [the distribution review](../analysis/distribution-footprint.md) with a short "Status" paragraph
   pointing to this RFC and the recorded sessions, replacing "not measured" statements only where
   a session file now exists (do not delete the review's limits).

## Test plan and commands

- `./scripts/check.sh sdk-features` (full SDK feature matrix including `authoring`),
  `python3 -m unittest discover -s scripts/tests -p 'test_sdk_product_profiles.py' -v`,
  `cargo test -p flektor-sdk --no-default-features --features authoring --test
  authoring_profile_parity --locked`, the same with `--features graph`.
- `./scripts/check.sh api` (no diff expected), `./scripts/check.sh generated`,
  `./scripts/check.sh scripts`, `./scripts/check.sh docs`, `./scripts/check.sh msrv` (Rust 1.95
  consumer build of the assembled package).
- For WP2: `./scripts/check.sh affected flektor-app-cli`, `generate_cli_docs.py --check`.
- Before finishing: `./scripts/check.sh`.

## Validation notes (DEV series)

`scripts/`, `.github/` and root manifests are global paths for the selector, so this RFC's pull requests run the full suite. Size measurements follow the recording convention of PERF-00 and use dedicated target directories whose size is recorded ([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)). Release-size builds and `cargo bloat` are large; clean up only registered scratch directories. Confirm that every test command reports a non-zero test count and record it in the final report
([DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)). Run benchmarks and dhat profiles in a
dedicated, named `CARGO_TARGET_DIR` and note its size afterwards
([DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); do not run `cargo clean` as an
end-of-task step.

## Acceptance criteria

| Item | Criterion |
| --- | --- |
| WP0 | Partial: the release workflow produces `flektorctl-crates.txt`, but no clean six-target artifact baseline or clean Plugin SDK remeasurement is recorded; existing hard ceilings remain policy, not measured baselines |
| WP1 | The `authoring` profile meets the 35% target on Windows: 123 vs 199 packages (38.19% fewer); forbidden crates are absent and parity passes under `graph` and `authoring`; `./scripts/check.sh api` subsequently passed under SDK-10, while the clean Rust 1.95 assembled consumer is not recorded |
| WP2 | Closed without a split; trigger remains unevaluated. The Windows `flektorctl.exe` is 61,967,360 bytes (above 25 MiB), but no target-matched 30% `.text` attribution report exists |

## Closure record (2026-12-06)

- The requested distribution-profile change is implemented and its measured dependency reduction
  exceeds the 35% target. This is a consumer dependency-closure result, not a linked-binary or
  download-size result.
- The `wasm/kernel` hard ceiling consumed by SDK-10 is present in
  [`size-budgets.json`](../../scripts/config/size-budgets.json). The pinned local Wasm packaging
  inputs are unavailable (`wasm-bindgen-cli` is 0.2.128 instead of 0.2.130, and Binaryen 133's
  `wasm-opt` is absent), so no kernel size result is claimed and SDK-10 retains its release gate.
- The available Plugin SDK artifact was above its budget with unknown provenance; it was not used to
  re-baseline the limit. The six-target release matrix is not available on this machine.
- WP2 remains unresolved as a measurement question: the recorded Windows executable exceeds 25 MiB,
  but the required `.text` attribution is missing. No CLI composition change is justified by the
  available evidence.
- Historical Windows validation recorded an OpenSSL/Perl all-features failure, a generated registry
  mismatch, 13 failures and 18 errors across 671 scripts tests, and a missing MSRV toolchain.
  SDK-10 later passed `./scripts/check.sh api`; its generated check still lacks the packaged kernel
  Wasm and pinned tools. The full Linux release matrix and full repository validation remain
  pending. The documentation guard was not run at the user's request.
- This closure follows the program instruction to close performance/footprint RFCs with their
  unmet evidence stated explicitly. It does not turn any missing measurement or failed check into a
  pass.

## Compatibility and contract impact

- Rust feature names: one addition (`authoring`); `default` and `graph` are unchanged. This is an
  additive public change under feature 24; record it in `CHANGELOG.md` if the repository convention
  lists feature additions (search `rg -n "feature" CHANGELOG.md`).
- Native Host profile, schemas, TypeScript constants, release tarball gate: unchanged.
- No wire, persisted-state or digest change.

## Risks and mitigations

- A document accepted by `graph` but rejected by `authoring` (or the reverse) would be a
  silent semantic split: the parity test over the shared authoring fixtures is the guard. Add new
  authoring fixtures to the golden when new validation rules land.
- The size claim for consumers is about compile dependencies and linked code, not the `.crate`
  download; the documentation says so.
- WP2's cfg gating can drift between feature combinations: add the combinations to the
  `affected` check and to a CI matrix step only if WP2 is triggered.

## Rollback

WP1 is a feature line, a loop entry, a profile entry, a test and docs; revert the single commit.
WP0 changes are reporting and budgets; revert independently.

## References

- [`sdk/rust/Cargo.toml`](../../sdk/rust/Cargo.toml)
- [`scripts/internal/check_sdk_features.sh`](../../scripts/internal/check_sdk_features.sh)
- [`scripts/internal/check_sdk_product_profiles.py`](../../scripts/internal/check_sdk_product_profiles.py)
- [`scripts/config/size-budgets.json`](../../scripts/config/size-budgets.json)
- [`scripts/internal/artifact_sizes.py`](../../scripts/internal/artifact_sizes.py)
- [`scripts/release/package_native_hosts.py`](../../scripts/release/package_native_hosts.py)
- [`sdk/metadata/inventory/native-host-support.json`](../../sdk/metadata/inventory/native-host-support.json)
- [`.github/workflows/release.yml`](../../.github/workflows/release.yml)
- [`apps/cli/Cargo.toml`](../../apps/cli/Cargo.toml), [`apps/loopback/Cargo.toml`](../../apps/loopback/Cargo.toml)
- [`sdk/typescript/packages/sdk/package.json`](../../sdk/typescript/packages/sdk/package.json)
- [Distribution footprint review](../analysis/distribution-footprint.md)
