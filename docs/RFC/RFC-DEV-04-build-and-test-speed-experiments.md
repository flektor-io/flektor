# RFC DEV-04: Build and test speed experiments with adoption thresholds

**Status:** implemented 2026-11-17 (implementation commit `2a32059b8819437cfbd9af153403c74e407b8fcf`).
X5 adopts four test threads for `flektor-host-api`: 1,551 tests passed in 20/20 runs, with a
28.1% p50 wall-time improvement over one thread. X1-X4, X6, X8, and X9 were rejected under their
thresholds. X7 local `sccache` was rejected; its CI comparison remains unevaluated. X8 was measured
after X5 instead of first; it was observation-only and rejected, so it changed no baseline. Windows
validation: the touched Host API test family passed 1,551 tests and its focused Python test passed;
the `scripts` suite ran 671 tests (13 failures, 18 errors), and a selective rerun reproduced 13
failures and 16 errors in 27 tests. Individual `sdk-features` profiles passed, but the all-features
profile stopped while linking vendored `sasl2-sys`; `./scripts/check.sh` stopped at D17 because
`flektor-assemble` reports the redacted `InvalidInclude` failure.

Pending validation on Linux: `./scripts/check.sh scripts`, `./scripts/check.sh sdk-features`, and
`./scripts/check.sh`.

Pending validation on CI: inspect an existing `ubuntu-24.04` `rust-quality` Actions run through the
Actions API for D16 queue, setup, cache restore/upload, compile, and test timings. Do not dispatch a
run or push.

**Priority:** **P2**. Starts only after [DEV-00](RFC-DEV-00-dev-loop-measurement.md) has "before"
sessions and [DEV-01](RFC-DEV-01-selector-source-sharing.md) is merged. See the
[combined priority table](README.md#combined-priority).

**Owners:** `.cargo/config.toml`, `Cargo.toml` profiles, `scripts/check.sh`, CI workflows (only if an
experiment is adopted), test owners of `sdk/rust/tests` and
`infrastructure/storage/postgres/tests`.

**Source analysis:** [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md),
sections "Central edges and feature compositions broaden the work", "Checking, generating code,
linking, and running tests are different costs", "Additional build and test options", "Cache options
and their tradeoffs" (incremental, debug symbols, sccache), and "Reduce compilation reach through
ownership".

**Code baseline:** commit `cab8fae1` (2026-11-15).

**Dependencies:** DEV-00 (measurement tool and baseline), DEV-01 (selection correctness for the
checks used to validate each experiment).

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [scripts/README.md](../../scripts/README.md) and the review's
"Measurement plan". Each experiment below changes **one variable** in a disposable worktree and a
dedicated target directory, measured with the DEV-00 tool. Nothing is committed to `.cargo/config.toml`
or `Cargo.toml` unless the experiment meets its adoption threshold, and then only with the listed
files. Note that `.cargo/` and root manifests are "global" paths in the selector, so adopting a change
triggers the full suite once.

## Summary

The review lists plausible speed-ups (faster linker, less debug information, test target
consolidation, parallel tests, `nextest`, `sccache`, incremental on/off, feature alignment of the Host
API) and states that none is measured. This RFC turns each into a bounded experiment with a pass/fail
rule decided in advance, so adoption does not depend on opinion.

## Evidence (verified at the baseline commit)

- `Cargo.toml` profiles: `[profile.release]` (opt-level 3, thin LTO, one codegen unit, `debug = 0`,
  `strip = "symbols"`, `panic = "unwind"`), `[profile.release-size]` (opt-level `z`, `panic = "abort"`,
  used for the Wasm check), `[profile.profiling]` (inherits release with `debug = 2`, `strip = "none"`).
  There is **no `[profile.dev]` or `[profile.test]` override**, so development builds use Cargo's
  defaults (full debug information, incremental on).
- `.cargo/config.toml`: `RUST_MIN_STACK = 8388608` (not forced), aliases, and a Wasm `rustflags`. No
  `[build] jobs`, no `[target.*] linker`.
- `scripts/check.sh`: the full suite passes `--test-threads=1` (`FLEKTOR_TEST_THREADS`, default 1) to
  `cargo test`; CI uses `actions/cache@v6` for `~/.cargo/registry`, `~/.cargo/git` and `target`
  (keyed per OS, toolchain, manifest hash, and SHA).
- Integration test targets (from `cargo metadata`, as the review counted): 28 for `flektor-sdk` and 23
  for `flektor-infrastructure-storage-postgres`; some need features. `cargo` compiles each as a
  separate executable.
- The review's Windows timings point to `flektor-host-api` as the largest unit in several commands
  (16.1 s then 18.1 s check units; 30.8 s library unit and 36.4 s test unit) and to a `windows` crate
  unit of 21.6 s reached through `flektor-sdk -> sysinfo -> windows` (Windows-specific). The two
  different check durations for the same package indicate two distinct unit fingerprints (different
  feature sets).
- `sccache` limitations documented upstream: crates that invoke the linker, incremental crates and
  many metadata-only invocations are not cached; incremental builds require an explicit setting.

## Goals and non-goals

Goals: decide, with measurements, which of the listed options to adopt; keep every adopted option
reversible and platform-scoped.

Non-goals: splitting crates, changing public feature defaults (explicitly outside this RFC; the SDK
default `graph` is a compatibility decision), changing release or benchmark profiles, adding a build
system.

## Decided design

### Common rules

- Baseline and treatment run on the **same machine, commit, toolchain, worktree and scenario list**
  from DEV-00 (D03, D05, D06, D08, D10-D12, D14). Use a separate `CARGO_TARGET_DIR` per treatment so
  fingerprints do not mix; record retained bytes of each target directory after the runs (DEV-05's
  inventory tool) and peak memory when available.
- Adoption threshold (all must hold): median improvement of at least **15%** on the scenarios named in
  the experiment; no change in test counts for D11/D12; no new failing check among the DEV-00
  scenarios; retained disk growth at most **+10%** unless the experiment is about disk; and the
  platform-specific caveats below. Otherwise the experiment is **rejected** and the session file
  states so; rejected experiments are not retried without a new reason.
- An adopted change is made in the narrowest scope (per target triple or per profile) and documented in
  `docs/development/README.md`.

### X1. Faster linker (test build and incremental link)

Variable: `[target.<triple>] linker`/`rustflags` for the host triple only.
Treatments: Windows MSVC: `rust-lld` (`-C link-arg=-fuse-ld=lld` through `linker = "rust-lld.exe"` as
documented by rustc for the toolchain in use); Linux x86_64: `lld` or `mold` if installed; macOS:
default linker versus `-C link-arg=-fuse-ld=lld` is not planned (Apple's linker is already fast and
`ld64` replacement is a toolchain matter). Scenarios: D10 (test build) and D03 (private edit, which
re-links). Platform caveats: validate the debugger and backtraces, native dependencies (`zstd-sys`,
`rdkafka` with vendored SSL) and the Wasm target (`[target.wasm32-unknown-unknown]` already has its
own `rustflags`; the linker experiment must not touch it). Adoption affects only developer machines:
store as a documented opt-in snippet in `docs/development/README.md`, **not** in the committed
`.cargo/config.toml`, unless the linker is guaranteed present in CI and in the devcontainer.

### X2. Debug information for dev and test builds

Variable: `[profile.dev] debug = "line-tables-only"` and `debug = 0`, and the matching
`[profile.test]`/`CARGO_PROFILE_TEST_DEBUG`. Scenarios: D01, D03, D10, D14, plus retained bytes.
Caveats: backtraces for panics keep line numbers with `line-tables-only`; `debug = 0` removes
source-level debugging. The `profiling` profile (`debug = 2`) and release profiles are untouched.
Adoption (if the threshold is met) is a `[profile.dev]` and `[profile.test]` addition in the root
`Cargo.toml` with `debug = "line-tables-only"` (the setting that keeps backtrace line numbers). Developers
who need full debuginfo override locally with `CARGO_PROFILE_DEV_DEBUG=2`. Verify
`./scripts/check.sh` still passes (some tests may assert on backtraces; run the full suite once).

### X3. Incremental compilation on or off in agent worktrees

Variable: `CARGO_INCREMENTAL=0` versus default. The review measured 3.427 GiB of incremental state in
a 5.456 GiB target after a few commands. Scenarios: D03, D04 (warm edit loop), retained bytes, peak
disk during the run. Adoption is **per usage**: the result decides a recommendation for ephemeral or
disk-constrained agent worktrees (documented), never a change to the default for developers who keep a
warm target. The adoption threshold here is inverted: adopt for agent worktrees if retained bytes fall
by at least **30%** and median D03 worsens by at most **25%**.

### X4. Consolidating integration test targets

Candidates: the 28 `flektor-sdk` and 23 PostgreSQL storage integration targets. Procedure: (1) take
`cargo test -p <pkg> --no-run --timings` and list per-target link time and executable size (the
report lists test units); (2) group only targets that share required features, fixtures and isolation
requirements; PostgreSQL tests use `testcontainers_modules` (Docker) and each file starts its own
container, so grouping changes container sharing and must keep test names unique; (3) implement one
grouping in a branch: `tests/it/main.rs` with `mod` entries, `autotests = false` plus explicit
`[[test]]` entries, preserving `required-features`; (4) measure D10 and an edit to one test file;
(5) compare binary size, link time and failure isolation (a panic in one test does not hide others).
Adopt only if D10 improves by the common threshold **and** the one-test-edit time does not worsen by
more than 25%. If adopted, apply to at most one package at a time. The `sdk/rust/tests` files that are
`#[path]`-included by other packages (see DEV-01 E2) must keep their paths.

### X5. Test parallelism

Variable: `FLEKTOR_TEST_THREADS` for the workspace test step. Procedure: audit first, run second.
Audit: find shared mutable resources: fixed TCP ports and file paths (`rg -n "127.0.0.1:[0-9]{4,5}|
bind\(\"" --glob '*.rs'`), `std::env::set_var` (`rg -n "set_var|remove_var"`), process-wide statics,
shared containers or databases, files in the working directory. Each finding is fixed, serialized with
a documented guard (for example a test-local mutex or a serial attribute only if one already exists),
or the package is excluded from higher parallelism. Run: for each package family, run the suite 20
times with threads = 1, 2, 4 and the logical CPU count / 2; record failures. Adopt a higher default
only for families with 20/20 passes, via per-family settings in `scripts/check.sh` (not a global
default change). Report distinct counts for compile jobs, test threads and concurrent agents; never
equate logical CPUs with safe test parallelism.

### X6. `cargo-nextest`

Treat as a runner experiment: install a pinned version in a scratch environment (never in
`rust-toolchain`), run D12 and the SDK suite with `cargo nextest run`, compare wall time, pass/fail
parity with `cargo test` (same test count), and failure output. `nextest` does not run doctests; keep a
`cargo test --doc` step. Adopt only as an **opt-in** documented alternative for local iteration; do not
replace `cargo test` in `check.sh` or CI.

### X7. `sccache`

Procedure (local, then CI-like): install a pinned `sccache` in scratch; set `RUSTC_WRAPPER`; measure
D01 cold with an empty cache and with a warm cache, D03 incremental with `CARGO_INCREMENTAL` unset
versus the documented `SCCACHE_CARGO_INCREMENTAL`-style allowance; record cache size
(`SCCACHE_CACHE_SIZE`), hit/miss statistics, and the distinct paths used by worktrees (path
normalization affects hits). CI experiment: compare the existing `actions/cache` restore on
`rust-quality` against `sccache` with a bounded cache on the `static` part, using DEV-00 D16 timings
(restore, compile, upload). Adopt for CI only if the critical path shortens by the common threshold
**and** cache size and trust boundaries are acceptable (no writable cache shared across untrusted PR
jobs; read-only for pull requests from forks). Local adoption is opt-in documentation only.

### X8. Host API feature alignment and critical path

Observation first (no source change): for each DEV-00 scenario run `cargo tree -e features -i
flektor-host-api -p <package>` and list the enabled feature set of `flektor-host-api` per command;
the timing report shows one unit per distinct set. If the common development commands (D01, D05, D06,
D08, D10) produce more than one distinct `flektor-host-api` unit set, define one named command set in
`docs/development/component-loops.md` (DEV-02) whose commands select the **same** features, and
re-measure; adopt the aligned command set if it reduces D01+D05 wall time by the common threshold. A
structural change to the Host API (the `#[path]` arrangement, a crate split, or removal of sources
from `flektor-host-api`) is **out of scope**: it needs its own RFC and is justified only if the
Host API unit exceeds 40% of the critical path of D01 and D05 after alignment. The `windows`/`sysinfo`
unit is a Windows-specific lead: record it, do not remove `sysinfo`.

### X9. Cargo job count and memory

Procedure: run D01 and D10 with `CARGO_BUILD_JOBS` set to 4, 8 and the logical CPU count while
recording peak RSS and wall time; look for swapping or linker contention on 16-thread / 27.7 GiB
machines. Adopt a documented recommendation only (no committed setting) if a lower job count improves
wall time by the common threshold.

## Implementation plan (ordered)

1. Confirm DEV-00 "before" sessions exist for the scenarios each experiment uses.
2. Run X8 (observation) first: it may change the baseline for every other experiment.
3. Run X2, X1, X4 (compile and link), then X5, X6, X7, X9, X3.
4. For each experiment write one session file (treatment, baseline, thresholds, verdict) in
   `docs/analysis/measurements/` and update this RFC's status section with "adopted" or "rejected".
5. Make an adoption commit only for adopted experiments, with its documentation.

## Test plan and commands

- Measurement: DEV-00 tool (`scripts/internal/measure_dev_loop.py`).
- Correctness after an adoption: `./scripts/check.sh` (full), `./scripts/check.sh sdk-features`, and
  for X4 `cargo test -p <package> --locked` showing the same test count as before (record counts).
- Docs: `./scripts/check.sh docs`.

## Acceptance criteria

- Each of X1-X9 has a session file and a recorded verdict.
- Every adopted change cites the threshold evidence, is limited to the stated scope, and the full suite
  passes after it.
- Rejected experiments leave no source or configuration changes.

## Compatibility and contract impact

None by design: development profiles, runner options and documentation. Release, benchmark and
published-crate profiles and all feature defaults are unchanged. Adopting X2 changes only dev/test
profile settings; run `./scripts/check.sh api` and `generated` once to confirm no output differs.

## Risks and mitigations

- A faster linker or less debuginfo breaks debugging or backtrace-based tests: scope by platform,
  keep an override, and run the full suite once.
- Test grouping reduces failure isolation or changes service fixtures: per-package, one at a time,
  with count parity checks.
- Parallel tests introduce flakiness: the 20-run rule and per-family opt-in.
- Adopted flags create different fingerprints and a one-time full rebuild; announce it in the pull
  request.

## Rollback

Each adoption is a separate small commit; revert it. Rejected experiments leave nothing to roll back.

## References

- [`Cargo.toml`](../../Cargo.toml) (profiles), [`.cargo/config.toml`](../../.cargo/config.toml)
- [`scripts/check.sh`](../../scripts/check.sh), [`scripts/internal/timing.sh`](../../scripts/internal/timing.sh)
- [Cargo timings](https://doc.rust-lang.org/cargo/reference/timings.html),
  [Cargo targets](https://doc.rust-lang.org/cargo/reference/cargo-targets.html),
  [sccache Rust documentation](https://github.com/mozilla/sccache/blob/main/docs/Rust.md),
  [nextest](https://nexte.st/docs/running/)
- [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md)
