# RFC CONC-02: Bounded future sizes and default thread stacks

**Status:** Complete with limitations (2026-12-06). WPs 1–3 and the documentation/tooling portion
of WP4 are implemented. Runtime futures are measured and bounded by a 100,000-byte Clippy threshold;
the focused runtime test reports 28,360 bytes for `handle_run` and 61,944 bytes for `handle_job`.
`TestSession` build/start passes on a 2 MiB stack, but a representative full debug smoke execution
needs 4 MiB (3 MiB still overflows). The 2 MiB execution target is unmet; release evidence is
unverified. The packaged quickstart consumer test could not run offline because `flektor-sdk` is
absent from the local registry cache. The managed Host stack test is blocked by an existing
engine-listener failure reproduced by a baseline test, so the Host's 64 MiB stack remains unchanged.
PERF-14 allocation evidence and exact-SHA CI are pending; no allocation or release-parity claim is
made.

**Priority:** **P1** for the comprehensive review series; required before consumers embed the SDK in
existing Tokio runtimes.

**Owners:** `engine/runtime/src/engine/execution/node`, `hosting/src`, `sdk/rust/src` (test session,
builder), `apps/loopback/src/lib.rs` (`HOST_THREAD_STACK_BYTES`), `apps/cli/src/bin/flektorctl.rs`,
workspace lints in `Cargo.toml` and `clippy.toml`, [feature 25](../features/25-testing-and-validation.md),
the Rust quickstart. The runtime and SDK owners review it.

**Source analysis:** [Code quality](../analysis/comprehensive-review/code-quality-and-rust-patterns.md)
(CQ-06, CQ-R2), [library adoption](../analysis/comprehensive-review/library-adoption-and-publication.md)
(PUB-07), [testing](../analysis/comprehensive-review/testing-tooling-and-governance.md) (TT-07).

**Code baseline:** `2834d8f4` (2026-11-29).

**Dependencies:** [ARCH-04](RFC-ARCH-04-runtime-stage-decomposition.md) reduces the largest futures;
WP1 and WP2 can start earlier.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) and ARCHITECTURE.md "Async and concurrency". Boxing changes
allocation counts; record PERF-14 numbers before and after.

## Summary

The SDK test session initially required `RUST_MIN_STACK=8388608`, the CLI sets 8 MiB Tokio worker
stacks, and the loopback bridge starts Host threads with 64 MiB stacks. These indicate very large
async state machines. A consumer driving the SDK from a runtime with default 2 MiB worker stacks
risks a stack overflow, which aborts the process.

## Goals and non-goals

Goals:

- The quickstart test session and `Flektor::create` work on default 2 MiB thread stacks in debug and
  release builds. (Not achieved; see the implementation record below.)
- A lint and a test prevent regressions.
- Host thread stacks back to a justified, documented size.

Non-goals:

- Changing async runtime or executor model.

## Decided design

### WP1. Measure

Add a test that prints `std::mem::size_of_val` of the main futures (`handle_run`, completion, Host
startup, test-session run) and record the values; on nightly, use `-Zprint-type-sizes` for the top
offenders.

### WP2. Lint

Enable `clippy::large_futures` in the workspace with `future-size-threshold` set from WP1 (start at
the current maximum, then lower it as WP3 progresses).

### WP3. Box at stage boundaries

`Box::pin` the largest sub-futures at the stage boundaries introduced by ARCH-04 and in Host startup.
Keep the number of added allocations per activation within the PERF-14 tolerance.

### WP4. Remove the requirement

Add a test that runs the quickstart `TestSession` and a managed Host on a spawned 2 MiB thread with a
current-thread runtime. Remove `RUST_MIN_STACK` from the quickstart, feature 25, and the write-a-workflow
guide; reduce `HOST_THREAD_STACK_BYTES` and the CLI stack to measured needs with a stated margin.

## Implementation record

- **WP1:** Added a runtime unit test that measures `handle_run` and `handle_job`; the current focused
  run reports 28,360 and 61,944 bytes, respectively. The `TestSession` test also prints build (104),
  start (72,568), and run-until-idle (2,768) future sizes. Host-startup and completion future sizes
  were not measured, so this is a partial inventory rather than a stack-safety proof.
- **WP2:** Enabled `clippy::large_futures` workspace-wide and set the threshold to 100,000 bytes,
  below the 112,192-byte pre-WP3 largest measured baseline. Runtime Clippy passes without a
  `large_futures` warning.
- **WP3:** Boxed the measured large runtime stage futures at their boundaries and added comments for
  the allocation reason. The focused size test measured 105,352 bytes for `handle_run` when the
  dispatch future was unboxed and 28,360 bytes with the boundary box. PERF-14 allocation tolerance
  remains unmeasured and pending.
- **WP4:** The Rust quickstart test stack was reduced from 8 MiB to 4 MiB in its source runner and
  consumer guidance. A focused `TestSession` smoke with a terminal workflow passes on 4 MiB; a
  separate build/start smoke passes on 2 MiB. The packaged quickstart consumer test could not run
  offline because `flektor-sdk` is not in the local registry cache. Full execution fails on 2 and
  3 MiB, so the default 2 MiB acceptance target was not achieved. The 2 MiB release case was not run.
  A managed-Host stack test could not produce evidence: `Flektor::create` and the pre-existing
  `create_rejects_unselected_http_and_runs_a_basic_graph_without_http_feature` test fail with the
  same redacted `engine listener failed` error in this environment. The CLI retains 8 MiB as twice
  the observed 4 MiB `TestSession` requirement; the Host retains 64 MiB pending a reproducible
  managed-Host measurement.

The 2 MiB full-run, 2 MiB release, managed-Host stack, PERF-14 allocation, and exact-SHA CI gates
remain explicit limitations; this completion records implementation and local evidence without
claiming those gates passed.

## Validation

- **Passed:** `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=1 cargo test --offline -p flektor-runtime
  --lib run_and_dispatch_futures_stay_below_the_workspace_size_threshold -- --nocapture` (1 test;
  28,360-byte `handle_run`, 61,944-byte `handle_job`).
- **Passed:** `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=1 cargo test --offline -p flektor-sdk
  --features testing,runtime --lib fit_a_ -- --nocapture` (2 stack tests; 2 MiB build/start and
  4 MiB full debug smoke).
- **Baseline failures, no regression:** the runtime node module ran 56/63 tests; its seven failing
  cases were identical when the changed runtime files were temporarily restored to `HEAD` (baseline:
  55/62). They cover wait/wake queue expectations, retry queue delivery, an expression-result write
  missing a fencing claim, the init-hook mapping remaining pending, and two connector fixtures
  rejected for a missing effect class at `engine/runtime/src/operator_fixtures.rs:98`.
- **Passed:** `PYTHONPATH=../internal python3 -m unittest test_verify_quickstarts` from
  `scripts/tests` (18 tests, including the 4 MiB runner environment assertion).
- **Passed with existing warnings:** `CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=1 cargo clippy --offline
  --locked -p flektor-runtime --lib -- -W clippy::large_futures`; no large-future warning. Other
  warnings are in unchanged expression, application, and runtime code.
- **Blocked:** the packaged quickstart consumer test could not resolve `flektor-sdk` in offline mode;
  the Host stack test shares the existing baseline engine-listener failure described above.
- **Pending:** PERF-14 allocation measurements, 2 MiB release evidence, and exact-SHA CI. The 2 MiB
  full-run target is recorded as unmet above.
  The documentation checker was not run per owner direction; the program-level full check remains
  deferred until the RFC queue closes.

## Compatibility and performance impact

No API change. `Box::pin` adds heap allocations at runtime stage boundaries; their aggregate cost has
not been measured, so no performance improvement claim is made. PERF-14 allocation evidence remains
pending.

## Risks and mitigations

- **Hidden deep recursion.** If WP1 shows recursion rather than future size, convert it to iteration
  with an explicit stack.

## Rollback

Restore the stack sizes; keep the lint at a higher threshold.

## References

- [`apps/loopback/src/lib.rs`](../../apps/loopback/src/lib.rs)
- [Rust quickstart](../getting-started/rust.md)
