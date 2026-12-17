# RFC DEV-00: Development-loop measurement baseline

**Status:** Complete (2026-12-04). WP1-WP6 implementation and local Windows acceptance are
complete. WP1-WP6 are in commit `5f043add090a`; the original Windows baseline records D01-D13 and
the D17 failure. DEV-00 WP5 is closed: D17 passed in a clean worktree at the current implementation
commit `f9c2fbcf69bcd4b91b9f4fc4845154053e950066` on 2026-11-18 in 150.118 s, producing 985
sources/405 resources for `flektor-sdk` and 28 sources/5 resources for `flektor-plugin-sdk`. Linux
D16 timing evidence from an existing GitHub Actions run and repository-wide scripts/full-check
validation remain pending for the final program SHA and CI; no workflow was dispatched or push made.
See [the current-head D17 Windows session](../analysis/measurements/2026-11-18-dev-loop-windows-d17.md)
and the [2026-11-17 D17 session](../analysis/measurements/2026-11-17-dev-loop-windows-d17.md).

The full `./scripts/check.sh` run from the shared dirty checkout passed the disk guard and D17, then
failed in architecture validation on unrelated working-tree findings before API/tests. The
architecture command was rerun after fixing the one OPS-01 test import; the same 27 unrelated
findings remain. Native Windows API generation still needs WSL2: the generated Cargo patch resolves
`/c/...` under `C:\c\...`, and the repository directs `cargo-public-api` users on Windows to WSL2.
API and full-check validation remain pending on WSL2: `PROTOC=protoc ./scripts/check.sh api` and
`PROTOC=protoc ./scripts/check.sh`. Pending Linux script-suite validation:
`PROTOC=protoc ./scripts/check.sh scripts`. Pending CI evidence: inspect an existing `ubuntu-24.04`
`rust-quality` Actions run for D16 queue/setup/cache/compile/test timings; no run was dispatched and
no push was made.

**Priority:** **P0** (runs in parallel with [PERF-00](RFC-PERF-00-measurement-baseline.md); both are
measurement-only). See the [combined priority table](README.md#combined-priority).

**Owners:** `scripts/internal` (new measurement tool), `scripts/config`, `docs/analysis/measurements`.

**Source analysis:** [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md),
sections "Measured local baseline", "Measurement plan" and "Proposed rollout" step 1.

**Code baseline:** commit `cab8fae1` (2026-11-15).

**Dependencies:** reuses the recording convention of [PERF-00](RFC-PERF-00-measurement-baseline.md)
(D4). Whichever of PERF-00 or DEV-00 lands first creates
`docs/analysis/measurements/README.md`; the other reuses it unchanged. Every other DEV RFC that
claims a speed-up needs a DEV-00 "before" session.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [scripts/README.md](../../scripts/README.md) and the
[review](../analysis/compilation-and-validation-latency.md). The work adds a measurement tool and
documentation. It does not change any build setting, source, or validation policy. Do not delete or
modify the developer's own `target/`, registry cache or worktrees while measuring.

## Summary

The review measured one Windows machine from a dirty tree, with no edit-to-feedback numbers and no CI
comparison. Every proposal it makes (linker, debug info, test grouping, `sccache`, selector, build
coordination) needs the same reproducible baseline. This RFC defines the scenarios, an isolated
measurement procedure, a small tool that runs them and records results, and the open measurement
question about `flektor-assemble` on Windows.

## Evidence (verified or reproduced)

### E1: what the review measured, and its limits

Windows x86_64 MSVC, rustc/cargo 1.97.1, 16 logical processors, about 27.7 GiB RAM, dirty checkout at
`c76ccb2`, one run per row unless a range is given, subsequent rows reusing earlier artifacts
(not cold-comparable). Key numbers: `cargo check -p flektor-domain --lib` 24.32 s from an empty
target directory, 0.38-0.43 s with no change; `cargo check -p flektor-runtime --lib` 34.78 s then
0.41-0.46 s; `cargo test -p flektor-domain --lib --no-run` 37.19 s; `cargo check -p flektor-sdk`
69.79 s (241 dirty units) then 0.59-0.66 s; `cargo test -p flektor-host-api --lib` 42.03 s
(1,477 tests passed in 3.36 s). No real edit was timed, no CI timing was taken, and no full suite
completed.

### E2: tooling that already exists

- `scripts/internal/timing.sh`: every `run_step` appends one JSON line
  `{"step","status","seconds"}` to `$FLEKTOR_TIMINGS_FILE` (default `target/timings.json`; empty value
  disables). Resolution is whole seconds (`date +%s`). `reset_timings` truncates the file at the start
  of each top-level `check.sh` invocation, so concurrent or sequential runs must use distinct files.
- `scripts/internal/timing_summary.py` renders those lines as a table and is wired into CI step
  summaries.
- `cargo --timings` writes an HTML report into the selected target directory.
- `.cargo/config.toml` sets only `RUST_MIN_STACK` and aliases; there is no `[build] jobs`, linker or
  profile override.

### E3: `flektor-assemble` on macOS at the baseline

`cargo run -p flektor-assemble --locked --offline -- --out <scratch>` on macOS arm64 with the clean
tree at `c76ccb20` succeeded (exit 0): "Assembled 851 sources and 401 resources" for `flektor-sdk` and
"27 sources and 5 resources" for `flektor-plugin-sdk`. The review's Windows run failed at this step
with a redacted "include path was not a workspace file" message. The macOS result shows the failure
is not general to the tree; it is either Windows-specific (path separators, drive letters, case) or
caused by the review's dirty checkout. Commit `cab8fae1` ("improve Windows compatibility and build
validation") touched `Cargo.toml`, `Cargo.lock` and several Windows-related files after the review,
so the failure may already be fixed. Nothing is established until it is re-run on Windows.

## Goals and non-goals

Goals: a repeatable procedure and tool that produce comparable before/after numbers for the dev loop
on any developer machine and on a CI runner; an explanation of the Windows assembly failure.

Non-goals: improving any time (that is DEV-04), changing `check.sh`, adding dependencies.

## Decided design

### WP1. Scenario catalog

Lane IDs use the prefix `D` (dev loop) to avoid clashing with PERF-00's `B` lanes. Each scenario has
a fixed command, a prior-state requirement, and the metric recorded. All commands are `--locked`.

| ID | Scenario | Command | State | Metrics |
| --- | --- | --- | --- | --- |
| D01 | Owner check, cold | `cargo check -p flektor-runtime --lib --timings` | empty dedicated target dir | wall, units dirty/fresh, peak RSS if available |
| D02 | Owner check, no change | same command | after D01, 5 runs | median, range |
| D03 | Owner check, private body edit | same command | after D01; apply `edit-private-body` | median of 5 apply/revert cycles |
| D04 | Owner check, comment-only edit | same command | after D01; `edit-comment` | median |
| D05 | Contract edit, owner + consumers | `cargo check -p flektor-runtime -p flektor-adapters -p flektor-application --lib` | after D01; `edit-public-signature` in `engine/ports` | median |
| D06 | Host API check, domain source edit | `cargo check -p flektor-host-api --lib` | `edit-private-body` under `engine/domain/src` | median |
| D07 | Leaf connector | `cargo check -p flektor-connector-docker-provider --lib` and `cargo test -p flektor-connector-docker-provider --lib` | after warm | median each |
| D08 | SDK default check | `cargo check -p flektor-sdk` | after D01 | wall, units |
| D09 | SDK no-default check | `cargo check -p flektor-sdk --no-default-features` | separate dedicated target | wall |
| D10 | Test build | `cargo test -p flektor-sdk --test public_surface --no-run --timings` | warm | wall |
| D11 | Test run | same without `--no-run` | after D10 | wall, **test count > 0** |
| D12 | Host API tests | `cargo test -p flektor-host-api --lib` | warm | wall, test count |
| D13 | Domain lib tests (control) | `cargo test -p flektor-domain --lib` | warm | test count must be 0; recorded to prove the ownership fact |
| D14 | Scoped validation | `./scripts/check.sh affected flektor-host-api` | warm | per-step seconds from the timings file |
| D15 | Full suite | `./scripts/check.sh` (or `stable`) | warm | per-step seconds; mark "not completed" if a step fails |
| D16 | CI critical path | GitHub run of `rust-quality` | per run | queue, setup, cache restore/upload, compile, test (from the Actions API) |
| D17 | Assembly | `cargo run -p flektor-assemble --locked -- --out <dir>` | warm | wall, exit status, stderr (unredacted locally) |

### WP2. Edit catalog (reversible, applied only in a disposable worktree)

Create `scripts/config/dev-loop-edits.json` with named edits, each a unified-diff patch relative to
the repository root, applied with `git apply` and reverted with `git apply -R`:

- `edit-comment`: a whitespace-only change (a blank line inside a function body of a leaf module of
  the owner) that `rustc` ignores semantically but that changes the source fingerprint. Do not add
  comments (the repository rules forbid comments that restate code). The patch targets a stable file;
  the tool verifies at the start that it applies cleanly at the measured commit and fails with a clear
  message otherwise.
- `edit-private-body`: change a literal inside a private function body of a leaf module of the owner.
- `edit-public-signature`: add an unused `pub fn __dev_loop_probe() {}` to a module of
  `engine/ports/src/` (compiled through `flektor-host-api`).
- `edit-test`: append an `#[test] fn dev_loop_probe() {}` to a test module.
- `edit-manifest`: toggle a documentation field in a package `Cargo.toml` (`description`).

The exact target files are chosen by the implementer from the baseline tree and recorded in the JSON
(the patch itself pins the context lines). Each patch must be validated by running the corresponding
owner check once.

### WP3. Isolation rules

- Run in a **disposable `git worktree`** of the exact commit (`git worktree add <scratch>/dev-loop
  <sha>`), never in the developer's checkout.
- Use a **dedicated `CARGO_TARGET_DIR`** per scenario group (`<scratch>/target-dev-loop-<group>`).
  Never delete the user's `target/` or `~/.cargo`. State this in the tool's `--help`.
- A cold run uses a new empty dedicated directory. The registry and OS page cache stay warm; record
  that in the session file (not "fully cold").
- Do not run other builds concurrently; the tool refuses to start when another `cargo` or `rustc`
  process is running (check the process list; override flag `--allow-busy` records the fact).
- Record: commit, dirty state of the measured worktree (must be clean unless an edit is applied),
  toolchain (`rustc -vV`), host triple, CPU model and logical count, RAM, OS version, storage type if
  discoverable, power mode (laptop plugged in), antivirus/indexing note supplied by the operator
  (`--note`), `CARGO_BUILD_JOBS`, and any `RUSTFLAGS`.

### WP4. The tool

Add `scripts/internal/measure_dev_loop.py` (Python, standard library only):

```
measure_dev_loop.py --scenario D01 [--scenario D02 ...] --scratch <dir> [--runs N]
                    [--commit <sha>] [--note "..."] [--allow-busy] --output <file.md>
```

Behavior:

1. Prepare the worktree and target dirs under `--scratch`.
2. Execute each scenario's command with `time.perf_counter()` around `subprocess.run`, capturing
   stdout/stderr to files in the scratch directory.
3. Parse Cargo's `Finished` line and (when `--timings` is part of the command) the number of
   `Fresh`/`Compiling`/`Checking` lines to report dirty and fresh units; parse `test result:` lines
   from `cargo test` to report passed/failed/ignored and the **number of tests run**. For D11-D13
   fail the scenario ("zero tests") when the expected non-zero count is 0, except D13 where 0 is
   required.
4. For edit scenarios, loop `N` times: apply patch, run command, time it, revert the patch, and run
   the command once untimed to restore the warm state.
5. Emit one Markdown session file following PERF-00 D4 with columns Scenario, Runs, p50, min-max,
   units dirty/fresh, tests run, notes, plus the environment block above, and the raw per-run seconds
   in a collapsed list. Do not write raw logs into the repository.
6. Exit non-zero when any measured command fails; failed scenarios appear in the table as "failed"
   with the exit code and are excluded from medians.

Tests in `scripts/tests/test_measure_dev_loop.py`: patch apply/revert round trip on a temporary git
repository; median/range computation; zero-test detection from sample `cargo test` output (including
the real zero-test string `running 0 tests` and `test result: ok. 0 passed`); refusal to run when
busy; refusal to run in a dirty worktree without an edit. Do not run Cargo in unit tests (inject a
runner callable).

### WP5. Close the Windows assembly question

On a Windows machine at the current head: run D17 and, if it fails, run it again with
`RUST_BACKTRACE=1` and capture the unredacted message by running the assembler binary directly
(`target\debug\flektor-assemble.exe --out ...`). Record the result in a session file. If the failure
persists, open a separate issue/RFC with the failing include path; this RFC does not change the
assembler. If it passes, record "resolved by or before `cab8fae1`" with the machine details.

### WP6. First baseline

Run D01-D15 and D17 on (a) the maintainer's usual development machine and (b) one GitHub-hosted
Linux runner via a `workflow_dispatch` job that checks out the commit and runs the same tool (add the
workflow only if the owner wants a recurring job; for a one-time baseline use an existing
`ubuntu-24.04` job's log timings from D16). Record sessions in `docs/analysis/measurements/` named
`YYYY-MM-DD-dev-loop-<machine>.md`, and add the numbers to the review's "Measured local baseline" only
by linking the session file (do not rewrite the review's own table).

## Implementation plan (ordered)

1. WP1 and WP2 catalog files and `docs/analysis/measurements/README.md` (if absent).
2. WP4 tool with its unit tests.
3. WP3 documentation in the tool's `--help` and in `scripts/README.md` (one paragraph under the
   script table: "Measure the development loop").
4. WP5 Windows run; WP6 baselines.

## Test plan and commands

- `cd scripts/tests && PYTHONPATH=../internal python3 -m unittest test_measure_dev_loop -v`.
- Add `test_measure_dev_loop` to the unit-test list in `run_script_tests` in `scripts/check.sh` and to
  `scripts/tests` registration if it is explicit (read `run_script_tests`).
- `./scripts/check.sh scripts`, `./scripts/check.sh docs`.
- Smoke: `python3 scripts/internal/measure_dev_loop.py --scenario D13 --scratch <tmp> --runs 1
  --output <tmp>/session.md` (control scenario; expects zero tests).

## Acceptance criteria

- The tool measures D01-D13 on the maintainer's machine from a clean worktree and writes a session file
  with environment, median and range for at least 3 runs of warm scenarios.
- D13 records zero tests for `flektor-domain --lib`; D12 records more than 1,000 tests for
  `flektor-host-api --lib` (the review reported 1,477).
- D17's result on Windows is recorded and explained.
- The tool refuses to run in a dirty worktree and while another build is active.
- No file outside `--scratch` (and the final session file) is created or modified.

## Compatibility and contract impact

None: new script, config file and documentation only. `scripts/check.sh` is changed only by adding a
test module to the script-test list.

## Risks and mitigations

- Noise from background load: the busy check and median-of-5 mitigate; record `--note` about
  antivirus/indexing.
- A patch drifts and no longer applies: the tool verifies patches at the start and fails with the
  file and hunk; maintainers update `dev-loop-edits.json` when they touch those files.
- Misreading cold numbers as cold-machine numbers: the session template states the registry and OS
  caches were warm.

## Rollback

Delete the tool, config file, tests and the one-paragraph README addition.

## References

- [`scripts/internal/timing.sh`](../../scripts/internal/timing.sh),
  [`timing_summary.py`](../../scripts/internal/timing_summary.py)
- [`scripts/check.sh`](../../scripts/check.sh), [`.cargo/config.toml`](../../.cargo/config.toml)
- [Cargo timings](https://doc.rust-lang.org/cargo/reference/timings.html)
- [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md)
- [PERF-00](RFC-PERF-00-measurement-baseline.md) (recording convention)
