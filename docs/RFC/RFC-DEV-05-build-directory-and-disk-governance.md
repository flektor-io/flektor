# RFC DEV-05: Build directory inventory and disk governance

**Status:** Phase 1 and Phase 2 implementation complete as of 2026-12-14. The Windows inventory
completed within its 20-second budget and matched an independent PowerShell sum within 0.1%; the
junction test passed. On macOS, the focused inventory, registry, and DEV-00 integration suite
collected 32 tests: 31 passed and the Windows-only junction test was skipped. The path-root checks
compare canonical paths so macOS temporary-directory aliases do not cause false failures. The
cleanup fixture lists exactly one eligible finished path and verifies that retained, active,
unregistered, linked, changed, and unpreviewed paths remain untouched. `disk --clean-preview`
completed against the checkout with zero candidates and made no changes. The latest post-clean
snapshot was captured at `2026-12-14T11:57:33Z`; it reports zero logical and allocated bytes across
one zero-byte timing report in the repository `target/`, with no scan errors or partial results.
Free space at that snapshot was 162,611,200,000 bytes. The owner waived the two-week observation
precondition on 2026-12-14.

The first `./scripts/check.sh docs` run passed, including 11 compiled Rust documentation snippets
and five doctests; its later rerun found links from newly present untracked RFC drafts to the
untracked DUR-04 draft, so the final documentation link check is pending those separate changes.
The generated tooling inventory check passed with 106 entry points. The macOS scripts
suite ran 683 tests (9 failures, 7 errors, one skip), with existing inventory/source drift and
missing PyYAML in the local Python environment; see the recorded paths in the run output and the
change record. The full check passed architecture, static policy, compilation, Clippy, rustdoc, and
documentation, then its sandboxed cluster harness ran 4 tests and failed 16 socket setups (3
ignored) with `Operation not permitted`. Rerunning that exact cluster target outside the sandbox
passed 20 tests with 3 ignored. A full rerun with local socket access and the scripts-suite
environment findings remains pending. Windows junction revalidation also remains pending on
Windows CI.

`check_fuzz_module_visibility.py` passed with an external
`CARGO_TARGET_DIR`; `check_single_rust_package.py` compiled the assembler into that target and then
reached the known D17 `InvalidInclude` failure. The final macOS disk CLI scan was complete with zero
errors and reported that budgets are not configured. The focused inventory module had 12 passing
tests and one junction-creation permission failure in the unprivileged process; that junction test
passed when rerun by itself with permission to create the fixture.

Linux validation (Debian 12 aarch64 container, 2026-12-11): `test_disk_inventory` passed 12 tests and
skipped the Windows-only junction test. `./scripts/check.sh disk --json` completed with no errors or
partial scan results; its isolated target contained only a zero-byte timing report. The broader
`./scripts/check.sh scripts` ran 698 tests (612 passed, 74 failed, 11 errored, one skipped); the
failures include existing release/configuration inventory mismatches and missing `zstd` in the
validation image. The Linux `./scripts/check.sh` passed its disk guard and stopped at three existing
architecture inventory findings: one changed `expect` count in
`hosting/src/host/product/workflow.rs`, one additional `Utc::now()` call in
`engine/runtime/src/workflow_registry.rs`, and one unallowlisted test sleep in
`hosting/src/host/product/workflow.rs`. These repository-wide findings are outside this RFC. WSL2 is
unavailable on the macOS host (`wsl --status` returns `Wsl/E_ACCESSDENIED`); Linux container evidence
is recorded instead.

The Windows `./scripts/check.sh scripts` run reported 15 failures and 15 errors in existing
platform-sensitive checks; its full check passed the disk guard and stopped at the known D17
assembler failure. Pending Windows revalidation after D17 is resolved: set `CARGO_TARGET_DIR` to an
absolute path outside `<repo>/target`, run `python scripts/internal/check_single_rust_package.py`,
then `python scripts/internal/disk_inventory.py --refresh`.

Phase 2 gate snapshot (Windows, 2026-11-17): `python scripts/internal/disk_inventory.py --refresh`
completed at `2026-11-17T07:24:58Z`, reporting 0 bytes across 0 files in `<repo>/target` and
78.24 GiB free. It wrote a fresh 1,451-byte `target/.flektor-disk-snapshot.json` after the scan.
The two `cargo clean` runs during DEV-04 closeout removed 45.5 GiB and then 102.7 KiB, including
the prior cached snapshot. When Phase 2 was reviewed on 2026-12-04, no cached snapshot remained in
`target/`; the two-week observation interval could not be verified from the current tree. After the
disk-policy-required `cargo clean` reclaimed 17.4 GiB before that initial snapshot. Two later
disk-policy-required `cargo clean` runs reclaimed 17.8 GiB and 13.8 GiB; the last removed the
previous snapshot, so the two-week observation window restarted from the new baseline generated by
`./scripts/check.sh disk --refresh --json` at `2026-12-04T11:54:35Z`: zero logical and allocated
bytes across one zero-byte timing file, with no scan errors or partial results and 63,897,600,000
bytes free. `du -sk target` reported 8 KiB of directory metadata. The macOS system `python3` is
3.9.6 and lacks `tomllib`; the successful inventory command used Python 3.14 from `~/.local/bin`.
On 2026-12-11, the available volume space fell below the 50 GiB cleanup threshold during a local
test build. The required `cargo clean` reclaimed 115.3 GiB. The snapshot was refreshed immediately
afterward with `PATH=/opt/homebrew/bin:$PATH ./scripts/check.sh disk --refresh --json` and Python
3.15.2. Its new baseline is `2026-12-11T12:39:08Z`: 47,778,814,857 logical bytes across 50,793
files in discovered targets, 47,910,170,624 allocated bytes, no scan errors or partial results, and
151,142,400,000 bytes free. The repository target itself held only a zero-byte timing report. The
new Phase 2 observation window runs for two weeks from this baseline; cleanup remains gated until
2026-12-25 12:39:08Z.

On 2026-12-14, the workspace MSRV test build reduced free space to 21 GiB. The
required low-space `cargo clean` removed 275,765 files (156.7 GiB reported by Cargo) and removed this
cached snapshot. Immediately afterward, `PATH=/opt/homebrew/bin:$PATH ./scripts/check.sh disk --refresh --json`
completed at `2026-12-14T11:57:33Z` with zero scan errors or partial results, one zero-byte timing
report, and 162,611,200,000 bytes free. Recreating the required snapshot would normally restart
Phase 2's two-week observation window. The owner waived that precondition on 2026-12-14; retain the
snapshot as baseline evidence. WP6/WP7 were completed on 2026-12-14.

**Priority:** **P1** for the read-only inventory (Phase 1), **P2** for scratch registry and cleanup
preview (Phase 2). Phase 1 is also a prerequisite for the benchmark and measurement work in
[PERF-00](RFC-PERF-00-measurement-baseline.md) and [DEV-00](RFC-DEV-00-dev-loop-measurement.md), which
create additional target directories. See the [combined priority table](README.md#combined-priority).

**Owners:** `scripts/internal` (new inventory tool), `scripts/config`, `scripts/check.sh`,
`docs/development`.

**Source analysis:** [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md),
section "Controlling disk growth during long agent sessions" and "Coordinating concurrent agents and
builds".

**Code baseline:** commit `cab8fae1` (2026-11-15).

**Dependencies:** none for Phase 1. [DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md)
references this RFC for per-target rules. [DEV-04](RFC-DEV-04-build-and-test-speed-experiments.md) uses
the inventory to report retained bytes.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) and [scripts/README.md](../../scripts/README.md). Python,
standard library only; it must run on Windows, macOS and Linux (the review's snapshot is from
Windows). **Phase 1 never deletes anything.** Phase 2 deletes only entries that a tool registered as
disposable, after a preview, and never anything else. Run `git status --short` first.

## Summary

Long agent sessions accumulate Cargo artifacts for many combinations of profile, feature set,
toolchain and target, in addition to Flektor-specific outputs. The review measured 6.60 GiB (13,054
files) under one checkout's `target/` after a handful of commands, of which 5.46 GiB was a single
measurement target directory (3.43 GiB of it `debug/incremental`). There is currently no inventory,
no budget, no ownership record and no safe cleanup. This RFC adds a read-only inventory, a budget with
alerts, then an opt-in scratch registry with a preview-first cleanup.

## Evidence (verified at the baseline commit)

### E1: outputs are spread over several locations

- `.gitignore` ignores `target/`, `/debug/`, `**/mutants.out*/` and `.cargo/`.
- Tools write fixed paths under the repository `target/`: `scripts/internal/check_single_rust_package.py`
  sets `environment["CARGO_TARGET_DIR"] = str(REPOSITORY_ROOT / "target")` (about line 346) and writes
  crates to `target/package/`; `scripts/internal/check_fuzz_module_visibility.py` passes
  `--target-dir <repo>/target` (about line 55); the assembler outputs to `target/assembled`;
  `scripts/release/package_native_hosts.py` builds into `target/native-host-build/<target>/<profile>`;
  `artifact_sizes.py`, `check_coverage_threshold.py` and `check_facade_corpus.py` read or write
  `target/<...>`. Setting `CARGO_TARGET_DIR` for an outer process therefore does not make nested tools
  use it.
- The measured tree at the review time: `target/compilation-analysis` 5.456 GiB (incremental 3.427,
  deps 1.721), `target/debug` 1.145 GiB, 13,054 files, 6.602 GiB logical size, with about 63.6 GiB free
  on the volume.
- A local tree inspected during this RFC series also contained `target/assembled`, `target/package`,
  `target/doc`, `target/conformance`, `target/native-host-build`, `target/quickstarts`,
  `target/release-size` and `target/aarch64-apple-darwin` (an inventory of those names, not their
  sizes).
- The quickstart verifier defaults its working directory outside the repository (review, Specialized
  output row).

### E2: what Cargo provides

`cargo clean` removes the entire target directory unless narrowed; it supports `--dry-run`,
`--package`, `--profile`, `--release`, `--doc`, `--target` and `--target-dir`. Cargo's automatic global
cache cleanup covers registry and Git caches only, not workspace targets, and is disabled for offline
commands. `cargo clean` does not touch `CARGO_HOME`.

### E3: nothing records ownership

No file in the repository records which `target` subdirectories are scratch, retained evidence or user
deliverables.

## Goals and non-goals

Goals: know where bytes are, attribute them, warn before the disk fills, and let agents free only what
they own.

Non-goals: automatic `cargo clean`, changing Cargo's global cache policy, a hard quota (that needs a
filesystem or volume quota), cleaning other worktrees, containers or `~/.cargo`, remote caches
(`sccache` decisions are in DEV-04).

## Decided design

### Phase 1 (P1): read-only inventory and budget alerts

**WP1. `scripts/internal/disk_inventory.py`** (suite `./scripts/check.sh disk`).

Output (text; `--json` for tools), all read-only:

1. **Roots examined:** the repository `target/`; `CARGO_TARGET_DIR` if set (absolute path, and a
   warning when it is outside the repository); every worktree from `git worktree list --porcelain`
   with its own `target/` or the `CARGO_TARGET_DIR` value read from its `.cargo/config.toml` if
   present; the resolved `CARGO_HOME` (reported but never summed into the project total).
2. **Per-root table:** immediate children with logical bytes, file count, newest and oldest
   modification times, and a class from the table below. For each `debug`/`release`/`<triple>/<profile>`
   directory also report `incremental`, `deps`, `build` and `.fingerprint` subtotals without double
   counting the parent.
3. **Free space** of the volume holding each root (`shutil.disk_usage`).
4. **Budget status** (see WP2).
5. **Known nested-output warnings:** for tools that bypass `CARGO_TARGET_DIR` (E1), print that their
   outputs live under `<repo>/target` regardless of the setting.
6. Errors are collected and printed (not fatal); symbolic links and Windows junctions are **not
   followed** (use `os.scandir` with `follow_symlinks=False` and treat reparse points as links);
   hard-linked files are counted once by `(st_dev, st_ino)` when available; report both logical bytes
   and, where cheaply available, allocated bytes (`st_blocks * 512` on POSIX; on Windows state that only
   logical bytes are reported).
7. Bounded runtime: a time budget of 20 s by default (`--time-budget`); when exceeded, print partial
   results marked "partial" with the unscanned directories. Cache the last full snapshot to
   `target/.flektor-disk-snapshot.json` (inside the ignored `target/`) so that `check.sh` can show
   growth since the previous snapshot without rescanning (scan at most once per hour unless
   `--refresh`).

Classes by path (data in `scripts/config/disk-classes.json`, `formatVersion` 1):

| Class | Paths under a root | Treatment |
| --- | --- | --- |
| `cargo-profile` | `debug`, `release`, `release-size`, `profiling`, `<triple>/<profile>` | regenerable; large |
| `assembled` | `assembled`, `package`, `tmp-crate` | regenerable deliverables of the assembler; do not delete during validation |
| `release-evidence` | `release-artifacts`, `size-inputs`, `native-host-artifacts`, `native-host-build` | evidence or deliverables; never auto-delete |
| `reports` | `coverage`, `mutants`, `doc`, `conformance`, `timings.json`, `profiling` | reports; retain per policy |
| `scratch-registered` | entries listed in the scratch registry (Phase 2) | disposable only if registered so |
| `unknown` | everything else | never delete automatically |

**WP2. Budget and alerts.**

Add `scripts/config/disk-budget.json`:

```json
{"formatVersion": 1, "projectBudgetGiB": null, "minFreeGiB": null, "alerts": [0.70, 0.85, 1.00]}
```

`null` means "not configured": the tool reports usage and free space without alert levels. The budget
numbers are not set by this RFC (the review's 70/85/100% are policy examples, not measured limits).
On 2026-11-29 the owner chose to leave the project budget and free-space reserve unconfigured by
default; developers and CI environments may configure them for their available disk space.
Overrides: `FLEKTOR_DISK_BUDGET_GIB`, `FLEKTOR_DISK_MIN_FREE_GIB`.
Behavior: at 70% and 85% print a warning; at 100% or below the free-space reserve print an error and
exit with status 3 **only when** `--enforce` is passed or `FLEKTOR_DISK_ENFORCE=1`. By default the tool
never blocks.

**WP3. Guard in `check.sh`.** Add a non-blocking step `disk guard` (cheap: it reads the cached snapshot
and `shutil.disk_usage`, no scan) at the start of the `stable`, `affected`, `all` suites that prints the
warning lines when a budget is configured and exceeded, and does nothing otherwise. With
`FLEKTOR_DISK_ENFORCE=1` it stops before launching an expensive build and prints the inventory command.
Register `disk` in `usage()` and `scripts/README.md`.

**WP4. Honor `CARGO_TARGET_DIR` in nested tools.**
`check_single_rust_package.py` and `check_fuzz_module_visibility.py` currently force
`<repo>/target`. Change both to
`Path(os.environ.get("CARGO_TARGET_DIR", REPOSITORY_ROOT / "target"))` for **Cargo compilation output
only**, and keep the fixed `target/assembled` and `target/package` locations (consumers read them; they
are documented deliverables). Tests: monkeypatch the environment and assert the child process
environment/arguments. Verify, with `CARGO_TARGET_DIR` set to a scratch directory, that no Cargo
compilation output appears in `<repo>/target` when `CARGO_TARGET_DIR` is set (run the two scripts
alone, then `disk_inventory.py`).

**WP5. Component guidance (documentation).** Add to `docs/development/README.md`: one warm target per
active checkout; named, time-bounded directories for benchmarks (PERF-00, DEV-00); do not create a
target directory per prompt; do not run `cargo clean` as an end-of-task action; prefer
`cargo clean --dry-run` first, then a narrow form (`-p`, `--profile`, `--target-dir`); report the
target directories created and their size in the final report (DEV-03 report format); retain evidence
outside disposable caches.

### Phase 2 (P2): scratch registry and preview-first cleanup

The owner waived the two-week observation precondition on 2026-12-14. WP6/WP7 were implemented and
validated on macOS on 2026-12-14; see the status record above for focused and repository-wide
validation outcomes.

**WP6. Scratch registry.** Add `scripts/internal/scratch_registry.py` maintaining
`target/.flektor-scratch.json` (`formatVersion` 1; inside the ignored `target/`): a list of entries
`{path (absolute), owner (tool or agent id), purpose, checkout (absolute path), created_at,
last_success_at, retain (bool), status: "running"|"finished"|"failed", pid (optional)}`. An optional
`kind` is `scratch` (the default) or `report` so reports can use their longer expiry. Tools that
create experiment directories (the DEV-00 tool and PERF benchmark runners) register their outputs
before writing and mark them finished or failed on exit. Writes are atomic (temporary file and
rename) and tolerate concurrent writers with an advisory lock file.

**WP7. Cleanup preview and apply.** `./scripts/check.sh disk --clean-preview` lists candidates and
changes nothing; `--clean-apply --yes` deletes only previewed candidates after re-verifying them.
A candidate must satisfy **all**:

1. registered in the scratch registry with `retain = false` and `status = "finished"` (or `failed`
   with `last_success_at` older than the failed-run retention below);
2. its resolved real path is inside a **designated scratch root** (default `<repo>/target/scratch`
   and any absolute path under `FLEKTOR_SCRATCH_ROOT`) and no component is a symbolic link or Windows
   junction/reparse point;
3. not currently in use: no live `pid` entry, and no `cargo`/`rustc` process has the path as
   `CARGO_TARGET_DIR` or working directory (best effort; on doubt, not a candidate);
4. last successful use older than the configured age: **7 days** for finished experiments and **30
   days** for report-kind outputs. Reports still require `retain = false` to be eligible; these are
   the review's examples and are decided here as defaults. Both ages are overridable in
   `scripts/config/disk-budget.json`. Modification time alone is never the ownership or use signal.

The preview prints absolute paths, owner, purpose, current bytes, estimated reclaimed bytes and the
rebuild consequence ("a cold build of this target takes about X" using the last recorded D01 time when
available). `--clean-apply` re-checks conditions 2 and 3 immediately before deleting each path, logs the
outcome to `target/.flektor-scratch.log` (path, bytes, result) and keeps a reference to retained
evidence in the registry. Unknown, unregistered, user-owned, active, `retain` or evidence entries are
never deleted; the tool prints them as "needs a human decision". It never runs `cargo clean`.

## Implementation plan (ordered)

1. WP1, WP2 with unit tests (fake filesystem tree under a temporary directory; links; hard links; an
   unreadable directory). Commit.
2. WP4 (nested tools honor `CARGO_TARGET_DIR`) with tests. Commit.
3. WP3, WP5 wiring and documentation. Commit. (Phase 1 complete.)
4. Phase 2 WP6, WP7 with the safety tests below. Commit.

## Test plan and commands

- `cd scripts/tests && PYTHONPATH=../internal python3 -m unittest test_disk_inventory
  test_scratch_registry -v`; register both modules in `run_script_tests` (`scripts/check.sh`).
- Inventory tests: byte totals equal a hand-computed tree; a symlink loop and a link to an outside
  directory are not followed; hard links counted once; permission error collected, scan continues;
  time budget produces a "partial" marker; classes by path; budget thresholds at 69%, 70%, 85%, 100%.
- Cleanup tests (Phase 2): refuses paths outside the scratch root; refuses a symlinked component; refuses
  `retain = true`; refuses a live pid; refuses when `last_success_at` is recent; re-verification catches a
  path replaced by a link between preview and apply; apply deletes only previewed paths; the log is
  written; never touches `target/debug`.
- On Windows (the review's platform): run the inventory and the junction test in CI or by the
  maintainer; record the result.
- `./scripts/check.sh scripts`, `./scripts/check.sh docs`.

## Acceptance criteria

- Phase 1: on the maintainer's machines the inventory prints the same total as an independent
  `du -sk` / PowerShell sum within 2% (explain hard links or compression differences), completes within
  its time budget on the usual tree, and warns correctly at the configured thresholds.
- `CARGO_TARGET_DIR` set: running the two nested tools writes no Cargo compilation output to
  `<repo>/target` (inventory shows no new profile directory there).
- Phase 2: a cleanup preview in a tree with one finished scratch directory, one retained directory, one
  active directory, one unregistered directory and one symlinked directory lists exactly the finished
  one; apply deletes only it.
- Nothing is deleted without `--clean-apply --yes`.

## Compatibility and contract impact

Scripts, configuration and documentation only. `check.sh` gains one non-blocking step and one suite
name; the two nested tools change their Cargo output directory only when `CARGO_TARGET_DIR` is set.
`.cargo/` and `scripts/` are global selector paths, so the first pull request runs the full suite.

## Risks and mitigations

- Deleting something valuable: Phase 1 cannot delete; Phase 2 is registry-gated, scratch-root-gated,
  preview-first, re-verified, logged, and excludes unknown and retained paths.
- Scan cost on a large tree: time budget, cached snapshot, scan only on demand.
- Windows differences (junctions, long paths): treat reparse points as links, test on Windows, report
  logical bytes only there.
- Budget numbers invented here: they are not; `null` until the owners set them.

## Rollback

Delete the tools, config files, tests and documentation; revert the two nested-tool edits.

## References

- [`scripts/check.sh`](../../scripts/check.sh),
  [`check_fuzz_module_visibility.py`](../../scripts/internal/check_fuzz_module_visibility.py)
- [`scripts/release/package_native_hosts.py`](../../scripts/release/package_native_hosts.py)
- [`.gitignore`](../../.gitignore), [`scripts/check.sh`](../../scripts/check.sh)
- [Cargo build cache](https://doc.rust-lang.org/cargo/reference/build-cache.html),
  [cargo clean](https://doc.rust-lang.org/cargo/commands/cargo-clean.html)
- [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md)
