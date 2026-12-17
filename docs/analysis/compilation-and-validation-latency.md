# Compilation and validation latency review

**Reviewed:** 2026-11-14
**Scope:** Rust development feedback, local validation, CI, and LLM-assisted changes.

## Executive assessment

Flektor can probably provide a much faster day-to-day development loop without replacing Rust or
weakening the checks that protect its public contracts. The first opportunity is organizational:
the repository already has a fast package check and a change selector, but its completion policy
still asks an agent to run the full suite for every change. Its `affected` suite is also substantial.
A better workflow would explicitly separate **interactive feedback**, **change-specific evidence**,
and **integration or release evidence**, with CI assuming the latter responsibility only after the
project deliberately changes its current policy and verifies the required branch protections.

The second opportunity is the compilation graph. The workspace has 71 packages, and central
contracts have many potential dependents. The default Rust SDK selects a broad Graph profile, while
the published SDK is assembled into a separate standalone package. Those are meaningful product
and compatibility choices, not evidence that every edit must compile the whole workspace. Select
the owner, target, and feature set first; examine measured critical paths before changing package
boundaries or public defaults.

The third opportunity is test compilation and execution. Integration test targets are separate
executables, and the SDK and PostgreSQL storage package have many of them. The full stable suite
also defaults to one test thread. Consolidation, selective parallelism, a faster linker, reduced
debug information, and a test runner are plausible experiments, but their gains and safety are
unmeasured for this checkout.

Follow-up measurements on the available Windows machine confirm that `flektor-host-api` is a
material compilation unit and that a no-change warm check is much faster than the first check or
test build. These are measurements of the current dirty checkout, not forecasts of savings from a
proposed optimization. The most consequential selector finding is that domain and port source
files are compiled directly inside `flektor-host-api`, a relationship that the manifest graph alone
does not express. Address that coverage gap before relying on affected-package selection as a gate.

Disk consumption needs its own budget alongside latency. In a later read-only snapshot, this
checkout's `target` contained 6.60 GiB of logical file contents, including 5.46 GiB from the
separate compilation-analysis target created for this review. A sustainable agent workflow needs
bounded, attributable build directories, storage alerts, and a reviewed retention policy; neither
unlimited caches nor automatic `cargo clean` after every task is a good default.

The recommended direction keeps Flektor in one repository while giving each component a small,
explicit development loop. Package-focused commands, an explainable and correctly tested change
selector, staged validation, and coordinated artifact reuse can make routine tasks feel local while
preserving cross-component integration. This is a proposed future workflow; the current full-suite
and compatibility requirements remain in force until the project changes them.

## Evidence and limitations

The review inspected [the workspace manifest](../../Cargo.toml),
[architecture](../../ARCHITECTURE.md), [Cargo configuration](../../.cargo/config.toml),
[validation entry point](../../scripts/check.sh), [change selector](../../scripts/internal/ci_affected.py),
[Rust CI](../../.github/workflows/rust-quality.yml), the SDK manifest and build script, and relevant
test and documentation guidance. The checkout already contained unrelated modifications, including
`Cargo.toml`, `Cargo.lock`, and `sdk/rust/Cargo.toml`; the observations describe that working tree,
not necessarily the last committed revision. No source or existing changes were edited.

`cargo metadata --locked --offline --no-deps --format-version 1` succeeded. Counting workspace
manifests and their declared path dependencies gives the following *conservative structural map*.
It includes optional, development, build, and target-specific edges and ignores their feature or
platform conditions; it is not a prediction of which crates Cargo will rebuild for a particular edit.
It also omits source sharing through `#[path]`, generated sources, and non-Cargo relationships.
The figures include the named package itself.

| Changed owner | Potential reverse closure | Direct declared dependents |
| --- | ---: | ---: |
| `flektor-plugin-sdk` | 67 of 71 | 45 |
| `flektor-ports` | 37 of 71 | 30 |
| `flektor-domain` | 31 of 71 | 19 |
| `flektor-runtime` | 12 of 71 | 5 |
| `flektor-connector-docker-provider` | 7 of 71 | 1 |
| `flektor-sdk` | 6 of 71 | 5 |

Metadata also reports 28 integration test targets for `flektor-sdk` and 23 for
`flektor-infrastructure-storage-postgres`; some require features. Counts are targets, not test
functions or measured costs. The CI selector instead uses the resolved Cargo metadata graph and its
own rules; these numbers do not reproduce its output exactly.

The measurements below used Cargo and rustc 1.97.1 on `x86_64-pc-windows-msvc`, 16 logical
processors, and approximately 27.7 GiB of physical memory. Storage characteristics and competing
system load were not established. The repository was at commit `c76ccb2` with the pre-existing
modifications described above. WSL had no Linux distribution; Git for Windows provided a shell.
The first sandboxed attempts failed on unavailable offline dependencies and registry-cache access.
With the subsequently authorized access, compilation succeeded. Results are specific to this
machine and checkout; no Linux or CI timing is implied.

### Measured local baseline

Runs were sequential and used a new `target/compilation-analysis` directory without deleting any
existing cache. The Cargo registry and operating system caches were already populated, so “empty
target” does not mean a fully cold machine. Later rows reuse earlier artifacts. A single run is shown
unless a range is stated. Times are wall-clock seconds from PowerShell, including Cargo startup;
Cargo's own timing reports are retained under that target directory.

The repeatable clean-worktree development-loop baseline is recorded in the [DEV-00 Windows
measurement session](measurements/2026-11-16-dev-loop-windows.md). It adds edit-to-feedback timings
and documents the current Windows assembler failure; it does not change this review's original table.

| Operation | Prior target state | Result | Wall time |
| --- | --- | --- | ---: |
| `cargo check -p flektor-domain --lib --locked --timings` | Empty target directory | Passed; 85 dirty units | 24.32 s |
| Same domain check | Same target, no changes, 3 runs | Passed | 0.38–0.43 s; median 0.39 s |
| `cargo check -p flektor-runtime --lib --locked --timings` | After domain checks | Passed; 81 fresh and 27 dirty units | 34.78 s |
| Same runtime check | No changes, 3 runs | Passed | 0.41–0.46 s; median 0.43 s |
| `cargo test -p flektor-domain --lib --no-run --locked --timings` | After the checks above | Built test executable; 31 fresh and 70 dirty units | 37.19 s |
| `cargo test -p flektor-domain --lib --locked` | Previous executable warm | Passed, but ran **zero tests** | 0.52 s |
| `cargo check -p flektor-sdk --locked --timings` | After the preceding runs | Passed; 69 fresh and 241 dirty units | 69.79 s |
| Same default SDK check | No changes, 3 repeated runs | Passed | 0.59–0.66 s; median 0.61 s |
| `cargo check -p flektor-sdk --no-default-features --locked --timings` | After default SDK runs | Passed; 163 fresh and 41 dirty units | 34.01 s |
| `cargo test -p flektor-host-api --lib --locked --timings` | After all preceding runs | 1,477 passed; test execution 3.36 s | 42.03 s |

The SDK profile rows are **not** an apples-to-apples cold comparison: they were run in sequence
against a shared, progressively populated target directory. No source was modified to measure an
actual edit, so the subsecond results are no-change checks, not edit-to-feedback latency. The
domain library test command's zero tests do not constitute domain test coverage; the domain source
tests are compiled under the Host API owner in the measured run. The Host API test harness used
Cargo's default test threading; this is not a comparison with the stable suite's one-thread setting.

Cargo's per-unit timing table points to these investigation candidates:

- The first domain check spent 16.1 s on the `flektor-host-api` check unit, compared with 0.1 s on
  the thin `flektor-domain` check unit. Runtime's later check compiled a Host API unit again in
  18.1 s and the runtime unit in 7.6 s. Feature and dependency differences produce different units;
  inspect fingerprints and enabled features before assigning a particular invalidation cause.
- The domain test build spent 30.8 s on a Host API library compilation unit. The subsequent Host
  API unit-test build spent 36.4 s on its test unit; the 1,477 tests themselves ran in 3.36 s.
  Unit durations can overlap, so they cannot simply be added to explain total wall time.
- The default SDK check included a `windows` crate unit at 21.6 s, Host API at 16.5 s, and transport
  at 12.1 s. `cargo tree -p flektor-sdk -i windows@0.62.2 --locked --offline` identified
  `flektor-sdk -> sysinfo -> windows` for this target. This is a Windows-specific lead, not evidence
  that removing `sysinfo` is safe or that Linux has the same cost.
- Runtime and plugin-manager emitted existing Windows warnings. A normal `cargo check` succeeded;
  these warnings can matter in a Clippy lane that promotes warnings to errors, but the full lane did
  not reach that point in this run.

The required `./scripts/check.sh` was retried with access to Cargo and the same build directory. It
compiled the assembler but stopped at its first step: `flektor-assemble` reported that an include
path was not a workspace file. The error redacts both paths, so the responsible source and underlying
cause remain unverified. No full-suite pass or duration is claimed. Documentation checks passed
separately; no local-versus-CI comparison, real-edit invalidation, full suite timing, or cache-size
benchmark was obtained.

### A selector coverage risk beyond Cargo dependencies

[`engine/host-api/src/lib.rs`](../../engine/host-api/src/lib.rs) brings
`engine/domain/src/mod.rs` and `engine/ports/src/mod.rs` into `flektor-host-api` with `#[path]`.
The domain and ports manifests alone therefore do not describe every compilation owner of their
files. `ci_affected.py` maps a changed file to its deepest package root and walks the resolved Cargo
reverse dependency graph; it has no explicit source-sharing edge for these paths. For an edit under
`engine/domain/src`, that mapping selects `flektor-domain`, but Host API does not declare a Cargo
dependency on that package, so Host API itself is not selected through that edge. The analogous
concern applies to port sources. A selected consumer may incidentally compile the shared source, but
that does not guarantee the Host API's own 1,477 unit tests run.

As a focused check, the selector's `AffectedSelection.from_paths` was run for
`engine/domain/src/mod.rs` and `engine/ports/src/mod.rs` against the conservative declared-dependency
graph described above. It selected 31 and 37 packages respectively, without selecting
`flektor-host-api` and without requesting the full suite. This synthetic graph is an overapproximation
of Cargo dependency edges, not a captured CI run; it nevertheless confirms that these extra declared
edges do not repair the missing source-sharing edge in this check.

This is a concrete reason to test and augment the selector before making its output the sole
pre-merge evidence. Add explicit owner/embedded-source mappings or derive validated source-sharing
relationships; then test changes to a domain source and a port source, including a deliberately
failing Host API test. Preserve a conservative fallback for unknown mappings. The manifest-only
closure table above cannot establish the full effect of these paths.

## Where the waiting comes from

### 1. The validation contract is broader than the interactive task

[`scripts/check.sh`](../../scripts/check.sh) already provides `fast <package>`: a locked
`cargo check` of the selected library, default features unless explicitly changed, without tests.
This is a useful edit loop, not full validation: `cargo check` skips final code generation, and some
errors appear only later ([Cargo documentation](https://doc.rust-lang.org/cargo/commands/cargo-check.html)).

The `affected` command is not a synonym for a quick check. It runs many repository-wide static
guards and formatter checks, then checks, lints, and tests selected packages under both product and
all-feature configurations. For connector packages and the plugin SDK it additionally runs an
assembled SDK API check. It accepts package names supplied by the caller; it does **not** compute
reverse dependencies itself. Its `--skip-assemble` package check relies on assembled artifacts being
present, so a clean checkout must establish the required assembly first. Distinct feature sets can
compile distinct Cargo units; they are not necessarily six full cold rebuilds, nor are they free.

The default stable suite first assembles published packages and then runs repository guards,
workspace all-target/all-feature check, Clippy, rustdoc, docs checks, SDK configurations, a Wasm
check, and workspace tests. By default the workspace test invocation passes `--test-threads=1`;
`FLEKTOR_TEST_THREADS` can change that. That flag limits threads inside each test executable, not
Cargo's compilation parallelism. It may protect shared external resources, so increasing it requires
an isolation audit.

[`AGENTS.md`](../../AGENTS.md) and the developer guidance currently require the complete
`./scripts/check.sh` before finishing Rust work, plus specialized suites for relevant compatibility
changes. An LLM following that rule may repeat expensive global evidence across small tasks. The
recommendation to move more validation to CI is a **policy proposal**, not permission to skip the
current rule. Merely telling agents to run fewer checks would contradict the repository instructions.

### 2. Central edges and feature compositions broaden the work

The root manifest is a virtual workspace and does not set `default-members`. Thus an unqualified
root `cargo check` selects all workspace members; explicit `-p` is important. `--workspace` always
selects all members regardless of a future `default-members` setting
([Cargo documentation](https://doc.rust-lang.org/cargo/commands/cargo-check.html)). This does not
mean Cargo recompiles every member after every edit: freshness, feature resolution, targets,
profiles, and actual dependency edges determine reuse.

The SDK defaults to `graph`, which selects `full`, `host`, `protocol`, `egress`, `plugin-manager`,
`remote-url`, `schedules-tz`, and `yaml`. Its manifest also contains heavyweight optional
integrations. `--all-features` is useful coverage but is a poor proxy for most edits. Features are
unified for the relevant Cargo resolution context, so selecting several packages together can
activate more than an individual package would. Inspect actual features with `cargo tree -e features`
and the build timing report before drawing conclusions.

The [Host build script](../../hosting/build.rs) handles generated ABI data and, for protocol and
plugin-host configurations, checks `protoc` and builds protocol sources. The assembly step creates
standalone published crates from owner packages; testing only a private package cannot prove that
the assembled facade or its generated contracts still work. Conversely, rebuilding the assembled
SDK for every private implementation edit can be deferred to an appropriate integration tier if a
sound change classification and CI gate exist.

### 3. Checking, generating code, linking, and running tests are different costs

`cargo check` mainly supplies metadata and avoids final code generation. `cargo test` also generates
and links test binaries and runs them. `cargo clippy`, different feature combinations, cross-target
builds, and release profiles may produce additional units. Cargo can reuse artifacts where its
fingerprints match; do not add the elapsed time of each command and call it a clean rebuild cost.

Cargo compiles each integration test target as a separate executable. It recommends considering
grouping many integration tests into modules of one target when compilation or execution overhead
is material ([Cargo targets](https://doc.rust-lang.org/cargo/reference/cargo-targets.html)). The SDK
and PostgreSQL counts make them candidates for measurement, not automatic candidates for merging.
Some tests have distinct required features, isolation, fixtures, or platform requirements. A single
large test binary can increase memory and relink cost and remove useful failure isolation.

The workspace has a size-optimized `release-size` profile and a release profile with thin LTO and
one codegen unit. These serve release goals; using them for ordinary edit/test loops would be a poor
default. The stable Wasm step explicitly checks the release-size configuration and exists for a
reason. Profile tuning must not silently change release behavior or benchmark validity.

## Recommended development workflow

This is a proposed policy and tooling design, not the policy currently in force.

| Stage | Trigger and evidence | Intended feedback |
| --- | --- | --- |
| Edit | Resolve the owner; run `fast` or an equivalent explicit package/target/feature `cargo check`; add the smallest relevant test when behavior changes. | Rapid syntax, type, and local behavior feedback. |
| Change | Run owner tests and relevant consumer/contract tests; classify changed paths and execute selected guards once. Escalate unknown cases. | Meaningful evidence for the actual change without repeating unrelated lanes. |
| Integration | Required CI for the exact revision runs the affected reverse closure, feature and compatibility lanes appropriate to the change. | Cross-package assurance, with clear failure ownership. |
| Full and release | Scheduled and pre-merge/release gates run the complete matrix, including special platforms and compatibility checks as applicable. | Detection beyond the conservative selector and release evidence. |

For LLM work, require the final report to identify the revision and dirty-state assumptions, changed
paths, selected commands, pass/fail/blocked status, and the CI run that supplies deferred evidence.
Report a task as locally checked and CI pending until that run is green; never claim complete
validation based on a queued, stale, or skipped run. The team must choose which checks are mandatory
on every merge, not merely rely on a nightly run that may fail after a merge.

A practical classifier should map paths to owners and risk classes: private implementation,
cross-crate API, serialized/persisted state, scheduler/replay, security/FFI, SDK or generated
artifacts, documentation, scripts, and global manifests. Start with the existing selector and its
tests; require a reasoned full-suite fallback for unmapped paths, uncertain feature effects,
build-system changes, and changed selector logic. Preserve explicit cross-language, platform,
security, public API, and compatibility lanes. Do not use only Rust import reachability to infer
coverage of generated files, `include!`, build scripts, fixtures, environment, or external consumers.

The existing selector treats Cargo manifests at the root, lockfile, toolchain, scripts, contracts,
and workflow paths as global; docs are handled separately. A root manifest edit may legitimately
affect every package. CI currently selects reverse dependents and uses one `static` matrix entry for
affected changes; the full path uses separate `static`, `tests`, and `package` jobs. Any refinement
should retain failure-closed behavior, first cover the Host API source-sharing relationship described
above, and test selector output against known scenarios and deliberate failures before trusting it.

Examples for an ordinary implementation edit, after identifying the correct package and features:

```sh
./scripts/check.sh fast flektor-runtime
cargo test -p flektor-runtime --lib --locked test_name_fragment
# Domain and ports source tests are owned by flektor-host-api in this checkout:
cargo test -p flektor-host-api --lib --locked test_name_fragment
# For an integration target, select the actual target name from cargo metadata first:
cargo test -p flektor-sdk --test public_surface --locked
```

These are examples of focused feedback, not substitutes for currently required completion checks.
A name filter is applied by the test harness and can match zero tests; inspect the output. Selecting
`--lib` or `--test` reduces targets compiled, whereas only supplying a test-name filter can still
compile other selected targets. Choose features matching the changed path and run relevant
integration tests with their actual service requirements.

### Component-oriented loops within the monorepository

One Git repository does not require every task to compile or test every member. Give each area an
explicit owner, a first-feedback command, and a defined integration boundary. The following table
is a proposed routing guide, not a complete executable selector. Exact tests, features, consumers,
and services depend on the changed behavior; contract and global changes require broader checks.

| Changed area | First local feedback | Integration evidence when relevant |
| --- | --- | --- |
| Domain and Host contracts | Check and test the actual compiling owner, `flektor-host-api`; include focused tests for the changed invariant. | Domain and ports consumers, runtime behavior, SDK assembly, serialization and contract fixtures. |
| Runtime | Check `flektor-runtime` and run the focused owner test with the required features. | Persistence, replay, scheduling, fencing, cancellation and affected public or cross-layer scenarios. |
| One connector | Check its contract and provider packages and run the relevant local tests. | Plugin SDK and Host compatibility, connector inventory and provider scenarios. |
| TypeScript SDK | Typecheck and test the affected package and its selected generated inputs. | Contract fixtures, Wasm, native Host and cross-language conformance when applicable. |
| Documentation | Run documentation language and link checks. | Execute examples or generation checks if the changed material or its owner requires them. |
| Public contracts or generated output | Identify the canonical input and run the appropriate generator and focused contract checks. | Affected SDKs, consumers, API baselines and compatibility matrices. |

The aim is to minimize iteration latency, not to infer safety from the directory name alone. A
source edit can change an externally visible behavior, and a document edit can affect generated
examples. The work remains subject to the current repository-wide completion rules until a policy
change and its CI gates are actually adopted.

To make this usable by an LLM, a future local planner could show a result like this:

```text
Changed path: engine/domain/src/...
Compiling owner: flektor-host-api (shared source via #[path])
Other affected packages: resolved consumers and their applicable features
First feedback: owner check and the matching focused test
Further evidence: contract and consumer tests for the changed behavior
Reason: the source is compiled into Host API and consumed across package boundaries
```

The example illustrates desired output; it is not output from the current selector. The planner
must distinguish changed source owners from compiling owners, report why it selected each test,
identify unknown paths, and include `#[path]`, `include!`, generated inputs, build scripts, and
contract fixtures. Add explicit tests for domain and ports source changes and seed a failing Host
API test to demonstrate that the intended lane detects it. A graph of declared Cargo dependencies
alone cannot establish that coverage.

Use a small number of named development command sets corresponding to frequent tasks: domain,
runtime, one connector, protocol, or the SDK product profile. Their names and commands must be
derived from actual feature and target requirements rather than new public feature defaults.
Repeatedly changing features, profiles, flags, or targets can create distinct build units and more
retained artifacts. Measure the reuse and accuracy of each command set before standardizing it.
The published SDK's default features remain a separate compatibility decision.

### Focused guidance for people and agents

Each component can expose a short, maintained entry point describing its responsibility, source and
test owners, key dependencies, sensitive invariants, iteration commands, integration checks, and
related contracts. Reuse the existing architecture guide and nearest README rather than copying a
large global guide into every component. A planner can point an agent to the relevant entries and
explain when a cross-component task needs more context.

The agent should record the chosen package, target and features; verify that a test-name filter
matched tests; and distinguish a successful `check` from a successful build or test. In this
checkout, `cargo test -p flektor-domain --lib --locked` completed with zero tests: it must not be
reported as domain test coverage. Uncertainty about ownership, changed generated artifacts, or a
sensitive contract should expand the review and required checks rather than silently narrow them.

### Coordinating concurrent agents and builds

A future build coordinator could queue compatible checks, avoid launching identical work twice,
and let agents reuse a warm target where doing so is safe. It should show which job is running,
which jobs are waiting for Cargo's lock, and the outcome for each requester. A documentation-only
task need not queue a Rust build. Independently editable worktrees or isolated targets can still be
appropriate when parallelism, isolation, or incompatible configuration outweighs duplication.

Do not reuse a prior pass merely because its command text matches. Evidence must be tied to the
exact source and generated-input state, including relevant uncommitted and untracked files, toolchain,
target, profile, features, flags, test selection, and configuration. Service-backed or externally
stateful tests may also depend on fixtures, services, credentials, and timing; rerun them unless
their reproducibility and input identity are established. A running build must see a stable source
snapshot: prevent concurrent mutations of the same source or generated output, or use appropriate
isolation. Cache hits are compilation reuse, not proof that tests were executed.

Sharing a target can reduce duplicate artifacts but cause lock contention, while separate targets
can improve isolation at the cost of disk and cold builds. Measure both wall time and retained and
peak bytes for realistic workloads. Coordinate cleanup with every process using a target, and keep
evidence and user-owned output outside automatically disposable scratch space.

## Options and tradeoffs

### High priority: improve selection and avoid redundant runs

1. **Formalize a local/CI validation contract.** Put a concise risk-to-command matrix in the agent
   and contributor instructions, including when full local validation is required, who owns deferred
   checks, and exact-revision reporting. Benefit: fewer repeated full suites and better LLM autonomy.
   Cost: policy, CI and branch-protection work; risk: a selector gap hides a regression. Keep
   high-risk changes conservative and require full integration evidence before release.
2. **Add an explainable local change planner.** Reuse and test `ci_affected.py` to display changed
   owners, reverse closure, features, special checks, reasons, and fallback. Support staged,
   unstaged, untracked, renamed, and mixed changes deliberately; the existing CLI compares two Git
   revisions and is not itself a complete worktree planner. Benefit: agents need less repository
   exploration and avoid guessing commands. Cost: maintenance and classification tests. An
   explanation is advisory until the policy and tests authorize its use.
3. **Deduplicate gates by evidence, not names.** Measure whether selected `check` and Clippy calls
   perform redundant work, then test whether removing or moving a check retains target, feature,
   diagnostics, and failure coverage. Compare product and all-feature builds independently: Cargo
   feature unification means an all-feature success does not establish that a smaller supported
   profile compiles. Keep generated and assembled SDK evidence where it matters.
4. **Make assembled artifacts explicit.** Have an affected workflow generate or validate freshness
   of its assembly before a `--skip-assemble` consumer uses it. For a clean checkout, compare the
   cost of assembling once with caching based on all true inputs. Stale output must never count as
   validation. The existing stable suite assembles first, while `affected` calls the package check
   with `--skip-assemble`.

### High priority: retain and share appropriate build artifacts

Cargo's `target` directory stores final and intermediate artifacts and incremental state
([Cargo build cache](https://doc.rust-lang.org/cargo/reference/build-cache.html)). Avoid routine
`cargo clean`, switching toolchains, flags, profiles, targets, feature combinations, or target
directories without a reason. Keep a stable checkout and warm cache for the common profile. Separate
target directories for unrelated concurrent agents avoid lock contention but duplicate compilation
and disk; a shared target can reuse artifacts but concurrent Cargo processes may wait on locks.
Measure the tradeoff and never let parallel agents mutate the same source or generated outputs.

CI already caches the registry and `target`, partitioned by stable part and keyed by OS, toolchain,
manifest/config inputs, and commit with a same-input restore prefix. Measure restore/upload time,
size, hit rate, eviction, cache trust, and wall time before increasing its size. The
`contracts.yml` workflow contains an explicit `cargo clean`; first establish why and what isolation
it guarantees before changing it. Cache keys for custom artifacts must include the compiler, target,
profile, features, flags, relevant source and generator inputs. Do not treat a cache hit as test
evidence. Never share writable caches across untrusted jobs without a security design.

**sccache** is worth a controlled local and CI experiment, especially across clean worktrees or
runners, but is not a universal replacement for Cargo incremental compilation. Its documented Rust
limitations include uncached linker-invoking crates, incremental crates, and many metadata-only
invocations; path normalization and environment affect hits. Explicit `CARGO_INCREMENTAL=1`
requires the documented allowance or sccache errors. Measure local iterative edits against the
existing incremental baseline and compare cold CI, restored cache, transfer time, and hit/miss
statistics before adopting it ([sccache Rust documentation](https://github.com/mozilla/sccache/blob/main/docs/Rust.md)).

## Controlling disk growth during long agent sessions

The read-only Phase 1 inventory and Windows junction evidence are recorded in the [DEV-05 Windows
measurement session](measurements/2026-11-16-dev-05-windows.md).

### The problem is accumulated artifacts, not RAM

Repeated builds can retain many combinations of compilation units, dependencies, compiler versions,
profiles, target triples, feature sets, flags, tests, generated packages, and incremental state.
They can coexist even when the source checkout itself is small. Multiple worktrees, container
volumes, or per-agent target directories can multiply the footprint further. Different paths are
not necessarily shared just because they refer to the same Git repository. A one-terabyte outcome
cannot be attributed to one cause without a filesystem inventory; `target` is a priority to inspect,
not proof that it was responsible for another machine's usage.

At the snapshot for this review, a read-only walk of the current `target` found 13,054 files and
6.602 GiB of logical file sizes, with no reported traversal errors. The volume had about 63.6 GiB
free at that instant, but that does not identify what used the remaining space. The walk did not
follow symbolic links; logical file sizes can differ from allocated blocks and may double-count hard
links. These measurements are a point-in-time example, not a promised upper bound:

| Path | Logical size | Interpretation |
| --- | ---: | --- |
| `target/compilation-analysis` | 5.456 GiB | Separate target directory created for the previous measurements. |
| `target/compilation-analysis/debug/incremental` | 3.427 GiB | Incremental state within the preceding 5.456 GiB, not an additional amount. |
| `target/compilation-analysis/debug/deps` | 1.721 GiB | Dependency and other compiled artifacts within the same directory. |
| `target/debug` | 1.145 GiB | Separate ordinary workspace target artifacts; provenance was not established. |

`cargo clean --target-dir target/compilation-analysis --dry-run` independently reported approximately
5.5 GiB and explicitly deleted nothing. The results demonstrate the cost of a separate experimental
target directory after a relatively small set of commands. They do not establish how much a full
workspace, release build, another worktree, or sustained use would consume.

### Inventory before deciding what to remove

Treat each category according to ownership and regeneration cost:

| Category | Where to inspect | Retention consideration |
| --- | --- | --- |
| Workspace build products | Each workspace's `target/`, including `debug`, release and cross-target subdirectories; explicit `CARGO_TARGET_DIR` paths | Usually regenerable, but warm state may save substantial compile time; a target directory can also contain valuable reports or generated packages. |
| Multiple checkouts | `git worktree list --porcelain` in each relevant repository, then inspect each worktree's actual configured target directory | Worktrees can contain uncommitted or ignored user data; a worktree is not disposable merely because it looks old. |
| Specialized Flektor output | `target/assembled`, `target/coverage`, `target/mutants`, `target/native-host-build`, release and diagnostic output | These are not necessarily Cargo-only artifacts; some are evidence or deliverables. Identify provenance and retention requirements. |
| Out-of-tree project build output | Configured `CARGO_TARGET_DIR`, temporary quickstart directory, containers, build volumes and independent fixture targets | A workspace-only disk scan misses them. `quickstarts/verifier.py` defaults its workdir outside the repository. |
| Cargo's global home | `%USERPROFILE%\.cargo` on Windows by default, or the actual `CARGO_HOME` | Registry downloads, Git checkouts, installed executables, and configuration are shared by projects. `cargo clean` does not clean this home. |
| Compiler and language tools | Actual rustup home, installed toolchains/targets, optional sccache, Bun/npm caches, Docker images/volumes | Shared across projects. Removing them can cause downloads, break offline work, or destroy data; do not bulk-delete them. |
| LLM-generated evidence | Logs, timing reports, temporary copies, test captures, crash/fuzz artifacts and user-requested outputs | Some files are irreplaceable evidence or user deliverables even if ignored by Git. Retain deliberately rather than assuming all are cache. |

The checked-in tooling has several distinct output paths. For example,
[`scripts/check.sh`](../../scripts/check.sh) explicitly
sets its child Cargo target to the repository `target`, and
[`check_fuzz_module_visibility.py`](../../scripts/internal/check_fuzz_module_visibility.py) passes
that path directly. Consequently, setting `CARGO_TARGET_DIR` for an outer process does **not**
guarantee every nested tool writes to the selected directory. The assembler and other tools also
use paths under `target` for outputs beyond Cargo compilation. Audit the actual child commands and
outputs before treating a directory as complete or isolated.

For a quick Windows inventory from the repository root, the following is **read-only** and prints
logical file sizes per immediate child of `target`. It skips symlink traversal and reports access
errors; hard links can still be counted more than once. It does not measure other worktrees, global
caches, temporary directories, or actual allocated disk blocks.

```powershell
@'
import os
from pathlib import Path
from collections import defaultdict

root = Path("target")
sizes = defaultdict(int)
errors = []
for path, dirs, files in os.walk(root, followlinks=False, onerror=lambda e: errors.append(str(e))):
    relative = Path(path).relative_to(root)
    group = relative.parts[0] if relative.parts else "(root files)"
    for name in files:
        try:
            entry = Path(path) / name
            if not entry.is_symlink():
                sizes[group] += entry.stat().st_size
        except OSError as error:
            errors.append(str(error))
for name, size in sorted(sizes.items(), key=lambda item: item[1], reverse=True):
    print(f"{size / 1024**3:8.2f} GiB  {name}")
print(f"Traversal errors: {len(errors)}")
'@ | python -
```

For deeper diagnosis, group the largest `debug/incremental`, `debug/deps`, `debug/build`, release,
cross-target, coverage, and generated-output trees separately, avoiding double counting parents and
children. Record total free disk space as well as project usage; an agent's own budget can be below
its threshold while another application fills the drive. For physical accounting on systems using
compression, sparse files, hard links, or filesystem snapshots, use the platform's allocated-space
tools and explain their semantics.

### Proposed prevention and retention policy

1. **Assign explicit, stable roles to directories.** Keep one warm, persistent development target
   per actively used checkout or controlled set of compatible jobs. Use separately named,
   time-bounded directories for benchmarks, toolchain experiments, and jobs that really require
   isolation. Do not create a new `CARGO_TARGET_DIR` per LLM prompt. Record the absolute path, owner,
   purpose, checkout, creation time, last successful use, and whether outputs must be retained.
   Sharing a target across trusted concurrent worktrees can reduce duplication but introduces Cargo
   locks, differing absolute paths and cache misses; validate correctness and contention first.
2. **Set a real budget and free-space reserve.** As a starting proposal, choose an owner-approved
   project budget and a minimum free-space reserve appropriate to the disk and expected largest
   build. Alert at 70% and 85% of the project budget; at 100%, or when the free reserve would be
   breached, stop launching new expensive builds and present an inventory and cleanup candidates.
   These percentages are policy examples, not measured Flektor limits. A software alert is not a
   hard cap: use an appropriate filesystem quota or limited dedicated volume if an enforced maximum
   is required, and expect builds to fail cleanly when it is reached. Leave headroom for temporary
   peak usage and size the cap from measured builds.
3. **Expire only clearly owned scratch data.** A future cleanup tool can maintain a registry of
   explicitly disposable experiment directories and suggest the least recently *successfully used*
   completed runs when above budget. An example policy is 7 days for finished experiments and 30
   days for retained diagnostic reports, with user-configurable limits. Protect the active target,
   running jobs, failed-run evidence, requested artifacts, uncommitted work, and unknown directories.
   Directory modification time alone is not a reliable use or ownership signal. On cancellation or
   crashes, do not infer that output is disposable merely because the owning process vanished.
4. **Preview and coordinate deletion.** Show resolved absolute paths, ownership, current size,
   estimated reclaimed bytes and rebuild consequences first. Before a future automated cleanup,
   check that the path remains within an explicitly designated scratch root and does not escape via
   symlinks or junctions; coordinate with all builds using that target, not just the current agent.
   Recheck just before deletion to reduce races. Unknown or user-owned paths require an explicit
   decision. Never delete an active shared target or rely on Git's ignored status as ownership proof.
   Log the cleanup outcome and retain references to evidence that was intentionally removed.
5. **Use narrower cleanup where appropriate.** Cargo supports `--dry-run`, `--package`, `--profile`,
   `--release`, `--doc`, `--target`, and `--target-dir`
   ([Cargo clean](https://doc.rust-lang.org/cargo/commands/cargo-clean.html)). Preview the exact
   command and selected directory first. A package-only clean might reclaim much less than expected
   because dependencies and other artifacts remain; it still forces rebuilding its own artifacts.
   An unqualified `cargo clean` removes the **entire target directory**, potentially including
   nested experiments, assembled SDKs, reports and other user outputs. It is not a safe automatic
   end-of-task action. None of these cleanup operations was performed for this analysis.
6. **Retain evidence outside disposable build caches.** Copy requested benchmarks, release outputs,
   failure logs and timing summaries to an explicitly retained location, with a manifest and expiry
   policy. Make cache cleanup and evidence retention independently configurable. Do not copy large
   files blindly or discard sensitive material without following its owning policy.

A project-wide daily or per-session report should show current project bytes, free disk, growth
since the last snapshot, top directories, and any processes using the selected target. Measuring on
every edit can itself be expensive for large trees; use bounded periodic scans and record failures.
The LLM's completion report should state which target directories it created, their final approximate
size, whether they are safe scratch by explicit ownership, and what was retained. A coordinator can
reclaim approved scratch after all consumers finish instead of making each agent clean independently.

### Cache options and their tradeoffs

- **Incremental compilation:** keeping it can make repeated edits faster but uses disk, as the
  3.427 GiB measured above illustrates. Compare normal incremental mode against
  `CARGO_INCREMENTAL=0` for a representative edit sequence in separate controlled targets. Measure
  both peak and retained space, compile latency and CPU. Turning it off can reduce incremental
  state and make edits slower; it does not cap dependency artifacts or guarantee a smaller total.
- **Debug symbols:** compare `CARGO_PROFILE_DEV_DEBUG=1` or `0` and matching test profile overrides
  in a controlled target. Less debug information may reduce artifacts and link work but degrades
  debugging and backtraces; results are platform-dependent. Changing settings creates different
  artifacts and can temporarily increase total disk. Preserve full-debug and release workflows
  when needed, and avoid inconsistent flags between agents.
- **Bounded compiler cache:** if sccache proves useful, its local cache has a documented size limit
  configurable with `SCCACHE_CACHE_SIZE`; it is separate from Cargo's `target` and cannot cap the
  entire project footprint ([sccache local cache](https://github.com/mozilla/sccache/blob/main/docs/Local.md)).
  Measure total target plus cache bytes and hit rate. Account for the incremental-compilation and
  linker limitations described above and coordinate the local cache server.
- **Cargo global cache:** Cargo's automatic cleanup tracks global registry and Git cache entries,
  not workspace build artifacts. It is age-based, not a project disk quota, and is disabled for
  offline or frozen commands ([Cargo cache configuration](https://doc.rust-lang.org/cargo/reference/config.html#cache)).
  Changing its cleanup frequency does not cap `target`; deleting Cargo home also affects installed
  tools, other projects and offline operation. Do not propose it as the first response.
- **Remote or shared builds:** ephemeral CI workers or a bounded remote cache can shift local disk
  use and offer reuse, at the cost of network transfer, cache service storage, trust boundaries,
  possible charges and setup. Apply retention and quotas remotely too; otherwise the growth is
  merely moved. Keep release artifacts and security evidence under separate retention rules.
- **Containers and worktrees:** cap the number of active environments, inventory stopped containers
  and associated volumes, and retain any data the user owns. Avoid broad prune commands as an agent
  default: a stopped container or volume may contain irreplaceable databases or unrelated work.

The safest first implementation is observation and attribution, then an opt-in cleanup preview for
owned scratch directories, followed only after validation by coordinated budget enforcement. Measure
both **bytes retained** and **time to resume work** so that saving disk does not simply turn every
LLM edit into a cold build.

## Additional build and test options

### Medium priority: shorten test build and execution

- **Choose targets precisely.** Use `--lib`, `--test NAME`, or `--bin NAME` as appropriate. Isolate
  tests for database, network, or process fixtures from simple deterministic unit tests without
  losing cross-layer coverage. Check whether heavy dev-dependencies are activated by test targets.
- **Profile the SDK and PostgreSQL integration binaries.** Consider grouping compatible tests into
  a smaller number of targets, preserving feature gates, isolation, and discoverable test names.
  Measure clean build, one-test edit, binary size, link time, memory, and execution time. Keep tests
  requiring independent processes or configurations separate.
- **Audit parallelism.** Try higher `FLEKTOR_TEST_THREADS` only after reviewing shared ports,
  databases, environment variables, containers, and process-wide state. Run repeated tests to detect
  races. `cargo-nextest` can schedule tests across binaries, but changes execution and isolation
  assumptions; it does not run doctests, which need their own lane
  ([nextest documentation](https://nexte.st/docs/running/)). Compare full suite coverage and failure
  behavior, not just the fastest run.
- **Experiment with debug information and linkers.** For local dev/test profiles, compare default
  settings with reduced debug info and a platform-compatible faster linker. On Windows validate
  MSVC compatibility, native dependencies, stack traces, debugger usefulness, disk and RAM. On
  Linux/macOS choose supported tools separately. Flags change fingerprints and may cause an initial
  rebuild; do not impose one platform's flags globally. Keep assertions, overflow behavior, release
  profiles, and required debuggability unless explicitly reviewed.
- **Tune concurrency from evidence.** Compare a few Cargo job counts under realistic RAM pressure;
  more jobs can increase swapping or linker contention. Distinguish compiler jobs, test threads,
  test processes, and concurrent agent builds. Avoid claiming 16 logical processors imply 16 safe
  parallel tests.

### Medium priority: reduce compilation reach through ownership

Use timing reports and dependency graphs to find central crates that are both expensive and
frequently edited. Stable contract extraction, separating high-churn implementations from
low-churn interfaces, or isolating costly provider dependencies may reduce rebuild fan-out. For
Flektor, prioritize investigation of `flektor-host-api`: the local timing reports identified repeated
large units, and it directly incorporates domain and port source. Inspect `flektor-plugin-sdk` and
`flektor-ports` as potential fan-out points; the manifest reach table alone does not establish that
they are slow. Check SDK assembly, hidden bridges, generated inventory, and feature wiring in each
proposal. The Host API source-sharing relationship is an intentional current ownership mechanism;
changing it needs a compatibility and assembly design, not a mechanical split.

More crates are not automatically faster: they add metadata, dependency edges, management and
serialization overhead, and can lengthen a critical path. Avoid splitting cohesive code merely to
reduce line count. Do not add dynamic dispatch, processes, `Arc`, or allocation solely for compile
time without accounting for runtime and operational costs. Any crate-boundary, persistence,
workflow or SDK composition change must respect the architecture and contract review requirements.

The existing profile separation can also be improved without changing published defaults: give
developers named, minimal *commands* for real tasks, identify unnecessary enabled features or
dev-dependencies, and measure `cargo tree -e features -p <package>` for each. Changing the SDK's
default features is a public compatibility decision with consumer impact; `--no-default-features`
is only valid when the resulting configuration actually exercises the edited behavior. A lighter
published profile is an optional product redesign, not the first fix for agent iteration.

### Lower priority or conditional options

- **Persistent dev service or subprocess boundary:** a long-running Host can let TypeScript and
  workflow authors iterate without rebuilding Rust for every request. Rebuild/restart is still
  necessary for changed Rust, and protocol/version synchronization, state, correctness, and
  cleanup become operational concerns. Use existing Host composition first.
- **Remote builders or larger hardware:** potentially useful for expensive CI or cold builds, but
  queue time, cache transfer, cost, reproducibility, and confidentiality matter. Establish whether
  the bottleneck is CPU, RAM, disk, linking, or serial dependencies first.
- **Alternate build system or multiple workspaces:** Bazel/Buck-style remote caching or partitioned
  workspaces add substantial configuration and may duplicate Cargo feature, generated code, SDK
  assembly, and release semantics. Evaluate only if measured incremental bottlenecks remain after
  simpler changes. Do not promise speedups from a new build system alone.
- **Rewrite in a faster-compiling language:** a very large migration affecting determinism, FFI,
  runtimes, SDKs, plugin verification, and compatibility. A language prototype may be useful for a
  future isolated component; there is no measured basis here for replacing the Rust core.

## Measurement plan

Measure on the actual developer machine and a representative CI runner with the pinned toolchain.
Record commit, dirty state, OS/target, CPU, available RAM, storage, power mode, antivirus or indexing
conditions, Cargo/rustc versions, features, flags, job count, and whether builds overlap. Report
median and range for at least three comparable warm runs; cold runs are expensive, so repeat as
resources allow. Capture failures and the exact command, and distinguish wall time, CPU, peak memory,
disk, and time to first useful result.

Use a fresh, dedicated `CARGO_TARGET_DIR` for a cold build; this does not make the registry or OS
page cache cold. Never delete the user's existing `target` or registry cache to measure. Reuse the
same dedicated directory for warm/no-change and incremental trials. Do not modify the primary
checkout merely to simulate edits: use an isolated disposable copy or worktree, preserve the same
revision and dependencies, and make one controlled reversible edit per trial. A comment-only edit,
private function body edit, public interface edit, test edit, and manifest/feature edit exercise
different invalidation paths. Confirm actual commands and produced test counts in each run.

Minimum scenarios:

| Scenario | Suggested command or observation | Purpose |
| --- | --- | --- |
| Owner check | `cargo check -p flektor-runtime --lib --locked --timings` | Clean, warm, and private-body edit feedback. |
| Central change | Repeat owner and relevant consumer checks after a controlled contract edit | Measure actual fan-out, not the manifest upper bound. |
| Leaf change | Owner check and focused test for one connector provider | Compare against the central path. |
| SDK profile | `cargo check -p flektor-sdk --locked --timings`, then selected/no-default/all features in separately recorded runs | Identify feature cost and reuse; do not assume equivalence. |
| Test build | `cargo test -p flektor-sdk --test public_surface --no-run --locked --timings` | Separate test compilation/linking from execution. |
| Test run | Repeat the same target without `--no-run` on a warm build | Estimate execution and harness overhead. |
| Change and full | Time `./scripts/check.sh affected ...` and `./scripts/check.sh` independently with valid prerequisites | Attribute time to guards, Cargo work, and actual tests. |
| CI | Capture queue, setup, cache restore/upload, compile, test, and critical-path wall time | Optimize developer-visible time rather than only CPU minutes. |

Cargo's `--timings` report identifies compilation units, features, concurrency, build scripts,
critical-path dependencies, and some code-generation time; it is generated in the chosen target
directory ([Cargo timings](https://doc.rust-lang.org/cargo/reference/timings.html)). Existing
`FLEKTOR_TIMINGS_FILE` records script steps with whole-second resolution; preserve distinct files
per run because each top-level `check.sh` invocation resets its selected file. Record prerequisites
such as `protoc`, native libraries, network/service access, and platform-specific tests. Avoid
interpreting a skipped or failed run as a speed improvement.

For each proposed optimization, establish an unchanged baseline, change one variable, run the same
scenarios and compare p50/range, resource usage, coverage, and regressions. Suggested initial targets
are **experiment goals**, not predictions: cut median warm owner feedback by half, keep the local
change tier under five minutes for common leaf changes, and prevent a small change from requiring a
full local matrix. Set final budgets only after baseline measurements and team agreement. Verify
that fast checks detect seeded compile errors and selected tests detect representative regressions;
run periodic full-suite comparisons to test selector recall.

## Proposed rollout and decision points

1. **Baseline and selector correctness:** reproduce the measured Host API costs on the usual
   developer machine and CI, record real edits and cache/queue data, and investigate the failed
   assembly. Cover the domain/ports source-sharing gap in selection tests. Inventory why the
   single-thread default and clean operations exist.
2. **Low-risk pilot:** document component owners and exact commands, preserve warm caches, and pilot
   a single explainable change planner. Compare with current local/full CI evidence on representative
   changes, including deliberately seeded failures and unknown paths. Do not weaken mandatory checks
   yet.
3. **Policy decision:** if recall and required branch protection are demonstrated, revise agent and
   contributor guidance to separate local and exact-revision CI obligations; define fallback when
   CI, credentials, or required runners are unavailable. Ensure merge and release gates still cover
   compatibility and security-sensitive changes.
4. **Measured build/test improvements:** test linker/debug settings, test target grouping,
   parallelism, coordinated builds, bounded storage, and sccache independently. Retain only
   improvements that help realistic warm edits or CI critical path without unacceptable disk,
   memory, correctness, or debugging regressions.
5. **Architecture only if warranted:** use critical-path data to select a specific expensive and
   high-churn boundary. Produce an API/assembly/feature compatibility plan and runtime benchmark
   before splitting it. Re-measure after each change.

This review proposes no code or configuration change. Its primary recommendation is to measure and
redesign the feedback and validation workflow first, then use measured compilation data to decide
whether structural changes are worth their long-term cost.
