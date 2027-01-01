# Repository scripts

## Owns

Supported developer commands, repository validation tools, generators, and their automated
coverage.

## Depends on

The workspace manifests, generated-file sources, and the locally installed tools listed in
[`internal/env-requirements.json`](internal/env-requirements.json).

## Does not own

Application behavior, crate architecture, or project feature requirements; those belong to the
workspace and its architecture and feature documentation.

The supported developer entry points are `check.sh`, `sync_generated.sh` and `contribute.sh`.
Implementation helpers live in `internal/`; automated coverage lives in `tests/`. Run commands
from the repository root.

| Directory | Contents |
| --- | --- |
| `config/` | Change classes, coverage, disk inventory and budget, mutation, size, and sleep policy inputs |
| `conformance/` | Migration fixtures and external consumer checks |
| `fixtures/` | Inputs used by repository checks |
| `internal/` | Shared implementation helpers and policy inventories |
| `release/` | Native Host packaging |
| `schemas/` | Repository configuration schemas |
| `tests/` | Repository tooling tests and test fixtures |
| `toolchain/` | Installation helpers for development and CI tools |

Python is the preferred language for repository automation and shared logic. Shell entry points
orchestrate command-line tools and preserve their existing invocation interfaces. The Rust SDK and
its five owner packages are ordinary Cargo packages; release and quickstart tooling packages them
directly from the workspace.

### Autonomous contributions

Use Bash, Git and Python 3 in the same environment, with a configured Git identity and an
authenticated origin. GitHub CLI is needed only for PRs and monitoring. Use the repository root
and a separate clean worktree per task. Review [the branch, sign-off and authorship rules](../CONTRIBUTING.md) first.
The owner delegates sign-off for authorized work in [AGENTS.md](../AGENTS.md#autonomous-contributions).
`-s` records a DCO declaration. Cryptographic signing follows your normal Git configuration.

```sh
./scripts/contribute.sh start fix/imp-02-postgres-evidence
./scripts/contribute.sh status
# Implement the assigned change, inspect the diff and run focused tests.
./scripts/contribute.sh check
./scripts/contribute.sh submit "fix(testing): require requested PostgreSQL services" affected flektor-host -- hosting/tests/postgres/postgres_terminal_wakeups.rs
# Prepare an editable draft, review it, then open the PR once.
./scripts/contribute.sh pr
./scripts/contribute.sh pr .git/flektor-pr-draft.md
./scripts/contribute.sh monitor
```

- `start` fetches origin and creates a new local `type/slug` branch from origin/main without
  tracking main. A bare task ID is refused with a suggested name. Resume in the same checkout with
  `git switch <branch>`. Local branch metadata records the starting revision. Use a clean worktree
  for each concurrent task.
- To resume unpublished work of an older branch name, such as `codex/imp-02`, rename it with
  `git branch -m codex/imp-02 fix/imp-02-postgres-evidence`. Git moves the recorded base with it.
  For a published branch, the owner decides whether to finish its pull request or replace it. Never
  force-push or rewrite merged history.
- `validate [suite ...]` delegates to check.sh without publishing. `submit "subject" [suite ...] -- file ...`
  validates before committing. Default submission reuses a successful `auto` receipt for the
  same revision, tree, merge base, commands, toolchain and local environment. Explicit suites run
  on each submission. `validate` defaults to the complete stable suite.
  `check` and `submit` without a suite run `check.sh auto`. Submission accepts auto, stable, all,
  affected, docs and scripts. Selection does not remove any
  other required checks. Use exact paths, including deletions and both sides of renames.
  Start with an empty index. Unlisted changes, a changed tree during validation and failed
  checks stop submission. Inspect the index after a failing Git hook.
- `submit` creates one signed-off commit and checks the branch history against the existing
  DCO and commit-message rules before pushing. Review all branch commits. Use
  `./scripts/contribute.sh push` after a network failure to retry the validated tip.
  If origin has diverged, stop and review both histories. Never force a retry.
- `submit` refuses identity overrides and assistant identities before it commits. A commit that a
  hook credits to an assistant is undone and its files are kept. `push` checks the author,
  committer and message of every branch commit.
- `pr` without a file writes a draft from the branch commits, changed paths and a current receipt
  to the Git directory, and publishes nothing.
- `pr <file>` uses the [PR template](../.github/PULL_REQUEST_TEMPLATE.md) you completed and targets main.
  It checks the title and body for assistant credits and requires the active `gh` account to be a
  person. Set `git config flektor.githubAccount <login>` to require one account. These checks match
  known patterns in [contribution_policy.py](internal/contribution_policy.py); review still owns
  consent and origin. `monitor` watches the current PR checks. A successful run leaves the merge to the owner.

### Automatic local checks

`./scripts/check.sh auto [--base <ref>] [--plan | --show | --reuse]` runs
[auto_check.py](internal/auto_check.py). The default runs every selected check. Use `--reuse`
to accept a matching successful receipt with nonzero counts for test commands. The selection is the union of the package closure of
[ci_affected.py](internal/ci_affected.py) and the class commands of
[change-classes.json](config/change-classes.json). Documentation alone runs the documentation
checks. Contracts, public API, generated files, dependencies, toolchain and TypeScript add their
suites. A missing base reports blocked. The receipt is `target/evidence/auto.json`; it goes stale
when the files, the merge base or the revision change, except for the commit of exactly the checked
files. A test command that ran no tests is reported as such. CI prints the same selection with every
command pending in the `Cargo change selection` summary.

### Measure the development loop

`python3 scripts/internal/measure_dev_loop.py --scenario D01 --scenario D02 --scratch <dedicated-dir> --output <session.md>` runs the selected DEV-00 scenarios in a disposable worktree with dedicated Cargo targets, captures logs under the scratch directory, and writes a Markdown session. Use a new scratch directory for the cold D01 run. The tool refuses a dirty measurement worktree or an active `cargo`/`rustc` process; `--allow-busy` records an explicit override. It never deletes an existing target, Cargo registry cache, worktree, or scratch directory. D16 is CI-only and is recorded as pending locally.

### Inventory build output

`python3 scripts/internal/evidence_id.py --preflight` reports source identity, branch, Cargo and
documentation target paths, timing output, worktrees, and available disk space. It does not create
or clean worktrees or prove that other processes and generated outputs are isolated. See the
[concurrent development guide](../docs/development/concurrent-worktrees.md) before parallel work.

`./scripts/check.sh disk` inventories repository, configured, and worktree Cargo targets without following symbolic links or Windows reparse points. It reports logical bytes, files, modification-time ranges, profile subtotals, volume free space, output classes, and fixed-path outputs that bypass `CARGO_TARGET_DIR`; on Windows it reports logical bytes only. Use `--json` for machine-readable output, `--refresh` to bypass the hourly snapshot, and `--time-budget <seconds>` to change the scan limit. `./scripts/check.sh disk --enforce` returns status 3 only when a configured project budget or free-space reserve is breached. Budgets default to `null`, so the guard in stable, affected, and all suites remains silent until an owner configures one. The `disk guard` reads the cached snapshot and current volume free space without scanning.

`./scripts/check.sh disk --clean-preview` lists only registered, expired paths under
`<repo>/target/scratch` and the optional absolute `FLEKTOR_SCRATCH_ROOT`. It records the exact path
and tree fingerprint in `target/.flektor-clean-preview.json` without deleting anything.
`./scripts/check.sh disk --clean-apply --yes` rechecks registry ownership, age, roots, active build
processes, links, and the preview fingerprint before deleting those exact paths; each outcome is
appended to `target/.flektor-scratch.log`. The defaults are 7 days for finished scratch and 30 days
for reports, configured by `scratchFinishedRetentionDays` and `scratchReportRetentionDays` in
`scripts/config/disk-budget.json`. A retained entry, failed run without a prior successful use,
unregistered path, active process, uncertain process inspection, link, or changed tree stays in
place and is reported for human review. Cleanup never runs `cargo clean`.

Tools register and finish their own outputs through `scripts/internal/scratch_registry.py`; use
`register`, `finish --success` or `finish --failure`, and `retain --yes` or `release --yes` only for
paths owned by that tool. The DEV-00 measurement tool registers its dedicated scratch tree. PERF-10
and PERF-11 container runners register each report before writing it. Report paths in
`target/profiling` are not cleanable unless an owner explicitly configures a scratch root that
contains them.

## Validation

`python3 scripts/internal/check_first_release_scope.py --availability-json` derives a per-artifact
view from the checked first-release scope, manifests, and target inventory. `scope` records planned,
deferred, or excluded selection. `availability`, the digest, and the evidence come from the
[publication receipts](../docs/releasing/README.md#publication-receipts); without one they stay
`unknown` and null. `--artifacts <directory>` compares the receipt digests with local archives, and
`--availability-markdown` prints the page that the `references` scope generates.

| Command | Use |
| --- | --- |
| `./scripts/check.sh` | Complete stable workspace validation |
| `./scripts/check.sh fast <package>` | Compile one Rust library during iteration |
| `./scripts/check.sh affected <package>...` | Validate selected packages and reverse dependencies |
| `./scripts/check.sh docs` | Complete documentation checks: language, links, Rust snippets, and doctests |
| `./scripts/check.sh docs-prose [--paths <path>...]` | Partial feedback: global language check and selected links; does not check snippets |
| `./scripts/check.sh docs-snippets` | Partial feedback: Rust documentation snippets and doctests; does not check language or links |
| `./scripts/check.sh scripts` | Run repository-tool tests and policy gates |
| `./scripts/check.sh scripts --policy-only` | Run tooling tests and policy gates without product builds or release-only checks |
| `./scripts/check.sh kernel-suite [isolation] [--wasm]` | Local kernel isolation gate and short suite (about 10 s warm; never in CI or `all`) |
| `./scripts/check.sh perf-gates` | Local allocation-count and slope gate of the B39 lane (about 23 minutes; never in CI or `all`) |
| `./scripts/check.sh tooling-inventory` | Verify the complete internal script inventory |
| `./scripts/check.sh disk` | Inventory Cargo target directories and disk-budget status |
| `./scripts/check.sh evidence` | Print the current source-tree evidence identity as JSON |
| `./scripts/check.sh api` / `semver` | Check exact Rust API snapshots and additive Rust/TypeScript compatibility against the provisional 0.1.3 baseline; SemVer comparison uses the active published tag |
| `./scripts/check.sh published-sdk` | Lint each published Rust SDK profile, check direct minimal versions, and build clean consumers from packaged crates |
| `./scripts/check.sh contracts` / `proto-breaking` | Check schemas, fixtures (including native operator identity digests), bundle, and protobuf compatibility against its versioned baseline |
| `./scripts/check.sh generated` | Check all checked-in generated outputs |
| `./scripts/check.sh dependencies` / `msrv` | Check dependency policy, canonical fingerprints under consumer JSON features, and Rust 1.95 compatibility |
| `./scripts/check.sh security-static [--images]` | Run local security checks; `--images` opts into pinned Trivy Dockerfile and local image scans |
| `./scripts/check.sh env [--for SUITE]` | Check installed local tool versions |

`security-static` writes sanitized JSON under `target/security/` on success and failure. It uses
checksum-pinned actionlint, Gitleaks, and zizmor binaries from
`scripts/toolchain/security-tools.json`; install them with
`python3 scripts/toolchain/install_security_tools.py` and add `target/tools/security` to `PATH`.
The scanner report contains only tool, rule, path, line, and fingerprint metadata. It scans every
tracked file without directory exclusions and the commits in the configured upstream range; a
missing upstream is an explicit failure. Exact secret exceptions require an owner, reason, rule,
path, and expiry in `security/static-exceptions.toml`. The empty initial baseline does not assert
that the repository has no existing findings; the first scan must be reviewed before baselining.

`./scripts/check.sh security-static --images` additionally uses checksum-pinned Trivy 0.77.0 to
scan every tracked maintained Dockerfile and locally built Flektor conformance and benchmark images.
It requires Docker and at least one local image from each category; findings stay report-only, while
missing Docker, images, or a vulnerability database are reported as unavailable and fail the opt-in
scan. Each scan has a 10-minute timeout. The mode does not run in CI. Install its optional tool with
`python3 scripts/toolchain/install_security_tools.py trivy`; check it with
`./scripts/check.sh env --for security-static-images`.
Use `flektor-conformance:local` for a conformance image; benchmark images must use a local repository
name beginning with `flektor-perf`, `flektor-sdk05-perf`, or `flektor-benchmark`. Trivy's image
source is restricted to Docker, so the opt-in scan does not pull images from registries.
Build the conformance image from the repository root with
`docker build --file Dockerfile.conformance --tag flektor-conformance:local .`.

Install the optional push hook with `scripts/install_security_pre_push.sh`. It checks the pushed
commit ranges and action pins. The hook does not replace the full `security-static` run before a
merge or release candidate.

The stable suite runs the workspace tests with `FLEKTOR_TEST_THREADS` (default `1`) and runs
`flektor-contracts` separately with `FLEKTOR_HOST_API_TEST_THREADS` (default `4`). If only the
workspace setting is provided, it also supplies the Host API thread count.
The affected suite runs its tests with `FLEKTOR_TEST_THREADS` (default `1`) as well.

The nightly Rust quality run keeps the workspace coverage report informational and enforces the
85% line floor for the core ring from the same `target/coverage/coverage.json` report. Its scope is
declared in `scripts/config/coverage-core-targets.json`; other components remain informational.
`./scripts/check.sh mutants` runs the focused domain state and application planner pilots with
separate owner builds and reports.

The stable static checks run `cargo-machete` 0.10.1 for unused dependencies. The SDK feature suite
uses `cargo-hack` 0.6.46 to check each declared SDK feature alone against the locked dependency
graph; the workspace resolver keeps development-dependency features out of these library checks.
The manually maintained owner-graph and profile parity checks remain in place. Exact local tool versions
and installation commands are listed by `./scripts/check.sh env`.

`python3 scripts/internal/check_observability.py` validates production metric emissions, alert
references, and runbook anchors against the observability snapshot. It also checks tracing macro
fields and span attribute constructors against the approved trace-attribute catalog; mutation tests
run as part of `./scripts/check.sh scripts`.

Use `./scripts/check.sh --help` for the remaining focused suites. CI uses
`scripts/internal/ci_affected.py` to select a package's reverse-dependency closure. Unknown or
global changes require the full suite.

`python3 scripts/internal/ci_contention.py --repository <owner/name> --days 14 --save target/ci-runs.jsonl`
reports queue, runtime, failures, Cargo cache restores and pull request revision latency from the
Actions API through an authenticated `gh`. It only reads. Pass earlier files with `--snapshot` to
keep runs that were deleted since, or omit `--repository` to report from files alone. Each run attempt
costs at least one API request, so a busy window takes several minutes.

The selector also derives source-sharing edges from cross-package Rust `#[path]` inclusions. A change
to an included tree or file (including its sibling module directory) selects the source owner, the
package compiling it, and their reverse dependents. The JSON `source_shares` field lists matching
prefixes and includers; an unresolved or unmapped target selects the full suite.

`./scripts/check.sh workers` runs the Rust worker-stream and transport tests plus the TypeScript
Graph/Code worker protocol tests. `./scripts/check.sh evidence-manifest` validates only the shape
and file references in the declared GA evidence matrix; it does not run tests or verify CI results.
The MSRV suite also assembles both published Rust packages and runs an external consumer with Rust
1.95.0.

## Service profile integration

Run `./scripts/tests/run_service_profile_e2e.sh` with Bun 1.5.0 and Docker to build the local
optimized service profile, start a temporary TLS Redis fixture, and exercise the managed TypeScript
Host with a local HTTP server and OTLP collector. The script removes its temporary container and
assets. When Docker is unavailable it reports an explicit skip. Set `FLEKTOR_SERVICE_E2E_SKIP_BUILD=1`
only when the current release library and process Host have already been built from the same sources.

## Generated files

Do not hand-edit generated output. Update its source and regenerate the narrowest required scope:

| Scope | Source | Command |
| --- | --- | --- |
| Authoring semantics and diagnostic vocabulary | `contracts/1.0.0/schemas/authoring.schema.json`, Rust authoring code, and `scripts/internal/list_diagnostic_codes.py` | `./scripts/sync_generated.sh --write --only authoring` |
| Runtime and Host schemas | `scripts/schemas/` shape, the Rust runtime configuration registry, and the Host-approved connector ceiling catalog in `flektor-contracts` | `./scripts/sync_generated.sh --write --only schemas` |
| TypeScript runtime-config schema | `contracts/1.0.0/schemas/runtime-config.schema.json` | `cd sdk/typescript && bun scripts/generate-schema.ts` |
| Experimental TypeScript authoring catalog and derived schema | The versioned operation catalog and schema, core operations, generated TypeScript expression catalog, and reference prefixes | `cd sdk/typescript && bun scripts/generate-authoring-data.ts`; `bun scripts/generate-authoring-data.ts --check` verifies the checked-in package data |
| Contract bundle and shared SDK fixtures, including the versioned semantic definition diff schema and parity corpus | Canonical component JSON files in `contracts/1.0.0/`, extension contracts, and protobuf sources | `./scripts/sync_generated.sh --write --only contracts` |
| Versioned operation catalog, authoring patterns, and operation-specific schema | Core and connector operator descriptors, `connectors/decision-table/tests/fixtures/eligibility-asset.json`, `contracts/1.0.0/fixtures/operation-catalog-patterns.json`, and `contracts/1.0.0/schemas/authoring.schema.json` | `./scripts/sync_generated.sh --write --only operation-catalog,contracts` |
| Host Admin catalog | `contracts/1.0.0/operations.json` | `./scripts/sync_generated.sh --write --only admin-catalog` |
| Rust API snapshots | Published Rust package owners, SDK source, and standalone Kernel source | `./scripts/sync_generated.sh --write --only api` |
| TypeScript authoring utilities Wasm (semantic definition comparison and decision-table coverage) | `sdk/wasm-authoring/` and the versioned authoring diff and decision-table fixtures | `cd sdk/typescript && bun run generate:wasm` |
| TypeScript declarations | `sdk/typescript/packages/sdk/` | `./scripts/sync_generated.sh --write --only dts` |
| CLI help | `apps/cli/` | `./scripts/sync_generated.sh --write --only cli` |
| Configuration, error, metrics, and operations references | Versioned JSON Schemas and catalogs under `contracts/1.0.0/` | `./scripts/sync_generated.sh --write --only references` |
| Feature status and SDK differences | Versioned connector and SDK capability matrices | `./scripts/sync_generated.sh --write --only references` |
| HostOptions types | Rust registry and `sdk/metadata/inventory/host-options-inventory.json` | `./scripts/sync_generated.sh --write --only host-options-types` |
| Expression builders and operator reference | `engine/core/src/expressions/catalog.rs` and `scripts/internal/generate_expression_catalog.py` | `python3 scripts/internal/generate_expression_catalog.py --write` |
| Execution status types | `contracts/1.0.0/schemas/execution-status.schema.json` | `./scripts/sync_generated.sh --write --only execution-status` |
| OpenAPI document of the public workflow API | `contracts/1.0.0/proto/flektor_workflow_api_v1.proto` | `./scripts/sync_generated.sh --write --only contracts` |
| Standalone SDK protobuf modules and descriptor set | Rust SDK build generation from the protocol sources | `./scripts/sync_generated.sh --write --only protobuf` |
| Standalone Contracts, Core, Runtime, Host, and SDK assets | Versioned catalog, error, capability, and fixture files under `contracts/1.0.0/` | `./scripts/sync_generated.sh --write --only package-assets` |
| Fuzz seed corpora | Contract fixtures and fixed decimal-formula seeds under `fuzz/seed_corpus.py` | `python3 fuzz/seed_corpus.py`; use `--target <name>` to update one corpus |

Check the output with `./scripts/sync_generated.sh --check`. Use `--changed` to select scopes from
the working diff. The complete generator map and supported scope names are shown by
`./scripts/sync_generated.sh --help`.

The Rust schema generator reads the authored shapes under `scripts/schemas/`, checks key types and
ranges against the exported combined registry, adds registry annotations, and writes the versioned
schema outputs. Core runtime keys are declared by the Rust registry; connector ceiling keys and
their defaults and hard bounds come from the immutable Host-approved catalog in
`engine/host-api/src/ports/host_connector_execution.rs`. The TypeScript generator derives its exported
runtime-config schema from that versioned output; the runtime-config manager validates snapshots
and restart mutability from the generated schema. Behavior tests remain authored independently of
both generators.

The component files `sdk-abi.json`, `native-bridge-abi.json`, `operations.json`,
`errors.json`, `retry-catalog.json`, `feature-decisions.json`, `capability-descriptors.json`,
`connector-status.json`, `sdk-capability-matrix.json`, and `limits.json` are canonical inputs. The
support ring checker compares SDK features and exports, operator kinds, connector packages, and
contract file paths to their source manifests. Versioned schemas, including the
authoring profile schema, are maintained contract sources included in the bundle layers. The contracts scope builds
`contract.json` and the derived SDK bundle from those files; it does not rewrite the component
sources. `contract-baseline.json` is refreshed separately with `--write-baseline`, which advances
the compatibility checkpoint and regenerates the dependent outputs. See
[`contracts/1.0.0/README.md`](../contracts/1.0.0/README.md) for the file-by-file ownership map.
The compatibility gate snapshots all versioned 1.0 JSON Schemas semantically and checks the
native bridge ABI symbols and type layouts against the component baseline.

SDK metadata is grouped under `sdk/metadata/{ci,conformance,generated,inventory}/`. The release
target inventory is `sdk/metadata/inventory/native-host-support.json`; the supported SDK toolchain
matrix is `sdk/metadata/ci/ci-matrix.json`. Each universal target archive contains the native bridge
library and target-specific `flektor-process-host` launcher for the `runtime`, `service`, and
`testing` logical profiles. The SDK manifest selects profile capabilities and process Host access;
the testing profile does not expose the executable. `native-host-dependency-inventory.json` records
the runtime Cargo graph's native and unsafe boundaries. The Linux Docker builders put output under
`target/native-host-build` by default; set `FLEKTOR_NATIVE_BUILD_ROOT` to use a separate host directory
that Docker mounts at `/native-build`. The glibc builder uses `RUNNER_TEMP` when available, otherwise
`TMPDIR` or `/tmp`. Both builders remap the checkout, Cargo, and Rustup paths in compiler output.
`scripts/release/build_native_host_alpine.sh` uses four Cargo build jobs by default; set
`FLEKTOR_CARGO_BUILD_JOBS` to a positive integer when building in a memory-constrained container.
The Alpine builders run only `rustc` with jemalloc, through `scripts/release/rustc_with_jemalloc.sh`,
because the musl allocator slows the compiler down. The compiled binaries do not contain jemalloc.

The source concentration ratchet reads `scripts/config/source-concentration.json`. It records
production Rust files at or above the review threshold and fails when one grows or a new file
crosses that threshold without a reasoned entry. Inline unit-test lines count toward the physical
file size; standalone test files are excluded.

Growth or an ownership change triggers the review of an entry, never the calendar. Write each reason
as why the file stays together, and what would justify a split, without review dates. When a file
grows, review the split, then update its line count and, if it no longer holds, its reason. Update
the reason in the change that moves the file's ownership; the checker cannot detect that case.

The [tooling entry-point inventory](../docs/development/tooling-inventory.md) is generated from
`scripts/internal/` source headers and the reviewed dispositions in
`scripts/config/tooling-inventory.json`. Update it with
`python3 scripts/internal/tooling_inventory.py --write` and verify it with
`./scripts/check.sh tooling-inventory`.

The release workflow's `internal/install_release_tools.sh` installs the pinned Syft and OSV
Scanner binaries after SHA-256 verification and pulls CycloneDX CLI by its OCI index digest. Update
the tool versions and digests together when renewing release tooling; the script does not install
from mutable tags or execute a downloaded installer.

The quarterly dependency review also records dependency and artifact sizes using
`internal/measure_heavy_dependencies.sh`.

## Tool versions

The exact and minimum local tool versions are declared in
[`internal/env-requirements.json`](internal/env-requirements.json). `./scripts/check.sh env` reports
missing or mismatched tools without installing them. The workspace Rust version is pinned in
`rust-toolchain.toml`; TypeScript tools are pinned by the Bun lockfile and
`sdk/metadata/ci/ci-matrix.json`.

External Rust package and quickstart checks select that pinned channel explicitly. Use
`--toolchain 1.95.0` to run either check on the declared MSRV. Each check records `rustc -vV` and
`cargo --version`, passes the selected toolchain to every Cargo and rustc child, and fails when the
requested toolchain is unavailable instead of using the machine's global default.

### First release tools

Use Python 3.15 or newer for the repository checks and the pinned release toolchain for
publication. On Windows choose a Git Bash shell with a working Python interpreter.
Shell scripts use LF on checkout. Do not rewrite other contributors' worktrees.
PowerShell can invoke the Python checks directly with `python` instead of `python3`.

- `python3 scripts/internal/check_first_release_scope.py --json` lists the approved targets,
  package identities, Bun and Node.js checks, profiles and required provider combinations.
- Use `--staged target/release-artifacts` for the CI layout and `--flat target/release-assets`
  for the manual layout. Verify file names before signing and use the separate digest and
  signature checks for integrity.
- `--stage-cargo` emits tab-separated internal owner, manifest and resolved version rows.
  `--published-cargo v0.1.0` emits the rows to read back from crates.io for that tag.

### Advisory change plan

See [the integration procedure](../docs/development/integration.md) for
`--integration`, ref movement checks and owner review before merging a branch into `main`.

`./scripts/check.sh plan` reads staged, unstaged, untracked, deleted, and renamed paths from the
current worktree and prints owners, compiling owners, risk classes, reasons, and validation tiers.
It never runs a build or test. Use `--json` for the versioned machine-readable form, `--base REV
--head REV` for a revision range, or `--paths PATH...` for an explicit path set:

```sh
./scripts/check.sh plan
./scripts/check.sh plan --json
./scripts/check.sh plan --base origin/main --head HEAD --json
./scripts/check.sh plan --paths engine/host-api/src/domain/node.rs
```

JSON uses `formatVersion: 1`. `revision` contains the source evidence identity (`head`, `dirty`,
`tree_digest`, `toolchain`, `host`, changed and untracked counts) and the selection mode. Each item
in `paths[]` contains `path`, nullable `owner`, `compiling_owners[]`, first-match `class`,
`sensitive[]`, and `reason`. `packages[]` is the sorted reverse dependency closure, or the complete
workspace when `full_suite` is true. `tiers` contains `tier1_edit`, `tier2_change`,
`tier3_integration_ci`, and `tier4_full_release`; `warnings[]`, `full_suite`, and `reason` explain
fallbacks and requirements. A stale or failed graph/configuration read selects the full suite. The
planner is advisory and does not change CI selection or validation obligations. See the tested
[component development loops](../docs/development/component-loops.md) for package-specific commands.
