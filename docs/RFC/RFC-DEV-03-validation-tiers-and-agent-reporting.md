# RFC DEV-03: Validation tiers and agent reporting

**Status:** Phase 1 reporting and evidence identity are complete (2026-12-11). The reporting and
identity implementation is in commit `56d8e26`; planner output integration was completed by DEV-02
implementation commit `ab76fb3`. On macOS (2026-12-11), the focused `test_evidence_id` and
`test_plan_change` suites passed 21/21 tests, and `./scripts/check.sh docs` passed with 3,705 local
links, 11 compiled Rust documentation snippets, and the SDK and Plugin SDK doctests. The macOS
`PATH=/opt/homebrew/bin:$PATH ./scripts/check.sh scripts` run executed 658 tests (11 failures, 11
errors, one skipped), with unrelated missing PyYAML, offline package resolution, stale release and
feature inventories, quickstart, lockfile, and security-static issues. The full check remains
blocked before package validation by existing architecture findings. Exact-SHA CI and Linux
validation remain pending. On 2026-12-17, the owner cancelled Phase 2. WP4 was never applied, and
the full local suite and specialized suites remain mandatory; this cancellation relaxes no check.
The former enablement gate is retained below for historical context. It was not demonstrated: the
recorded branch-protection API request returned HTTP 403, no administrator evidence of enforced
required checks is available, DEV-01/02 have no merge-to-main evidence, and no nightly triage period
is recorded.

**Owner decision (2026-12-17):** Cancel Phase 2 and do not apply WP4. Phase 1 remains complete and all
current validation obligations remain in force.

**Priority:** **P1** for the completed reporting phase; Phase 2 (**P2**) is cancelled. See the
[combined priority table](README.md#combined-priority).

**Owners:** `AGENTS.md`, `CONTRIBUTING.md`, `docs/development`, `scripts/internal` (evidence
identity), repository administrators (branch protection, required checks).

**Source analysis:** [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md),
sections "The validation contract is broader than the interactive task", "Recommended development
workflow", option 1 ("Formalize a local/CI validation contract"), "Coordinating concurrent agents and
builds", and "Proposed rollout" step 3.

**Code baseline:** commit `cab8fae1` (2026-11-15).

**Dependencies:** [DEV-01](RFC-DEV-01-selector-source-sharing.md) and
[DEV-02](RFC-DEV-02-change-planner-and-component-loops.md).

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md) (the "Validation" section is what this RFC amends),
[CONTRIBUTING.md](../../CONTRIBUTING.md) ("Validation"), and
[`.github/workflows/rust-quality.yml`](../../.github/workflows/rust-quality.yml). **Do not weaken
any mandatory check in Phase 1.** Phase 2 may only be applied when every condition in the Enablement
gate is demonstrated and recorded in the pull request.

## Summary

The repository tells agents and contributors to run the complete `./scripts/check.sh` before finishing
any Rust change. That is sound but expensive and ignores the evidence that CI already produces. The
review proposes separating interactive, change-specific, integration and release evidence. This RFC
defines the tiers, a mandatory final-report format that makes every claim traceable to an exact tree
and command, rules for when a previous pass may or may not be reused, and a two-phase rollout:

- **Phase 1 (immediate, no relaxation):** reporting format, evidence identity, and the "zero tests is
  not coverage" rule.
- **Phase 2 (gated):** replace "always run the full suite" with risk-based obligations, once the
  selector and planner are proven and CI gating is enforceable.

## Evidence (verified at the baseline commit)

### E1: the current obligation

`AGENTS.md` ("Validation"): during iteration run `fast <package>` and a focused test; "For scoped
local CI, run `./scripts/check.sh affected [--docs] <package>...`. Unknown or global changes still
require the complete suite." "Before finishing, run `./scripts/check.sh`." Plus the specialized
suites (`api`, `contracts`, `generated`, `dependencies`, `msrv`) for the relevant surfaces, and
"report the commands actually run and any checks that could not run." `CONTRIBUTING.md` repeats the
rule for contributors.

### E2: what `check.sh` and CI actually do

- `./scripts/check.sh` (alias `stable`) assembles both published crates, runs repository guards, the
  workspace all-targets/all-features `cargo check`, Clippy, rustdoc, documentation checks, SDK
  configurations, a Wasm check and the workspace tests; `--test-threads` defaults to 1
  (`FLEKTOR_TEST_THREADS`).
- `rust-quality.yml` runs on `pull_request` to **`main`**, on `release`, on a nightly schedule and on
  manual dispatch. For a pull request it runs the selected `affected` suite (matrix part `static`);
  for any other event or with the `full-suite` label it runs the full suite split into `static`,
  `tests`, `package`. `contracts.yml` and `security.yml` run on pull requests to `main` filtered by
  paths. `sdk-quality.yml` runs on pull requests, pushes to `main`, releases and a schedule.
  `commit-lint.yml` and `dco.yml` run on pull requests. No workflow runs on a push to `dev` (checked
  by listing every workflow's `on:` block).
- The selector's gaps are covered by DEV-01; its output is the only input CI uses to choose
  packages.

### E3: required checks may not be enforceable today

`gh api repos/flektor-io/flektor/branches/main/protection` returned HTTP 403: "Upgrade to GitHub Pro or
make this repository public to enable this feature." Branch protection rules and required status
checks are therefore not available through the API for this repository on its current plan, so the
review's precondition ("verify the required branch protections") cannot currently be met by
configuration.

### Administrative route prepared (2026-12-16)

GitHub repository rulesets provide the administrative route to re-evaluate after the repository plan
or visibility changes. Rulesets can require status checks for `main`; GitHub documents availability
for public repositories on Free and private repositories on Pro, Team, or Enterprise Cloud. A
repository administrator (or a custom role with the edit-repository-rules permission) must create an
active branch ruleset targeting `refs/heads/main`, require pull requests and checks selected from
actual pull request runs, and configure no author-controlled bypass or direct-push route. The
[rulesets guide] and [available rules] describe the plan and permission requirements; the [REST API
for rules] exposes the active ruleset for read-only verification.

This route is not ready to enable WP4 as the workflows currently stand. `contracts.yml` and
`security.yml` use workflow-level path filters. GitHub documents that a required workflow skipped by
path filtering leaves its associated checks pending and blocks merging. `rust-quality.yml` also
creates package and matrix checks conditionally, so required check names and coverage must be
verified against representative pull requests rather than inferred from workflow names. The
[required-check troubleshooting guide] advises against requiring workflows that can be skipped.
Before WP4, the owners must provide a check that reports on every pull request (or otherwise remove
the skipped-workflow condition), verify that it cannot be skipped or bypassed by the author, and
record the active ruleset API response with its exact required check contexts. No CI or repository
setting was changed by this investigation. Until those conditions and the other Enablement gate
items are evidenced, the full local suite remains mandatory.

[rulesets guide]: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/about-rulesets
[available rules]: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets
[REST API for rules]: https://docs.github.com/en/rest/repos/rules
[required-check troubleshooting guide]: https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks

## Goals and non-goals

Goals: faster routine work **without** losing evidence; every completion report identifies the exact
tree and the exact commands; deferred evidence is explicitly assigned to a CI run on the exact
revision.

Non-goals: changing any CI workflow, adding required checks (an administrator action), changing
release gates, or changing what `check.sh` runs.

## Decided design

### WP1. Evidence tiers

| Tier | Name | Produced by | Question it answers | Typical wall time |
| --- | --- | --- | --- | --- |
| T1 | Edit | `fast <compiling owner>`, focused `cargo test -p <owner> --lib --locked <filter>` | does it compile and does the touched behavior pass | seconds to a few minutes |
| T2 | Change | `./scripts/check.sh affected [--docs] <closure>` (closure from `./scripts/check.sh plan`), class-specific commands from the plan | do the owner, its consumers and the relevant guards pass | minutes |
| T3 | Integration | CI on the exact head SHA: `rust-quality` (selected suite), `contracts`, `security`, `sdk-quality`, `commit-lint`, `dco` for pull requests to `main` | cross-package, feature, platform and compatibility lanes | CI time |
| T4 | Full / release | `./scripts/check.sh` plus `api`, `semver`, `contracts`, `dependencies`, `msrv`, `generated`, `proto-breaking`; nightly and release workflows | everything, including what the selector cannot know | long |

Rules that apply in both phases:

1. A tier result is valid only for the **evidence identity** it records (WP2).
2. `cargo check` success is not build success and neither is test success. A test run that executes
   **zero tests** is **not** coverage: report it as "no tests ran". Known case:
   `cargo test -p flektor-domain --lib` and `-p flektor-ports --lib` run zero tests; use
   `-p flektor-host-api --lib` (sources in `engine/domain/src` and `engine/ports/src` are compiled
   there).
3. A test-name filter must match at least one test; the report states the count.
4. Service-backed tests (PostgreSQL, Redis, Docker, network) are never reused from an earlier run and
   are reported as not run when the service is unavailable.

### WP2. Evidence identity

Add `scripts/internal/evidence_id.py` (standard library only) printing a JSON object:

```json
{"formatVersion": 1, "head": "<40-hex>", "dirty": true,
 "tree_digest": "sha256:<hex>", "toolchain": "rustc 1.97.1 (...)", "host": "<triple>",
 "untracked": 3, "changed": 7}
```

`tree_digest` is SHA-256 over, in order and NUL-separated: `HEAD`; the output of
`git diff HEAD --binary --no-ext-diff`; then for each untracked, non-ignored file (sorted by path) its
path and the SHA-256 of its content. It deliberately excludes ignored files (build output). Any change
to a tracked or untracked source file changes the digest. The tool is read-only. Add it to the planner
output (DEV-02) and register `check.sh evidence`.

Reuse rule: a recorded pass may be cited again only if `tree_digest`, `toolchain`, features, flags and
the exact command are identical **and** the command is not service-backed. Matching command text alone
never qualifies.

### WP3. Final report format (Phase 1, effective immediately)

Replace the last paragraph of `AGENTS.md` "Validation" ("Run `git diff --check`, inspect the final
diff, and report the commands actually run and any checks that could not run.") by:

> Run `git diff --check` and inspect the final diff. The final report states: the head SHA and the
> `tree_digest` from `./scripts/check.sh evidence`; the changed paths and, from
> `./scripts/check.sh plan`, their owners and compiling owners; every command actually run with its
> result (passed, failed, blocked) and, for test commands, the number of tests that ran; checks that
> could not run and why; and which evidence is deferred to CI for this exact SHA. A queued, stale or
> skipped CI run is "pending", never "passed". A test command that ran zero tests is not coverage.

Add the same paragraph to `CONTRIBUTING.md` ("Validation" report sentence). This does not relax any
check.

### WP4. Risk-based obligations (Phase 2, cancelled)

This work package was cancelled by the owner on 2026-12-17. Its proposed replacement is retained for
historical context only; it does not authorize edits to `AGENTS.md` or `CONTRIBUTING.md`. The current
full-suite obligation remains active. If this proposal is reconsidered later, it would replace the
sentence "Before finishing, run
`./scripts/check.sh`." in `AGENTS.md` and the first `Before submitting` block in `CONTRIBUTING.md` by

> Before finishing, run Tier 1 and Tier 2 for the planned owners. Run the complete
> `./scripts/check.sh` locally when `./scripts/check.sh plan` reports `FULL SUITE REQUIRED`, when the
> change class is `scripts`, `global-manifest`, `contract`, `generated`, `sdk-assembly` or
> `persisted-state`, when the plan includes an unmapped path, or when Tier 3 evidence cannot be
> obtained. For every other class, Tier 3 evidence is the required CI run on the exact head SHA of the
> pull request to `main`; the final report lists it as pending until it is green.

The class list is data in `scripts/config/change-classes.json` (DEV-02 WP1); the document refers to
the planner, not to a duplicated list. Specialized suites (`api`, `contracts`, `dependencies`,
`msrv`, `generated`) remain mandatory whenever the plan lists them.

### Historical enablement gate (all were required before applying WP4)

1. DEV-01 and DEV-02 are merged; DEV-02's recall check passed on at least 30 historical commits with
   no missed package.
2. The seeded-failure demonstration of DEV-01 WP4 succeeded for domain and ports sources.
3. The `rust-quality` `affected` run covers the exact head SHA of a pull request and cannot be skipped
   by the author: **this requires a mechanism that enforces required checks.** Today the API reports
   that branch protection is unavailable on the repository plan (E3). The enabling action is an
   administrator decision outside source control: upgrade the plan or change repository visibility to
   enable required status checks on `main` (and require `rust-quality`, `contracts`, `security`,
   `sdk-quality`, `commit-lint`, `dco`), or adopt an equivalent enforced merge process. Record how it
   was verified (the API response showing the required contexts). **Without this, WP4 must not be
   applied.**
4. A fallback is documented for CI or runner unavailability: the full local suite is required.
5. Nightly full-suite failures are triaged within a stated period (set by the owners) and a failing
   nightly blocks release; this RFC does not fix the number.

### WP5. Build coordination (documentation only)

Add to `docs/development/README.md` a section "Concurrent agents and builds" stating: one warm target
per active checkout; never run two cargo commands that mutate the same source or generated output
concurrently; separate worktrees need separate targets (see
[DEV-05](RFC-DEV-05-build-directory-and-disk-governance.md)); a cache hit is compilation reuse, not
test evidence; a plan from a different `tree_digest` is stale. A future automatic coordinator is out
of scope.

## Implementation plan (ordered)

1. WP2 (`evidence_id.py`, tests, `check.sh evidence`). Commit.
2. WP3 reporting text in `AGENTS.md` and `CONTRIBUTING.md`; WP5 documentation. Commit. (Phase 1
   complete.)
3. WP4 was cancelled by the owner on 2026-12-17; no policy text change will be made under this RFC.

## Test plan and commands

- `cd scripts/tests && PYTHONPATH=../internal python3 -m unittest test_evidence_id -v`: digest changes
  when a tracked file, an untracked file or `HEAD` changes; ignored files do not affect it; stable
  across repeated runs; output is valid JSON with `formatVersion` 1; read-only (assert the worktree is
  unchanged afterwards).
- `./scripts/check.sh scripts`, `./scripts/check.sh docs`.
- For Phase 2, repeat DEV-02's recall check and attach it to the pull request.

## Acceptance criteria

- Phase 1: `./scripts/check.sh evidence` prints a digest that changes on every kind of source change;
  `AGENTS.md` and `CONTRIBUTING.md` contain the new reporting paragraph; no check was relaxed.
- Phase 2: cancelled by the owner on 2026-12-17. The full-suite validation requirement remains in
  force; no risk-based exception is active.

## Compatibility and contract impact

Documentation and scripts. The mandatory-check wording changes only in Phase 2. No product, API,
contract or CI workflow change.

## Risks and mitigations

- A selector or class gap hides a regression: Phase 2 is gated on DEV-01/02 evidence, keeps the full
  local suite for high-risk classes and unmapped paths, and the nightly full suite remains.
- Agents misreport: the report format is mechanical (SHA, digest, commands, counts); reviewers can
  verify the digest by recomputing it.
- CI cannot be enforced (E3): Phase 2 stays disabled; Phase 1 still delivers traceability.

## Rollback

Revert the documentation edits and delete `evidence_id.py`. Phase 2 reverts by restoring the original
sentence.

## References

- [`AGENTS.md`](../../AGENTS.md), [`CONTRIBUTING.md`](../../CONTRIBUTING.md)
- [`scripts/check.sh`](../../scripts/check.sh)
- [`.github/workflows/rust-quality.yml`](../../.github/workflows/rust-quality.yml)
- [Compilation and validation latency review](../analysis/compilation-and-validation-latency.md)
