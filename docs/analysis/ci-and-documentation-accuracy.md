# CI and documentation accuracy (16–19)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

A green PR can coexist with an aging dependency audit. First correct the operating instructions and assign a cadence. Preserve parallel checks until job timings identify work worth sharing.

## Scope and method

Read workflow headers and bodies with Get-Content and rg. Queried gh api repos/flektor-io/flektor/actions/workflows and each ID's runs?per_page=1 on December 26. Zero means no visible runs under that ID. Retention, external triggers and previous IDs limit inference. No workflow was started.

### Control matrix

Names map to `.github/workflows/<name>.yml` line 4. D means workflow_dispatch only, P means pull_request, F means path-filtered P plus dispatch. Dates are UTC in December 2026. IDs identify successful runs unless marked. The 26th is e70a1ec and the 24th b5d6cff.

| Control | Trigger | Latest visible | What remains unproven |
|---|---|---|---|
| commit-lint | P | 26 / 51985467870 | Direct changes |
| dco | P | 26 / 51985467802 | Direct changes |
| dependabot-priority-label | P | 26 / 51985467867 skipped | Label application |
| contracts | F | 24 / 51676944428 | Current bundle |
| rust-quality | F | 26 / 51985467801 | Unselected packages |
| sdk-quality | F | 26 / 51985467853 | Installed release |
| security | F | 24 / 51676944456 | Later advisories |
| compatibility-gates | D | 0 | Upgrade rehearsal |
| connector-promotion | D | 0 | Provider readiness |
| dependency-duplicates | D | 0 | Duplicate drift |
| dependency-ranges | D | 0 | Range drift |
| devcontainer | D | 0 | Fresh environment |
| docs-site | D | 0 | Rendered navigation |
| fuzz | D | 0 | New corpus exploration |
| platforms-nightly | D | 0 | Cross-platform regressions |
| platforms-pr | D | 0 | Windows candidate |
| release | D | 0 | Automated handoff |
| sdk-deployment-example | D | 0 | Example deployment |
| telemetry-nightly | D | 0 | Export integration |
| test-reliability | D | 0 | Intermittent failures |
| CodeQL | GitHub dynamic | 26 / 51985465169 | Actual future cadence |
| Loom | local check.sh 596–599 | unknown | Bounded interleavings |
| perf-gates | local check.sh 545 | unknown | Allocation regressions |

No tracked push or schedule trigger or direct workflow reference to either local lane surfaced. CodeQL ID 465846781 has dynamic path and event. No settings access assumed.

## What works well

Rust and SDK ran concurrently for 46m52s and 55m41s from run_started_at to updated_at. Contracts took 49m15s on the 24th. These are individual observations. Rust partitions registry, git and target caches by matrix part and manifests (rust-quality.yml 199–206). SDK caches Bun downloads in two jobs (sdk-quality.yml 403–405, 470–472). Shared downloads alone do not establish redundant tests. Compare job steps and cache hits on the same SHA before merging lanes. Rust runs documentation validation (288), including snippets and doctests per `scripts/README.md:83`. This does not exercise a clean deployment.

## Findings

### CI-A01 Scheduled checks exist only in reader expectations

P1 · Confirmed · S · No runtime compatibility risk.

`docs/security/patching.md:36` promises weekly audits. security.yml 4–26 selects main PRs by manifest and tooling paths or dispatch and 76 runs the audit. A newly disclosed dependency issue can wait indefinitely on an unchanged branch. Similarly `docs/features/25-testing-and-validation.md:76` describes nightly and weekly fuzzing and `.github/WORKFLOWS.md:15` calls devcontainer scheduled. Even platforms-pr.yml 48–49 and platforms-nightly.yml 80–81 only select Windows inside manual runs.

Give maintainers one matrix from the contributor entry point, with an owner, maximum age and last result for each required manual check. Correct the three claims first. Verify by comparing the matrix with parsed triggers and collecting a fresh candidate audit and Windows run. External scheduling would require separate receipts.

### CI-A02 Storage sizing guidance treats reconstructed views as physical copies

P2 · Confirmed · S · Documentation only.

`docs/operations/data-handling.md:25` says every transition stores a full view. `hosting/src/storage_postgres_implementation/journal.rs:176` chooses an encoding using cumulative patch bytes and 323–326 require a matching predecessor. Line 244 restores a complete event. Full events remain possible, so a fixed compression factor would also mislead operators budgeting disk. Describe logical and stored views separately. Check examples against both a small update and a full fallback, measuring table and index bytes.

## Already decided or rejected

[RELEASE-02](../RFC/RFC-RELEASE-02-release-orchestration.md) separates initial manual publication from later automation. release.yml 4–22 distinguishes validation and publication with artifact reuse. Zero automated runs cannot disprove manual preparation. Preserve the explicit local performance policy in `scripts/README.md:88`.

## Open questions

Which manual results must be fresh for a candidate, and who records externally scheduled runs?
