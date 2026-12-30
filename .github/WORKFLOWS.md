# GitHub workflows and repository configuration

## Owns

Continuous integration, release workflows, and repository templates.

## Depends on

Repository scripts and documented release policy.

## Does not own

Application behavior or local developer settings.

## Control cadence

One row per workflow. **Trigger** lists the events in the workflow file, and
`scripts/tests/test_control_cadence.py` fails when the two differ. The dependency audit, Rust
quality, SDK quality and CodeQL are periodic. Every other control runs on a pull request or when a
person starts it, so a quiet branch collects no new evidence from it. Run timestamps are never written here: follow **Latest result**, or
run `python3 scripts/internal/control_cadence.py` for the scheduled controls.

Cost is in runner minutes. "About" is what runs observed in December 2026 took; "up to" is the
sum of job timeouts for a workflow with no observed run. Standard hosted runners are not billed
for this public repository.

<!-- control-table:start -->
| Control | Trigger | Selection | Accountable role | Target interval | Cost per run | Latest result |
| --- | --- | --- | --- | --- | --- | --- |
| `codeql.yml` | pull_request, push, schedule, workflow_dispatch | Pull requests and `main`; Rust only outside pull requests | Security maintainer | 7 days | About 50 min with Rust | [Runs](https://github.com/flektor-io/flektor/actions/workflows/codeql.yml) |
| `commit-lint.yml` | pull_request | Every pull request | Maintainer | Each matching change | About 1 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/commit-lint.yml) |
| `compatibility-gates.yml` | workflow_dispatch | Manual | Maintainer | On demand, for upgrade rehearsals | Up to 45 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/compatibility-gates.yml) |
| `connector-promotion.yml` | workflow_dispatch | Manual | Maintainer | On demand, before promoting a connector | Up to 45 min plus preparation | [Runs](https://github.com/flektor-io/flektor/actions/workflows/connector-promotion.yml) |
| `contracts.yml` | pull_request, workflow_dispatch | Contract, engine, SDK and tooling paths; `sdk-quality.yml` runs the TypeScript lanes | Maintainer | Each matching change | About 30 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/contracts.yml) |
| `contribution-policy.yml` | pull_request | Every pull request; advisory | Maintainer | Each matching change | Up to 10 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/contribution-policy.yml) |
| `dco.yml` | pull_request | Every pull request | Maintainer | Each matching change | About 1 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/dco.yml) |
| `dependabot-priority-label.yml` | pull_request | Dependabot pull requests | Security maintainer | Each matching change | About 1 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/dependabot-priority-label.yml) |
| `dependency-duplicates.yml` | workflow_dispatch | Manual | Maintainer | On demand, once a quarter | Up to 240 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/dependency-duplicates.yml) |
| `dependency-ranges.yml` | workflow_dispatch | Manual | Maintainer | On demand, before widening TypeScript ranges | Up to 90 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/dependency-ranges.yml) |
| `devcontainer.yml` | workflow_dispatch | Manual | Maintainer | On demand, after changing the image | Up to 120 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/devcontainer.yml) |
| `docs-site.yml` | workflow_dispatch | Manual | Maintainer | On demand, before a release | Up to 45 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/docs-site.yml) |
| `fuzz.yml` | workflow_dispatch | Manual | Security maintainer | On demand, after changing a decoder | Up to 840 min (14 targets) | [Runs](https://github.com/flektor-io/flektor/actions/workflows/fuzz.yml) |
| `platforms-nightly.yml` | workflow_dispatch | Manual | Maintainer | On demand, for a release candidate | Up to 285 min, including macOS and Windows | [Runs](https://github.com/flektor-io/flektor/actions/workflows/platforms-nightly.yml) |
| `platforms-pr.yml` | workflow_dispatch | Manual, platform-relevant paths | Maintainer | On demand, for platform changes | Up to 60 min, including macOS and Windows | [Runs](https://github.com/flektor-io/flektor/actions/workflows/platforms-pr.yml) |
| `release.yml` | workflow_dispatch | Manual `VALIDATE` or `PUBLISH` | Release maintainer | Each release | Several hours; no job timeouts | [Runs](https://github.com/flektor-io/flektor/actions/workflows/release.yml) |
| `rust-quality.yml` | pull_request, schedule, workflow_dispatch | Affected Rust owners; coverage only outside pull requests; nightly on `main` | Maintainer | 1 day | About 3.5 h for the full suite | [Runs](https://github.com/flektor-io/flektor/actions/workflows/rust-quality.yml) |
| `sdk-deployment-example.yml` | workflow_dispatch | Manual | Maintainer | On demand, after changing the example | Up to 250 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/sdk-deployment-example.yml) |
| `sdk-quality.yml` | pull_request, schedule, workflow_dispatch | Changed SDKs; quickstarts, sizes, Alpine and minimum versions only outside pull requests; nightly on `main` | Maintainer | 1 day | About 5 h for the full matrix | [Runs](https://github.com/flektor-io/flektor/actions/workflows/sdk-quality.yml) |
| `security.yml` | pull_request, schedule, workflow_dispatch | Dependency paths; weekly on `main` | Security maintainer | 7 days | About 8 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/security.yml) |
| `telemetry-nightly.yml` | workflow_dispatch | Manual | Maintainer | On demand, after changing export | Up to 20 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/telemetry-nightly.yml) |
| `test-reliability.yml` | workflow_dispatch | Manual | Maintainer | On demand, when a test looks flaky | Up to 360 min | [Runs](https://github.com/flektor-io/flektor/actions/workflows/test-reliability.yml) |
<!-- control-table:end -->

`perf-gates` and Loom run only through local `./scripts/check.sh` and leave no hosted result.

### Weekly dependency audit

`security.yml` runs `cargo-deny`, `cargo-audit` and the OSV audit of the default branch every
Monday at 06:23 UTC, with a read-only token. The run records the commit, time, conclusion and run
ID, and keeps `audit-report.json` for 90 days. A skipped or cancelled run does not count as a new
success. If no success is younger than the target interval plus one day of scheduler delay, the
evidence is pending: start the workflow manually and check that the schedule is still enabled.
GitHub disables schedules in a public repository after 60 days without repository activity. To
roll back, remove the `schedule` event, mark this row manual and name who runs it.
