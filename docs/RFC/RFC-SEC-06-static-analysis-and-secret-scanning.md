# RFC SEC-06: Secret scanning, workflow analysis, and complete dependency coverage

**Status:** WPs 0–5 are implemented; the conformance scan completed 2026-12-14. The pinned
Gitleaks 8.30.1, actionlint 1.7.12, and
zizmor 1.30.1 report-only scan found 20 Gitleaks and 164 zizmor findings. Eight private-key matches use
the existing exact exceptions; owner-approved exceptions cover the 12 reviewed non-credential
matches with nine exact path-and-rule entries expiring 2027-03-13. Blocking-mode validation passed
with zero blocking failures while keeping findings visible; this is not a clean-scan claim. WP5 adds
optional local Trivy 0.77.0 Dockerfile and image scans. On 2026-12-14, the full opt-in scan passed with
all seven maintained Dockerfiles and eleven local images (one conformance and ten benchmark images)
available. It reported 6,016 normalized Trivy findings, all report-only; this is not a clean-scan
claim. WP6 remains gated at P4.

**Priority:** **P2** for Phases 0 and 1 (small, and they protect every CI run); optional Phase 2 is
implemented at **P4**, while Phase 3 remains gated at **P4**. See the
[combined priority](README.md#combined-priority) rules and
[the note on security ordering](README.md#security-series-and-patching-deadlines).

**Owners:** `.github/workflows` and `.github/actions` (action pinning only; no new workflow or job),
`.github/dependabot.yml`, `scripts/check.sh` (new `security-static` suite), `scripts/internal`
(`audit_ecosystems.py` and new guards), `scripts/tests`, `security/` (baseline, lockfile registry,
exceptions), [scripts/README.md](../../scripts/README.md),
[feature 23](../features/23-security.md). The Security maintainer reviews it; the repository
tooling owner reviews the `check.sh` wiring.

**Source analysis:** repository tooling assessment of 2026-12-04 (recorded in the
[Context](#context) section; no separate analysis document).

**Code baseline:** `95f33118` (2026-12-04, with uncommitted working-tree changes).

**Dependencies:** none blocking. Coordinate with [DEV-06](RFC-DEV-06-standard-tooling-consolidation.md)
(standard tool consolidation), [SEC-05](RFC-SEC-05-unsafe-block-justification-and-miri.md)
(Clippy unsafe lints), and [DEV-03](RFC-DEV-03-validation-tiers-and-agent-reporting.md) (required
checks are an administrator action).

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [SECURITY.md](../../SECURITY.md),
[docs/security/patching.md](../security/patching.md), and `security/audit-exceptions.toml`. A real
credential or vulnerability surfaced by this work is handled by SECURITY.md and its patching windows,
not by this RFC: rotate first, then record. Never commit a detected secret value to a baseline,
report, issue, or log; record only its fingerprint, rule, and path.

## Context

Verified repository facts at the code baseline:

- Dependency advisories are enforced. `./scripts/check.sh dependencies` runs pinned cargo-deny
  0.20.2 and cargo-audit 0.22.2 (`scripts/internal/check_dependencies.sh`); `deny.toml` enforces
  advisories, licenses, wildcards, and sources. `.github/workflows/security.yml` also runs pinned
  `osv-scanner` v2.6.0 through `scripts/internal/audit_ecosystems.py`, which blocks at CVSS 7.0 or
  higher (`AuditPolicy.BLOCK_AT`) and applies expiring, owned exceptions.
- `audit_ecosystems.py` audits only `Cargo.lock` and `sdk/typescript/bun.lock`. Committed lockfiles
  that are not audited: `apps/console/web/bun.lock`, `fuzz/Cargo.lock`,
  `plugins/host/tests/wasm-guest-fixture/Cargo.lock`, three `sdk/rust/tests/external-*/Cargo.lock`
  files, and the vendored `connectors/messaging/provider/vendor/rdkafka/Cargo.lock`. Findings with no
  parsable severity never block.
- `.github/dependabot.yml` covers cargo, bun in `/sdk/typescript`, and github-actions. It does not
  cover `/apps/console/web` or Dockerfiles.
- Static analysis is Clippy with `-D warnings` (`scripts/check.sh` stable suite),
  `unsafe_code = "deny"` in `Cargo.toml`, `disallowed-methods` in `clippy.toml`, the architecture and
  error-message guards, and Biome for TypeScript.
- No workflow or script runs a secret scanner. The tree contains test key material in
  `connectors/{http,kubernetes,messaging,sql}/provider/tests/fixtures/**` (23 `.pem`, 2 `.p12`, and
  `.der`/`.srl` files).
- No workflow linting or security analysis exists. Of 263 `uses:` entries in `.github/workflows`,
  several third-party actions are referenced by mutable tag, for example `actions/checkout@v4` in
  `commit-lint.yml`, `bufbuild/buf-action@v1` in `contracts.yml`, and `oven-sh/setup-bun@v2`.
  `dependabot-priority-label.yml` uses a privileged trigger.
- Dockerfiles exist (`.devcontainer/Dockerfile`, `Dockerfile.conformance`,
  `apps/benchmarks/Dockerfile.*`) with base images pinned by tag, not digest. There is no Terraform,
  Helm, Kustomize, or Kubernetes manifest; `connectors/kubernetes` is client code.
- GitHub repository settings (secret scanning, push protection, default CodeQL) cannot be verified
  from the tree.

The March 2026 Trivy compromise
([GHSA-69fq-xp46-6x23](https://github.com/aquasecurity/trivy/security/advisories/GHSA-69fq-xp46-6x23))
force-pushed mutable action tags to credential-stealing commits. It shows that both tag-pinned
actions and the scanners themselves are supply-chain inputs.

## CI budget constraint

Owner decision 2026-12-05: the repository runs on a free GitHub account, so this RFC adds **no new
workflow and no new job**. New scanners run locally through `./scripts/check.sh security-static` and
an optional Git pre-push hook. In CI, only work that fits inside existing jobs without a new step is
in scope: the existing `ecosystems` job in `.github/workflows/security.yml` audits more lockfiles
through the same script call. Adding a step to an existing job is a separate owner decision (see
[Decisions](#decisions-requiring-owner-approval)). GitHub's own secret scanning and push protection,
when available for the repository's visibility and plan, consume no Actions minutes and are an
administrator action.

## Summary

Add the smallest set of pinned, local-first checks that closes the verified gaps: full-tree secret
scanning with reviewed allowlists, workflow linting and security analysis with SHA pinning, complete
lockfile coverage under the existing advisory policy, and an opt-in Dockerfile/image scan. Flektor-
specific custom SAST rules remain a later gated phase. Nothing replaces cargo-deny, cargo-audit,
osv-scanner, Clippy, or Biome.

## Goals and non-goals

Goals:

1. Detect committed credentials in the tree and in unpushed commits, with reviewed allowlists.
2. Lint and security-check every workflow and composite action; pin every third-party `uses:` to a
   full commit SHA.
3. Audit every committed lockfile with the existing osv-scanner policy.
4. Optionally scan maintained Dockerfiles and locally built conformance and benchmark images.
5. Reuse the existing exception format (`owner`, `reason`, `expires`) and JSON report artifacts.

Non-goals:

- Replacing existing dependency, lint, or architecture checks.
- Hosted analysis services or any upload of source code (SonarQube Server/Cloud, Semgrep AppSec
  Platform, Prisma Cloud).
- Fixing findings; confirmed issues follow SECURITY.md.
- New GitHub Actions workflows or jobs (see [CI budget constraint](#ci-budget-constraint)).
- Repository administration (secret scanning, push protection, required checks, code-scanning
  uploads). These are named as administrator actions only.

### Tools considered and rejected

| Tool | Reason |
| --- | --- |
| npm audit | The repository has no `package-lock.json` or `npm-shrinkwrap.json`; JavaScript dependencies are locked by Bun and already audited by osv-scanner. |
| NodeJsScan | The `ajinabraham/nodejsscan` repository was archived on 2026-10-27. Its successor `njsscan` targets Node.js server code and builds on Semgrep rules. |
| Horusec | An orchestrator over other engines; it adds Docker-per-engine cost without coverage beyond the selected tools. |
| SonarQube | SonarQube Community Build no longer bundles Rust since 26.11 (community plugin required), and its Rust analysis imports Clippy output. It needs a server or cloud service. |
| Checkov | No IaC exists; workflow and Dockerfile checks overlap with the selected tools, and results enrichment calls the Prisma Cloud API unless `--skip-download` is set. |
| PromptScan | The name refers to several unrelated projects. The most visible one (`0xdewy/promptscan`) is a heuristic classifier that downloads a 568 MB model; findings on Markdown agent guides are not controllable as a CI gate. |

## Decided design

The selected tools are Gitleaks 8.30.1, actionlint 1.7.12, and zizmor 1.30.1. The exact versions,
release URLs, and platform SHA-256 values are recorded in
`scripts/toolchain/security-tools.json`; no scanner action or mutable tool tag is used. Gitleaks
scans the tracked working tree and only the current branch's upstream-to-HEAD commit range. A full
history scan is not enabled. Unpinned actions, actionlint errors, new secrets, lockfile-registry
drift, missing tools, and expired exceptions block immediately. New high-or-higher zizmor findings
remain report-only until 2027-01-04, 30 days after this rollout. Medium and lower zizmor findings
remain report-only.

### WP0. Action pinning and pin guard

Pin every third-party `uses:` in `.github/workflows` and `.github/actions` to a full 40-character SHA
with a trailing version comment, as `security.yml` already does. Add a guard that rejects any
`owner/repo@ref` whose ref is not a full SHA; local `./.github/actions/*` references are exempt.
Dependabot's github-actions ecosystem keeps the SHAs current.

### WP1. Secret scanning

Use pinned Gitleaks to scan every existing file returned by `git ls-files` and the commits not yet
on the upstream branch. No directory is excluded. The report stores only fingerprints, rule IDs,
paths, and lines; raw scanner output remains temporary and redacted. Test material is excepted only
after review by exact path and rule in `security/static-exceptions.toml`. A missing upstream range
is reported as an incomplete scan and blocks the suite.

### WP2. Workflow analysis

Run `actionlint` and `zizmor` (offline mode) over every workflow in `.github/workflows`. Validate
each composite action in `.github/actions` as composite YAML and apply the same full-SHA pin guard.
Review privileged triggers (`pull_request_target`, `workflow_run`) and job permissions as part of
the baseline.

### WP3. Complete lockfile coverage

Replace the hard-coded lockfile pair in `audit_ecosystems.py` with an explicit registry,
`security/lockfiles.toml`, that lists each lockfile as `blocking`, `report-only`, or `excluded` with
a reason. A guard fails when `git ls-files` contains a `Cargo.lock` or `bun.lock` absent from the
registry. Add `/apps/console/web` (bun) to Dependabot. Findings with no parsable severity are
reported as `unknown` and must be triaged within the Medium window of the patching policy (owner
decision).

### WP4. Local suite and hook

Add `./scripts/check.sh security-static`, which runs WP0–WP2 locally and writes sanitized JSON reports
under `target/security/`; `--report-only` is available for the first finding review.
`./scripts/check.sh env --for security-static` reports missing pinned tools. Provide an opt-in
pre-push hook installer under `scripts/` that runs the secret scan and pin guard on pushed commits
(target: under 30 seconds; measurement pending). Add `security-static` to the contributor and release
checklists so it runs before a merge to `main` and before every release candidate. No workflow or job
is added; WP3 reaches CI only through the existing `ecosystems` job. Document the suite in
`scripts/README.md` and feature 23.

### WP5 (optional, Phase 2). Dockerfiles and images

Locally, as an opt-in mode of `security-static` (`--images`), run pinned Trivy 0.77.0 in `config`
mode on every tracked maintained Dockerfile and in `image` mode on locally built Flektor conformance
and benchmark images. The pin is outside GHSA-69fq-xp46-6x23. The maintained Dockerfile inventory
excludes the vendored `vendor/rdkafka/Dockerfile`; compose files are not Dockerfiles. The image scan
requires Docker and at least one local image in each category. Missing Docker, images, or the
vulnerability/check database is reported as unavailable and fails the opt-in scan; it is never
counted as a pass. The scanner normalizes findings to tool, rule, repository-relative image or
Dockerfile path, line, fingerprint, and severity, discarding snippets and secret values. Each scan
has a 10-minute timeout. Findings are report-only. The mode does not run in CI. Add the `docker`
ecosystem to Dependabot for the root, devcontainer, benchmarks, and TypeScript deployment example
Dockerfiles. Trivy is not used for lockfile SCA, which osv-scanner already covers.

### WP6 (optional, Phase 3, gated). Local SAST rules

Only if the owner identifies Flektor-specific patterns that Clippy and the architecture guard cannot
express: run Semgrep CE with rules committed under `security/semgrep/`, `--metrics=off`, and no
registry configuration.

## Scope and exclusions

- **Secret scanning excludes no directory.** Any test key material under
  `connectors/*/provider/tests/fixtures/**` requires a reviewed exact path and rule exception with
  the reason "self-signed test material"; a new file in those directories is detected again.
  `target/` is not tracked and is therefore not scanned.
- **SAST (WP6)** excludes generated files listed in the source-to-output map of
  `scripts/README.md` (fixed at their source), `connectors/messaging/provider/vendor/rdkafka`
  (follows upstream), and fuzz corpora. These exclusions never apply to secret scanning.
- **Lockfiles:** `vendor/rdkafka/Cargo.lock` is registered as `excluded` because the root
  `Cargo.lock` resolves that crate. `fuzz/Cargo.lock`, the wasm guest fixture, and
  `sdk/rust/tests/external-*/Cargo.lock` are `report-only` because they are not shipped.
  `apps/console/web/bun.lock` is `blocking` unless the owner decides otherwise.
- **Dockerfiles (WP5):** vendored `vendor/rdkafka/Dockerfile` and `docker-compose.yaml` are excluded
  because CI does not build them.

## Rollout without unexpected CI failures

1. **Report-only week.** `security-static --report-only` reports secret findings without blocking
   on them and writes sanitized metadata. On 2026-12-13, the pinned tools ran successfully and
   reported 184 findings: 20 from Gitleaks and 164 from zizmor. Eight Gitleaks private-key findings
   match existing exact exceptions; the owner approved nine exact path-and-rule exceptions for the
   other 12 reviewed matches: synthetic idempotency/correlation identifiers, a documentation
   placeholder, and Kafka test keystores. These exceptions expire on 2027-03-13, within the 90-day
   limit. Zizmor reported 21 high, 66 medium, 75 low, and two informational findings. Its high
   findings remain report-only until 2027-01-04 under the rollout policy. The suite's report-only
   pass means the tools completed, not that the scan was clean. `security/static-baseline.json`
   remains empty; the approved exceptions do not turn the findings into a clean-scan claim. The five
   non-shipping lockfiles start as `report-only`, while the root, console, and published SDK lockfiles
   block on CVSS 7.0 or higher.
2. **Baseline review.** The owner classified the reviewed matches as synthetic identifiers,
   documentation placeholder, or test keystores and approved exact path-and-rule exceptions with
   expiry. Any real credential is rotated and handled by SECURITY.md before recording.
3. **Blocking by severity.** "Blocking" means `security-static` exits non-zero locally and the
   merge or release checklist is not satisfied; for lockfiles it means the existing `ecosystems` job
   fails. New secret findings, unpinned actions, and actionlint errors block immediately. High or
   higher zizmor findings block after 30 days; Medium and lower findings are reported only.
4. **Shrink-only baseline.** A guard fails when the baseline grows without a reviewed change to
   `security/` (CODEOWNERS approval).
5. **Exceptions.** Every suppression lives in `security/static-exceptions.toml` with `owner`,
   `reason`, and `expires` (at most 90 days, renewable). An expired exception blocks, as in
   `security/audit-exceptions.toml`. Inline suppressions without a matching entry are rejected.

## Acceptance criteria

- Secret scanning covers 100% of `git ls-files`; actionlint and zizmor cover every workflow, the
  composite-action validator and SHA pin guard cover every action definition, and the lockfile guard
  fails on an unregistered lockfile.
- Reports are JSON under `target/security/`, written even when the suite fails. Lockfile results
  stay in the existing `dependency-security-audit` artifact of the `ecosystems` job. Each finding records tool, rule, path, line, and fingerprint, never the secret value.
- Proposed time budgets, measured locally before they are fixed: pre-push hook ≤ 30 s, full
  `security-static` ≤ 3 min, Trivy ≤ 10 min per image (enforced by the per-scan timeout). The existing `ecosystems` job stays within its
  30-minute timeout and its duration increase is recorded.
- No GitHub workflow, job, or step is added. Workflow edits pin actions, and the existing security
  workflow's path filter includes the new console Bun lockfile and focused registry tests.
- `security-static` fails on exactly: a new secret not in the baseline or allowlist; a third-party `uses:` without
  a full SHA; an actionlint error; a zizmor finding of high or higher severity after the grace
  period; an expired exception. The existing `ecosystems` job fails on an advisory at CVSS 7.0 or
  higher in a `blocking` lockfile without an active exception. Everything else is reported.

## Validation

- `check_action_pins.py`, `check_lockfile_registry.py`, focused tests in
  `scripts/tests/test_security_static.py`, `scripts/tests/test_lockfile_registry.py`, and
  `scripts/tests/test_audit_ecosystems.py` verify the local guards and lockfile severity policy.
- On 2026-12-13, `PATH="$PWD/target/tools/security:$PATH" ./scripts/check.sh security-static
  --report-only` passed with the pinned tools. The initial sanitized report contained 20 Gitleaks
  and 164 zizmor findings; it recorded paths, lines, rules, severities, and fingerprints, never
  secret values. After contextual review, the Security maintainer approved exact path-and-rule
  exceptions for the 12 non-credential matches. They expire on 2027-03-13, within the 90-day
  policy. The eight existing private-key exceptions remain unchanged. The scan still reports
  findings, so this approval is not described as a clean-scan result.
- WP5 implementation tests cover tracked Dockerfile selection and vendor exclusions, local
  conformance/benchmark image recognition, metadata-only Trivy normalization, and unavailable
  database classification. On 2026-12-13, `PATH="$PWD/target/tools/security:/opt/homebrew/bin:$PATH"
  TRIVY_CACHE_DIR=/tmp/flektor-trivy-cache ./scripts/check.sh security-static --images` scanned all
  seven maintained Dockerfiles and ten local benchmark images. The sanitized report contained 5,559
  Trivy findings (12 critical, 708 high, 3,138 medium, 1,523 low, 178 unknown), all report-only.
  The slowest image scan took 14.454 seconds, below the 10-minute timeout. The command exited 1
  because no local conformance image was present; the report recorded `no-local-conformance-image`
  rather than counting the missing category as a pass. On 2026-12-14, the conformance image was built
  from `Dockerfile.conformance`; `PATH="$PWD/target/tools/security:/opt/homebrew/bin:$PATH"
  TRIVY_CACHE_DIR=/tmp/flektor-trivy-cache ./scripts/check.sh security-static --images` passed with
  all required categories available: seven maintained Dockerfiles and eleven local images. Trivy
  reported 6,016 findings (13 critical, 799 high, 3,311 medium, 1,699 low, 194 unknown), all
  report-only. No scan step was added to CI.
- `PYTHONPATH=scripts/internal /opt/homebrew/bin/python3 -m unittest discover -s scripts/tests -p
  'test_security_static.py'` ran 13 tests successfully, and
  `PYTHONPATH=/tmp/flektor-pydeps:scripts/internal /opt/homebrew/bin/python3 -m unittest discover
  -s scripts/tests -p 'test_dependabot_config.py'` ran 3 tests successfully. The repository-pinned
  Trivy, actionlint, Gitleaks, and zizmor versions passed `./scripts/check.sh env --for
  security-static-images`.
- Documentation controls passed with `./scripts/check.sh docs`. Focused scanner tests and a normal
  blocking-mode scan also passed. `PYTHONPATH=scripts/internal /opt/homebrew/bin/python3 -m
  unittest discover -s scripts/tests -p 'test_security_static.py'` ran 9 tests successfully. The
  blocking-mode scan reported the same 20 Gitleaks and 164 zizmor findings and zero blocking
  failures because the exact active exceptions cover reviewed Gitleaks matches; findings remain
  visible in the sanitized report. Documentation validation compiled 11 Rust snippets, ignored one
  with a reason, and passed 3 `flektor-sdk` and 2 `flektor-plugin-sdk` doctests. Repository-wide
  scripts/dependencies checks, pre-push/full-suite timings, and the `ecosystems` job duration for
  the closing SHA remain pending. A queued, stale, or skipped CI run is pending, not passed.

## Compatibility and performance impact

No product code, public API, contract, serialized type, or SDK artifact changes. CI gains no
workflow, job, or step; the existing `ecosystems` job audits more lockfiles. Developers need the
pinned tools only for `security-static`; `./scripts/check.sh env --for security-static` reports
missing base tools, and `./scripts/check.sh env --for security-static-images` reports the optional
Trivy tool.

## Risks and mitigations

- **Scanner supply chain.** Binaries are pinned by checksum; no mutable tags or third-party scanner
  actions.
- **False positives on test keys.** Per-path, per-rule allowlists with owner and expiry.
- **Network dependence.** osv-scanner and Trivy contact public vulnerability databases; no source
  code is uploaded. Offline local runs report the database as unavailable instead of passing.
- **Local-only enforcement can be skipped.** Mitigated by the pre-push hook, the merge and release
  checklists, and GitHub push protection where the administrator can enable it. If skipped runs are
  observed, the owner may approve one step in an existing job.

## Decisions requiring owner approval

No current implementation decision blocks WPs 0–5. A full-history scan remains disabled. WP6 stays
gated at P4 until an owner identifies a Flektor-specific pattern that Clippy and the architecture
guard cannot express. Adding a `security-static` step to an existing job and enabling GitHub secret
scanning or push protection remain separate administrator decisions.

## Implementation record

- WPs 0–4 are implemented in the existing owners. All third-party actions use full SHA pins;
  `security-static` runs the pin guard, tracked-tree and upstream-range Gitleaks scans, actionlint,
  offline zizmor, the complete lockfile inventory, and writes sanitized JSON reports. The existing
  `ecosystems` job now audits all non-excluded lockfiles and enforces CVSS 7.0 only on `blocking`
  entries. Dependabot covers `/apps/console/web`.
- Gitleaks 8.30.1, actionlint 1.7.12, and zizmor 1.30.1 binary pins are stored with SHA-256 values
  in `scripts/toolchain/security-tools.json`. The 2026-12-13 report-only run used the pinned tools
  from `target/tools/security` and produced 20 Gitleaks and 164 zizmor findings. Eight private-key
  matches use the pre-existing exact exceptions. Following contextual review, the Security
  maintainer approved nine new exact path-and-rule entries covering the remaining 12 matches:
  synthetic demo/test identifiers, a documentation placeholder, and two Kafka test keystores. The
  new exceptions expire on 2027-03-13. `security/static-baseline.json` remains empty and is not a
  clean-scan assertion. Pre-push timing, report-only zizmor follow-up, and exact-SHA CI evidence
  remain pending.
- `Dockerfile.conformance` installs `protobuf-compiler` and `libprotobuf-dev` for the Host build and
  disables release LTO with 16 codegen units for the local conformance binary. The repository
  `.dockerignore` excludes nested Rust `target/` directories so the documented image build does not
  send local compilation outputs as context.
- Focused Python tests cover the exact action pin rule, exception parser, pre-push range parser,
  lockfile registry validation, report-only advisory policy, pinned zizmor JSON v1 shape, and WP5
  Dockerfile/image discovery and Trivy finding normalization.
  Zizmor findings are reduced to audit ID, severity, primary repository-relative path, and line;
  Trivy findings are likewise reduced to rule, path, line, fingerprint, and severity; source snippets
  and other finding content are discarded. The local scan covered ten benchmark images under the
  enforced 10-minute limit. A subsequent run built and scanned `flektor-conformance:local`, leaving
  all Dockerfile and image categories available. WP6 remains gated; no custom-SAST coverage is
  claimed.

## Rollback

Each WP is one commit. Reverting the `security-static` suite and hook removes the local gate;
action SHA pins and the lockfile registry are independent and can stay.

## References

- [SECURITY.md](../../SECURITY.md), [patching policy](../security/patching.md),
  [supply-chain verification](../security/supply-chain.md)
- `deny.toml`, `security/audit-exceptions.toml`, `scripts/internal/audit_ecosystems.py`,
  `.github/workflows/security.yml`
- [Trivy advisory GHSA-69fq-xp46-6x23](https://github.com/aquasecurity/trivy/security/advisories/GHSA-69fq-xp46-6x23)
- [Trivy v0.77.0 release](https://github.com/aquasecurity/trivy/releases/tag/v0.77.0)
- [SonarQube Community Build Rust support](https://docs.sonarsource.com/sonarqube-community-build/analyzing-source-code/languages/rust/)
- [Semgrep metrics](https://docs.semgrep.dev/metrics)
- [nodejsscan repository](https://github.com/ajinabraham/nodejsscan)
