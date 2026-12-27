# RFC IMP-17 · Reduce CI contention without losing validation evidence

**In progress · P1 · M · CI and release engineering**

[Improvement roadmap](README.md) · Source `d852ff933ad99475bb94dfddd82568af55441638`

## Problem and evidence

GitHub reported **29 queued runs and 5 in progress** at 01:19 UTC on December 27, 2026,
which was still December 26 at UTC−03:00. This verifies the reported counts at a new
observation. The earlier observation has no exact timestamp in this review. The job
snapshot showed 20 assigned jobs still active across the Linux runner labels. The
organization reports the Free plan, whose documented standard hosted limit is 20
concurrent jobs, including at most five macOS jobs. The two APIs were read separately.
This is consistent with a saturated shared pool. It cannot attribute each wait to the
repository, distinguish runner provisioning from organization-wide pressure, or prove
quota denial. Public standard GitHub-hosted runners are the only hosted capacity proposed.
[Actions limits](https://docs.github.com/en/actions/reference/limits) ·
[Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions)

[The reported Rust quality run](https://github.com/flektor-io/flektor/actions/runs/52021242816)
took **65.42 minutes** from creation to the last job completing. Change selection started
after 0.23 minutes and ran for 0.42. Stable validation (static) then waited 5.62 minutes
from job creation and ran for 59.13. The repository validation, hostile Wasm suite and
SDK feature matrix steps took 26.78, 6.78 and 20.67 minutes respectively. In
[another Rust run](https://github.com/flektor-io/flektor/actions/runs/52029246872),
the same job waited **18.85 minutes** and ran for **43.60**, ending the workflow at
64.75 minutes. The first case is mostly execution and the second demonstrates material
queue delay on the same critical path.

### Sampling method

- Read the paginated [Actions runs API](https://docs.github.com/en/rest/actions/workflow-runs#list-workflow-runs-for-a-repository)
  for the 28 days ending `2026-12-27T01:19:42Z`, then read every run's attempt jobs
  from the [Jobs API](https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run-attempt).
  All **136 runs and 136 attempt job lists** were returned. GitHub exposed four UTC
  dates with runs, December 24 through 27, with counts of 9, 1, 40 and 86. Frequencies
  below are counts in the observed window. They do not establish a weekly cadence.
- Group by workflow identity and job display name, with dynamic CodeQL grouped across
  PR, main and scheduled runs. The run-list snapshot had 70 successes, 7 failures,
  7 cancellations, 18 skips and 34 outstanding runs. There were no API reruns
  (`run_attempt` above one). Jobs started again by a push are separate runs.
- Queue is run creation to the first runner-assigned job start, or job creation to
  job start for job rows. Run wall time spans first assigned job start to last assigned
  job completion on a completed attempt, including any internal waits. Use timestamps
  at or before the cutoff. Leave queued work and unassigned placeholders out of the
  duration samples. Percentiles use nearest rank and can equal the maximum for small
  samples. Runner-minutes sum assigned jobs with both timestamps, including cancelled
  work that used a runner. This is **4,055.2 observed runner-minutes**, a lower bound
  on work captured by the snapshot, separate from elapsed time and charges.
- The failure numerator includes failure, timeout, startup failure and action-required
  conclusions. Rate denominators exclude skips and cancellations and include terminal
  observed outcomes only. Current status is from the run list and timing from job
  records read shortly afterward. State transitions during collection can affect the
  numbers. PR-to-green for required policy remains unmeasured. The legacy required-check
  endpoint returned no classic branch protection, and the visible branch rules only
  showed deletion and non-fast-forward protections. Verify the effective policy with
  the owner before assigning checks to required or optional sets.

### Workflows

Queue and wall columns show sample size followed by p50/p95 minutes. Ended includes skips
and cancellations. The count of workflow runs is the observed frequency.

| Workflow | Runs | Ended | Failure rate | Cancelled | Reruns | Queue n / p50 / p95 | Wall n / p50 / p95 | Runner-minutes |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: |
| CodeQL (dynamic) | 30 | 19 | 0/17 | 2 | 0 | 26: 0.15/14.78 | 18: 39.52/56.18 | 774.8 |
| Commit message lint | 22 | 18 | 1/18 | 0 | 0 | 18: 1.13/13.27 | 18: 0.13/0.23 | 2.7 |
| Contracts and generated SDKs | 2 | 1 | 0/1 | 0 | 0 | 2: 0.05/7.78 | 1: 49.18/49.18 | 122.9 |
| DCO | 22 | 19 | 0/19 | 0 | 0 | 19: 1.05/13.33 | 19: 0.12/0.20 | 2.5 |
| Dependency security | 7 | 5 | 0/5 | 0 | 0 | 7: 0.17/13.05 | 5: 5.22/6.33 | 35.5 |
| Label priority dependency updates | 18 | 18 | — | 0 | 0 | 0: —/— | 0: —/— | 0.0 |
| Platforms pull request | 2 | 2 | 1/1 | 1 | 0 | 2: 0.05/0.82 | 2: 0.42/14.48 | 14.4 |
| Rust quality | 22 | 14 | 5/12 | 2 | 0 | 19: 1.77/16.10 | 14: 31.83/65.18 | 1501.7 |
| SDK quality | 11 | 6 | 0/4 | 2 | 0 | 11: 2.75/18.17 | 6: 57.08/66.42 | 1600.6 |

### Jobs

Rows count non-skipped jobs returned by the attempt API. Timed jobs have a runner and
both timestamps at the cutoff. Queue and execution are in minutes. A zero-run matrix
placeholder has no timing samples. See the scopes and status rules above.

| Workflow | Job | Jobs | Timed | Failure rate | Cancelled | Rerun jobs | Queue n / p50 / p95 | Execution p50/p95 | Runner-minutes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: |
| CodeQL | Analyze (actions) | 30 | 24 | 0/23 | 2 | 0 | 24: 0.53/16.87 | 0.68/0.77 | 16.1 |
| CodeQL | Analyze (javascript-typescript) | 30 | 22 | 0/22 | 1 | 0 | 22: 0.27/16.92 | 1.08/2.10 | 27.7 |
| CodeQL | Analyze (python) | 30 | 23 | 0/23 | 2 | 0 | 24: 0.17/20.58 | 0.92/1.62 | 23.9 |
| CodeQL | Analyze (rust) | 30 | 18 | 0/17 | 2 | 0 | 26: 0.28/14.77 | 39.52/47.75 | 707.0 |
| Commit lint | Conventional Commit messages | 22 | 18 | 1/18 | 0 | 0 | 18: 1.12/13.25 | 0.13/0.23 | 2.7 |
| Contracts | Node-Rust conformance matrix (playground) | 2 | 1 | 0/1 | 0 | 0 | 2: 0.03/19.10 | 16.17/16.17 | 16.2 |
| Contracts | Node-Rust conformance matrix (rust) | 2 | 1 | 0/1 | 0 | 0 | 1: 0.03/0.03 | 11.02/11.02 | 11.0 |
| Contracts | Node-Rust conformance matrix (typescript) | 2 | 1 | 0/1 | 0 | 0 | 1: 0.03/0.03 | 49.18/49.18 | 49.2 |
| Contracts | Regeneration and SDK checks (checks) | 2 | 1 | 0/1 | 0 | 0 | 1: 0.03/0.03 | 8.55/8.55 | 8.6 |
| Contracts | Regeneration and SDK checks (typescript) | 2 | 1 | 0/1 | 0 | 0 | 2: 0.03/7.77 | 37.98/37.98 | 38.0 |
| DCO | DCO sign-off | 22 | 19 | 0/19 | 0 | 0 | 19: 1.05/13.32 | 0.12/0.20 | 2.5 |
| Security | Cross-ecosystem vulnerability audit | 7 | 7 | 0/7 | 0 | 0 | 7: 0.67/13.03 | 1.82/2.08 | 12.5 |
| Security | Dependency policy and advisories | 7 | 5 | 0/5 | 0 | 0 | 5: 0.03/1.20 | 5.20/6.33 | 23.0 |
| Platforms | Platform change selection | 2 | 2 | 0/2 | 0 | 0 | 2: 0.03/0.78 | 0.12/0.13 | 0.2 |
| Platforms | Reduced platform tests (aarch64-apple-darwin) | 2 | 0 | — | 2 | 0 | 0: —/— | —/— | 0.0 |
| Platforms | Reduced platform tests (x86_64-pc-windows-msvc) | 2 | 2 | 2/2 | 0 | 0 | 2: 0.03/0.47 | 0.27/13.88 | 14.2 |
| Rust | Cargo change selection | 22 | 19 | 0/19 | 0 | 0 | 19: 1.75/16.08 | 0.42/0.45 | 8.0 |
| Rust | Core blocking and workspace informational coverage | 10 | 7 | 0/7 | 1 | 0 | 7: 1.05/21.07 | 44.28/47.82 | 301.5 |
| Rust | Documentation validation | 3 | 2 | 2/2 | 0 | 0 | 2: 0.80/5.07 | 0.43/0.48 | 0.9 |
| Rust | Linux sandbox enforcement | 16 | 10 | 0/10 | 2 | 0 | 10: 0.18/19.27 | 5.43/6.48 | 55.0 |
| Rust | Loopback FFI under Miri | 16 | 12 | 0/12 | 1 | 0 | 12: 0.40/24.68 | 6.28/7.17 | 75.1 |
| Rust | MSRV (Rust 1.95.0) | 10 | 7 | 0/7 | 1 | 0 | 7: 0.67/24.65 | 34.12/37.35 | 234.6 |
| Rust | Plugin isolation gate | 10 | 7 | 0/7 | 1 | 0 | 7: 0.03/15.48 | 0.60/7.72 | 17.2 |
| Rust | Public API snapshots | 16 | 10 | 0/10 | 2 | 0 | 10: 1.63/16.53 | 9.08/11.02 | 93.8 |
| Rust | Published SDK manifests and clean consumers | 16 | 11 | 0/11 | 1 | 0 | 11: 0.37/13.53 | 8.70/10.47 | 94.5 |
| Rust | Required PostgreSQL service evidence | 1 | 0 | — | 0 | 0 | 0: —/— | —/— | 0.0 |
| Rust | SemVer compatibility | 16 | 10 | 0/10 | 2 | 0 | 11: 1.72/25.65 | 6.05/7.50 | 60.7 |
| Rust | Stable validation (package) | 10 | 7 | 0/7 | 1 | 0 | 7: 0.45/28.67 | 2.68/3.45 | 19.1 |
| Rust | Stable validation (static) | 16 | 10 | 3/10 | 2 | 0 | 10: 0.05/18.85 | 42.08/59.13 | 349.2 |
| Rust | Stable validation (tests) | 10 | 8 | 0/7 | 1 | 0 | 8: 0.42/19.22 | 24.62/29.77 | 192.1 |
| SDK | Alpine SDK consumer smoke / aarch64-unknown-linux-musl | 11 | 6 | 0/6 | 1 | 0 | 8: 1.18/5.73 | 48.88/53.23 | 269.9 |
| SDK | Alpine SDK consumer smoke / x86_64-unknown-linux-musl | 11 | 5 | 0/5 | 1 | 0 | 6: 1.32/27.40 | 55.08/58.35 | 254.2 |
| SDK | Package native SDK bridge | 11 | 6 | 0/6 | 1 | 0 | 6: 0.63/9.43 | 17.82/23.03 | 115.2 |
| SDK | Quickstarts | 11 | 6 | 0/6 | 1 | 0 | 7: 0.88/7.75 | 47.15/55.68 | 289.9 |
| SDK | SDK TypeScript / ${{ matrix.version }} | 1 | 0 | — | 1 | 0 | 0: —/— | —/— | 0.0 |
| SDK | SDK TypeScript / current | 6 | 6 | 0/6 | 0 | 0 | 6: 0.03/11.12 | 29.58/35.00 | 176.2 |
| SDK | SDK TypeScript / minimum | 6 | 5 | 0/4 | 1 | 0 | 6: 0.03/26.52 | 31.42/35.22 | 147.3 |
| SDK | SDK artifact size and composition | 7 | 5 | 0/4 | 2 | 0 | 6: 0.03/10.77 | 38.27/39.18 | 185.2 |
| SDK | SDK change selection | 11 | 11 | 0/11 | 0 | 0 | 11: 2.75/18.13 | 0.43/0.47 | 4.6 |
| SDK | SDK consumer smoke / ${{ matrix.sdk }} ${{ matrix.node }} | 1 | 0 | — | 1 | 0 | 0: —/— | —/— | 0.0 |
| SDK | SDK consumer smoke / rust | 6 | 6 | 0/6 | 0 | 0 | 6: 0.03/27.03 | 6.32/7.55 | 37.5 |
| SDK | SDK consumer smoke / typescript 22.13.0 | 6 | 5 | 0/5 | 0 | 0 | 6: 0.03/30.45 | 11.25/12.93 | 58.0 |
| SDK | SDK consumer smoke / typescript 26.14.0 | 6 | 5 | 0/5 | 0 | 0 | 6: 0.03/29.10 | 13.17/13.68 | 62.8 |

### Where time and coverage overlap

- **Rust.** [Rust quality](../../.github/workflows/rust-quality.yml) already uses
  `ci_affected.py` for package ownership and the reverse dependency closure. Docs-only
  changes have a dedicated lane. Full or unknown changes fan out to up to 12 runnable
  jobs including selection and three stable shards, plus any independently selected
  PostgreSQL gate introduced on other revisions. Scoped changes still pay repository
  guards and the affected package compile, lint and tests. Record why a change becomes
  global before tuning selection. Keep workflow/toolchain/lockfile/contracts and
  unknown paths on a conservative route. Preserve the Linux sandbox, hostile Wasm,
  Miri, API, SemVer, packaged consumers and MSRV evidence where applicable.
- **Offline preparation.** Three affected Rust failures reported missing
  `async-trait` in offline mode. Two earlier documentation failures reported missing
  `axum` in offline mode. The base workflow already fetches for its docs lane.
  [PR #35](https://github.com/flektor-io/flektor/pull/35), open at collection, moves
  `cargo fetch --locked` into the affected suite before its offline checks. It is a
  prerequisite to selection experiments, with cold-cache evidence still required.
  The local stable-suite failure at `cargo machete` is a different prerequisite
  issue. The [Dev Container](../../.devcontainer/Dockerfile) and the full static
  workflow provision pinned `cargo-machete` 0.10.1. Keep that check and make tool
  preflight visible in validation evidence.
  [Affected failure log metadata](https://github.com/flektor-io/flektor/actions/runs/52029151690/job/160871305381) ·
  [Documentation failure](https://github.com/flektor-io/flektor/actions/runs/52029167907/job/160871491177)
- **SDK.** [SDK quality](../../.github/workflows/sdk-quality.yml) already shares a
  packaged bridge from its producer with artifact size, TypeScript and SDK consumers.
  The observed expansion is up to eleven running jobs including selection, two Alpine
  targets, Quickstarts, bridge, size, two TypeScript versions and three consumer
  variants. The two observed long paths ended at size and at the minimum TypeScript
  lane respectively. They include the producer dependency. In the latter,
  minimum TypeScript waited 26.52 minutes and ran for 15.53, while the Node 22 smoke
  waited 30.17 and ran for 11.05. Preserve separate assertions for locked minimum
  and current packages, Node and Bun, glibc and musl, and package size/composition.
  [Size path](https://github.com/flektor-io/flektor/actions/runs/52019624801) ·
  [Minimum TypeScript path](https://github.com/flektor-io/flektor/actions/runs/52029151726)
- **Contracts.** [Contracts](../../.github/workflows/contracts.yml) expands into two
  regeneration phases and three conformance groups. One completed run showed 49.18
  minutes for TypeScript conformance, with 23.12 to build the packages it imports.
  The TypeScript regeneration phase ran 37.98 minutes in parallel. Both it and SDK
  quality build parts of the TypeScript/Wasm surface. Compare command, inputs,
  feature profile, SDK variant, target, revision and assertions before calling a
  step redundant. Defaults, coverage instrumentation and MSRV builds have different
  inputs. Security advisory checks and behavior tests have different evidence.
  [Contracts run](https://github.com/flektor-io/flektor/actions/runs/51676944428)
- **Caches.** Read 46 completed assigned job logs selected for a completed cache/setup
  step or a failing job. Cargo build/dependency combined restores reported misses in
  24/24 sampled Stable jobs, 6/6 native SDK bridge jobs and 11/11 Alpine SDK jobs.
  Two of seven sampled full static jobs restored both pinned Cargo helper binaries.
  Bun setup restored its own cache in some SDK/Stable logs. The selection and log
  formats do not establish a repository-wide Bun, Node or incremental compilation
  hit rate. The cache usage endpoint reported 40 active entries at 9.49 GB decimal
  (8.84 GiB). SHA-suffixed keys, PR ref visibility and eviction are candidate causes.
  Measure exact hit, restore-prefix hit, miss, restore/upload cost and cache eviction
  before choosing keys. Available bytes differ from a configured storage limit.
- **Obsolete work.** Rust, SDK, Contracts and security already cancel in progress
  by workflow and ref. DCO has no concurrency stanza in the baseline. CodeQL is
  generated separately. On PR #31, [the earlier CodeQL run](https://github.com/flektor-io/flektor/actions/runs/52029532068)
  used 41.8 assigned job-minutes after a new SHA for that branch appeared, and
  [the next](https://github.com/flektor-io/flektor/actions/runs/52031142353) used 18.3
  after another update. The 60.1 minutes were measured overlap, an upper bound on
  reclaimable capacity if policy allowed immediate cancellation. Preserve alerts,
  evidence and branch/ruleset semantics. Read actual run attempt/ref and exclude
  active release, main, schedule and manual evidence before considering cancellation.
- **Cadence.** The tracked platform, fuzz, reliability, telemetry and Dev Container
  triggers in this baseline are manual, regardless of names. The dynamic CodeQL
  sample includes a scheduled run. Keep [IMP-01](RFC-IMP-01-control-cadence.md) as
  the owner of cadence evidence and [REL-12](RFC-REL-12-ci.md) as the runner/budget
  policy. The earlier zero-run record in REL-12 is historical.

## Objectives and non-goals

- Establish a baseline over two active weeks and at least 30 eligible PR revisions
  per changed cohort (docs-only, scoped Rust, full/SDK). Extend the window if volume
  is lower. Report p50/p95 PR revision to green, from a ready PR event or synchronized
  head to all applicable checks passing under the agreed policy, and PR open to first
  green separately. Report never-green and superseded revisions independently.
- Target **25% lower p95 PR-revision-to-green** for scoped Rust/SDK and docs cohorts
  and **20% fewer runner-minutes per completed eligible PR revision**, compared with
  a matched baseline. Target **p95 first-runner wait at or below 12 minutes** in Rust
  in matched-load cohorts. Preserve first-attempt pass rate within two percentage
  points, zero missing gate evidence, and zero additional charges. These are pilot
  targets, with insufficient PR-to-green baseline evidence today.
- Do not change release trust, supported targets, runners, billing, quotas or required
  checks in this RFC. Do not automate unreviewed code on personal machines or make
  external artifact storage a requirement. Keep the local contingency and exact
  candidate evidence defined by REL-12.

## Proposal and trade-offs

The ranges below are planning assumptions per applicable unit. They overlap and must not
be summed. Runner savings count work avoided. Wall-time savings require the change to
lie on the critical path.

| Change | Estimated saving and basis | Effort | Coverage risk and rollback |
| --- | --- | --- | --- |
| Verify the cold-cache preflight in #35 and present pinned local tools | Avoid one wasted failed lane and a second queue per affected incident. Budget 0–3 added minutes per cold run for fetch pending measurements. Three logs establish the failure class. Net savings depend on incident rate. | S | Low. Verify offline remains effective after a locked fetch. Revert fetch placement if it regresses and restore a per-lane fetch with the same lockfile. Keep cargo-machete. |
| Split stable dependency caches from optional compiled output and distribute trusted warm keys | 2–8 runner-minutes per recovered cold job as a pilot hypothesis. At four such jobs, 8–32 runner-minutes per eligible PR. Measure downloads, extraction, rejected Cargo fingerprints and upload separately. | M | Low if caches accelerate setup only. Use toolchain/target/profile/lockfile and input compatibility keys, restore trusted writes, and retain a cold path. Revert cache policy without changing validation. |
| Stop only superseded PR work where evidence may safely expire | Up to 60.1 runner-minutes across the two observed CodeQL revisions. Assume 0–20 per future superseded long job until permissions, cancellation time and alert behavior are proven. DCO saves little direct execution time. | S–M | Low for keyed repo jobs, higher for managed CodeQL. Gate CodeQL changes on security-owner review. Disable added cancellation if different revisions, branches or evidence are affected. |
| Improve affected dispatch and preserve mandatory checks | Hypothesis of 10–25 runner-minutes and 5–15 critical-path minutes per demonstrably narrow PR. A static Rust job alone had p50 42.08 minutes across a mixed sample. Keep full fallback and shadow-compare selected versus actual full checks. | M | Medium. During pilot the existing gates remain authoritative. Restore full selection on any missed affected owner, missing status or mismatched case count. |
| Reuse exact SDK artifacts in equivalent contract and SDK consumers | Hypothesis of 5–15 net runner-minutes per removed equivalent rebuild after transfer and verification, bounded by the observed 23.12-minute TS build step. Keep independent producer paths if the material differs or transfer puts extra work on the critical path. | M | Medium. Pin run, attempt, commit, platform/ABI, features, tools and manifest. Never consume fork-built artifacts in privileged workflows. Reject missing or mismatched artifacts and rebuild, then revert to local per-job builds if parity or latency regresses. |
| Move proven informational work to an approved off-peak cadence and tune fan-out | Potentially 5–20 runner-minutes off each eligible PR peak, after accounting for periodic cost. Only if workspace-wide informational coverage can be separated from blocking core coverage with data parity. Use matrix caps only if replay shows lower queue and no p95 regression. | M | Medium to high. No security, platform or compatibility gate moves without explicit owner approval and equivalent pre-merge evidence. Revert cadence or parallelism independently and report backlog or missed intervals. |
| Evaluate merge queue after CI demand falls | No savings credited. It can replace manual rebases but adds `merge_group` runs. Require measured lower rebasing/revalidation cost than added group cost. | M | High operational risk. Disable queue and restore the reviewed pre-existing protections if check delivery, costs or latency regress. |

Keep stable required status names available on every applicable PR. Where a workflow
would be skipped by path filters, evaluate an always-reported policy check only after
the owner approves the required names. It must distinguish an explicitly inapplicable
lane, with path evidence, from a missing, cancelled, stale or failed required lane.
Validate renames, unknown paths, truncated changed-file lists, fork PRs and manual full
runs. Narrow the expensive job, rather than depending on a workflow skip to satisfy
a required check. Preserve job names until any ruleset changes have been separately reviewed.
[Workflow path filters](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax)

Merge queue is available for a public organization-owned repository. First prove
`merge_group` events deliver the same required statuses on the group SHA with a fresh base,
plus correct invalidation when a group is rebuilt. Begin with build concurrency one if
a pilot is approved. Observe queue admission, group CI cost and merge completion as
separate metrics. Keep only non-failing PRs eligible during a pilot.
[Merge queue requirements](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue)

## Alternatives deferred or rejected

- Reject larger runners, paid capacity or excess storage. More matrix parallelism alone
  shifts queue time to other PRs and can increase duplicate setup.
- Reject a blanket full-suite-to-nightly switch. Slow failures can still be required
  pre-merge evidence. A cadence decision requires owners, retention and an on-demand
  path without new spend. Reuse existing manual/nightly definitions if explicitly chosen.
- Reject disabling offline checks or accepting stale cache entries as validation.
  An offline check with cache-only dependency resolution obscures cold failures.
- Defer consolidating DCO and commit lint into one job. Both currently execute in
  under a quarter-minute at p95. Any benefit is queue slots at bursts, and stable status
  identities and trust boundaries must be preserved first.

## Phases and acceptance evidence

1. **Observe.** Record workflow ID, job ID, event, revision, attempt, selection reason,
   runner labels, cache outcomes, queue and runtime, test counts and relevant artifact
   bytes. Use read-only logs and existing summaries. Collect matched-load PR cohorts,
   including first failure reason and repeat work after new SHAs. Snapshot the effective
   ruleset and required statuses with the maintainer. Run a clean local contingency
   rehearsal with pinned tools and separately label its evidence.
2. **Remove avoidable cold failures and waste.** Validate #35 on a fresh standard runner
   and locally with empty caches, then use opt-in existing capacity for a cache and
   cancellation pilot. Acceptance requires the same offline contracts and test
   counts, idempotent commands, no cache-trust expansion, and intact subsequent
   runs after cancellation. Do not create routine duplicate shadow jobs merely
   for measurement. Use existing full/dispatch runs and budget-neutral local fixtures.
3. **Prove selection and reuse.** Compare full and proposed selected coverage across
   docs-only, scoped, multi-owner, global, unknown and renamed-path fixtures.
   Verify protocol/SDK changes, security-sensitive edits, selected positive PostgreSQL
   counts, injected missing artifacts and deliberately failing checks. Demote or move
   any coverage only by separate maintainer decision with evidence at the same revision.
4. **Decide cadence and queue.** Publish the agreed cadence alongside IMP-01 and check
   source triggers against its receipts. After a matched before/after window, accept
   only if the latency and runner-minute targets hold without extra charges, coverage
   holes, new false greens or higher failure rates within the stated tolerance.
   Otherwise revert the relevant pilot and record the observed result and reason.

## Compatibility and rollback

This RFC changes documentation only. Future proposals should be reversible independently
by selection, cache or artifact policy, cancellation, cadence and merge queue. Keep
complete stable and release validation invocable locally and through the existing paths.
During rollback, restore the previous workflow or required-check wiring, run the required
set on the exact candidate, and mark skipped, pending or stale evidence explicitly.
Do not merge on a failed or missing mandatory gate.

## Implementation record

2026-12-27. Phase 1 has its collector and a first observation, and phase 2 has its cache and DCO
changes. Latency targets, selection changes, reuse, cadence and merge queue remain open.

### Delivered

- `scripts/internal/ci_contention.py` reads run attempts and jobs from the Actions API and reports
  queue, runtime, failures, cache restores and pull request revisions by cohort. A cohort comes from
  the jobs that ran: `full/SDK` (MSRV or an SDK lane), `scoped Rust` (Stable validation only) and
  `docs-only`. A saved snapshot keeps the evidence of runs that are deleted later.
- The Rust Stable, native SDK bridge and Alpine jobs record each Cargo restore as `exact`, `prefix`
  or `miss` in a step name, which the Jobs API returns. Cache keys and paths are unchanged.
- DCO cancels the superseded run of the same pull request, as commit lint already does.
- Selection fixtures cover a change with several owners and a rename between owners.

### First observation

`ci_contention.py --days 14`, merged with a copy taken before the runs of closed pull requests were
deleted: 638 runs from December 24 to 27, collected at about 14:25 UTC. Minutes, nearest rank.

| Cohort | Revisions | Green | Superseded | Never green | Pending | To green p50/p95 | Runner-minutes per finished | Rust first runner wait p50/p95 |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| docs-only | 29 | 20 | 5 | 1 | 3 | 76.68/144.67 | 49.3 | 12.80/95.58 |
| scoped Rust | 3 | 0 | 1 | 0 | 2 | — | — | 17.15/17.77 |
| full/SDK | 74 | 27 | 37 | 1 | 9 | 175.25/278.08 | 343.7 | 7.65/38.27 |
| other | 3 | 2 | 0 | 0 | 1 | 39.38/58.13 | 43.2 | — |

- This is **not the baseline the objectives ask for**. It covers four days instead of two active
  weeks, no cohort has 30 green revisions, and many proposals were being implemented in parallel.
- Half of the full/SDK revisions (37 of 74) were superseded before turning green.
- The Rust first runner wait p95 was above the 12-minute target in every cohort that ran it.
- CodeQL used 4,703.8 runner-minutes, 4,348.5 of them in its Rust analysis.
- Rust quality and SDK quality run on `pull_request` and `workflow_dispatch` only, so merges to
  `main` do not save a cache that other pull requests can restore. This follows from the workflow
  triggers and GitHub cache scopes; the cache listing was not read.

### Cold-cache check of #35

`check.sh affected flektor-connector-decision-table` with an empty `CARGO_HOME` and target
directory fetched the locked dependencies, then passed the guards and the offline check, Clippy and
test steps. It stopped at the SDK reexport comparison because the machine lacked `cargo-public-api`.

### Open

- Collect two active weeks and 30 green revisions per cohort, then compare against the targets.
  PR-open-to-first-green is not reported.
- Read the cache restore counts before changing keys or adding a warming run on `main`.
- Cancelling superseded CodeQL runs needs the security owner, because CodeQL uses the managed setup.
- Selection changes, artifact reuse, cadence and merge queue have no evidence yet.

Rollback: revert the commit. No required check, job name, runner or cache key changes.

### Latency changes approved by the maintainer

A second pass over 702 runs (24 to 27 December, 19,768 runner-minutes) found that a job waited 16
minutes at the median and 84 at p90 with all 20 hosted slots busy. The maintainer approved these
changes on 27 December, including the ones that move evidence after the merge:

- Scripts and workflows no longer select the Cargo workspace unless they define the build or the
  validation. A repository policy job runs the guards and script tests.
- The affected suite runs tests once, in a job apart from the compilation checks.
- Drafts run the fast lanes. Ready pull requests run the rest.
- A pull request only compiles at the MSRV. Alpine smokes run when packaging changes. Nightly runs
  on `main` keep the MSRV tests and Alpine.
- Measuring only the core ring packages on pull requests was tried and reverted: without the tests of
  the other packages the ring covers 84.53% of its lines, below its 85% floor.
- CodeQL moves to an advanced setup: Rust on `main` and weekly. The default setup has to be
  disabled when this is merged.
- Quickstarts build release code with 16 codegen units and without LTO on pull requests. In a
  four-CPU container that profile built the loopback library in 7 minutes instead of 19.5.
- x86_64 SDK jobs install the checksummed `wasm-bindgen` binary.

The native bridge keeps the release profile because the size budgets measure it. Splitting
`flektor-host`, which alone took 10 of the 19.5 minutes, stays open. To roll back, revert the commit
and enable the CodeQL default setup again.

