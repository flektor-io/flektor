# RFC OSS-20 · Decide whether to announce the first release

**Blocked · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[RELEASE.md](../../RELEASE.md) and the [first-release guide](../releasing/README.md) describe different operating routes. A public repository, successful build or published tarball alone cannot show that an individual or enterprise can use the complete product. The release owner needs one evidence-based decision.

## Starting point

- **First task** — Build a pass, fail and pending evidence table.
- **Required inputs** — [OSS-02](RFC-OSS-02-discovery.md), [OSS-07](RFC-OSS-07-history.md), [OSS-12](RFC-OSS-12-exposure.md), [OSS-16](RFC-OSS-16-baselines.md), [REL-08](RFC-REL-08-consumer-tests.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Freeze the candidate SHA, tree digest, scope and artifact inventory. Maintain one row per requirement with owner, command or check, target, expected outcome, observed count, evidence reference, timestamp and status. Distinguish passed, failed, pending and explicitly out-of-scope. Redact personal paths and credentials.
2. Before external writes require branch and history checks, authentic baselines, generated changelog, version consistency, license clearance, signing rehearsal, eligible zero-charge infrastructure, recovery drill and a working reporting path. Verify source and packaged examples. A missing P0 result blocks authorization.
3. Run promotion against fixtures before requesting release approval. In an authorized publication verify anonymous versioned assets, index and signature, npm candidate and any included crates before moving stable pointers. Record the first public write separately from announcement.
4. Require Bun first and Node.js separately for every claimed TypeScript target. Record real engine startup, workflow output, selected plugin, offline transfer, durable restart and consumer-visible errors. Verify a clean installation by stable name after promotion. Mark any unproven capability pending.
5. Announce only after independent read-back. Publish supported platforms, limits, deployment assumptions, offline refresh instructions and known issues. Assign the next registry renewal and a backup procedure. Preserve evidence of time, bytes and charges without adding a paid service.

## Acceptance and evidence

Exercise a complete local rehearsal, a skipped target, an expired index, a missing Bun result, an unavailable optional Cargo channel and an interruption after one immutable public write. Confirm no skipped or stale evidence is presented as success. Distinguish a ready-to-publish decision from a verified public launch.

## Failure and recovery

Withhold announcement on any required failure. Preserve receipts, identify affected users and authorize a corrected release or higher index generation where needed. Never advertise a rollback of already public bytes or claim compatibility without evidence.

## Launch evidence (December 2026)

**Decision supported by this table: do not publish yet.** Several P0 requirements are blocked or pending.
"Passed" means that the check ran here on the stated system. A result does not transfer to another target or to a
later candidate. Freeze the candidate first, and then repeat every row for its commit.

| Requirement | Status | Evidence or missing part | Who |
| --- | --- | --- | --- |
| Scope and version consistency | Passed | [OSS-17](RFC-OSS-17-scope.md), [OSS-18](RFC-OSS-18-versions.md): 193 planned items, on Windows and Linux | |
| Compatibility baselines | Partial | [OSS-16](RFC-OSS-16-baselines.md): both references resolve. The SemVer comparison is pending | CI |
| Changelog | Failed | `changelog.py --check --tag v0.1.0`: the last commits are missing. Generate it from the frozen history | Release owner |
| Contributor declarations | Failed | [OSS-07](RFC-OSS-07-history.md): the DCO check fails on the current history. The sign-off on the integration branch is postponed | Contributor |
| Integration into `main` | Blocked | [OSS-06](RFC-OSS-06-branches.md) | Owner |
| Branch and tag protection | Partial | [OSS-13](RFC-OSS-13-protection.md): three rulesets are active. Required checks are pending | Owner |
| Exposure review | Blocked | [OSS-12](RFC-OSS-12-exposure.md): local scan only. The review is pending | Owner |
| Private reporting | Partial | [OSS-11](RFC-OSS-11-reporting.md): enabled, delivery not confirmed | Owner |
| License and notices | Partial | [OSS-15](RFC-OSS-15-licensing.md): generated and checked, legal review pending | Owner |
| Signing | Partial | [REL-05](RFC-REL-05-signing.md): rehearsed with disposable keys | Key owner |
| Hosted checks | Pending | [REL-12](RFC-REL-12-ci.md): no workflow has run in the public repository | Owner |
| Bun, Linux x64 GNU | Passed | [OSS-04](RFC-OSS-04-bun-node.md) | |
| Node.js, Linux x64 GNU | Passed | [OSS-04](RFC-OSS-04-bun-node.md) | |
| Bun and Node.js, five other targets | Pending | [REL-03](RFC-REL-03-builders.md), [REL-08](RFC-REL-08-consumer-tests.md) | Release owner |
| Linux sandbox enforcement | Passed | [REL-16](RFC-REL-16-linux-sandbox-evidence.md): passed on Linux arm64 and x64 with Landlock ABI 10. The x32 rule was not exercised, because the x64 kernel has no x32 support | Release owner |
| Durable restart from a clean consumer | Pending | Host tests pass on PostgreSQL. No packaged consumer ran it | |
| Offline project with a provider | Pending | [REL-09](RFC-REL-09-offline.md) | |
| Promotion order and recovery | Partial | [REL-07](RFC-REL-07-promotion.md): order and npm reconciliation tested | |
| Registry renewal | Partial | [REL-06](RFC-REL-06-registry-renewal.md): tested with a controlled clock | Key owner |
| Repository description and front page | Pending | [OSS-01](RFC-OSS-01-landing.md), [OSS-02](RFC-OSS-02-discovery.md) | Owner |
| npm account and publisher | Blocked | [REL-15](RFC-REL-15-npm-identity.md) | Owner |
| Cargo channel | Out of scope | [OSS-19](RFC-OSS-19-cargo.md): deferred for 0.1.0 | |

### Rehearsed failures

An expired index, a missing file, expired evidence, different public bytes, and an interruption after one
upload have tests. They stop the release or keep it resumable. A skipped target cannot appear as complete,
because the plan compares every expected file. No rehearsal of the complete launch ran.

### Order to unblock

1. The owner finishes the exposure review and, after the last RFC that adds changes, signs off on the
   integration branch. The required checks on `main` follow.
2. A pull request from `dev` to `main` starts the hosted checks for the first time.
3. The owner freezes the candidate and builds the six targets. Every row is then checked again.
