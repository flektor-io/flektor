# RFC OSS-12 · Review what became public with the repository

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

Changing visibility makes older commits, archived branches and public outputs relevant to a disclosure review. The [security policy](../../SECURITY.md) defines reporting scope. [Release packaging](../../.github/workflows/release.yml) and the [manual process](../releasing/0.1.0-manual-runbook.md) also produce logs, archives and metadata.

## Starting point

- **First task** — Inventory public surfaces and assign a private reviewer.
- **Required inputs** — [OSS-11](RFC-OSS-11-reporting.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Assign an authorized reviewer and record the reviewed refs and timestamp privately. Cover reachable history, non-default branches, public issues, attached logs, generated documentation, source maps, old distributions and public CI artifacts. Mark inaccessible or expired evidence as unknown.
2. Use available [secret scanning](https://docs.github.com/en/code-security/secret-scanning/introduction/about-secret-scanning) and approved local defensive checks. Review security alert settings and coverage before claiming completeness. Keep proprietary inputs local. Do not transmit contents to a third-party scanning service or test credentials against live accounts.
3. Classify synthetic fixtures, public verification keys, personal contact data and potentially sensitive material separately. Record only redacted identifiers, location, owner and disposition in restricted evidence. Avoid publishing sensitive values in a PR, command output or documentation.
4. Escalate credible exposure through the private policy. Have authorized owners revoke or rotate affected credentials and assess impacted releases before resuming. Any cleanup or history rewrite requires separate coordination. Removing a file from the default branch cannot invalidate existing copies.

## Acceptance and evidence

Validate the process using inert synthetic fixtures and known public test keys. Produce a sanitized coverage summary, outstanding decisions and confirmation of authorized remediation. A pending material exposure blocks release. A clean scan alone cannot establish absence across unreviewed surfaces.

## Failure and recovery

Suspend promotion and preserve restricted evidence when scope is uncertain. Resume only after incident ownership and safe credentials are confirmed. Never restore exposed credentials or erase incident evidence as part of rollback.

## Implementation record

Recorded on 2026-12-23. **This is not a completed exposure review.** The scan was local and its output was
redacted. No content went to a service, and no credential was tried.

| Surface | Coverage | Result |
| --- | --- | --- |
| All blobs in all local refs | 5,710 blobs, 4,375 paths | No cloud, GitHub, npm, Slack, or Stripe token and no signed JWT matched |
| URLs with a password | Same | 26 files, all with example or local hosts and dictionary words |
| Private keys | Same | Seven test fixtures under `connectors/*/provider/tests/fixtures` |
| Public trust roots | Current tree | Public keys only |
| Continuous check | `security-static` job | It scans for secrets and redacts its findings |
| Issues, pull requests, and discussions | Not reviewed | Unknown |
| CI logs and artifacts | The public run list is empty | Unknown for expired or deleted runs |
| Forks and existing clones | Cannot be reviewed | Unknown |

A pattern scan cannot find a secret with an unknown format, customer data, or a private name.

### Blocked by

The owner must name an authorized reviewer and a private place for the evidence. The reviewer then confirms
the seven fixture keys were never used elsewhere, reviews the unknown surfaces, and checks that GitHub secret
scanning and push protection are on. Any cleanup of the history is a separate decision.

### Reviewer named, 2026-12-23

The repository owner is the authorized reviewer. The evidence stays on the owner's computer, outside the
repository. The review itself is pending.

### Public surface sweep, 2026-12-24

The owner authorized a read-only sweep. It ran on the owner's computer, and its findings stay outside the
repository. It searched for cloud, GitHub, npm, Slack, Stripe and Google credentials, private keys, signed
JWTs, URLs with a password, personal home paths, and addresses of common mail providers.

| Surface | Coverage | Result |
| --- | --- | --- |
| Issues, pull requests, reviews, and comments | All | No match |
| CI logs | 18 of 23 runs. Five cancelled or failed-at-start runs have no log | No match |
| CI artifacts | All 12, with nested archives, 9,703 files and 6.0 GB in total with the other surfaces | Only URL passwords in compiled third-party libraries, with `localhost`, `127.0.0.1` or `example.com` hosts |
| Releases, forks, discussions | None exist | Nothing to review |
| GitHub secret scanning | Enabled | No open alert |

On 2026-12-24 the owner accepted this result and confirmed that the seven fixture keys were never used
outside the tests. The review is closed with these limits: five runs without a log, the Actions caches, and
secrets with an unknown format were not covered. Push protection stays off until the owner asks for it.

### Closed by the owner, 2026-12-27

The owner confirmed the closure with the limits above. Activity after 2026-12-24 is outside the sweep.
The owner also chose to enable push protection, which replaces the earlier decision to leave it off. On
2026-12-27 the setting was still disabled: only the owner can change it, under
Settings, Advanced Security, Push protection.
