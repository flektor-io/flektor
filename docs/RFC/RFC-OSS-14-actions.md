# RFC OSS-14 · Separate fork validation from privileged workflows

**Implemented · P0 · [Open source and release roadmap](RFC-release-roadmap.md)**

## Problem and source evidence

[Dependency labeling](../../.github/workflows/dependabot-priority-label.yml) uses a privileged PR event with metadata and write permissions. [Release](../../.github/workflows/release.yml) uses signing environments and identity tokens. The open-source boundary requires keeping untrusted contribution checks separate from both.

## Starting point

- **First task** — Classify events, permissions and trusted inputs.
- **Required inputs** — [OSS-11](RFC-OSS-11-reporting.md).
- **Budget** — Zero additional charges. Use existing resources and local fixtures. Do not enable billing or perform live publication during implementation.

## Proposed work

1. Inventory workflows and local actions by event, source ref, checked-out revision, permissions, runner, cache, artifact consumers, environment and secrets. Distinguish public fork validation, trusted maintenance and approved release execution. Audit every new workflow against this table.
2. Run untrusted contributions on isolated standard hosted runners with read-only permissions and without signing material. Keep privileged labeling metadata-only, validate the intended actor and avoid executing PR code or interpolating user-controlled text as shell instructions.
3. Narrow permissions by job. Pin third-party actions to reviewed immutable revisions. Separate cache keys by trust level, do not promote PR outputs directly and verify candidate provenance, digest, run identity and revision before any privileged operation.
4. Review hosted runner label overrides, artifact contents and log redaction. Personal machines may run explicitly trusted release builds only. Restrict identity-token permission to jobs with a demonstrated need. Do not attach private keys to preview or contribution environments.

## Acceptance and evidence

Exercise policy fixtures for a fork, Dependabot metadata, a normal member PR, a candidate validation and an approved release. Confirm that only intended jobs receive write or signing authority. Reject an unrelated validation run or artifact. Use dummy identities and no production secrets.

## Failure and recovery

Disable a questionable privileged path and retain read-only validation. Re-enable it only after review. Keep credential incidents within the private reporting process and require independent revalidation before promotion.

## Implementation record

Recorded on 2026-12-23. `test_workflow_trust` in the scripts suite holds the inventory as a table and checks
each workflow against it. A workflow that is not in the table fails the test.

| Trust level | Workflows | Event | Write permission and secrets |
| --- | --- | --- | --- |
| Fork validation | `commit-lint`, `contracts`, `dco`, `rust-quality`, `sdk-quality`, `security` | `pull_request` or manual | None |
| Metadata only | `dependabot-priority-label` | `pull_request`, Dependabot actor | Labels. It does not check out code |
| Maintenance | 12 workflows | Manual | None, except issue alerts in `dependency-duplicates`, `fuzz`, and `platforms-nightly` |
| Release | `release` | Manual | Seven jobs in `PUBLISH` mode, each with a protected environment |

### Change

The sandbox job of `rust-quality` could take its runner from a repository variable, also for a pull request.
A personal machine named in that variable would then run code from a fork. Only a manual run can use the
variable now.

GitHub blocks `pull_request_target` by default since 2026-12-02, so the labeling workflow failed at startup.
It uses `pull_request` now. A fork gets a read-only token on that event.

### Verified

- All external actions have a full commit revision. No step puts a title, body, branch, or comment of a pull
  request into a shell command.
- The release caches do not share a key prefix with fork validation.
- The test runs the `PUBLISH` check from the workflow file with dummy records. It accepts the approved run and
  rejects a fork, a pull request event, another workflow, another revision, a failed run, and a running one.

### Not verified here

The protection rules of the `release-signing`, `release-publication`, `npm`, `plugin-registry`, and
`github-pages` environments are repository settings. [OSS-13](RFC-OSS-13-protection.md) covers them.
