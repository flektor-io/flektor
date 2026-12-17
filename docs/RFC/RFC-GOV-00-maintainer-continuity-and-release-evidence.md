# RFC GOV-00: Maintainer continuity and per-candidate CI evidence

**Status:** The owner accepted the single-maintainer risk on 2026-12-16, and the support statement
is recorded in the versioning policy. This satisfies A2 through its documented risk-acceptance
alternative. A1 runbook rehearsal, A3 per-candidate evidence, and A4's verified security contact
remain open; `SECURITY_CONTACT` is still a placeholder and private reporting is not verified.

**Priority:** **Strategic** for the comprehensive review series; tracked outside the waves like
[REL-00](RFC-REL-00-1-0-release-prerequisites.md).

**Owners:** release owner, repository administrator.

**Source analysis:** [Testing, tooling, and governance](../analysis/comprehensive-review/testing-tooling-and-governance.md)
(GV-01, GV-04, TT-08), [roadmap](../analysis/comprehensive-review/roadmap-and-prioritization.md) (GV-01).

**Code baseline:** `2834d8f4` (2026-11-29).

**Dependencies:** REL-00 Part A; [DOC-01](RFC-DOC-01-documentation-consolidation.md) contributor path.

## How to use this RFC (read first)

Read [AGENTS.md](../../AGENTS.md), [RELEASE.md](../../RELEASE.md), and REL-00. Nothing here can be
closed by a repository change alone.

## Summary

The visible history has 170 commits since 2026-11-09 by one author, starting from an initial import of
about one million lines. A library that others depend on needs at least a second person able to
review, release, and sign, and a public record that the quality gates passed on the released commit.
REL-00 notes that no green quality or contracts run existed on the default branch at audit time.

## Goals and non-goals

Goals:

- A written release and signing runbook that a second maintainer has executed in a rehearsal.
- At least one regular reviewer with merge rights before the first registry release, or an explicit
  recorded acceptance of single-maintainer risk in the support statement.
- For every release candidate: CI run URLs, SHA, and results recorded in REL-00's evidence log.

Non-goals:

- Changing licensing or governance model.

## Decided design

### A1. Runbook rehearsal

The release owner writes the runbook from RELEASE.md and REL-00 and a second person rehearses it on a
test tag in a fork; gaps are fixed in RELEASE.md.

### A2. Reviewer

Name a reviewer and record it in CODEOWNERS for the core ring ([ARCH-02](RFC-ARCH-02-support-rings.md)).

### A3. Evidence per candidate

For each candidate SHA, append the `rust-quality`, `contracts`, `sdk-quality`, `security`, and
`platforms` run URLs and results to the REL-00 evidence log; a queued, stale, or skipped run is
recorded as pending.

### A4. Support statement

The release notes state the maintainer situation, response expectations, and security contact (REL-00
A5).

**Owner decision (2026-12-16):** The owner chose the single-maintainer risk-acceptance path instead
of selecting a second reviewer. The [versioning policy](../reference/versioning-policy.md#maintenance-and-security-support)
records the current maintainer and review situation, the absence of a general-support response
commitment, and the security response targets. The repository has not yet provisioned a monitored
fallback contact or verified GitHub private vulnerability reporting, so the security-contact portion
and A4 remain open pending REL-00 A5.

## Validation

Evidence log rows for A1–A4.

## Compatibility and performance impact

None.

## Risks and mitigations

- **No reviewer available.** A4 makes the risk explicit to adopters instead of hiding it.

## Rollback

Not applicable.

## References

- [REL-00](RFC-REL-00-1-0-release-prerequisites.md)
