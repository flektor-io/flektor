# RFC REF-06 · Unify commit parsing across contribution checks

**Proposed · P2 · M · Repository tooling**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

[DcoChecker](../../scripts/internal/check_dco.py) reads author, committer, parents and
message from a base-to-head range. [CommitHistory](../../scripts/internal/commit_history.py)
reads timestamp, parents and message in reverse Git log order. Both split records on
a record separator and fields on NUL. They also inspect the end of a message for trailers.
A fix for line endings or a multiline body can reach only one reader. A contributor may then
see a different interpretation in local checks and CI.

The two policies have different jobs. A correctly attributed sign-off can coexist with
an invalid subject. A well-formed subject cannot establish who signed the commit.

## Decision and boundaries

Share parsing mechanics only where the two readers agree. Preserve independent decisions
for DCO and [commit lint](../../scripts/internal/check_commit_messages.py).
[DX-01](RFC-DX-01-validation-loops.md) owns validation selection and
[DX-02](RFC-DX-02-maintainability-checks.md) owns maintainability checks.
[IMP-16](RFC-IMP-16-review-policy.md) concerns review thresholds. This work adds no gate,
command, exemption, dependency or policy for autonomous publication.

## Implementation sequence

1. **First task** — Build a temporary Git history with distinct author and committer,
   a merge, multiple trailers and a non-ASCII message. Record the ordered SHAs, parsed
   fields, exit codes and diagnostics from both readers over the same range.
2. Exercise both readers on synthetic LF and CRLF records, blank bodies, absent parents
   and truncated input. Document current disagreement before choosing a shared rule.
   Escalate any case that would change acceptance to a separate policy decision.
3. Extract a private record iterator parameterized by field count in the existing tooling.
   Leave log formats, revision selection, ordering and typed records in their owners.
   Consolidate trailer scanning only if the boundary cases agree on the same final block.
4. Inspect [contribute](../../scripts/internal/contribute.py) for callers of the linter.
   Keep preflight checks usable before a commit exists. Avoid adding a Git subprocess.
   Follow [tooling inventory guidance](../../scripts/README.md) for derived outputs.

## Acceptance and evidence

Run [DCO](../../scripts/tests/test_check_dco.py), [lint](../../scripts/tests/test_commit_lint.py)
and [contribution](../../scripts/tests/test_contribute.py) tests in isolated repositories.
Include a sign-off in the body, mismatched identity, a valid committer signature and a
bad subject with valid DCO. Compare exact violations and order. Never publish a test branch.
Keep the shared reader only if it removes duplicated parsing without policy switches.

## Compatibility and rollback

Keep command flags, range semantics, stdout, exit status and publication checks stable.
Revert the reader and restore each consumer independently using the same fixture history.
No workflow permissions, Git identity or branch protection changes.
