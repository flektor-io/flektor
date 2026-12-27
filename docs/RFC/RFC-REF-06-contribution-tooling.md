# RFC REF-06 · Unify commit parsing across contribution checks

**Implemented · P2 · M · Repository tooling**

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

## Implementation record (2026-12-27)

Base revision `ee477fa`.

- `commit_history._records` splits `git log` output into NUL-separated fields for both readers. It
  takes only the field count. Each reader keeps its log format, range, order, typed record, message
  trimming and, for DCO, the rejection of a whitespace-only hash.
- Trailer scanning stays separate because the boundary cases do not give the same final block.
- `contribute.py` calls only `CommitLinter._commit_violations`, on a subject that has no commit yet.
  It is unchanged and no Git subprocess was added.

`CommitReaderTests` in `scripts/tests/test_commit_lint.py` passed against the base readers before the
extraction and passes after it. It compares the ordered SHAs, fields, exit codes and exact
diagnostics of both checkers over one range with distinct author and committer, a merge, two
trailers and non-ASCII text.

Current differences, preserved and left for a separate policy decision:

| Case | DCO | Commit history and lint |
| --- | --- | --- |
| `BREAKING CHANGE:` footer after the sign-off, same block | Sign-off not found, commit rejected | Both lines are trailers |
| Indented sign-off as the last line | Commit rejected | Counted as a trailer |
| Message that starts with a blank line (synthetic record) | Leading lines removed | Empty subject |
| Whitespace-only hash (synthetic record) | Skipped | Kept |

Both readers also cut a message at a literal `0x1e` byte. A sign-off before that byte is read as
the final block even when more text follows it in Git.
