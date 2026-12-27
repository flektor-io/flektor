# RFC DX-04 · Simplify contributions and protect human authorship

**Implemented · P1 · Developer experience and repository policy**

[RFC index](README.md) · Baseline `f61b5da6` · [First contribution](RFC-OSS-08-contributing.md) ·
[Validation loops](RFC-DX-01-validation-loops.md) · [Concurrent worktrees](RFC-DX-03-concurrent-worktrees.md)

## Decision requested

Adopt one contribution process for manual and assisted development. Let a contributor open a
routine PR using Git and a short guide. Keep the person responsible for the work in control of
attribution and publication. Approve stages 1A and 1B first. Each later stage has its own exit
criteria. All stages are approved and implemented. Two repository settings remain owner decisions: a
required policy check and squash merges by default.

## Problem and evidence

The [contribution guide](../../CONTRIBUTING.md) sends people to [agent instructions](../../AGENTS.md)
and asks for full local checks. The [contributor path](../development/contributor-path.md) lists
focused checks before a PR. The [PR template](../../.github/PULL_REQUEST_TEMPLATE.md) allows CI to
supply the full suite but asks people to transcribe owners, commands and counts. A contributor
must reconcile these instructions before knowing when to request review.

The [helper](../../scripts/internal/contribute.py) creates and accepts only `codex/` branches.
Merge commits `b73c319` and `f61b5da` retained a different assistant prefix from PRs #25 and #26.
The author field alone cannot prevent this. The helper uses the last commit subject and a
nonempty body file to open a PR. The [DCO checker](../../scripts/internal/check_dco.py) matches a
sign-off to the author or committer. It cannot establish who authorized publication.

## Contributor experience

1. Start from current `main` in a fork or authorized checkout. Create one short-lived branch
   for one reviewable outcome, for example `git switch -c feat/120-scheduling-contracts`.
2. Edit the owning component, add focused tests and update the relevant guide. Follow links
   to architecture or compatibility rules when the change reaches those boundaries.
3. Run the documented local check. Once stage 3 is complete, use `./scripts/check.sh auto`.
   Review the diff and stage intended paths explicitly.
4. Commit with a truthful sign-off, for example
   `git commit -s -m "feat(runtime): support scheduled workflows"`. Push to the contributor's
   remote and open a PR against upstream `main`. A maintainer reviews and merges.

Ordinary fixes, documentation and established extension patterns can go straight to a PR.
Recommend an issue for a new operator or conventional connector. Use an issue to coordinate
work across owners. Request an RFC before implementing a breaking change, new protocol,
material architecture decision or change to execution, persistence or replay semantics.
For SDK additions, use the same decision criteria. Split accepted designs into linked issues
with independently testable outcomes and explicit dependencies. Avoid duplicate proposals.

## Identity and publication rules

| Surface | Required behavior |
|---|---|
| Branch | Use `type/slug` with an optional issue number in the slug. Allow `feat`, `fix`, `docs`, `refactor`, `perf`, `test`, `ci`, `build`, `chore` and `rfc`. Use lowercase words and digits separated by hyphens. Reject assistant namespaces and self-attribution. |
| Author and committer | Preserve legitimate identities. Never assign an LLM as author, co-author or committer. Never substitute a maintainer for the actual contributor. Retain the helper's configured-identity and environment override checks. |
| Commit message | Follow existing commit lint. Preserve human co-authors, provenance and required disclosures. Omit assistant signatures, generated-by credits and promotional footers. Inspect the entire proposed history, including hook-added trailers. |
| DCO | Keep the existing sign-off check. An agent may invoke `git commit -s` only under the responsible person's explicit delegation for eligible work. If authority or provenance is unclear, stop before committing and leave the diff for review. |
| PR | Verify the active account and target repository before publication. Use an authorized human account. If only an assistant account is available, leave a local draft for the contributor. Check title, description and automated follow-up comments for assistant self-references. |
| Merge | Reserve integration for maintainers. Review the final attribution, message and valid sign-offs, including any automatically appended trailers. Never sign on another person's behalf. |

Apply these rules across tools. A connector name, quoted diagnostic or required disclosure can
legitimately mention a model provider. Match attribution contexts and known assistant identities
instead of banning vendor words. Document narrow exceptions for verified maintenance bots such as
dependency updaters. A display name or branch prefix alone cannot grant an exception.
Automated checks can detect known patterns. Human review remains responsible for consent and origin.

## Implementation plan

### Stage 1A · Shorten the human path

**Owner** — Contributor documentation. **Dependency** — None.

- Make `CONTRIBUTING.md` the canonical quick path. Link setup, ownership, testing and integration
  details on demand. Move shared rules out of agent-only instructions. Have `AGENTS.md` reference
  the common guide and retain automation safeguards and reporting duties there.
- Publish one table separating first local checks, pre-PR requirements and merge gates.
  Reconcile the contributor path and scripts guide against actual execution. Retain all existing
  obligations until equivalent CI coverage is demonstrated in stage 3.
- Reduce the template to what changed and why, how it was tested, compatibility and related issues.
  Keep a short place for missing checks and limitations. Retain manual evidence where automation
  is incomplete and link the [integration record](../development/integration.md) only when needed.

**Exit** — Rehearse a docs fix and a single-package feature in disposable forks or local equivalents.
A new contributor can identify the next command and the remaining gates from the guide alone,
without reading agent instructions, installing GitHub CLI or invoking the contribution helper.
Record confusing steps and fix them before closing the stage.

### Stage 1B · Prevent assistant attribution before publication

**Owner** — Repository tooling. **Dependency** — None. Run alongside 1A.

- Update `scripts/internal/contribute.py`, its [tests](../../scripts/tests/test_contribute.py),
  agent instructions and [script examples](../../scripts/README.md) together. Accept typed branches,
  for example `./scripts/contribute.sh start fix/imp-02-postgres-evidence`. For a bare task ID,
  suggest a typed name before creating a branch. Keep base tracking and managed-branch checks.
- Share policy checks across start, submit, push retries and PR creation. Check effective identities
  before committing, the resulting commit before pushing and the actual PR fields before creation.
  On failure, explain what to correct locally without printing credentials or private addresses.
- Use a clean worktree per concurrent agent task. Document how to resume unpublished legacy work
  on a neutral branch while preserving the recorded base. For published branches, let the owner
  decide whether to finish an existing PR or replace it. Never force-push or rewrite merged history.

**Exit** — With temporary Git repositories, a local bare remote and a stub CLI, prove a normal
human contribution and an authorized assisted contribution produce equivalent public metadata.
Reject identity overrides, assistant authors and co-authors, hook-injected credits, branded
branches, PR signatures and wrong accounts before the affected publication step. Preserve real
co-authors, legitimate technical mentions and DCO failures. Verify no network publication occurs.

### Stage 2 · Cover manual submissions in CI

**Owner** — CI maintainers. **Dependency** — 1B.

Run the same policy in a read-only `contribution-policy.yml` on PR creation, updates, edits and
reopening. Inspect the source branch, PR actor, title, body and base-to-head commit range.
Use trusted policy code and treat fork metadata as data. Never execute fork code with secrets.
Reuse existing DCO and commit lint jobs. Explain how to correct a violation without rewriting
shared history. CI can flag already published metadata but cannot prevent its initial exposure.

**Exit** — Replay positive and negative fixtures from 1B, edited PRs, a fork, a maintenance bot,
a spoofed bot and an existing legacy PR. Start advisory, review false positives and document a
cutover for new PRs. Only the owner may make the check required.

### Stage 3 · Select local checks and collect evidence

**Owner** — Validation tooling and CI. **Dependency** — 1A and the coverage audit in
[IMP-01](RFC-IMP-01-control-cadence.md) before relaxing any local requirement.

Build `check.sh auto` on `plan`, `affected` and [CI selection](../../scripts/internal/ci_affected.py).
Include branch changes from the merge base, staged, unstaged and untracked inputs, deletions and
both sides of renames. Show the selection and reasons. Keep explicit suites available.

| Input | Proposed local selection |
|---|---|
| Documentation only | Documentation checks |
| Rust | Affected packages and reverse dependencies, including tests |
| TypeScript | SDK checks and applicable consumer tests |
| API, contracts, generated files, dependencies or toolchain | Add every applicable dedicated suite |
| Mixed changes | Union of required checks |
| Global, unknown or uncertain scope | Full suite plus applicable dedicated gates, or report blocked if scope cannot be established |

Recompute scope independently in CI. Record owners, compiling owners, head SHA, tree digest,
commands, outcomes, test counts and pending checks in a job summary. Keep manual reproduction
steps and known limits in the PR. Invalidate evidence on tree or revision changes. Never count
compilation, zero selected cases, skipped checks or stale results as test coverage.

**Exit** — Compare each fixture against explicit suites, including mixed changes, a missing base
and a stale receipt. Demonstrate full, security, platform and compatibility obligations on the
reviewed revision or keep the corresponding requirement explicit. Remove duplicated manual fields
only after reviewers can recover the same evidence.

### Stage 4 · Finish the optional helper and review merge defaults

**Owner** — Tooling and maintainer. **Dependencies** — Stages 2 and 3.

Add `contribute.sh check` as the automatic local path. Let `submit` select suites automatically
while preserving explicit file lists for agents, index isolation, tree checks and safe push retries.
Allow `pr` to prepare an editable summary from the full change and evidence before publication.
Keep explicit suites, body files, monitoring and the manual fork path available.

Prefer squash merges for focused PRs using a reviewed conventional title. Rehearse the final
message, author, human co-authors and DCO on single- and multi-author examples. Retain another
merge method when needed to preserve attribution. Repository settings require owner approval.

**Exit** — Demonstrate manual and assisted paths, failed validation, changed trees, diverged
remotes, push retry and a local PR draft. Verify the final commit has the intended attribution
and no assistant credit. Compare manual steps and duplicated fields against the 1A rehearsal.

## Compatibility and rollback

No runtime, SDK, serialized contract or release policy changes. Keep existing controls during
migration. If selection misses a gate, restore explicit suites and manual evidence. If enforcement
misclassifies valid work, return the new CI check to advisory while retaining local safeguards.
If the helper fails, use the documented manual path with human review. Preserve existing branches,
published history and contributor credit. Record the decision, tested revision, case counts,
remaining gaps and rollback results here as each stage closes.

## Implementation record

### Stages 1A and 1B

The owner approved both stages on 2026-12-27. They were built on `ccad6f1`.

- [CONTRIBUTING.md](../../CONTRIBUTING.md) owns the common path and the table of checks. The
  implementation rules moved to the [contributor path](../development/contributor-path.md), and
  `AGENTS.md` keeps the automation safeguards.
- [contribution_policy.py](../../scripts/internal/contribution_policy.py) holds the attribution
  rules that the helper applies and that stage 2 can reuse.
- `test_contribute` ran 16 cases against temporary repositories, a local bare remote and a stub CLI.
- A docs fix and a single-package change were rehearsed in a disposable local fork. The docs check
  passed. `fast`, one focused test and `affected flektor-app-cli` passed. The one confusing step was
  `check.sh env`, which lists tools that a small change never needs. The guide now says so.

Remaining gaps: manual submissions are not checked until stage 2. The account check covers `pr`, not
`git push`. Detection matches known assistant identities and footers, so review still owns consent
and origin. To roll back, revert the change and follow the manual path with human review.

### Stages 2 to 4

The owner approved them on 2026-12-27.

- Stage 2: [contribution-policy.yml](../../.github/workflows/contribution-policy.yml) runs the 1B
  rules from the base branch on opening, updates, edits and reopening. It is advisory. The cutover
  for branch names is 2026-12-28. `test_contribution_policy` replays a fork, edits, a legacy pull
  request, the maintenance bot and spoofs of it.
- Stage 3: [auto_check.py](../../scripts/internal/auto_check.py) backs `check.sh auto`. Fixtures
  compare its selection with explicit suites for documentation, Rust, mixed, contract, dependency,
  global and unknown changes, a missing base and stale receipts. The `Cargo change selection` job
  prints the selection for the reviewed revision.
- Stage 4: `contribute.sh check`, automatic selection in `submit` and a PR draft from `pr`. Squash
  messages with one and two authors passed the DCO, commit and attribution rules in temporary
  repositories. Failed checks, changed trees, diverged remotes and push retry stay covered by
  `test_contribute`.

Compared with the 1A path, a contributor who uses the helper no longer chooses suites or retypes
commands and test counts into the description. The manual path and template are unchanged.

No local requirement was relaxed: that waits for the coverage audit of IMP-01. Remaining gaps: CI
prints the selection but does not gather test counts across jobs, so the check runs of the revision
remain that evidence; the advisory check has no false-positive history yet; a fork can edit the
workflow of its own pull request, which runs without secrets or write access. To roll back, remove
the workflow or `auto` and name the suites explicitly.
