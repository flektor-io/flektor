# RFC DX-03 · Isolate concurrent development and benchmark evidence

**Proposed · P0 · Developer tooling and benchmark owners**

## Context and problem

Multiple contributors or agent sessions can edit Flektor concurrently. A Git worktree
separates checked-out files and the index. Build caches, temporary manifests, fixed
output paths and machine CPU can still be shared. [The snippet verifier](../../scripts/internal/verify_rust_doc_snippets.py)
sets a target under its repository root. [Tooling guidance](../../scripts/README.md)
describes disk inventory and dedicated scratch directories. [Evidence identity](../../scripts/internal/evidence_id.py)
binds results to source state. Missing build artifacts alone do not establish who removed them.

## Starting point and prerequisites

**First task** — Audit shared target and temporary paths.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Inventory writable paths across Cargo, Bun, generated SDK artifacts, validation
   summaries and benchmark reports. Identify settings overridden by individual scripts
   and list which caches may safely remain shared. Estimate disk demand first.
2. Document one branch and worktree per independent code change, separate compile
   targets when necessary, distinct temporary and report directories and explicit
   ownership of generated files. Use the repository branch convention. Keep the
   original checkout and existing changes untouched. Do not move a user's edits.
3. Create a preflight design that reports current root, branch, SHA, dirty digest,
   target, disk headroom and possible conflicts. Prefer unique output filenames per
   run. Do not assume environment variables isolate tools that override those paths.
4. Serialize performance measurements on a shared machine or mark competing workloads
   explicitly. Refresh identity after integration. Document owner-approved cleanup
   through existing inventory and preview tooling.

## Acceptance criteria

In disposable worktrees run two different package checks concurrently and a separate
documentation check. Verify source diffs, targets, generated files and summaries remain
attributable to one run. Test cancellation, restart, spaces in Windows paths, low disk,
stale evidence and attempted cleanup outside the owned root. Record disk and time costs.

## Scope and rollback

Start with a guide and a read-only diagnostic. No automatic worktree creation, stash,
process termination, cache deletion or recursive cleanup. Retain the single-worktree
workflow for small tasks and stop parallel compilation under disk pressure.

## Verification and handoff

Run focused tooling fixtures and `bash ./scripts/check.sh scripts` for script changes.
Check command help, inventory and selection behavior on supported platforms. Record
the actual test count and distinguish an unavailable platform from a passing run.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

2026-12-22, source revision `aebdaff`: the read-only `evidence_id.py --preflight` diagnostic
reports source identity, branch, worktrees, Cargo's offline metadata target, the documentation
verifier's checkout target, timing output, and free space. Unknown Cargo or disk data stays unknown;
the report warns that it does not inspect other processes or all fixed outputs. The
[concurrent development guide](../development/concurrent-worktrees.md) records isolation and
cleanup boundaries. Neither component creates worktrees, terminates processes, or removes caches.

The first audit found that documentation snippets override `CARGO_TARGET_DIR`, while timing defaults
to one `target/timings.json` per checkout. Concurrent checks in this session overwrote each other's
timing summaries. The read-only preflight reported less than 50 MB free on the local C volume;
concurrent builds were stopped. Two new preflight tests passed together, and a third low-space case
passed separately. A wider eight-test run failed three temporary Git initializations; it did not
establish a passing suite. The two-worktree concurrency experiment, cancellation and restart,
cleanup boundary tests, full scripts suite, and stable validation remain pending adequate space.
Adoption is partial. Revert the preflight, its tests, guide, and generated inventory together to
roll back this change.
