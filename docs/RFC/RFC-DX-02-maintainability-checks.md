# RFC DX-02 · Make maintainability checks reflect actual risks

**Proposed · P1 · Architecture policy and repository tooling**

## Context and problem

Flektor enforces ownership, dependencies, public contracts and source conventions.
[The architecture checker](../../scripts/internal/check_architecture.py) also compares
production free-function counts against recorded package baselines. A new pure helper
and an unrelated ownership violation can both cause a failing check. A count cannot
on its own explain whether behavior belongs to a type. [Layer validation](../../scripts/internal/check_layers.py)
and [the tooling inventory](../development/tooling-inventory.md) provide additional evidence.

## Starting point and prerequisites

**First task** — Classify existing gates using real changes.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).
- Use the validation baseline and selection tests from [DX-01](RFC-DX-01-validation-loops.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Inventory each gate's owner, protected invariant, runtime, failure message, tests
   and source of truth. Identify genuinely duplicate parsing or inventories. Prioritize
   a shared implementation only where input and failure semantics agree.
2. Evaluate examples including a pure helper, a misplaced behavior, a forbidden dependency,
   an unsafe site, an exported internal type and a generated-file mismatch. Record what
   each rule detects and which false positives require manual review.
3. Prototype an advisory report for noisy size and count indicators alongside the
   existing enforced checks. Include file and change context, owner and remediation.
   Use complexity and churn to prioritize review rather than impose universal line caps.
4. Propose policy changes separately with measured evidence. Preserve every safety,
   privacy, dependency-direction, compatibility, unsafe and generated-artifact gate.
   Keep repository instructions, scripts and CI synchronized after any approved change.

## Acceptance criteria

Run the existing script fixtures plus positive and negative cases per rule. Require
the same blocking outcome for protected invariants, fewer unexplained diagnostics and
a clear migration path for baseline updates. Record before and after validation cost.
No blanket reset of function counts is an acceptable result.

## Scope and rollback

Leave current enforcement in place until a policy decision is recorded. Remove the
advisory prototype if it duplicates noise. Restore prior diagnostics if ownership
attribution becomes less precise.

## Verification and handoff

Run focused tooling fixtures and `bash ./scripts/check.sh scripts` for script changes.
Check command help, inventory and selection behavior on supported platforms. Record
the actual test count and distinguish an unavailable platform from a passing run.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.
