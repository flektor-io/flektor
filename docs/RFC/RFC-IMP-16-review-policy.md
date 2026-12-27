# RFC IMP-16 · Choose one review trigger for large source files

**Implemented · P3 · S · Architecture and tooling**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PROD-A02](../analysis/product-scope-and-complexity.md)

## Problem and evidence

The [source concentration inventory](../../scripts/config/source-concentration.json) embeds future review dates in prose. The [checker](../../scripts/internal/check_source_concentration.py) enforces growth and nonempty reasons. The baseline passed with 13 files at a 2,500-line threshold. No overdue review was demonstrated.

## Starting point

**First task** — Ask maintainers whether calendar review changes decisions for an unchanged file. Inspect the next due example and the most recent growth review.

**Dependencies** — None.

## Proposal

Prefer review on growth or ownership change, preserving the size threshold and an actionable reason. Remove future-date promises at the next ordinary review if nobody consumes them. If maintainers require a calendar, add a structured date to the same inventory and a nonblocking due report with a named reader. Avoid a second inventory and another scheduled job by default.

## Acceptance and evidence

For either option, verify an unrecorded crossing, unexplained growth and an empty justification still fail. With calendar review, test yesterday, today and a future date against a fixed clock. Without it, verify the policy no longer promises automated date enforcement. Preserve [ARCH-03](RFC-ARCH-03-module-cohesion.md) decisions to keep cohesive state machines together.

## Compatibility and rollback

No production effect. Keep the existing checker until an option is chosen. Revert any reporting extension together with its schema and fixtures. Leave substantive ownership reasons intact.

## Implementation record

Recorded on 2026-12-27. The owner chose review on growth only, without a calendar.

- The inventory reasons no longer carry review dates, past or future. Git history records when an
  entry changed. The threshold, line counts and ownership reasons are unchanged.
- The checker is unchanged. Its tests cover an unrecorded crossing, unexplained growth and an empty
  or blank justification.
- The [scripts guide](../../scripts/README.md) states the policy. No calendar report, second
  inventory or scheduled job was added.
- The checker compares line counts only. It cannot detect an ownership change, or whether a reason
  was revisited when a line count was raised. Code review covers both.
- The growth of `catalog.rs` and `metrics.rs` from [IMP-07](RFC-IMP-07-backlog-alerts.md) had not
  been recorded, so the checker failed on `main`. Both additions are backlog metrics in the same
  registry and catalog, so their ownership reasons still hold. Their line counts are now recorded.
