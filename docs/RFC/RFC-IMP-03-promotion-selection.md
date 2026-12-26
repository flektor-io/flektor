# RFC IMP-03 · Prove that the selected connector tests ran

**Proposed · P1 · S · Connector promotion**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [PLUG-A01](../analysis/connectors-and-plugins.md)

## Problem and evidence

The [promotion matrix](../../scripts/internal/connector-promotion-matrix.json) names one ignored Kind test. The [checker](../../scripts/internal/check_connector_promotion.py) validates the file and a nonempty filter. The [workflow](../../.github/workflows/connector-promotion.yml) records job status even though a Cargo filter can select zero tests.

## Starting point

**First task** — List tests using the exact Kubernetes package, target and feature set. Capture the fully qualified name and ignored status from the target.

**Dependencies** — None.

## Proposal

1. Reuse the matrix to declare the single expected ignored case. Compare discovery under the selected filter with the expected set before provisioning a cluster.
2. Run the same target with exact matching and ignored selection. Check the final harness result as well as process status. Store selected, executed, ignored and failed counts per target alongside promotion logs.
3. Preserve both messaging targets. Each target must provide its own evidence. Retain the catalog distinction between mocks, local fixtures and real services.

## Acceptance and evidence

Test a renamed function, removed ignore attribute, ambiguous substring, zero executed tests and a failing test. Reject all five. The current [Kind case](../../connectors/kubernetes/provider/tests/promotion.rs) must execute once, verify cleanup and produce one success. Recheck the 15-entry matrix and preserve results for unrelated connectors.

## Compatibility and rollback

No provider, plugin API or package changes. If harness output changes, keep raw logs and request explicit verification before granting promotion. Roll back parser changes without treating an empty selection as evidence.
