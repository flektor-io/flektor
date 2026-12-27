# RFC IMP-03 · Prove that the selected connector tests ran

**Implemented · P1 · S · Connector promotion**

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

## Implementation record (2026-12-26)

Base revision `4459660`.

- `scripts/internal/run_connector_promotion.py` lists each selection before running it, then checks
  the process status and the harness result line. The matrix `testFilter` is both the discovery
  filter and the one expected case. Counts per target go to `<target>.counts.json` and
  `summary.txt`, next to the raw `promotion.log`.
- The workflow checks the selection before it installs Kind. The second messaging target is declared
  in the matrix as `additionalTestTargets`.

Evidence, from a Linux container:

- Unit tests cover a renamed case, a removed `ignore` attribute, an ambiguous substring, zero
  executed tests and a failing test. The first three were also repeated against the Kubernetes
  target, and discovery rejected each. A real failing run of the Kind case was rejected with
  `failed=1`.
- The Kind case ran once on Kind 0.29.0 (Kubernetes 1.33.1) and passed. No Job, Pod or
  NetworkPolicy remained. The image was a local non-root BusyBox, not the Chainguard image of the
  workflow, and containerd needed `restrict_oom_score_adj` in this container.
- Of the other 14 entries, 10 passed with every selected test executed: HTTP, S3, SQL, Docker, SSH,
  Python, DataFrame, messaging (both targets), cache and data plane.
- Shell failed its 4 tests because this container cannot provide the Linux process enforcement.
  Its command is unchanged.

Known gap: the `data-validation`, `decision-table` and `reconcile` targets hold
`#![cfg(flektor_embedded)]`, which no build sets. They compile to zero tests, so the earlier
workflow recorded success without evidence. The runner now rejects them. Their suites must be ported
to a package that may use the SDK before those three connectors can produce promotion evidence.

Pending: the first run of the workflow on GitHub.
