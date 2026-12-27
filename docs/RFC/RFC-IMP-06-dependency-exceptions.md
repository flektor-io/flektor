# RFC IMP-06 · Explain dependency exceptions across the three audit tools

**Proposed · P1 · S · Dependency and release policy**

[Improvement roadmap](README.md) · Baseline `e70a1ece1` · [SUP-A01](../analysis/supply-chain.md), [SUP-A02](../analysis/supply-chain.md)

## Problem and evidence

The baseline has ten IDs in [deny.toml](../../deny.toml), five in [Cargo audit](../../.cargo/audit.toml) and three dated [ecosystem exceptions](../../security/audit-exceptions.toml). Different advisory classes and package scopes can justify the differences. The [signing guide](../security/supply-chain.md) also ties its rationale to an outdated repository visibility assumption.

## Starting point

**First task** — Compare ID, package and tool applicability with the locked dependency graph for shipped, optional and test-only profiles. Identify the scope of each exception before discussing removal.

**Dependencies** — None.

## Proposal

1. Produce a read-only difference report from existing inputs. Include owner, justification, removal condition and applicable review date. Distinguish missing evidence from deliberate tool-specific handling. Avoid a fourth manually edited list.
2. Reuse the dated policy and its existing validation where applicable. Review unmatched entries individually. Preserve negative license tests and the vendored test dependency distinction.
3. Describe certified signatures and artifact verification independently of plan tier. Verify current repository settings before mentioning optional attestation services.

## Acceptance and evidence

Test an expired entry, unmatched ID, documented informational difference and a dev dependency becoming reachable in a shipped profile. The report must distinguish all four. Run the existing audit tooling tests, then collect fresh locked-graph audit receipts with feed dates. A tool test cannot establish advisory freshness.

## Compatibility and rollback

Never copy suppressions between tools automatically. Start with reporting only. Withdraw the comparison if it misclassifies a tool while retaining existing independent gates, license policy and signatures.
