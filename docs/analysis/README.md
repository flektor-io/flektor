# Engineering analyses

Point-in-time engineering analyses of the workspace. Each analysis records its source baseline,
method, and evidence so a later reader can reproduce or refute it. Analyses do not change behavior;
the work they motivate is proposed in an RFC under [docs/RFC](../RFC/).

| Analysis | Baseline | Follow-up RFCs |
| --- | --- | --- |
| [Code quality, memory ownership, and simplification](code-quality-memory-and-simplification.md) | `9986c0e62` | [CQ-1](../RFC/RFC-CQ-1-runtime-memory-ownership.md), [CQ-2](../RFC/RFC-CQ-2-rust-behavior-ownership.md), [CQ-3](../RFC/RFC-CQ-3-duplication-and-dead-code.md), [CQ-4](../RFC/RFC-CQ-4-typescript-sdk-quality.md) |
| [Non-performance RFC reconciliation](non-performance-rfc-reconciliation.md) | `22984b2` | Product, release, and quality RFCs; audit in progress |

## Owns

This directory owns recorded analyses and the measurements they cite.

## Depends on

Analyses describe source code at a recorded commit. Source code and versioned contracts remain the
authority on behavior.

## Does not own

This directory does not authorize changes. An RFC records the decision and the work packages.
