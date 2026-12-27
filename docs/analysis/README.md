# Engineering analyses

Point-in-time engineering analyses of the workspace. Each analysis records its source baseline,
method, and evidence so a later reader can reproduce or refute it. Analyses do not change behavior;
the work they motivate is proposed in an RFC under [docs/RFC](../RFC/).

| Analysis | Baseline | Follow-up RFCs |
| --- | --- | --- |
| [Code quality, memory ownership, and simplification](code-quality-memory-and-simplification.md) | `9986c0e62` | [CQ-1](../RFC/RFC-CQ-1-runtime-memory-ownership.md), [CQ-2](../RFC/RFC-CQ-2-rust-behavior-ownership.md), [CQ-3](../RFC/RFC-CQ-3-duplication-and-dead-code.md), [CQ-4](../RFC/RFC-CQ-4-typescript-sdk-quality.md) |
| [Non-performance RFC reconciliation](non-performance-rfc-reconciliation.md) | `22984b2` | Product, release, and quality RFCs; audit in progress |
| [Improvement overview](improvement-overview.md) | `e70a1ece1` | None proposed yet |
| [CI and documentation accuracy (16–19)](ci-and-documentation-accuracy.md) | `e70a1ece1` | None proposed yet |
| [Performance and workflow size (5, 20)](performance-and-scalability.md) | `e70a1ece1` | None proposed yet |
| [Persistence and data lifecycle (4, 21)](persistence-and-data-lifecycle.md) | `e70a1ece1` | None proposed yet |
| [API contracts and evolution (8, 26)](api-contracts-and-evolution.md) | `e70a1ece1` | None proposed yet |
| [Security boundaries and customer payload protection (6, 25)](security-and-data-protection.md) | `e70a1ece1` | None proposed yet |
| [Correctness and determinism (2)](correctness-and-determinism.md) | `e70a1ece1` | None proposed yet |
| [Concurrency and resilience (3)](concurrency-and-resilience.md) | `e70a1ece1` | None proposed yet |
| [Supply chain and publication evidence (7)](supply-chain.md) | `e70a1ece1` | None proposed yet |
| [SDKs and first workflow (9, 11)](sdk-and-developer-experience.md) | `e70a1ece1` | None proposed yet |
| [Connector and plugin evidence (10)](connectors-and-plugins.md) | `e70a1ece1` | None proposed yet |
| [Testing strategy (13)](testing-strategy.md) | `e70a1ece1` | None proposed yet |
| [Architecture and maintainability (1, 14)](architecture-and-maintainability.md) | `e70a1ece1` | None proposed yet |
| [Observability and incident diagnosis (15)](observability-and-operations.md) | `e70a1ece1` | None proposed yet |
| [Product scope and maintenance choices (12, 22–24)](product-scope-and-complexity.md) | `e70a1ece1` | None proposed yet |

## Owns

This directory owns recorded analyses and the measurements they cite.

## Depends on

Analyses describe source code at a recorded commit. Source code and versioned contracts remain the
authority on behavior.

## Does not own

This directory does not authorize changes. An RFC records the decision and the work packages.
