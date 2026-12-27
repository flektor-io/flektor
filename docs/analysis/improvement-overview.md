# Improvement overview

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

The fastest way to improve release confidence is to prove which cases ran and correct the instructions a new operator follows. No demonstrated P0 emerged from this sample. This is not release approval. Closed RFC work stays closed. No code, workflow or published contract changes are proposed as automatic prerequisites.

## Ten decisions in recommended order

| Order | Finding | Priority | Action and dependency |
|---:|---|---|---|
| 1 | [CI-A01](ci-and-documentation-accuracy.md) | P1 | Assign owners and freshness targets. Reconcile actual triggers before collecting candidate evidence. |
| 2 | [TEST-A01](testing-strategy.md) | P1 | Require completed database fixtures before trusting recovery results. |
| 3 | [PLUG-A01](connectors-and-plugins.md) | P1 | Check selected test counts before repeating promotion. |
| 4 | [API-A01](api-contracts-and-evolution.md) | P1 | Correct both worker rollout guides against the shipped bundle. |
| 5 | [DX-A01](sdk-and-developer-experience.md) | P1 | Make local packages usable from a clean consumer directory. |
| 6 | [SUP-A01](supply-chain.md) | P1 | Review differences between exception lists before the fresh audit. |
| 7 | [OPS-A01](observability-and-operations.md) | P1 | Verify observer availability before deploying age alarms. |
| 8 | [DATA-A01](persistence-and-data-lifecycle.md) | P1 | Account for partial cleanup before using counters to size retention. |
| 9 | [CON-A01](concurrency-and-resilience.md) | P1 | Delay authorization during shutdown and measure task exit before changing cancellation. |
| 10 | [PERF-A01](performance-and-scalability.md) | P1 | Attribute container copies before selecting a state representation. |

## Before publishing 0.1.0

1. Use the first six actions for candidate review. The smallest high-impact changes are the two guide corrections, the selected-test count and an explicit Docker prerequisite when services are requested.
2. Collect exact-candidate receipts for dependency review, Windows, actual database cases and clean consumers. Rehearse a single-version isolated restore and preserve that database for the first upgrade pair. Follow the [release checklist](../releasing/README.md) for publication decisions.
3. For a durable deployment, check observer availability, stalled delivery, cleanup and shutdown. A failed recovery or surviving dispatcher that continues effects warrants reassessment before release. CON-A01 is probable. The other nine top entries have confirmed mechanisms or evidence gaps.
4. Defer layout, payload encryption and additional product surface until there is a target workload and threat model. Add [COR-A01](correctness-and-determinism.md) before [ARCH-A01](architecture-and-maintainability.md). Correct [CI-A02](ci-and-documentation-accuracy.md) before a storage cost estimate.

## Aspect index

| No. | Aspect | Owning report |
|---:|---|---|
| 1 | Architecture | [Architecture and maintainability (1, 14)](architecture-and-maintainability.md) |
| 2 | Determinism | [Correctness and determinism (2)](correctness-and-determinism.md) |
| 3 | Concurrency | [Concurrency and resilience (3)](concurrency-and-resilience.md) |
| 4 | Persistence | [Persistence and data lifecycle (4, 21)](persistence-and-data-lifecycle.md) |
| 5 | Performance | [Performance and workflow size (5, 20)](performance-and-scalability.md) |
| 6 | Security | [Security boundaries and customer payload protection (6, 25)](security-and-data-protection.md) |
| 7 | Supply chain | [Supply chain and publication evidence (7)](supply-chain.md) |
| 8 | Public contracts | [API contracts and evolution (8, 26)](api-contracts-and-evolution.md) |
| 9 | SDK parity | [SDKs and first workflow (9, 11)](sdk-and-developer-experience.md) |
| 10 | Connectors | [Connector and plugin evidence (10)](connectors-and-plugins.md) |
| 11 | First workflow | [SDKs and first workflow (9, 11)](sdk-and-developer-experience.md) |
| 12 | Functional scope | [Product scope and maintenance choices (12, 22–24)](product-scope-and-complexity.md) |
| 13 | Testing | [Testing strategy (13)](testing-strategy.md) |
| 14 | Maintainability | [Architecture and maintainability (1, 14)](architecture-and-maintainability.md) |
| 15 | Operations | [Observability and incident diagnosis (15)](observability-and-operations.md) |
| 16 | Build and release | [CI and documentation accuracy (16–19)](ci-and-documentation-accuracy.md) |
| 17 | Documentation | [CI and documentation accuracy (16–19)](ci-and-documentation-accuracy.md) |
| 18 | Control triggers | [CI and documentation accuracy (16–19)](ci-and-documentation-accuracy.md) |
| 19 | Contradictions | [CI and documentation accuracy (16–19)](ci-and-documentation-accuracy.md) |
| 20 | Workflow size | [Performance and workflow size (5, 20)](performance-and-scalability.md) |
| 21 | Data lifecycle | [Persistence and data lifecycle (4, 21)](persistence-and-data-lifecycle.md) |
| 22 | Maintenance capacity | [Product scope and maintenance choices (12, 22–24)](product-scope-and-complexity.md) |
| 23 | Governance | [Product scope and maintenance choices (12, 22–24)](product-scope-and-complexity.md) |
| 24 | Configuration | [Product scope and maintenance choices (12, 22–24)](product-scope-and-complexity.md) |
| 25 | Customer encryption | [Security boundaries and customer payload protection (6, 25)](security-and-data-protection.md) |
| 26 | Upgrades | [API contracts and evolution (8, 26)](api-contracts-and-evolution.md) |

## Evidence boundaries

P0 blocks publication, P1 is important, P2 is useful and P3 is minor. S, M and L indicate relative implementation effort. Confirmed means observed in source, contracts or execution. Probable requires another test. Hypothesis denotes a proposed experiment. A confirmed gap in evidence does not establish a production failure.

Read-only inventory used git status --short, git rev-parse HEAD, git diff, git ls-files, git shortlog, git grep, rg, PowerShell and Python. The repository search fallback was used because tgrep was unavailable. Workflow history is a December 26 snapshot. No workflow was triggered. Two Python test groups ran 88 cases in total, with one native Windows path assertion failure. Windows development normally uses WSL2 (`docs/development/README.md:72`–73). Offline dependency checks stopped before application startup. Existing benchmark and service results retain their original owners and dates. No new load, live provider, registry, advisory-feed or upgrade-pair result is implied.
