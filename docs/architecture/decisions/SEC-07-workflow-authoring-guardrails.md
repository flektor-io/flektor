# SEC-07: Workflow authoring guardrails for non-engineer authors

**Outcome:** Implemented.

**Context:** SEC-07 adds versioned, opt-in workflow authoring diagnostics while preserving runtime contracts. Rules cover null handling, decision-table behavior, security-sensitive mappings, and data classification; bounded offline coverage uses pinned reference data.

**Decision:** Keep authoring analysis additive and outside persisted workflow execution. Rust and CLI share diagnostics, fixtures, and catalog metadata. WP6 classifications are authoring schema metadata; WP7 adds digest-pinned DataFrame references and exact decimal columns. The WP4 effect budget and WP5 analysis benchmark remain deferred under their recorded owners.

**Evidence:** WP6 validation passed: 6 Core classification tests, 1 Plugin SDK schema test, and 1 shared-diagnostic fixture test. WP7 validation passed: 7 DataFrame connector tests, 33 provider tests, and 19 schema-compatibility tests. The complete repository check also passed, including the full workspace test suite. On 2026-12-17, source regeneration passed with the pinned Wasm tools; the shared-core checker passed 22 semantic and 3 decision-table coverage fixtures, and the dedicated authoring Wasm checker passed 3 coverage and 13 definition-diff fixtures. The analysis-at-limit benchmark remains assigned to the performance lane.

**Consequences:** All authoring behavior remains opt-in per definition. New diagnostic codes and schema fields are additive and versioned; WP6 annotations do not alter execution, and WP7's DataFrame descriptor schema adds the asset and decimal branches without changing existing inline-source semantics.

**Source:** [`docs/RFC/RFC-SEC-07-workflow-authoring-guardrails.md`](../../RFC/RFC-SEC-07-workflow-authoring-guardrails.md). **Related commit:** ["f90f34642128"](https://github.com/flektor-io/flektor/commit/f90f34642128517c60717f8167c77eb2a0e9f45b).
