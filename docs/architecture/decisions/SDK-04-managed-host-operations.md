# SDK-04: Managed Host operations for TypeScript services

**Outcome:** Implemented.

**Context:** A service that embeds Flektor registers a set of workflow versions each time a process starts, and registers a new version when its definitions change. In the stateless managed Host the registry lives in memory, so every replica must register every active version at startup.

**Decision:** Implemented 2026-11-24 (WP1–WP5). TypeScript workflow registration is idempotent, registration conflicts retain WORKFLOW_REGISTRATION_CONFLICT, disabled starts retain WORKFLOW_VERSION_DISABLED, batch registration is bounded, and version administration reuses the existing Flektor.admin API. Cache sizing and container startup guidance are documented in feature 21 and the TypeScript SDK README.

**Evidence:** bun run --cwd packages/sdk typecheck fails in existing client/core authoring types, sdk/src/__tests__/runtime-api.test.ts:646, and sdk/src/testing.ts; it reports no errors in the new workflow source or tests. PATH=<Python 3.12 bin>:$PATH ./scripts/check.sh contracts fails at the existing file-size gate: sdk/typescript/packages/authoring/src/harness.ts is 521 lines against a 300-line limit. Earlier contract, ownership, fixture, and documentation checks passed; the SDK gate stops before its typecheck/build stages. PATH=<Python 3.12 bin>:$PATH ./scripts/check.sh conformance reports five missing authoring diagnostic cases: operation_not_enabled, origin_not_allowed, unknown_connection_profile, unknown_messaging_resource, and unknown_messaging_subscription. PATH=<Python 3.12 bin>:$PATH ./scripts/check.sh stops at architecture validation on existing findings in runtime wiring tests, the domain benchmark, CLI/decision-table/hosting inline paths, and four…

**Consequences:** The new methods are additive. Bulk registration bounds concurrency so that startup does not saturate the Host. No engine, protocol, or persisted type changes.

**Source:** [`docs/RFC/RFC-SDK-04-managed-host-operations.md`](../../RFC/RFC-SDK-04-managed-host-operations.md). **Related commit:** ["dee29610b693"](https://github.com/flektor-io/flektor/commit/dee29610b6935f590f6e91f407793ba8fbbdfd95).
