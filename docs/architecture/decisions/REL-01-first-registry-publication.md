# REL-01: First registry publication as 0.1.0 and published manifest hygiene

**Outcome:** Implemented.

**Context:** **Owner decision (2026-11-29):** the first registry release of flektor-sdk, flektor-plugin-sdk, and @flektor-io/sdk is **0.1.0**. The protocol, persisted-state, schema, and error-catalog contracts keep their own version, contracts/1.0.0. A 0.x series lets the Rust and TypeScript surfaces change from real feedback; promotion to 1.0 is a later decision with its own RFC.

**Decision:** Complete 2026-12-04. WP1–WP5 acceptance criteria are met.

**Evidence:** ./scripts/check.sh published-sdk, api, sdk-features, and docs pass. ./scripts/check.sh release-version --tag v0.1.0 --first-release passes. The SemVer comparison is intentionally skipped until v0.1.0 is published. The full ./scripts/check.sh run is blocked at the architecture guard by the untouched files listed above. The separately run generated and contracts suites remain blocked by the stale transport/src/contract_bundle.rs output and existing TypeScript line ceiling, respectively.

**Consequences:** Nothing is published yet, so the version change breaks no consumer. Contracts are untouched.

**Source:** [`docs/RFC/RFC-REL-01-first-registry-publication.md`](../../RFC/RFC-REL-01-first-registry-publication.md). **Related commit:** ["dee29610b693"](https://github.com/flektor-io/flektor/commit/dee29610b6935f590f6e91f407793ba8fbbdfd95).
