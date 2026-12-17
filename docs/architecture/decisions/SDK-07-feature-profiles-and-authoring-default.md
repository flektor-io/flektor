# SDK-07: Feature profiles and an `authoring` default

**Outcome:** Implemented.

**Context:** **Owner decision (2026-11-29):** authoring is the default feature of flektor-sdk; running a Host is opt-in through named profiles. Host-only dependencies, including process-memory sampling, are excluded from authoring. The old graph profile remains a deprecated alias for runtime plus client for one minor release. The default change is made before the first registry release.

**Decision:** Complete 2026-12-04. WPs 1–4 are implemented and locally validated; limitations are recorded below.

**Evidence:** The profile-checker Python suite ran 8 tests and the connector assembly test ran 1 test. Profile compilation commands are not reported as test coverage.

**Consequences:** Changing a default feature is breaking; it is acceptable before the first registry release. Consumers of authoring compile fewer crates in the measured resolved graph. The Conventional Commit is marked breaking so the release-generated changelog identifies the default change.

**Source:** [`docs/RFC/RFC-SDK-07-feature-profiles-and-authoring-default.md`](../../RFC/RFC-SDK-07-feature-profiles-and-authoring-default.md). **Related commit:** ["a16859a86ed9"](https://github.com/flektor-io/flektor/commit/a16859a86ed901649d541e53fc3e8132e8db6e5f).
