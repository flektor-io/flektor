# TEN-01: Per-tenant egress policy and operator activation

**Outcome:** Implemented.

**Context:** Egress policy and the set of active operators are Host-wide. Feature 23 states that plugin activation is a Host administrator operation "because the active operator registry is shared by the Host", and feature 28 recommends a separate Host when these controls must differ. The analysis recommended keeping them Host-wide; the owner decided to bring them into scope. Doing so changes a structural assumption: which operators exist, and therefore which pins an execution can hold, would depend on the organization.

**Decision:** implemented 2026-11-29. WP1–WP5 are present in the working tree. Focused tests pass; remaining full-suite findings and environment-blocked checks are recorded in the implementation evidence below.

**Evidence:** Implementation evidence (2026-11-29): focused adapter policy tests passed 9/9; scoped connector egress passed 1/1; Host API tenant and role tests passed 8/8; audited Host admin integration tests passed 2/2; Rust SDK tenant admin tests passed 3/3; CLI tenant command parsing passed 1/1. The runtime campaign result and its StateStore measurement limitation are recorded in WP1. API, generated-file, and documentation checks pass. The contracts check stops at the existing 521-line TypeScript authoring harness; proto-breaking cannot run because the installed Buf is 1.72.0 while the repository requires 1.73.0. The full check stops at architecture findings in unchanged benchmark, CLI, connector, Host lifecycle…

**Consequences:** Adds admin operations, persisted admin state, an error detail, and effective-configuration fields, and changes how pin planning views the registry. The allow-set lookup is on the per-delivery pin validation path; it must be a precomputed set per organization, invalidated by revision, with no per-delivery allocation. Measure with the pins-validation metric.

**Source:** [`docs/RFC/RFC-TEN-01-tenant-egress-and-operator-activation.md`](../../RFC/RFC-TEN-01-tenant-egress-and-operator-activation.md). **Related commit:** ["2834d8f43577"](https://github.com/flektor-io/flektor/commit/2834d8f435771f2116bcd976128c4ce77eff19ee).
