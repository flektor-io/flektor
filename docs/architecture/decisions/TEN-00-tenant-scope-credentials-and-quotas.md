# TEN-00: Tenant scope, credentials, quotas, usage and secrets

**Outcome:** Implemented.

**Context:** ProductScope has an organization, a project, and an environment, but the Control Service Scope message carries only namespace and environment, and the embedded Host sets the organization to the literal embedded on every control path. Tenant pause, the tenant_operator role, and audit scoping key on a level that SDK-started work cannot vary. One Host bearer grants full control over every scope; most routes use the scope to select data, not to authorize the caller. Fairness exists only as author-declared keyed…

**Decision:** WPs 1–9 implement explicit organization/project/environment scope; scope-bound credentials; centralized authorization for Control and Host Admin operations; per-organization quotas and usage queries; environment secret allowlists; tenant-scoped operator permissions; and audited, resumable offboarding. The implementation is recorded in commits 3763a55 and 216dc515e.

**Evidence:** Closeout on 2026-12-12: 56 focused tenant tests passed across runtime, Host, admin, secrets, TypeScript admin, and CLI; API snapshots, contract bundle/digests/ownership, 32 contract Python tests, runtime identity, and ABI documentation tests passed. The SDK package suite passed 166 tests with 13 gated skips when run with loopback access. Buf 1.73.0, generated contract output, and exact-SHA CI evidence remain pending; the clean Linux release measurement remains a production-sizing reference.

**Consequences:** Breaking changes to the control protobuf, HostOptions credentials, SDK session construction, CLI flags, persisted scope values, and secret adapter configuration; new RPCs, error codes, and PostgreSQL tables. All are acceptable before publication. Authorization and quota checks run on every request and start: the grant match must be allocation-free for the common exact-scope case, and the quota check must reuse the admission gate's existing read path. Measure start latency before and after.

**Source:** [`docs/RFC/RFC-TEN-00-tenant-scope-credentials-and-quotas.md`](../../RFC/RFC-TEN-00-tenant-scope-credentials-and-quotas.md). **Related commit:** ["216dc515ea8d"](https://github.com/flektor-io/flektor/commit/216dc515ea8d3dd39c54a386cde346ebbe875f92).
