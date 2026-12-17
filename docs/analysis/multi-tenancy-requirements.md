# Multi-tenancy requirements review

Reviewed against `25c65d03` on 2026-11-16. Flektor 1.0 has no per-tenant quotas, limits, plugin
activation, or egress policy, and recommends one Host per tenant
([feature 28](../features/28-limitations-and-absent-capabilities.md)). This review asks what a
SaaS product built on Flektor needs, how much the current model covers, what "one Host per tenant"
costs to operate, and which per-tenant controls are a reasonable 1.x subset.

## Scope and method

- **Read:** the "Host and tenant control model" section of
  [feature 23](../features/23-security.md), features 14, 21, and 28, `ProductScope`
  (`engine/domain/src/context/scope.rs`), the Control Service `Scope` message
  ([flektor_control_v1.proto](../../transport/proto/flektor_control_v1.proto)), the embedded Host's
  scope construction (`hosting/src/embedded_host.rs`), flow-control policies
  (`engine/domain/src/node/flow_control.rs`), and the admin role catalog described in feature 23.
- **Executed:** text searches only. No multi-tenant load was run and no Host fleet was deployed.
- **Web research:** reused from [competitive capability gaps](competitive-capability-gaps.md).

Individual resource bounds are covered by the
[resource limits and exhaustion review](resource-limits-and-exhaustion.md) and
[RFC CAP-00](../RFC/RFC-CAP-00-resource-limits-and-backlog-policy.md); this review links to them
and does not restate their findings. The security consequences of the trust model are in the
[security review](security-review.md).

## What a SaaS builder needs, and what exists

| Requirement | Current coverage | Evidence |
| --- | --- | --- |
| Map a caller to a tenant | None. One Host bearer grants full control across every scope | feature 23: "It does not map callers to tenants" |
| Authorize each operation for a scope | Partial. Visibility queries, batch recovery, schedules, and migration call `AuthorizationPort`; start, read, control, registration, and event publication do not | feature 23 operation table |
| Separate workflow data by tenant | Naming only. Registry, profiles, admission selectors, and audit carry a scope, and "a bearer holder can submit another scope" | feature 23 |
| Fair use of workers | Author-declared only. `flowControl` concurrency, throttle, and rate limits take a `key` expression; nothing enforces a Host-side quota per scope | `ConcurrencyControl`, `RateLimitControl` |
| Per-tenant limits and retention | None. "Host limits and retention apply to the whole Host" | feature 28 |
| Per-tenant secrets | None. The environment secret adapter resolves any `env:NAME` the process has | feature 23 |
| Per-tenant egress policy | None. Egress policy is Host-wide | feature 28 |
| Per-tenant plugin activation | None. "the active operator registry is shared by the Host" | feature 23 |
| Stop one tenant's new work | Yes. Admission pause by organization or exact scope, durable across restart | `AdmissionSelector`, tests named in feature 23 |
| Per-tenant audit | Yes, as a filter, not as isolation | feature 23 |
| Per-tenant metrics or usage | None. The metrics guard rejects a `tenant` label | [operability review](operability-and-diagnosability.md), "Metrics, labels, traces, and errors" |
| Delegated tenant administration | Partial. `tenant_operator` role exists for the optional Host Admin plane only | feature 23 role table |

## Prioritized findings

| ID | Priority | Finding | Blocks 1.0? |
| --- | --- | --- | --- |
| MT-01 | P1 | The ordinary control surface cannot express an organization, so every execution started through it belongs to the fixed organization `embedded`. | Clarify before 1.0 |
| MT-02 | P1 | "One Host per tenant" has no fleet tooling, and its per-tenant cost is unmeasured. | No |
| MT-03 | P1 | There is no Host-enforced fairness between scopes; a noisy tenant is limited only if every workflow author adds a keyed policy. | No |
| MT-04 | P2 | Per-tenant usage cannot be observed, by design of the metrics guard. | No |
| MT-05 | P2 | Authorization coverage is route-specific, which makes a future tenant boundary hard to reason about. | No |

### MT-01 — The organization level is not reachable from the SDK surface

**Evidence:** `ProductScope` has `organization_id`, `project_id`, and `environment`. The Control
Service `Scope` message has `namespace` and `environment` only. The embedded Host builds
`ProductScope::new("embedded", &scope.namespace, &scope.environment)` in every control path that
was searched (execution, workflow, queries, visibility, schedules, batch recovery, node test,
message control). Feature 23 states that `AdminSelector::Tenant { tenant_id }` treats `tenant_id`
as `ProductScope.organization_id`.

**Confidence:** verified for the message and the constructor calls; inferred that an organization
admission pause therefore cannot separate two tenants whose work was started through the Control
Service.

**Impact:** A SaaS builder who models tenants as organizations finds that the SDK offers only
namespace and environment. Tenant pause, the `tenant_operator` role, and audit scoping key on a
level that SDK-started work cannot vary.

**Proposal:** Decide and document which scope level is "the tenant" for 1.0. If it is the
organization, add it to the control `Scope` message before the protobuf is frozen. Effort S for the
decision, M for the field. Protobuf and persisted scope values (feature 24).

### MT-02 — Operating one Host per tenant

**Evidence:** Feature 21: "Use one Host per tenant when egress, limits, retention, credentials,
worker concurrency, or plugin" settings must differ. Feature 23 adds one process per tenant when
process-wide caches must be isolated. Each Host has its own bearer, listeners, PostgreSQL
connection and schema setting (`durability.schema`), explicit migration step, schedule dispatcher,
and worker cohort bound by contract digest
([worker rollout](../operations/worker-rollout.md)). `flektorctl` has local contexts; no command
that acts on several Hosts was found in the [CLI reference](../reference/cli.md).

**Confidence:** verified for the per-Host resources. A local debug-build observation measured
49,568 KiB RSS, 19 threads, and 3 PostgreSQL sessions after 30 and 60 seconds idle;
production-release cost remains unverified.

**Impact:** Cost grows linearly with tenants. The local debug-build measurement gives an initial,
non-production reference point:

| Per tenant | Consequence |
| --- | --- |
| One process, or one embedded Host | 49,568 KiB RSS and 19 threads in the local debug-build sample |
| One PostgreSQL schema or database | 3 sessions at the idle sample; a migration run and connection pool per tenant |
| One bearer and optional admin credential | Rotation per tenant |
| One worker cohort | Workers cannot be shared across Hosts; small tenants idle a worker |
| One upgrade | The cohort replacement in the evolution review (EVO-06) repeated per tenant |
| One metrics and log stream | Aggregation left to the deployment |

The sample is not a production sizing guarantee; validate a clean Linux release build before
choosing tenant limits. A shared pool budget still scales with the number of Host processes.

**Proposal:** Measure idle Host memory, threads, and PostgreSQL connections, publish the numbers,
and document a reference layout (schema per tenant, shared database). The layout and a local
measurement are recorded in feature 21 and the [TEN-00 record](measurements/2026-11-23-ten-00-host-per-tenant.md);
a clean Linux release measurement remains pending.
Effort S–M. No contract change.

### MT-03 — No enforced fairness between scopes

**Evidence:** `ConcurrencyControl { key, limit, scope }`, `ThrottleControl`, and `RateLimitControl`
are node policies with a `key` expression, so an author can key on a tenant identifier.
`ConcurrencyScope` is `workflow`, `trigger`, or `execution`. Feature 28 states there are no tenant
quotas or per-tenant worker-concurrency limits. Whether `FairScheduler` deficits are keyed by scope
was not established.

**Confidence:** verified for the policy types and the documented absence.

**Impact:** On a shared Host, one tenant's fan-out can occupy all worker slots. Inngest, Argo, and
DBOS document Host-side or queue-side limits (sources [I3], [A3], [D1] in the competitive review).

**Proposal:** Add Host-enforced per-scope concurrency and start-rate limits at admission, stored
with the existing flow-control store and configured per scope through runtime profiles. Effort M.
Runtime configuration and persisted flow-control keys; stable error code for a quota rejection.

### MT-04 — No per-tenant usage

**Evidence:** The observability checker rejects identifier labels including `tenant` (operability
review). `CountExecutions` gives counts per scope through the visibility projection.

**Confidence:** verified from the cited review; the checker was not re-run.

**Impact:** A SaaS builder cannot bill, alert, or capacity-plan per tenant from Flektor's metrics.

**Proposal:** Keep the label guard. Expose a bounded per-scope usage query (started, running,
failed, activation seconds) through the control API. Effort M. Additive RPC.

### MT-05 — Route-specific authorization

**Evidence:** The operation table in feature 23: most routes authenticate the bearer and "do not
authorize a caller for that scope"; four families call `AuthorizationPort`; the embedded callback
path allows when no port is configured. [RFC SEC-04](../RFC/RFC-SEC-04-embedded-control-authorization-inventory.md)
owns the inventory.

**Confidence:** verified from documentation.

**Impact:** Any per-tenant control added later is only as strong as the least-covered route.

**Proposal:** Extend SEC-04 with a target state: every route that accepts a scope passes it to one
authorization decision. Effort M. Behavior change for Hosts that install an `AuthorizationPort`.

## A reasonable subset for 1.x

The current statement, "a Host is one trust domain", is sound and should stay the 1.0 contract.
A 1.x release can add operational tenancy for mutually trusting tenants without claiming
security isolation:

| Control | In 1.x? | Reason |
| --- | --- | --- |
| Scope-bound credentials (a token valid for listed scopes) | Yes | Smallest change that stops accidental cross-scope calls; builds on MT-05 |
| Per-scope concurrency and start-rate quotas | Yes | Addresses the noisy neighbor with existing stores (MT-03) |
| Per-scope usage query | Yes | Needed to operate quotas (MT-04) |
| Per-scope secret-name allowlist | Yes | Narrow change in the secret adapters |
| Per-scope limits and retention | Later | CAP-00 now records Host-wide defaults; independent per-scope overrides remain a separate product decision |
| Per-scope egress policy | No | Belongs to the Host composition layer per `ARCHITECTURE.md`; keep Host-per-tenant |
| Per-scope plugin activation | No | The operator registry is Host-wide and pins depend on it |
| Isolation between mutually untrusted tenants | No | Requires process separation; see the [embedded mode isolation review](embedded-mode-isolation.md) |

## Not established

- Idle and loaded resource cost of one Host.
- Whether `FairScheduler` or virtual queues can be keyed by scope today.
- Whether any path other than the Control Service sets a non-`embedded` organization (direct Rust
  Host composition was not read).
- Whether purge and archive can be run per scope for tenant offboarding.
- Open product question: is Flektor meant to be the multi-tenant control plane of a SaaS, or a
  component each SaaS tenant gets an instance of? The 1.x subset above assumes the second, with
  operational sharing between trusted tenants.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Define the tenant scope level; add organization to control `Scope` if needed | MT-01 | S / M | Protobuf, persisted scope | Decision yes | Yes |
| P1 | Per-scope admission quotas | MT-03 | M | Runtime config, error code | No | Same RFC |
| P1 | Host-per-tenant cost measurement and reference layout | MT-02 | S–M | None | No | No |
| P2 | Per-scope usage query | MT-04 | M | Additive RPC | No | Same RFC |
| P2 | Uniform scope authorization target | MT-05 | M | Behavior with `AuthorizationPort` | No | Extend SEC-04 |
