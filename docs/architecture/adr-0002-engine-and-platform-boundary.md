# ADR 0002: The engine works without a management platform

**Status:** Accepted for the current source in December 2026. RFC
[PLATFORM-01](../RFC/RFC-PLATFORM-01-engine-platform-boundary.md) asked for this decision.

## Decision

Flektor stays complete without a management service. A platform is one more authenticated client of
the Host: it calls supported operations and never writes to the Host tables. The Host decides every
request again, even if the platform already checked it.

No service, repository, or network dependency is added by this decision.

## Who decides what

| Capability | Authority | Contract | Allowed caller | When a dependency is missing |
| --- | --- | --- | --- | --- |
| Workflow validation | Core, through Runtime | SDK, `ValidateGraphWorkflow` | `workflow.read` | No external dependency |
| Registration and versions | Host registry | SDK, `RegisterGraphWorkflow`, Admin tag operations | `workflow.start`; registry permissions | Fails when durable storage is down |
| Execution, replay, fencing, limits | Runtime and the Host store | SDK, ControlService | `workflow.start`, `workflow.control` | Accepted work continues while storage is available |
| Tenant authorization | Host | `AuthorizationPort`, or scope grants from configuration | The Host itself | Requests are rejected as `Unavailable` |
| Identity verification | Host | `RequestIdentityVerifier`, or static scope credentials | The Host itself | Requests are rejected as `Unauthenticated` |
| Worker placement | Host broker | WorkerActivation stream | Authenticated worker | Work waits for a worker with a free slot |
| Quotas and usage counters | Host | `SetTenantQuota`, `GetTenantUsage` | Host administration permissions | Fails with storage |
| Deployment policy | Host stores and applies it; the operator chooses it | `SetRolloutPolicy`, `SetBuildState` | `deployment.rollout` | The last committed policy stays in force |
| User and team provisioning | Platform or identity provider | None in Flektor | Outside Flektor | Existing valid credentials keep working |
| Commercial plans, invoices, dashboards | Platform | None in Flektor | Outside Flektor | No effect on the engine |

The [authorization inventory](../security/control-authorization.md) lists the permission of every
Control operation.

## A local order

`Flektor::create(scope)` builds the Host in the application process with in-memory storage and an
in-memory transport. It opens no listener and needs no account or endpoint. The
[Host composition test](../../sdk/rust/tests/host_composition.rs) runs this path.

## A managed remote order

1. The identity provider issues a token for the caller. The platform does not mint engine identities.
2. The client connects to the Host with that token and an explicit organization, project, and environment.
3. The Host verifies the token and authorizes `workflow.start` for that scope.
4. The Host commits the start, and later delivers the result to the subscriber.

A platform that acts for a customer uses the same path with its own service identity and grants limited
to that customer's scope. Audit records then name the platform. Admin operations need separate
credentials and permissions, so a customer request cannot become an operator action.

## When something is wrong

| Situation | Result | Evidence |
| --- | --- | --- |
| The management platform is down | Nothing changes in the Host. Accepted and new work continues. | The Host has no client for a platform |
| The external authorization service is down | Every new Control request fails closed. A configured grant does not replace the service. | `unreachable_authorization_service_fails_closed_until_it_returns` |
| Privileges are revoked | The next request is denied. A batch recovery rechecks its principal when the Host restarts. | `startup_recovery_rechecks_recovery_bulk_and_rejects_a_revoked_principal` |
| Wrong tenant | Denied before the data provider is called | `issuer_subject_scope_grant_uses_the_common_authorization_path` |
| Duplicate start | The same key returns the original execution | `deduplicated_start_returns_its_original_pinned_deployment_after_reselection` |

Work that was already accepted does not ask for authorization again on each step. To stop it, use a
control operation or pause admission.

## Gaps

- `StartExecution`, `TakeExecutionResult`, and the other operations of ControlService belong to a
  private protocol. An external platform has no supported wire contract for them yet. RFC
  [SDK-14](../RFC/RFC-SDK-14-public-control-api.md) owns that decision. Until then the supported
  integration is one of the SDKs.
- Host status and usage are point-in-time reads. There is no exported usage ledger for invoicing.
- The [Console](../../apps/console/README.md) stays internal. It is an example of a client without
  storage access, not a released platform.

A separate repository for a platform is evaluated by
[ADR 0003](adr-0003-keep-one-repository.md).
