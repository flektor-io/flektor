# Embedded Control authorization inventory

This inventory records the authentication and authorization path for every async method in
`impl ControlHost for EmbeddedControlHost`, in source order, followed by the three inherent control
entry points in `hosting/src/embedded_host/control/mod.rs`. A Flektor Host supports operational
multi-tenancy between tenants that trust the Host operator: a tenant grant cannot authorize access
to another tenant's scope through Control. This does not isolate mutually untrusted workflow
authors in one process; use separate Hosts and processes for that threat model.

## Mechanisms and owners

- **D — verified scoped identity:** `verify_control_identity` resolves a static scope credential or
  configured OIDC identity. Every operation then calls the shared scope authorizer with its
  permission and requested `ProductScope`. When an `AuthorizationPort` is configured, its decision
  replaces built-in grants; otherwise a matching configured role grant is required. Missing grants
  and denied or unavailable authorization fail closed.
- Static bearer values are resolved from secret references. Identity mappings match the verified
  issuer and subject; a subject alone is never enough to select a grant.
- Archive providers receive the already-authorized identity. Batch recovery rechecks the same
  permission before issuing its internal authority. Scheduled operations use the common authorizer
  and add `schedule.backfill` for backfill.

`identity-bound` means the verified identity is authorized for the requested organization, project,
and environment. Effects are `read`, `write`, or `host-wide`. Scope-bound Control routes use a
verified identity and one permission decision before accessing their provider or runtime state.

## `ControlHost` trait operations

| Operation | Mechanism | Credential checked | Scope handling | AuthorizationPort | Effect |
| --- | --- | --- | --- | --- | --- |
| `info` | D | verified control identity | identity-bound | yes: `host.status.read` | host-wide |
| `effective_config` | D | verified control identity | identity-bound | yes: `host.status.read` | host-wide |
| `host_status` | D | verified control identity | identity-bound | yes: `host.status.read` | read |
| `list_executions` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `query_executions` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `count_executions` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `preview_batch` | D | verified control identity | identity-bound | yes: `execution.bulk` | read |
| `apply_batch` | D | verified control identity | identity-bound | yes: `execution.bulk`; termination items also require `execution.terminate` | write |
| `get_batch` | D | verified control identity | identity-bound | yes: `execution.bulk` | read |
| `pause_batch` | D | verified control identity | identity-bound | yes: `execution.bulk` | write |
| `resume_batch` | D | verified control identity | identity-bound | yes: `execution.bulk` | write |
| `cancel_batch` | D | verified control identity | identity-bound | yes: `execution.bulk` | write |
| `query_archive` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `get_archived_execution` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `restore_archive` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `invoke_archive` | D | verified control identity | identity-bound | yes: `workflow.read`, `workflow.control`, `retention.hold` | write |
| `get_execution` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `get_pending_execution_status` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `hold_pending_gate` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `release_pending_gate` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `list_timeline` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `get_execution_trace` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `set_capture` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `explain_readiness` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `watch_execution` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `start_execution` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `take_execution_result` | D | verified control identity | identity-bound | yes: `workflow.read` | write |
| `register_graph_workflow` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `unregister_workflow` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `plan_migration` | D | verified control identity | identity-bound | yes: `execution.migrate.plan` | read |
| `apply_migration` | D | verified control identity | identity-bound | yes: `execution.migrate.apply` | write |
| `repin_execution` | D | verified control identity | identity-bound | yes: `execution.repin` | write |
| `get_migration_receipt` | D | verified control identity | identity-bound | yes: `execution.migrate.read` | read |
| `validate_graph_workflow` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `start_node_test` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `publish_event` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `register_source_binding` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `send_signal` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `settle_promise` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `get_promise` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `invoke_artifact` | D | verified control identity | identity-bound | yes: `workflow.read`, `workflow.control` | write |
| `list_human_tasks` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `create_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `get_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | read |
| `get_schedule_receipt` | D | verified control identity | identity-bound | yes: `schedule.control` | read |
| `list_schedules` | D | verified control identity | identity-bound | yes: `schedule.control` | read |
| `update_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `pause_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `resume_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `delete_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `trigger_schedule` | D | verified control identity | identity-bound | yes: `schedule.control` | write |
| `backfill_schedule` | D | verified control identity | identity-bound | yes: `schedule.control`, `schedule.backfill` | write |
| `query_execution` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `submit_update` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `get_update_result` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `submit_control` | D | verified control identity | identity-bound | yes: `workflow.control` | write |
| `preview_restart` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `restart_as_new` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `get_control_receipt` | D | verified control identity | identity-bound | yes: `workflow.read` | read |
| `export_replay` | D | verified control identity | identity-bound | yes: `workflow.read` | read |

## Inherent control entry points

| Operation | Mechanism | Credential checked | Scope handling | AuthorizationPort | Effect |
| --- | --- | --- | --- | --- | --- |
| `register_code_workflow_enabled` | D | verified control identity | identity-bound | yes: `workflow.start` | write |
| `submit_control_for_batch_recovery` | D | verified control identity | identity-bound | yes: `execution.bulk` | write |
| `submit_control_as_actor` | D | verified control identity | identity-bound | yes: `workflow.control` (inherited from caller) | write |

`submit_control_as_actor` is private and has no credential of its own. Its callers are responsible
for authentication and any operation-specific authorization before invoking it. Do not add an RPC
route that calls it directly.

## Public workflow API

`flektor.api.v1.WorkflowService` has its own trait, `WorkflowApiHost`, implemented in
`hosting/src/embedded_host/control/workflow_api.rs`. It uses mechanism D. A Host serves it only where its
owner mounts it: `flektor-server` does so with `--workflow-api` or with `workflowApi` in its profile.

| Operation | Scope handling | AuthorizationPort | Effect |
| --- | --- | --- | --- |
| `negotiate` | none; it returns only versions and limits | no; a verified identity is enough | read |
| `start_workflow` | identity-bound | yes: `workflow.start` | write |
| `get_workflow_status` | identity-bound | yes: `workflow.read` | read |
| `take_workflow_result` | identity-bound | yes: `workflow.read` | write; it consumes the result |

## Known limits

- A Host is an operational multi-tenant boundary only between tenants that trust its operator. A
  tenant grant cannot authorize another tenant's scope through Control, and Host-enforced quotas
  are tracked by organization. This does not isolate mutually untrusted workflow authors in one
  process; use separate Hosts and processes for that threat model.
- A configured custom `AuthorizationPort` replaces built-in grants. It must authorize every
  requested permission and scope and must fail closed when it cannot decide.
- The internal batch helper accepts only authority issued after scope reauthorization. The
  actor-aware control helper has no independent route and inherits checks from its private callers.

## Review map

When a Control operation or its dispatch helper changes, reread its path in
`hosting/src/embedded_host/control/`, `hosting/src/embedded_host/message_control/`,
`hosting/src/embedded_host/batch_recovery.rs`, `hosting/src/embedded_host/schedules.rs`, and
`hosting/src/embedded_host/visibility.rs`. The repository guard compares operation names and
permission strings; the behavior test checks missing and invalid credentials for each trait method.
