# Feature status

This page is generated from the versioned connector catalog, connector status, and SDK capability matrix.
A catalog entry identifies pilot scope; it does not imply operational status.
SDK availability differences are listed on the generated [SDK differences page](sdk-differences.md).

## Connectors

| Package | Ring | Catalog | Status | Provider test evidence | Reference |
| --- | --- | --- | --- | --- | --- |
| `flektor-cache` | incubating | v1 | operational | real-service-ci | [18-01-cache.md](../features/18-01-cache.md) |
| `flektor-data-plane` | incubating | v1 | operational | real-service-ci | [18-14-data-plane.md](../features/18-14-data-plane.md) |
| `flektor-data-validation` | incubating | v1 | operational | mock-only | [18-02-data-validation.md](../features/18-02-data-validation.md) |
| `flektor-dataframe` | incubating | v1 | operational | mock-only | [18-03-dataframe.md](../features/18-03-dataframe.md) |
| `flektor-decision-table` | incubating | v1 | operational | mock-only | [18-04-decision-table.md](../features/18-04-decision-table.md) |
| `flektor-docker` | incubating | v1 | operational | real-service-ci | [18-09-docker.md](../features/18-09-docker.md) |
| `flektor-http` | core | v1 | operational | local-fake | [18-05-http.md](../features/18-05-http.md) |
| `flektor-kubernetes` | incubating | v1 | operational | local-fake, real-service-ci | [18-10-kubernetes.md](../features/18-10-kubernetes.md) |
| `flektor-messaging` | incubating | v1 | operational | real-service-ci | [18-18-messaging.md](../features/18-18-messaging.md) |
| `flektor-python` | incubating | v1 | operational | mock-only | [18-07-python.md](../features/18-07-python.md) |
| `flektor-reconcile` | incubating | v1 | operational | mock-only | [18-15-reconcile.md](../features/18-15-reconcile.md) |
| `flektor-s3` | incubating | v1 | operational | local-fake | [18-12-s3.md](../features/18-12-s3.md) |
| `flektor-shell` | incubating | v1 | operational | local-fake | [18-08-shell.md](../features/18-08-shell.md) |
| `flektor-sql` | core | v1 | operational | real-service-ci | [18-06-sql.md](../features/18-06-sql.md) |
| `flektor-ssh` | incubating | v1 | operational | local-fake | [18-11-ssh-sftp.md](../features/18-11-ssh-sftp.md) |

## SDK capabilities

Levels are defined by `contracts/1.0.0/sdk-capability-matrix.json`.

| Capability | Group | Ring | Rust | TypeScript |
| --- | --- | --- | --- | --- |
| `authoring-json-yaml` — parse and emit JSON and YAML documents | authoring | core | required | required |
| `workflow-authoring-guardrails` — opt-in workflow rule sets, strict null comparisons, decision contracts, and semantic diagnostics | authoring | core | required | required |
| `decision-table-coverage-analysis` — bounded offline decision-table gap and overlap analysis | authoring | incubating | optional | optional |
| `engine-negotiation` — authenticated transport, contract negotiation, and feature-decision catalog | negotiation | core | required | required |
| `execution-control` — start, snapshot, result, status, events, pause, resume, cancel, terminate | execution | core | required | required |
| `control.effective-config` — read-only effective runtime configuration with per-key origin | control | core | required | required |
| `control-observation` — info, execution pages, pending status and gates, timeline pages, execution traces, receipts; stateless Hosts do not retain timeline events | control | core | required | required |
| `execution-visibility` — typed live execution search, keyset cursor pagination, exact-or-bounded count, and projection consistency | control | core | required | required |
| `execution-migration` — Durable execution migration planning, application, and receipt recovery | executions | core | optional | optional |
| `control-streaming` — cursor-based execution streams with reconnect and cancellation | control | core | required | required |
| `graph-workflow-lifecycle` — Graph registration, authoritative validation, node tests, and idempotent start | authoring | core | required | required |
| `code-workflow-lifecycle` — Code workflow registration and activation | authoring | extended | required | required |
| `advanced-control` — rerun, saga resume, wake, human tasks, reschedule, dequeue, breakpoint resume | control | core | required | required |
| `replay-restart-reset` — replay export, restart preview, restart-as-new, reset preview and reset-to-point on durable Hosts; stateless Hosts return HISTORY_NOT_RETAINED | replay | core | required | required |
| `messages` — workflow signal, snapshot query, update submission and result lookup | control | core | required | required |
| `promise-callbacks` — authenticated durable promise settlement, lookup, idempotency recovery, and typed receipts; a durable Host needs the PostgreSQL promises module | control | core | required | required |
| `events-and-policy` — event publication and batch policy evaluation | control | core | required | required |
| `plugin-clients` — plugin invocation, host capability invocation, secret resolution and artifact reads | plugins | core | required | required |
| `durable-code-workers` — activation stream, lease, ack, cancel, reconnect, stale-stream, BlobRef | workers | extended | required | required |
| `plugin-protocol` — plugin host/server, capability client, secrets, artifacts | plugins | core | required | required |
| `embedded-local-runtime` — EmbeddedLocal stateless runtime; PostgreSQL adapter internals | engine | core | Rust-only | not-applicable |
| `stateless-local-host` — local stateless Host lifecycle through the common SDK facade, with current-view results and no retained journal history | host | core | required | required |
| `sdk-managed-loopback-host` — managed loopback Host process lifecycle through the private native ABI | host | core | not-applicable | required |
| `durable-semantics` — journal, replay, scheduling, fencing, durable activation authority | engine | core | Rust-only | not-applicable |
| `engine-backed-testing` — engine-backed non-durable workflow testing with a manual clock, scripted operator replies, offline replay checks, and redelivery assertions | testing | core | required | required |
| `error-envelope` — versioned scoped error envelope, safe context, unknown-code handling, and call-versus-execution result separation | errors | core | required | required |
| `host-status` — bounded read-only Host lifecycle, configuration, worker, registry, and readiness status | control | core | required | required |
| `host-admission-drain` — direct in-process Rust Host admission pause, resume, and drain; remote administrative operations are listed separately | control | core | Rust-only | planned |
| `host-admin` — opt-in authenticated Host administration; stable and experimental operations are listed individually below | host | core | optional | optional |
| `host-admin-operation-host-status` — host.status | host | core | optional | optional |
| `host-admin-operation-host-workers-list` — host.workers.list | host | core | optional | optional |
| `host-admin-operation-host-admission-pause` — host.admission.pause | host | core | optional | optional |
| `host-admin-operation-host-admission-resume` — host.admission.resume | host | core | optional | optional |
| `host-admin-operation-host-drain` — host.drain | host | core | optional | optional |
| `host-admin-operation-host-admin_receipt-read` — host.admin_receipt.read | host | core | optional | optional |
| `host-admin-operation-host-workflow-tag-move` — host.workflow.tag.move | host | core | optional | optional |
| `host-admin-operation-host-workflow-version-disable` — host.workflow.version.disable | host | core | optional | optional |
| `host-admin-operation-host-workflow-version-enable` — host.workflow.version.enable | host | core | optional | optional |
| `host-admin-operation-host-workflow-versions-read` — host.workflow.versions.read | host | core | optional | optional |
| `host-admin-operation-host-workflow-tag_history-read` — host.workflow.tag_history.read | host | core | optional | optional |
| `host-admin-operation-host-config-apply` — host.config.apply | host | core | optional | optional |
| `host-admin-operation-host-config-rollback` — host.config.rollback | host | core | optional | optional |
| `host-admin-operation-host-credential-token-set_accepted` — host.credential.token.set_accepted | host | core | optional | optional |
| `host-admin-operation-host-credential-session-revoke` — host.credential.session.revoke | host | core | optional | optional |
| `host-admin-operation-host-egress-policy-apply` — host.egress.policy.apply | host | core | optional | optional |
| `host-admin-operation-host-ingress-quarantine-list` — host.ingress.quarantine.list | host | core | optional | optional |
| `host-admin-operation-host-ingress-quarantine-reprocess` — host.ingress.quarantine.reprocess | host | core | optional | optional |
| `host-admin-operation-host-deployment-read` — host.deployment.read | host | core | optional | optional |
| `host-admin-operation-host-deployment-rollout-set_policy` — host.deployment.rollout.set_policy | host | core | optional | optional |
| `host-admin-operation-host-deployment-build-set-state` — host.deployment.build.set_state | host | core | optional | optional |
| `host-admin-operation-host-schedule-backfill` — host.schedule.backfill | host | core | optional | optional |
| `host-admin-operation-host-schedule-trigger` — host.schedule.trigger | host | core | optional | optional |
| `host-admin-operation-host-execution-migration-apply` — host.execution.migration.apply | host | core | optional | optional |
| `host-admin-operation-host-execution-migration-receipt-read` — host.execution.migration.receipt.read | host | core | optional | optional |
| `host-admin-operation-host-quota-set` — host.quota.set | host | core | optional | optional |
| `host-admin-operation-host-usage-read` — host.usage.read | host | core | optional | optional |
| `host-admin-operation-host-organization-offboard-preview` — host.organization.offboard.preview | host | core | optional | optional |
| `host-admin-operation-host-organization-offboard-apply` — host.organization.offboard.apply | host | core | optional | optional |
| `host-admin-operation-host-organization-offboard-receipt-read` — host.organization.offboard.receipt.read | host | core | optional | optional |
| `host-admin-operation-host-egress-policy-read` — host.egress.policy.read | host | core | optional | optional |
| `host-admin-operation-host-operators-allow_set-read` — host.operators.allow_set.read | host | core | optional | optional |
| `host-admin-operation-host-operators-allow` — host.operators.allow | host | core | optional | optional |
| `host-admin-operation-host-execution-pins-repin` — host.execution.pins.repin | host | core | optional | optional |
| `host-admin-operation-host-execution-migration-plan` — host.execution.migration.plan | host | core | optional | optional |
| `durable-schedules` — experimental durable schedule management, manual trigger, and bounded backfill on Hosts with the PostgreSQL schedules module | control | core | optional | optional |
| `postgres-batch-recovery` — preview, apply, read, pause, resume, and cancel batch operations on executions, on Hosts with the PostgreSQL batch module | control | core | optional | optional |
| `postgres-table-only-modules` — SDK features of the PostgreSQL modules artifacts, visibility, retention, deployments, locks, queues, entities, human-tasks, and quarantine; selecting one creates its tables and adds no SDK feature | control | core | planned | planned |
| `kernel-host-free-workflow` — Host-free workflow interpretation with caller-owned operations, logical time, and bounded in-memory runs | execution | extended | optional | optional |
