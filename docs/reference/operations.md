# Operations reference

This page combines the versioned workflow operator catalog with the versioned Host Admin and Control operation catalogs. Schemas, limits, effects, authorization, and stable identifiers remain defined by those contract inputs.

Operation catalog `1.0.0` contains **48** workflow operations.

## Workflow operations

| Operation | Summary | Effect | Capabilities | Since |
| --- | --- | --- | --- | --- |
| `FLEKTOR.ASSET:DECISION_TABLE` | Decision table | pure | asset, deterministic | 1.0.0 |
| `FLEKTOR.CACHE:OPERATION` | Cache | configuration-selected | cache, deterministic, flektor.cache.operation.v1 | 1.0.0 |
| `FLEKTOR.DATA:FRAME` | Data frame | at_least_once | bounded, data.read, flektor.dataframe.execute.v1 | 1.0.0 |
| `FLEKTOR.DATA:VALIDATE` | Validate data | pure | deterministic | 1.0.0 |
| `FLEKTOR.DATA_PLANE:CDC_WINDOW` | CDC window | idempotent | bounded, flektor.data_plane.cdc_window.v1 | 1.0.0 |
| `FLEKTOR.DATA_PLANE:LOAD` | Data load | idempotent_by_key | bounded, flektor.data_plane.load.v1 | 1.0.0 |
| `FLEKTOR.DATA_PLANE:QUALITY` | Data quality | at_least_once | bounded, flektor.data_plane.quality.v1 | 1.0.0 |
| `FLEKTOR.DOCKER:RUN` | Docker container | at_least_once | bounded, container, flektor.docker.run.v1, process | 1.0.0 |
| `FLEKTOR.HTTP:GRAPHQL` | HTTP GraphQL | configuration-selected | external, flektor.http.graphql.v1, http | 1.0.0 |
| `FLEKTOR.HTTP:REQUEST` | HTTP request | configuration-selected | external, flektor.http.request.v1, http | 1.0.0 |
| `FLEKTOR.KUBERNETES:RUN` | Kubernetes job | at_least_once | bounded, flektor.kubernetes.run.v1, kubernetes | 1.0.0 |
| `FLEKTOR.MESSAGING:ACK` | FLEKTOR.MESSAGING:ACK | idempotent | flektor.messaging.ack.v1 | 1.0.0 |
| `FLEKTOR.MESSAGING:CONSUME_WINDOW` | FLEKTOR.MESSAGING:CONSUME_WINDOW | idempotent | flektor.messaging.consume.v1 | 1.0.0 |
| `FLEKTOR.MESSAGING:PUBLISH` | FLEKTOR.MESSAGING:PUBLISH | at_least_once | flektor.messaging.publish.v1 | 1.0.0 |
| `FLEKTOR.MESSAGING:PUBLISH_BATCH` | FLEKTOR.MESSAGING:PUBLISH_BATCH | at_least_once | flektor.messaging.publish_batch.v1 | 1.0.0 |
| `FLEKTOR.PYTHON:RUN` | Python rules | at_least_once | flektor.python.run.v1 | 1.0.0 |
| `FLEKTOR.RECONCILE:COMPARE` | Reconcile data | pure | deterministic | 1.0.0 |
| `FLEKTOR.S3:GET` | S3 get | idempotent | bounded, flektor.s3.transfer.v1 | 1.0.0 |
| `FLEKTOR.S3:PUT` | S3 put | at_least_once | bounded, flektor.s3.transfer.v1 | 1.0.0 |
| `FLEKTOR.SHELL:RUN` | Shell command | at_least_once | bounded, flektor.shell.run.v1, process | 1.0.0 |
| `FLEKTOR.SQL:BATCH` | Database | configuration-selected | bounded, flektor.sql.batch.v1, parameterized, sql | 1.0.0 |
| `FLEKTOR.SQL:EXECUTE` | Database | configuration-selected | bounded, flektor.sql.execute.v1, parameterized, sql | 1.0.0 |
| `FLEKTOR.SQL:QUERY` | Database | idempotent | bounded, flektor.sql.query.v1, parameterized, sql | 1.0.0 |
| `FLEKTOR.SSH:RUN` | SSH command | at_least_once | flektor.ssh.exec.v1, host-key-verification | 1.0.0 |
| `FLEKTOR.SSH:SFTP` | SFTP transfer | at_least_once | flektor.ssh.transfer.v1, host-key-verification | 1.0.0 |
| `core.assert` | Assert | pure | deterministic | 1.0.0 |
| `core.batch` | Batch | idempotent | durable_state, orchestration | 1.0.0 |
| `core.continue_as_new` | Continue as new | idempotent | durable_state, orchestration | 1.0.0 |
| `core.delay` | Delay | idempotent | timer | 1.0.0 |
| `core.end` | End | pure | terminal | 1.0.0 |
| `core.entity_call` | Entity call | idempotent | entity, orchestration | 1.0.0 |
| `core.for_each` | For each | idempotent | durable_state, orchestration | 1.0.0 |
| `core.human_task` | Human task | idempotent | human_task, orchestration | 1.0.0 |
| `core.lock` | Lock | idempotent | lock | 1.0.0 |
| `core.log` | Log | pure | observability | 1.0.0 |
| `core.mapping` | Mapping | pure | internal | 1.0.0 |
| `core.match` | Match | pure | deterministic, orchestration | 1.0.0 |
| `core.patch` | Patch | pure | deterministic | 1.0.0 |
| `core.promise` | Promise | idempotent | orchestration | 1.0.0 |
| `core.publish_event` | Publish event | at_least_once | events, orchestration | 1.0.0 |
| `core.set` | Set variables | idempotent | deterministic, variables | 1.0.0 |
| `core.signal` | Signal | idempotent_by_key | orchestration | 1.0.0 |
| `core.state` | State | idempotent | durable_state, optimistic_concurrency | 1.0.0 |
| `core.try` | Try | idempotent | orchestration | 1.0.0 |
| `core.wait_callback` | Wait callback | idempotent | external_awakeable, orchestration | 1.0.0 |
| `core.wait_event` | Wait event | idempotent | event_wait | 1.0.0 |
| `core.while` | While | idempotent | durable_state, orchestration | 1.0.0 |
| `core.workflow_call` | Workflow call | idempotent | cross_workflow, orchestration | 1.0.0 |

## Host Admin operations

The catalog contains **35** operations. Changes are authorized by the associated permission and follow the recorded change, rollback, audit, and stability policies.

| Operation | Permission | Stability | Change | Rollback | Audit |
| --- | --- | --- | --- | --- | --- |
| `host.admin_receipt.read` | `host.status.read` | stable | read_only | not_applicable | best_effort |
| `host.admission.pause` | `host.admission.control` | stable | reversible_containment | resume_admission | best_effort |
| `host.admission.resume` | `host.admission.control` | stable | reversible_containment | pause_admission | best_effort |
| `host.config.apply` | `config.apply` | experimental | reversible_containment | rollback_config | required |
| `host.config.rollback` | `config.apply` | experimental | reversible_containment | apply_config | required |
| `host.credential.session.revoke` | `credential.rotate` | experimental | reversible_containment | not_applicable | required |
| `host.credential.token.set_accepted` | `credential.rotate` | experimental | reversible_containment | set_accepted_tokens | required |
| `host.deployment.build.set_state` | `deployment.rollout` | experimental | registry | not_applicable | required |
| `host.deployment.read` | `deployment.read` | stable | read_only | not_applicable | best_effort |
| `host.deployment.rollout.set_policy` | `deployment.rollout` | stable | registry | not_applicable | required |
| `host.drain` | `host.drain` | stable | reversible_containment | resume_admission | best_effort |
| `host.egress.policy.apply` | `egress.control` | experimental | reversible_containment | apply_previous_policy | required |
| `host.egress.policy.read` | `host.status.read` | experimental | read_only | not_applicable | best_effort |
| `host.execution.migration.apply` | `execution.migrate.apply` | experimental | registry | not_applicable | required |
| `host.execution.migration.plan` | `execution.migrate.plan` | experimental | read_only | not_applicable | best_effort |
| `host.execution.migration.receipt.read` | `execution.migrate.read` | experimental | read_only | not_applicable | best_effort |
| `host.execution.pins.repin` | `execution.repin` | experimental | registry | not_applicable | required |
| `host.ingress.quarantine.list` | `ingress.reprocess` | experimental | read_only | not_applicable | best_effort |
| `host.ingress.quarantine.reprocess` | `ingress.reprocess` | experimental | reversible_containment | not_applicable | required |
| `host.operators.allow` | `plugin.activate` | experimental | registry | not_applicable | required |
| `host.operators.allow_set.read` | `host.status.read` | experimental | read_only | not_applicable | best_effort |
| `host.organization.offboard.apply` | `host.organization.offboard` | experimental | destructive | not_applicable | required |
| `host.organization.offboard.preview` | `host.organization.offboard` | experimental | destructive | not_applicable | required |
| `host.organization.offboard.receipt.read` | `host.organization.offboard` | experimental | read_only | not_applicable | required |
| `host.quota.set` | `host.quota.configure` | experimental | registry | not_applicable | required |
| `host.schedule.backfill` | `schedule.backfill` | experimental | reversible_containment | not_applicable | required |
| `host.schedule.trigger` | `schedule.control` | experimental | reversible_containment | not_applicable | required |
| `host.status` | `host.status.read` | stable | read_only | not_applicable | best_effort |
| `host.usage.read` | `host.status.read` | experimental | read_only | not_applicable | best_effort |
| `host.workers.list` | `host.status.read` | experimental | read_only | not_applicable | best_effort |
| `host.workflow.tag.move` | `registry.tag.move` | stable | registry | restore_previous_tag | required |
| `host.workflow.tag_history.read` | `host.status.read` | stable | read_only | not_applicable | best_effort |
| `host.workflow.version.disable` | `registry.version.disable` | experimental | reversible_containment | enable_version | best_effort |
| `host.workflow.version.enable` | `registry.version.disable` | experimental | registry | disable_version | best_effort |
| `host.workflow.versions.read` | `registry.versions.read` | stable | read_only | not_applicable | best_effort |

## Control service operations

| Kind | Operation | Stability | Idempotent | Receipt | Data source / keys |
| --- | --- | --- | --- | --- | --- |
| mutation | `flektor.control.v1.ControlService.ApplyBatch` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.ApplyMigration` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.BackfillSchedule` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.CancelBatch` | experimental | yes | yes | command_id |
| read | `flektor.control.v1.ControlService.CountExecutions` | experimental | yes | — | indexed_visibility_projection |
| mutation | `flektor.control.v1.ControlService.CreateSchedule` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.DeleteSchedule` | experimental | yes | yes | command_id |
| read | `flektor.control.v1.ControlService.GetArchivedExecution` | experimental | yes | — | archive_store |
| read | `flektor.control.v1.ControlService.GetBatch` | experimental | yes | — | durable_execution_store |
| read | `flektor.control.v1.ControlService.GetMigrationReceipt` | experimental | yes | — | durable_execution_store |
| mutation | `flektor.control.v1.ControlService.GetPromise` | experimental | yes | no | — |
| read | `flektor.control.v1.ControlService.GetSchedule` | experimental | yes | — | durable_schedule_store |
| mutation | `flektor.control.v1.ControlService.InvokeArchive` | experimental | no | no | — |
| mutation | `flektor.control.v1.ControlService.InvokeArtifact` | experimental | no | no | — |
| mutation | `flektor.control.v1.ControlService.ListHumanTasks` | experimental | yes | no | — |
| read | `flektor.control.v1.ControlService.ListSchedules` | experimental | yes | — | durable_schedule_store |
| mutation | `flektor.control.v1.ControlService.PauseBatch` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.PauseSchedule` | experimental | yes | yes | command_id |
| read | `flektor.control.v1.ControlService.PlanMigration` | experimental | yes | — | durable_execution_store |
| read | `flektor.control.v1.ControlService.PreviewBatch` | experimental | yes | — | indexed_visibility_projection |
| read | `flektor.control.v1.ControlService.QueryArchive` | experimental | yes | — | archive_store |
| read | `flektor.control.v1.ControlService.QueryExecutions` | experimental | yes | — | indexed_visibility_projection |
| mutation | `flektor.control.v1.ControlService.RestoreArchive` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.ResumeBatch` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.ResumeSchedule` | experimental | yes | yes | command_id |
| mutation | `flektor.control.v1.ControlService.SettlePromise` | experimental | yes | yes | idempotency_key |
| mutation | `flektor.control.v1.ControlService.TriggerSchedule` | experimental | yes | yes | schedule_id, trigger_id |
| mutation | `flektor.control.v1.ControlService.UpdateSchedule` | experimental | yes | yes | command_id |

## Authorization roles

| Role | Permissions |
| --- | --- |
| `host_administrator` | config.apply, credential.rotate, deployment.read, deployment.rollout, egress.control, execution.migrate.apply, execution.migrate.read, execution.repin, host.admission.control, host.drain, host.organization.offboard, host.quota.configure, host.status.read, ingress.reprocess, plugin.activate, plugin.retire, execution.bulk, execution.terminate, registry.tag.move, registry.version.disable, registry.versions.read, schedule.backfill, schedule.control, worker.drain |
| `migration_operator` | execution.migrate.apply, execution.migrate.plan, execution.migrate.read, execution.repin |
| `tenant_operator` | host.status.read, host.admission.control, registry.tag.move, registry.version.disable, ingress.reprocess, deployment.read, deployment.rollout |
| `workflow_user` | workflow.start, workflow.read, workflow.control |

Sources: [`contracts/1.0.0/operation-catalog.json`](../../contracts/1.0.0/operation-catalog.json), [`contracts/1.0.0/operations.json`](../../contracts/1.0.0/operations.json).
