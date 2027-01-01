# Transport recovery keys

[0.2.0 guide](../README.md) · 28 rows · source snapshot `3d247510ee7d`

[Operation registry](../../../../contracts/1.0.0/operations.json). PRs 15C and 20B must check authorization before side effects and after reconnect. Blank means unspecified. Never infer replay safety from the RPC name.

| Method | Stability | Idempotent | Receipt | Keys or projection |
| --- | --- | --- | --- | --- |
| QueryExecutions | experimental | True | — | indexed_visibility_projection |
| CountExecutions | experimental | True | — | indexed_visibility_projection |
| PreviewBatch | experimental | True | — | indexed_visibility_projection |
| GetBatch | experimental | True | — | durable_execution_store |
| QueryArchive | experimental | True | — | archive_store |
| GetArchivedExecution | experimental | True | — | archive_store |
| GetSchedule | experimental | True | — | durable_schedule_store |
| ListSchedules | experimental | True | — | durable_schedule_store |
| PlanMigration | experimental | True | — | durable_execution_store |
| GetMigrationReceipt | experimental | True | — | durable_execution_store |
| InvokeArtifact | experimental | False | False | — |
| SettlePromise | experimental | True | True | idempotency_key |
| ListHumanTasks | experimental | True | False | — |
| GetPromise | experimental | True | False | — |
| RestoreArchive | experimental | True | True | command_id |
| InvokeArchive | experimental | False | False | — |
| CreateSchedule | experimental | True | True | command_id |
| DeleteSchedule | experimental | True | True | command_id |
| PauseSchedule | experimental | True | True | command_id |
| ResumeSchedule | experimental | True | True | command_id |
| UpdateSchedule | experimental | True | True | command_id |
| TriggerSchedule | experimental | True | True | schedule_id, trigger_id |
| BackfillSchedule | experimental | True | True | command_id |
| ApplyMigration | experimental | True | True | command_id |
| ApplyBatch | experimental | True | True | command_id |
| PauseBatch | experimental | True | True | command_id |
| ResumeBatch | experimental | True | True | command_id |
| CancelBatch | experimental | True | True | command_id |
