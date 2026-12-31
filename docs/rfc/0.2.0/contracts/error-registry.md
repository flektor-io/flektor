# Error contract fixtures

[0.2.0 guide](../README.md) · 361 rows · source snapshot `3d247510ee7d`

[Registry](../../../../contracts/1.0.0/errors.json) at contract 1.0.0. PR 26A must generate one
fixture per scope and code, assert all flags in both languages and verify the registry's
recommendedAction separately. Flags are retryable / terminal / pausable. A retryable error alone
never authorizes resending a write. Apply the [delivery rules](error-model.md).

| Scope | Code | Category | Flags | Suggested action |
| --- | --- | --- | --- | --- |
| engine | ADAPTER_FAILED | internal | yes / no / no | Inspect correlated diagnostics for the Host adapter failure identified by ADAPTER_FAILED before retrying. |
| engine | ADAPTER_NOT_CONFIGURED | unavailable | no / yes / no | Restore or enable the Host adapter not configured dependency identified by ADAPTER_NOT_CONFIGURED, then retry when it is available. |
| engine | ADMIN_AUDIT_UNAVAILABLE | unavailable | yes / no / no | Restore the configured administrative audit store and retry the command with its original command ID. |
| engine | ADMIN_COMMAND_CONFLICT | conflict | no / yes / no | Use a new command ID for the changed administrative request. |
| engine | ADMIN_RATE_LIMITED | retry | yes / no / no | Retry the administrative request after the indicated limit window with the same command ID. |
| engine | ADMIN_REVISION_CONFLICT | conflict | yes / no / no | Read current Host admission state and retry the administrative command with its latest revision. |
| engine | ADMIN_UNAVAILABLE | unavailable | yes / no / no | Restore administrative Host availability and retry an idempotent command with its original command ID. |
| engine | ARTIFACT_ALREADY_PUBLISHED | conflict | no / yes / no | Read the current Host artifact state identified by ARTIFACT_ALREADY_PUBLISHED and reconcile its identity or revision before retrying. |
| engine | ARTIFACT_CORRUPT | internal | no / yes / no | Inspect correlated diagnostics for the Host artifact failure identified by ARTIFACT_CORRUPT before retrying. |
| engine | ARTIFACT_EXPIRED | timeout | no / yes / no | Check the Host artifact deadline identified by ARTIFACT_EXPIRED and dependency health before deciding whether to retry. |
| engine | ARTIFACT_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host artifact dependency identified by ARTIFACT_NOT_FOUND, then retry when it is available. |
| engine | ARTIFACT_PROVIDER_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host artifact provider dependency identified by ARTIFACT_PROVIDER_UNAVAILABLE, then retry when it is available. |
| engine | ARTIFACT_QUOTA_EXCEEDED | conflict | yes / no / no | Read the current Host artifact quota exceeded state identified by ARTIFACT_QUOTA_EXCEEDED and reconcile its identity or revision before retrying. |
| engine | ARTIFACT_SCOPE_DENIED | validation | no / yes / no | Correct the Host artifact scope input or policy identified by ARTIFACT_SCOPE_DENIED, then resubmit the operation. |
| engine | ARTIFACT_WRITE_CANCELLED | cancelled | no / yes / no | Treat the operation as cancelled and start a new one only when the caller intends to. |
| engine | ATTACH_TIMEOUT | timeout | no / yes / no | Check the Host attach timeout deadline identified by ATTACH_TIMEOUT and dependency health before deciding whether to retry. |
| engine | AUDIT_CURSOR_INVALID | validation | no / yes / no | Correct the Host audit cursor input or policy identified by AUDIT_CURSOR_INVALID, then resubmit the operation. |
| engine | AUDIT_CONFLICT | conflict | no / yes / no | Reconcile the execution audit record identity and content before retrying. |
| engine | AUDIT_EVENT_CONFLICT | conflict | no / yes / no | Read the current Host audit event state identified by AUDIT_EVENT_CONFLICT and reconcile its identity or revision before retrying. |
| engine | AUDIT_EVENT_INVALID | validation | no / yes / no | Correct the Host audit event input or policy identified by AUDIT_EVENT_INVALID, then resubmit the operation. |
| engine | AUDIT_QUERY_INVALID | validation | no / yes / no | Correct the Host audit query input or policy identified by AUDIT_QUERY_INVALID, then resubmit the operation. |
| engine | AUDIT_RECORD_FAILED | unavailable | no / yes / no | Reconcile the execution and its possible effects using its begin record and execution identifiers. |
| engine | AUDIT_STORAGE_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host audit storage dependency identified by AUDIT_STORAGE_UNAVAILABLE, then retry when it is available. |
| engine | AUDIT_UNAVAILABLE | unavailable | yes / no / no | Restore the configured execution audit adapter and retry the start with its original idempotency identity. |
| engine | AUTHORIZATION_DENIED | validation | no / yes / no | Correct the Host authorization input or policy identified by AUTHORIZATION_DENIED, then resubmit the operation. |
| engine | AUTHORIZATION_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host authorization dependency identified by AUTHORIZATION_UNAVAILABLE, then retry when it is available. |
| engine | BATCH_ALREADY_COMMITTED | conflict | no / yes / no | Read the current Host batch state identified by BATCH_ALREADY_COMMITTED and reconcile its identity or revision before retrying. |
| engine | BATCH_KEY_CONTENT_MISMATCH | conflict | no / yes / no | Read the current Host batch key state identified by BATCH_KEY_CONTENT_MISMATCH and reconcile its identity or revision before retrying. |
| engine | BATCH_LIMIT_EXCEEDED | validation | yes / no / no | Correct the Host batch input or policy identified by BATCH_LIMIT_EXCEEDED, then resubmit the operation. |
| engine | BUILD_IN_USE | conflict | yes / no / no | Allow the active leases to complete and pinned executions to finish or be explicitly migrated, then retry retirement with the current revision. |
| engine | BUILD_NOT_REGISTERED | unavailable | no / yes / no | Register the build in the deployment registry for the requested scope, then retry with its build ID. |
| engine | BUILD_STATE_INVALID | validation | no / yes / no | Move the build through the allowed lifecycle states and retry with the current revision. |
| engine | CANCELLED | cancelled | no / yes / no | Treat the operation as cancelled and start a new one only when the caller intends to. |
| engine | CAPABILITY_INCOMPATIBLE | conflict | no / yes / no | Read the current Host capability state identified by CAPABILITY_INCOMPATIBLE and reconcile its identity or revision before retrying. |
| engine | CAPABILITY_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the Host capability dependency identified by CAPABILITY_UNAVAILABLE, then retry when it is available. |
| engine | CHECKPOINT_BEHIND_RETENTION | validation | no / yes / no | Correct the Host checkpoint behind retention input or policy identified by CHECKPOINT_BEHIND_RETENTION, then resubmit the operation. |
| engine | CODE_VERSION_UNSUPPORTED | conflict | no / yes / yes | Restore a compatible Code worker or raise the supported minimum only after no live execution uses the retired version. |
| engine | COMBINATOR_INVALID | validation | no / yes / no | Correct the Host combinator input or policy identified by COMBINATOR_INVALID, then resubmit the operation. |
| engine | COMBINATOR_TOO_DEEP | validation | no / yes / no | Correct the Host combinator input or policy identified by COMBINATOR_TOO_DEEP, then resubmit the operation. |
| engine | COMBINATOR_TOO_LARGE | validation | no / yes / no | Correct the Host combinator input or policy identified by COMBINATOR_TOO_LARGE, then resubmit the operation. |
| engine | COMMAND_ALREADY_TERMINAL | conflict | no / yes / no | Read the current Host command already terminal state identified by COMMAND_ALREADY_TERMINAL and reconcile its identity or revision before retrying. |
| engine | COMMAND_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host command dependency identified by COMMAND_NOT_FOUND, then retry when it is available. |
| engine | CONSUMER_CANCELLED | cancelled | no / yes / no | Treat the operation as cancelled and start a new one only when the caller intends to. |
| engine | DANGLING_EFFECT | internal | no / yes / no | Inspect correlated diagnostics for the Host dangling effect failure identified by DANGLING_EFFECT before retrying. |
| engine | DEADLINE_EXPIRED | timeout | no / yes / no | Check the Host deadline deadline identified by DEADLINE_EXPIRED and dependency health before deciding whether to retry. |
| engine | DEFINITION_FINGERPRINT_MISMATCH | conflict | no / yes / no | Read the current Host definition fingerprint mismatch state identified by DEFINITION_FINGERPRINT_MISMATCH and reconcile its identity or revision before retrying. |
| engine | DEPENDENCY_SATURATED | unavailable | yes / no / no | Retry the dependency operation using its configured retry policy, then inspect the binding's saturation and acquire-wait signals. |
| engine | DEPLOYMENT_LIMIT_EXCEEDED | validation | no / yes / no | Reduce the deployment configuration to the documented limit before retrying. |
| engine | DEPLOYMENT_REGISTRY_UNAVAILABLE | unavailable | yes / no / no | Restore the durable deployment registry and retry with the original command ID. |
| engine | DEPLOYMENT_REVISION_CONFLICT | conflict | yes / no / no | Read the latest deployment revision and retry the update with that revision. |
| engine | DESTINATION_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host destination dependency identified by DESTINATION_UNAVAILABLE, then retry when it is available. |
| engine | DURABLE_AUTHORITY_REQUIRED | unavailable | yes / no / no | Configure a durable execution authority for this Host, then retry the operation. |
| engine | ENTITY_CONFLICT | conflict | yes / no / no | Read the current Host entity state identified by ENTITY_CONFLICT and reconcile its identity or revision before retrying. |
| engine | ENTITY_LOCKED | conflict | yes / no / no | Read the current Host entity state identified by ENTITY_LOCKED and reconcile its identity or revision before retrying. |
| engine | EPOCH_FENCED | conflict | no / yes / no | Read the current Host epoch fenced state identified by EPOCH_FENCED and reconcile its identity or revision before retrying. |
| engine | EXECUTION_CONFLICT | conflict | yes / no / no | Read the current Host execution state identified by EXECUTION_CONFLICT and reconcile its identity or revision before retrying. |
| engine | EXECUTION_HISTORY_LIMIT | validation | no / yes / no | Use continue-as-new to start a fresh history or reduce the number of events produced by the workflow. |
| engine | HISTORY_NOT_RETAINED | unavailable | no / yes / no | Use a durable Host for operations that require retained execution history. |
| engine | EXECUTION_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host execution dependency identified by EXECUTION_NOT_FOUND, then retry when it is available. |
| engine | EXECUTION_RESULT_CONSUMED | conflict | no / yes / no | Read the execution status. Start the workflow with a new idempotency key if its output is still needed. |
| engine | EXECUTION_RESULT_EXPIRED | unavailable | no / yes / no | Take the result sooner after the start, or configure a longer result reservation on the Host. |
| engine | EXECUTION_RESULT_NOT_OWNED | unavailable | no / yes / no | Send the result request to the Host that accepted the start, or read the execution status. |
| engine | EXECUTION_STATE_INVALID | internal | no / yes / no | Inspect the correlated durable snapshot and repair or restore it before resuming the execution. |
| engine | EXTENSION_NOT_INSTALLED | unavailable | no / yes / no | Restore or enable the Host extension not installed dependency identified by EXTENSION_NOT_INSTALLED, then retry when it is available. |
| engine | EXTENSION_STATE_INCOMPATIBLE | conflict | no / yes / no | Read the current Host extension state state identified by EXTENSION_STATE_INCOMPATIBLE and reconcile its identity or revision before retrying. |
| engine | EXTENSION_STATE_TOO_LARGE | validation | no / yes / no | Correct the Host extension state input or policy identified by EXTENSION_STATE_TOO_LARGE, then resubmit the operation. |
| engine | EXTENSION_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the Host extension dependency identified by EXTENSION_UNAVAILABLE, then retry when it is available. |
| engine | EXTENSION_VERSION_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the Host extension version dependency identified by EXTENSION_VERSION_UNAVAILABLE, then retry when it is available. |
| engine | EXTENSION_WAIT_REJECTED | validation | no / yes / no | Correct the Host extension wait input or policy identified by EXTENSION_WAIT_REJECTED, then resubmit the operation. |
| engine | FEATURE_DECISION_CONFLICT | conflict | no / yes / no | Read the current Host feature decision state identified by FEATURE_DECISION_CONFLICT and reconcile its identity or revision before retrying. |
| engine | FEATURE_DECISION_INCOMPATIBLE | conflict | no / yes / no | Read the current Host feature decision state identified by FEATURE_DECISION_INCOMPATIBLE and reconcile its identity or revision before retrying. |
| engine | FEATURE_DECISION_INVALID | validation | no / yes / no | Correct the Host feature decision input or policy identified by FEATURE_DECISION_INVALID, then resubmit the operation. |
| engine | FENCING_TOKEN_STALE | conflict | no / yes / no | Read the current Host fencing token state identified by FENCING_TOKEN_STALE and reconcile its identity or revision before retrying. |
| engine | FENCING_TOKEN_UNKNOWN | conflict | no / yes / no | Read the current Host fencing token state identified by FENCING_TOKEN_UNKNOWN and reconcile its identity or revision before retrying. |
| engine | HOST_ADMISSION_PAUSED | unavailable | yes / no / no | Resume admission for the affected Host scope or retry after the reported duration. |
| engine | HOST_BACKLOG_PRESSURE | unavailable | yes / no / no | Allow durable outbox consumers to drain the backlog, then retry the start after its oldest item is younger than the warning threshold. |
| engine | HOST_MEMORY_PRESSURE | unavailable | yes / no / no | Reduce retained payload usage or raise the Host retained-payload limit before retrying. |
| engine | HOST_QUEUE_FULL | unavailable | yes / no / no | Wait for queue capacity to become available or increase the configured Host queue limit. |
| engine | HUMAN_TASK_ALREADY_COMPLETED | conflict | no / yes / no | Read the current Host human task state identified by HUMAN_TASK_ALREADY_COMPLETED and reconcile its identity or revision before retrying. |
| engine | HUMAN_TASK_EXPIRED | timeout | no / yes / no | Check the Host human task deadline identified by HUMAN_TASK_EXPIRED and dependency health before deciding whether to retry. |
| engine | HUMAN_TASK_INPUT_INVALID | validation | no / yes / no | Correct the Host human task input input or policy identified by HUMAN_TASK_INPUT_INVALID, then resubmit the operation. |
| engine | HUMAN_TASK_LIMIT_EXCEEDED | validation | no / yes / no | Correct the Host human task input or policy identified by HUMAN_TASK_LIMIT_EXCEEDED, then resubmit the operation. |
| engine | HUMAN_TASK_NOT_AWAITING | conflict | no / yes / no | Read the current Host human task state identified by HUMAN_TASK_NOT_AWAITING and reconcile its identity or revision before retrying. |
| engine | HUMAN_TASK_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host human task dependency identified by HUMAN_TASK_NOT_FOUND, then retry when it is available. |
| engine | HUMAN_TASK_UNAUTHORIZED | validation | no / yes / no | Correct the Host human task unauthorized input or policy identified by HUMAN_TASK_UNAUTHORIZED, then resubmit the operation. |
| engine | IDEMPOTENCY_CONFLICT | conflict | no / yes / no | Read the current Host idempotency state identified by IDEMPOTENCY_CONFLICT and reconcile its identity or revision before retrying. |
| engine | IDEMPOTENCY_REQUIRED | validation | no / yes / no | Correct the Host idempotency input or policy identified by IDEMPOTENCY_REQUIRED, then resubmit the operation. |
| engine | INBOX_FULL | unavailable | yes / no / no | Restore or enable the Host inbox full dependency identified by INBOX_FULL, then retry when it is available. |
| engine | INTERNAL | internal | no / no / no | Inspect correlated diagnostics for the Host internal failure identified by INTERNAL before retrying. |
| engine | INVALID_INPUT | validation | no / yes / no | Correct the Host invalid input input or policy identified by INVALID_INPUT, then resubmit the operation. |
| engine | INVALID_WORKFLOW | validation | no / yes / no | Correct the Host invalid workflow input or policy identified by INVALID_WORKFLOW, then resubmit the operation. |
| engine | JOURNAL_BOUNDARY_INVALID | validation | no / yes / no | Correct the Host journal boundary input or policy identified by JOURNAL_BOUNDARY_INVALID, then resubmit the operation. |
| engine | JOURNAL_RANGE_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the Host journal range dependency identified by JOURNAL_RANGE_UNAVAILABLE, then retry when it is available. |
| engine | LIFECYCLE_HOOK_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the Host lifecycle hook failure identified by LIFECYCLE_HOOK_FAILED before retrying. |
| engine | LOAD_TIMEOUT | timeout | yes / yes / no | Check the Host load timeout deadline identified by LOAD_TIMEOUT and dependency health before deciding whether to retry. |
| engine | MESSAGE_HANDLER_UNAVAILABLE | unavailable | yes / no / no | Register the handler for this workflow version before retrying the operation. |
| engine | MESSAGE_IDEMPOTENCY_CONFLICT | conflict | no / yes / no | Use the original content for this key or submit the message with a new idempotency key. |
| engine | MESSAGE_INFLIGHT_LIMIT_EXCEEDED | unavailable | yes / no / no | Wait for in-flight message operations to finish, then retry. |
| engine | MESSAGE_PAYLOAD_TOO_LARGE | validation | no / yes / no | Reduce the payload to the documented message size limit before retrying. |
| engine | MESSAGE_TARGET_NOT_FOUND | unavailable | no / yes / no | Verify the execution and run identifiers and the requested scope. |
| engine | MESSAGE_TARGET_TERMINAL | conflict | no / yes / no | Choose an active execution or start a new execution before submitting the message. |
| engine | MESSAGE_UPDATE_NOT_FOUND | unavailable | no / yes / no | Verify the update id and execution, then submit the update if it was never accepted. |
| engine | MIGRATION_BLOCKED | conflict | no / yes / no | Resolve the blocker identified by MIGRATION_BLOCKED or choose a compatible target before requesting migration again. |
| engine | MIGRATION_NOT_AVAILABLE | unavailable | no / yes / no | Verify that the execution and validated target version are durable and belong to the requested scope before planning migration. |
| engine | MIGRATION_PLAN_STALE | conflict | yes / no / no | Read the registered transformation digest and request a new plan for the current target version. |
| engine | MISSING_TRANSITION_TIMESTAMP | validation | no / yes / no | Correct the Host missing transition timestamp input or policy identified by MISSING_TRANSITION_TIMESTAMP, then resubmit the operation. |
| engine | NODE_FAILED | internal | yes / no / no | Inspect correlated diagnostics for the Host node failure identified by NODE_FAILED before retrying. |
| engine | NODE_PANIC | internal | yes / no / no | Inspect correlated diagnostics for the Host node failure identified by NODE_PANIC before retrying. |
| engine | NODE_PAUSED | conflict | no / yes / no | Read the current Host node paused state identified by NODE_PAUSED and reconcile its identity or revision before retrying. |
| engine | NODE_TIMEOUT | timeout | yes / no / no | Check the Host node timeout deadline identified by NODE_TIMEOUT and dependency health before deciding whether to retry. |
| engine | NO_COMPATIBLE_BUILD | unavailable | yes / no / no | Register a compatible build or update the workflow version requirements before retrying. |
| engine | OPERATOR_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the Host operator dependency identified by OPERATOR_UNAVAILABLE, then retry when it is available. |
| engine | OUTPUT_NOT_RETAINED | unavailable | no / yes / no | Restore or enable the Host output dependency identified by OUTPUT_NOT_RETAINED, then retry when it is available. |
| engine | OUTPUT_SCHEMA_VIOLATION | validation | yes / no / no | Correct the Host output schema violation input or policy identified by OUTPUT_SCHEMA_VIOLATION, then resubmit the operation. |
| engine | PAYLOAD_TOO_DEEP | validation | no / yes / no | Correct the Host payload input or policy identified by PAYLOAD_TOO_DEEP, then resubmit the operation. |
| engine | PAYLOAD_TOO_LARGE | validation | no / yes / no | Correct the Host payload input or policy identified by PAYLOAD_TOO_LARGE, then resubmit the operation. |
| engine | PENDING_GATE_NOT_ADMISSIBLE | conflict | yes / no / no | Read the current Host pending gate not admissible state identified by PENDING_GATE_NOT_ADMISSIBLE and reconcile its identity or revision before retrying. |
| engine | PINNED_DEPENDENCY_MISMATCH | unavailable | no / no / yes | Restore the exact pinned plugin artifact or explicitly resolve the paused execution before resuming it. |
| engine | PINNED_DEPENDENCY_UNAVAILABLE | unavailable | no / no / yes | Restore the exact pinned plugin artifact before resuming the paused execution. |
| engine | PLUGIN_PROTOCOL_ERROR | internal | no / yes / no | Inspect correlated diagnostics for the Host plugin protocol error failure identified by PLUGIN_PROTOCOL_ERROR before retrying. |
| engine | PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED | unavailable | no / yes / no | Use a verified native package or run on a platform that provides the required process and filesystem enforcement. |
| engine | POLICY_REJECTED | validation | no / yes / no | Correct the Host policy input or policy identified by POLICY_REJECTED, then resubmit the operation. |
| engine | POSITION_NOT_COMPARABLE | conflict | no / yes / no | Read the current Host position not comparable state identified by POSITION_NOT_COMPARABLE and reconcile its identity or revision before retrying. |
| engine | PREVIEW_EXPIRED | timeout | no / yes / no | Check the Host preview deadline identified by PREVIEW_EXPIRED and dependency health before deciding whether to retry. |
| engine | PROFILE_VERSION_UNAVAILABLE | unavailable | no / yes / yes | Restore or enable the Host profile version dependency identified by PROFILE_VERSION_UNAVAILABLE, then retry when it is available. |
| engine | PROMISE_ALREADY_SETTLED | conflict | no / yes / no | Read the current Host promise state identified by PROMISE_ALREADY_SETTLED and reconcile its identity or revision before retrying. |
| engine | PROMISE_CONFLICT | conflict | no / yes / no | Read the current Host promise state identified by PROMISE_CONFLICT and reconcile its identity or revision before retrying. |
| engine | PROMISE_DURABILITY_UNAVAILABLE | unavailable | yes / no / no | Configure a durable promise authority on the Host and retry the callback with the same idempotency key. |
| engine | PROMISE_EXPIRED | timeout | no / yes / no | Check the Host promise deadline identified by PROMISE_EXPIRED and dependency health before deciding whether to retry. |
| engine | PROMISE_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host promise dependency identified by PROMISE_NOT_FOUND, then retry when it is available. |
| engine | PROMISE_NOT_SETTLEABLE | validation | no / yes / no | Verify the callback token and scope, then reconcile the callback with the promise owner without exposing the token. |
| engine | PROMISE_RATE_LIMITED | retry | yes / no / no | Retry the promise callback with the same idempotency key after the Host rate window resets. |
| engine | PROMISE_UNAUTHORIZED | validation | no / yes / no | Correct the Host promise unauthorized input or policy identified by PROMISE_UNAUTHORIZED, then resubmit the operation. |
| engine | QUALITY_GATE_FAILED | validation | no / yes / no | Correct the Host quality gate input or policy identified by QUALITY_GATE_FAILED, then resubmit the operation. |
| engine | QUEUE_FAILED | internal | yes / no / no | Inspect correlated diagnostics for the Host queue failure identified by QUEUE_FAILED before retrying. |
| engine | REPEAT_LIMIT_EXHAUSTED | validation | no / yes / no | Correct the Host repeat limit exhausted input or policy identified by REPEAT_LIMIT_EXHAUSTED, then resubmit the operation. |
| engine | RESTART_IDENTITY_CONFLICT | conflict | no / yes / no | Read the current Host restart identity state identified by RESTART_IDENTITY_CONFLICT and reconcile its identity or revision before retrying. |
| engine | RESTART_NOT_TERMINAL | conflict | no / yes / no | Read the current Host restart state identified by RESTART_NOT_TERMINAL and reconcile its identity or revision before retrying. |
| engine | RETENTION_VIOLATION | validation | no / yes / no | Correct the Host retention violation input or policy identified by RETENTION_VIOLATION, then resubmit the operation. |
| engine | RETRY_EXPIRED | retry | no / yes / no | Inspect the retry policy and attempt budget; do not repeat unless the operation is idempotent. |
| engine | RETRY_NON_RETRYABLE | retry | no / yes / no | Inspect the retry policy and attempt budget; do not repeat unless the operation is idempotent. |
| engine | ROLLOUT_POLICY_INVALID | validation | no / yes / no | Correct the rollout weights and referenced builds before saving the policy. |
| engine | RUNTIME_PROFILE_CONFLICT | conflict | no / yes / yes | Read the current Host runtime profile state identified by RUNTIME_PROFILE_CONFLICT and reconcile its identity or revision before retrying. |
| engine | RUNTIME_PROFILE_DISABLED | unavailable | no / yes / yes | Restore or enable the Host runtime profile disabled dependency identified by RUNTIME_PROFILE_DISABLED, then retry when it is available. |
| engine | RUNTIME_PROFILE_NOT_FOUND | unavailable | no / yes / yes | Restore or enable the Host runtime profile dependency identified by RUNTIME_PROFILE_NOT_FOUND, then retry when it is available. |
| engine | RUNTIME_PROFILE_SCOPE_DENIED | validation | no / yes / yes | Correct the Host runtime profile scope input or policy identified by RUNTIME_PROFILE_SCOPE_DENIED, then resubmit the operation. |
| engine | SCHEDULES_UNAVAILABLE | unavailable | yes / no / no | Configure or restore durable schedule storage, then retry the idempotent request with its original command ID. |
| engine | SCHEDULE_BACKFILL_BUSY | unavailable | yes / no / no | Retry the same schedule backfill command with its original command ID after an active backfill completes. |
| engine | SCHEDULE_BACKFILL_TOO_LARGE | validation | no / yes / no | Reduce the requested schedule backfill range or occurrence count, then submit the bounded request with a new command ID. |
| engine | SCHEDULE_NOT_FOUND | unavailable | no / yes / no | Read the schedule list for the selected scope and use an existing schedule identifier. |
| engine | SCHEDULE_POLICY_UNSUPPORTED | validation | no / yes / no | Use a schedule policy supported by the configured Host version. |
| engine | SCHEDULE_REVISION_CONFLICT | conflict | yes / no / no | Read the current schedule revision and retry the mutation with that revision and a new command ID. |
| engine | SCHEDULE_TRIGGER_CONFLICT | conflict | no / yes / no | Use the original trigger request or choose a new trigger ID for the intended schedule trigger. |
| engine | SCHEMA_DRIFT_REJECTED | validation | no / yes / no | Correct the Host schema drift input or policy identified by SCHEMA_DRIFT_REJECTED, then resubmit the operation. |
| engine | SCOPE_INVALID | validation | no / yes / no | Correct the Host scope input or policy identified by SCOPE_INVALID, then resubmit the operation. |
| engine | SCOPE_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host scope dependency identified by SCOPE_NOT_FOUND, then retry when it is available. |
| engine | SECRET_PROVIDER_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host secret provider dependency identified by SECRET_PROVIDER_UNAVAILABLE, then retry when it is available. |
| engine | SECRET_REFERENCE_NOT_FOUND | unavailable | no / yes / yes | Restore or enable the Host secret reference dependency identified by SECRET_REFERENCE_NOT_FOUND, then retry when it is available. |
| engine | SECRET_RESOLUTION_LIMIT_EXCEEDED | validation | no / yes / no | Correct the Host secret resolution input or policy identified by SECRET_RESOLUTION_LIMIT_EXCEEDED, then resubmit the operation. |
| engine | SECRET_VERSION_REVOKED | validation | no / yes / yes | Correct the Host secret version revoked input or policy identified by SECRET_VERSION_REVOKED, then resubmit the operation. |
| engine | SHARD_UNASSIGNED | unavailable | no / yes / no | Restore or enable the Host shard dependency identified by SHARD_UNASSIGNED, then retry when it is available. |
| engine | SOURCE_BINDING_DISABLED | conflict | no / yes / no | Use an active source binding or wait until an operator reactivates this binding before retrying the delivery. |
| engine | SOURCE_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the Host source dependency identified by SOURCE_UNAVAILABLE, then retry when it is available. |
| engine | SOURCE_VERSION_CROSSED | conflict | no / yes / no | Read the current Host source version crossed state identified by SOURCE_VERSION_CROSSED and reconcile its identity or revision before retrying. |
| engine | STAGING_NOT_FOUND | unavailable | no / yes / no | Restore or enable the Host staging dependency identified by STAGING_NOT_FOUND, then retry when it is available. |
| engine | STATE_CONFLICT | conflict | yes / no / no | Read the current Host state state identified by STATE_CONFLICT and reconcile its identity or revision before retrying. |
| engine | STATE_KEY_NOT_HYDRATED | unavailable | no / yes / no | Restore or enable the Host state key dependency identified by STATE_KEY_NOT_HYDRATED, then retry when it is available. |
| engine | STATE_REVISION_GONE | conflict | yes / no / no | Read the current Host state revision state identified by STATE_REVISION_GONE and reconcile its identity or revision before retrying. |
| engine | STORE_FAILED | internal | yes / no / no | Inspect correlated diagnostics for the Host store failure identified by STORE_FAILED before retrying. |
| engine | SUBSCRIPTION_LOST | unavailable | yes / no / no | Restore or enable the Host subscription dependency identified by SUBSCRIPTION_LOST, then retry when it is available. |
| engine | TENANT_QUOTA_EXCEEDED | retry | yes / no / no | Retry the operation after the quota window resets or after current organization usage falls below the configured limit. |
| engine | TERMINATE_REJECTED | validation | no / yes / no | Correct the Host terminate input or policy identified by TERMINATE_REJECTED, then resubmit the operation. |
| engine | UNSUPPORTED_OPERATOR | validation | no / yes / no | Correct the Host unsupported operator input or policy identified by UNSUPPORTED_OPERATOR, then resubmit the operation. |
| engine | WORKFLOW_CALL_DEPTH_EXCEEDED | validation | no / yes / no | Reduce nested WORKFLOW_CALL depth to 64 or refactor the workflow composition. |
| engine | WORKFLOW_REGISTRATION_CONFLICT | conflict | no / yes / no | Choose a new workflow version or reconcile the existing registration before retrying. |
| engine | WORKFLOW_VERSION_DISABLED | conflict | no / yes / no | Select an active workflow version or enable this version before starting a new execution. |
| engine | WORKFLOW_VERSION_TAG_IN_USE | conflict | no / yes / no | Move every tag to an active version before disabling this workflow version. |
| engine | FLEKTOR.KERNEL.CATALOG_INVALID | validation | no / no / no | Validate every application operation descriptor, including its kind, effect declaration, and input and output schemas, before compiling the definition. |
| engine | FLEKTOR.KERNEL.CLOCK_REQUIRED | validation | no / no / no | Pass a valid RFC 3339 timestamp in the expression environment and evaluate the same expression again. |
| engine | FLEKTOR.KERNEL.CALL_DUPLICATE | conflict | no / no / no | Track each pending call identifier and submit at most one result for each identifier in the same run. |
| engine | FLEKTOR.KERNEL.CALL_LATE | conflict | no / no / no | Discard results for cancelled or terminal runs and stop dispatching calls after the kernel reports a terminal state. |
| engine | FLEKTOR.KERNEL.CALL_UNKNOWN | validation | no / no / no | Read the current pending-call snapshot and complete only an identifier returned by that run. |
| engine | FLEKTOR.KERNEL.EXPRESSION_FAILED | validation | no / no / no | Correct the expression and its environment, then retry with limits that are appropriate for the application. |
| engine | FLEKTOR.KERNEL.HANDLER_MISSING | validation | no / no / no | Register handlers for all operation kinds reported by the compiled definition before starting the run. |
| engine | FLEKTOR.KERNEL.HANDLE_DISPOSED | conflict | no / no / no | Create a new compiled definition or run handle and keep it alive until all operations using it have finished. |
| engine | FLEKTOR.KERNEL.INVALID_DEFINITION | validation | no / no / no | Validate the workflow document against kernel.v1 and correct the reported structural or catalog issue before compiling it. |
| engine | FLEKTOR.KERNEL.INVALID_EXECUTION_ID | validation | no / no / no | Supply a non-empty execution identifier that follows the Flektor identifier constraints before starting the run. |
| engine | FLEKTOR.KERNEL.INVALID_INPUT | validation | no / no / no | Check the event and operation input schemas and provide JSON values that satisfy the compiled definition. |
| engine | FLEKTOR.KERNEL.INVALID_LIMIT | validation | no / no / no | Set every step, byte, and pending-call limit to a positive value before starting the workflow. |
| engine | FLEKTOR.KERNEL.INVALID_OUTPUT | validation | no / no / no | Return a JSON object that satisfies the registered operation schema and the workflow output schema. |
| engine | FLEKTOR.KERNEL.INVALID_TIME | validation | no / no / no | Pass timestamps with an RFC 3339 offset and keep completion times monotonic for the lifetime of the run. |
| engine | FLEKTOR.KERNEL.LIMIT_EXCEEDED | validation | no / no / no | Reduce the definition or payload size, or select a reviewed limit that fits the application's resource budget. |
| engine | FLEKTOR.KERNEL.NODE_FAILED | internal | no / no / no | Inspect the workflow structure and safe diagnostic code, then report an unexpected pure-operation failure to Flektor maintainers. |
| engine | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | validation | no / no / no | Use only event, context, variables, constants, and caller-supplied time in a standalone expression. |
| engine | FLEKTOR.KERNEL.RUN_TERMINAL | conflict | no / no / no | Treat terminal and cancelled runs as immutable and create a new run for any subsequent work. |
| engine | FLEKTOR.KERNEL.TIME_NON_MONOTONIC | validation | no / no / no | Order operation completions and clock updates by their observed timestamps before applying them to the run. |
| engine | FLEKTOR.KERNEL.TRANSITION_FAILED | internal | no / no / no | Preserve the pending call and ordered completion inputs, then report the planner transition failure with its safe code. |
| engine | FLEKTOR.KERNEL.UNSUPPORTED_FEATURE | validation | no / no / no | Remove the unsupported feature or run the definition in a Flektor Host that provides its required lifecycle capabilities. |
| engine | FLEKTOR.KERNEL.WORKFLOW_FAILED | internal | no / no / no | Inspect the failed node status and operation result, then supply a stable application error code when handling external failures. |
| engine | FLEKTOR.WORKFLOW.CIRCUIT_OPEN | rejected | no / yes / no | Wait for the configured open duration or enable the workflow version through its circuit-breaker control handle. |
| engine | FLEKTOR.WORKFLOW.CIRCUIT_STORE | unavailable | yes / no / no | Restore the configured workflow circuit-breaker store and retry the control operation. |
| sdk | ADAPTER_DUPLICATE_PORT | validation | no / yes / no | Correct the SDK adapter duplicate port input or policy identified by ADAPTER_DUPLICATE_PORT, then resubmit the operation. |
| sdk | ADAPTER_INVALID | validation | no / yes / no | Correct the SDK adapter input or policy identified by ADAPTER_INVALID, then resubmit the operation. |
| sdk | BATCH_ACTION_UNSUPPORTED | validation | no / yes / no | Choose RerunFromFailedNode, RestartAsNew, Migrate, Cancel, or Terminate and request a new batch preview. |
| sdk | BATCH_NOT_FOUND | unavailable | no / yes / no | Check the batch ID or command ID and the caller's scope before requesting the receipt again. |
| sdk | BATCH_PREVIEW_EXPIRED | validation | no / yes / no | Create a fresh batch preview in the same scope before applying an action. |
| sdk | BATCH_PREVIEW_UNAVAILABLE | unavailable | yes / no / no | Restore the configured visibility and preview stores, then retry the preview request. |
| sdk | BATCH_TOO_LARGE | validation | no / yes / no | Narrow the workflow, failure, or time window selector and request a new preview. |
| sdk | BATCH_STATE_INVALID | conflict | yes / no / no | Read the current batch receipt and retry an intended control with its current expected revision and command ID. |
| sdk | BATCH_TRIPPED | conflict | no / yes / no | Review the batch outcomes and explicitly resume it with a new command ID if the batch should continue. |
| sdk | AUDIT_CURSOR_INVALID | validation | no / yes / no | Correct the SDK audit cursor input or policy identified by AUDIT_CURSOR_INVALID, then resubmit the operation. |
| sdk | AUDIT_CONFLICT | conflict | no / yes / no | Compare the SDK execution, run, phase, and canonical record content with the existing audit entry before retrying. |
| sdk | AUDIT_EVENT_CONFLICT | conflict | no / yes / no | Read the current SDK audit event state identified by AUDIT_EVENT_CONFLICT and reconcile its identity or revision before retrying. |
| sdk | AUDIT_EVENT_INVALID | validation | no / yes / no | Correct the SDK audit event input or policy identified by AUDIT_EVENT_INVALID, then resubmit the operation. |
| sdk | AUDIT_QUERY_INVALID | validation | no / yes / no | Correct the SDK audit query input or policy identified by AUDIT_QUERY_INVALID, then resubmit the operation. |
| sdk | AUDIT_RECORD_FAILED | unavailable | no / yes / no | Use the execution identifiers to reconcile possible effects against the Host begin record before retrying. |
| sdk | AUDIT_STORAGE_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the SDK audit storage dependency identified by AUDIT_STORAGE_UNAVAILABLE, then retry when it is available. |
| sdk | AUDIT_UNAVAILABLE | unavailable | yes / no / no | Restore the Host execution audit adapter and retry the start with its original idempotency identity. |
| sdk | AUTH_TOKEN_MISSING | validation | no / yes / no | Correct the SDK auth token input or policy identified by AUTH_TOKEN_MISSING, then resubmit the operation. |
| sdk | CANCELLED | cancelled | no / yes / no | Treat the operation as cancelled; start a new operation only if the caller intends to. |
| sdk | CAPABILITY_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the SDK capability dependency identified by CAPABILITY_UNAVAILABLE, then retry when it is available. |
| sdk | CODE_ACTIVATION_ID_MISMATCH | conflict | no / no / no | Reconcile the current state or identity before repeating the operation. |
| sdk | CODE_ENTRYPOINT_UNSUPPORTED | validation | no / no / no | Correct the SDK code entrypoint unsupported input or policy identified by CODE_ENTRYPOINT_UNSUPPORTED, then resubmit the operation. |
| sdk | CODE_INPUT_INVALID | validation | no / no / no | Correct the SDK code input input or policy identified by CODE_INPUT_INVALID, then resubmit the operation. |
| sdk | CODE_INPUT_UNSUPPORTED | validation | no / no / no | Correct the SDK code input unsupported input or policy identified by CODE_INPUT_UNSUPPORTED, then resubmit the operation. |
| sdk | CODE_INVOCATION_CANCELLED | cancelled | no / no / no | Treat the request as cancelled; start a new one only when the caller intends to. |
| sdk | CODE_MANIFEST_DIGEST_MISMATCH | conflict | no / no / no | Reconcile the current state or identity before repeating the operation. |
| sdk | CODE_REGISTRATION_CONFLICT | conflict | no / no / no | Reconcile the current state or identity before repeating the operation. |
| sdk | CODE_TASK_INVALID | validation | no / yes / no | Correct the SDK code task input or policy identified by CODE_TASK_INVALID, then resubmit the operation. |
| sdk | CODE_WORKFLOW_NOT_REGISTERED | unavailable | no / no / no | Restore or enable the SDK code workflow not registered dependency identified by CODE_WORKFLOW_NOT_REGISTERED, then retry when it is available. |
| sdk | CONTENT_TYPE_INVALID | validation | no / yes / no | Correct the SDK content type input or policy identified by CONTENT_TYPE_INVALID, then resubmit the operation. |
| sdk | CONTEXT_NIL | validation | no / yes / no | Correct the SDK context nil input or policy identified by CONTEXT_NIL, then resubmit the operation. |
| sdk | CONTRACT_INCOMPATIBLE | conflict | no / yes / no | Read the typed negotiation reason and align the received contract digest, error catalog version, or product minor version with the expected value before reconnecting. |
| sdk | DEADLINE_EXPIRED | timeout | yes / no / no | Review the deadline and operation duration; retry only when operation idempotency permits it. |
| sdk | DOCUMENT_JSON_ENCODE_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK document json encode failure identified by DOCUMENT_JSON_ENCODE_FAILED before retrying. |
| sdk | DOCUMENT_JSON_INVALID | validation | no / yes / no | Correct the SDK document json input or policy identified by DOCUMENT_JSON_INVALID, then resubmit the operation. |
| sdk | DOCUMENT_NOT_JSON | validation | no / yes / no | Correct the SDK document not json input or policy identified by DOCUMENT_NOT_JSON, then resubmit the operation. |
| sdk | DOCUMENT_REQUIRED | validation | no / yes / no | Correct the SDK document input or policy identified by DOCUMENT_REQUIRED, then resubmit the operation. |
| sdk | DOCUMENT_YAML_ENCODE_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK document yaml encode failure identified by DOCUMENT_YAML_ENCODE_FAILED before retrying. |
| sdk | DOCUMENT_YAML_INVALID | validation | no / yes / no | Correct the SDK document yaml input or policy identified by DOCUMENT_YAML_INVALID, then resubmit the operation. |
| sdk | DURABLE_CODE_COMMANDS_UNAVAILABLE | unavailable | no / no / no | Restore or enable the SDK durable code commands dependency identified by DURABLE_CODE_COMMANDS_UNAVAILABLE, then retry when it is available. |
| sdk | EMBEDDED_SHUTDOWN_TIMEOUT | timeout | yes / yes / no | Review the deadline and operation duration; retry only when operation idempotency permits it. |
| sdk | EMBEDDED_STARTUP_FAILED | unavailable | yes / yes / no | Restore or enable the SDK embedded startup dependency identified by EMBEDDED_STARTUP_FAILED, then retry when it is available. |
| sdk | ENGINE_INVALID_RESPONSE | internal | yes / no / no | Use the correlation identifier to inspect diagnostics and contact the runtime owner if needed. |
| sdk | EVENT_STREAM_FAILED | unavailable | yes / no / no | Restore or enable the SDK event stream dependency identified by EVENT_STREAM_FAILED, then retry when it is available. |
| sdk | EXECUTION_CLOSED | conflict | no / yes / no | Reconcile the current state or identity before repeating the operation. |
| sdk | EXECUTION_CONFLICT | conflict | yes / no / no | Inspect current state and reconcile the conflicting operation before retrying. |
| sdk | EXECUTION_CONTROL_FAILED | conflict | yes / no / no | Inspect current state and reconcile the conflicting operation before retrying. |
| sdk | EXECUTION_FAILED | internal | no / no / no | Inspect correlated diagnostics for the SDK execution failure identified by EXECUTION_FAILED before retrying. |
| sdk | EXECUTION_ID_MISSING | internal | no / yes / no | Inspect correlated diagnostics for the SDK execution id failure identified by EXECUTION_ID_MISSING before retrying. |
| sdk | EXECUTION_NOT_FOUND | unavailable | no / no / no | Restore or enable the SDK execution dependency identified by EXECUTION_NOT_FOUND, then retry when it is available. |
| sdk | EXECUTION_RESULT_CONSUMED | conflict | no / yes / no | Reconcile the current state or identity before repeating the operation. |
| sdk | EXECUTION_RESULT_DECODE_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK execution result decode failure identified by EXECUTION_RESULT_DECODE_FAILED before retrying. |
| sdk | EXECUTION_RESULT_MISSING | internal | no / yes / no | Inspect correlated diagnostics for the SDK execution result failure identified by EXECUTION_RESULT_MISSING before retrying. |
| sdk | EXECUTION_RESULT_UNAVAILABLE | unavailable | no / no / no | Restore or enable the SDK execution result dependency identified by EXECUTION_RESULT_UNAVAILABLE, then retry when it is available. |
| sdk | EXECUTION_START_FAILED | internal | yes / no / no | Use the correlation identifier to inspect diagnostics and contact the runtime owner if needed. |
| sdk | EXPRESSION_REQUIRED | validation | no / yes / no | Correct the SDK expression input or policy identified by EXPRESSION_REQUIRED, then resubmit the operation. |
| sdk | EXTENSION_UNAVAILABLE | unavailable | no / no / no | Restore or enable the SDK extension dependency identified by EXTENSION_UNAVAILABLE, then retry when it is available. |
| sdk | FASTAPI_EXTRA_MISSING | unavailable | no / yes / no | Restore or enable the SDK fastapi extra dependency identified by FASTAPI_EXTRA_MISSING, then retry when it is available. |
| sdk | FEATURE_DECISION_CONFLICT | conflict | no / yes / no | Inspect current state and reconcile the conflicting operation before retrying. |
| sdk | FEATURE_DECISION_INCOMPATIBLE | validation | no / yes / no | Review and correct the workflow or operation input using the structured details. |
| sdk | FEATURE_DECISION_INVALID | validation | no / yes / no | Review and correct the workflow or operation input using the structured details. |
| sdk | FEATURE_DECISION_SNAPSHOT_INVALID | validation | no / yes / no | Correct the SDK feature decision snapshot input or policy identified by FEATURE_DECISION_SNAPSHOT_INVALID, then resubmit the operation. |
| sdk | INTERNAL | internal | no / yes / no | Use the correlation identifier to inspect diagnostics and contact the runtime owner if needed. |
| sdk | INVALID_OPERATOR | validation | no / yes / no | Review and correct the workflow or operation input using the structured details. |
| sdk | INVALID_WORKFLOW | validation | no / yes / no | Review and correct the workflow or operation input using the structured details. |
| sdk | JOB_DELIVERY_INVALID | validation | no / no / no | Correct the SDK job delivery input or policy identified by JOB_DELIVERY_INVALID, then resubmit the operation. |
| sdk | JOB_DELIVERY_NOT_FOUND | unavailable | no / yes / no | Restore or enable the SDK job delivery dependency identified by JOB_DELIVERY_NOT_FOUND, then retry when it is available. |
| sdk | NOT_FOUND | unavailable | no / yes / no | Restore or enable the SDK not found dependency identified by NOT_FOUND, then retry when it is available. |
| sdk | OPERATOR_NOT_CONFIGURED | unavailable | no / no / no | Restore or enable the SDK operator not configured dependency identified by OPERATOR_NOT_CONFIGURED, then retry when it is available. |
| sdk | OPERATOR_REGISTRATION_UNAVAILABLE | unavailable | no / no / no | Restore or enable the SDK operator registration dependency identified by OPERATOR_REGISTRATION_UNAVAILABLE, then retry when it is available. |
| sdk | OPERATOR_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the SDK operator dependency identified by OPERATOR_UNAVAILABLE, then retry when it is available. |
| sdk | PENDING_GATE_NOT_ADMISSIBLE | conflict | yes / no / no | Inspect current state and reconcile the conflicting operation before retrying. |
| sdk | PORT_ADAPTER_INVALID | validation | no / yes / no | Correct the SDK port adapter input or policy identified by PORT_ADAPTER_INVALID, then resubmit the operation. |
| sdk | PORT_ARGUMENTS_INVALID | validation | no / no / no | Correct the SDK port arguments input or policy identified by PORT_ARGUMENTS_INVALID, then resubmit the operation. |
| sdk | PORT_BRIDGE_INVALID_REPLY | internal | no / yes / no | Inspect correlated diagnostics for the SDK port bridge invalid reply failure identified by PORT_BRIDGE_INVALID_REPLY before retrying. |
| sdk | PORT_BRIDGE_UNAVAILABLE | unavailable | yes / no / no | Restore or enable the SDK port bridge dependency identified by PORT_BRIDGE_UNAVAILABLE, then retry when it is available. |
| sdk | PORT_NOT_CONFIGURED | unavailable | no / yes / no | Restore or enable the SDK port not configured dependency identified by PORT_NOT_CONFIGURED, then retry when it is available. |
| sdk | PORT_OPERATION_NOT_FOUND | unavailable | no / no / no | Restore or enable the SDK port operation dependency identified by PORT_OPERATION_NOT_FOUND, then retry when it is available. |
| sdk | PORT_STREAM_INVALID | internal | no / yes / no | Inspect correlated diagnostics for the SDK port stream failure identified by PORT_STREAM_INVALID before retrying. |
| sdk | PORT_STREAM_NOT_SUPPORTED | unavailable | no / yes / no | Restore or enable the SDK port stream not supported dependency identified by PORT_STREAM_NOT_SUPPORTED, then retry when it is available. |
| sdk | QUERY_RATE_LIMITED | retry | yes / no / no | Retry the visibility query after its per-principal quota window refills. |
| sdk | REGISTRATION_UNSUPPORTED | validation | no / yes / no | Correct the SDK registration unsupported input or policy identified by REGISTRATION_UNSUPPORTED, then resubmit the operation. |
| sdk | REMOTE_ENDPOINT_MISSING | validation | no / yes / no | Correct the SDK remote endpoint input or policy identified by REMOTE_ENDPOINT_MISSING, then resubmit the operation. |
| sdk | REQUEST_BUILD_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK request build failure identified by REQUEST_BUILD_FAILED before retrying. |
| sdk | REQUEST_ENCODE_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK request encode failure identified by REQUEST_ENCODE_FAILED before retrying. |
| sdk | RESPONSE_DECODE_FAILED | internal | no / yes / no | Inspect correlated diagnostics for the SDK response decode failure identified by RESPONSE_DECODE_FAILED before retrying. |
| sdk | RESPONSE_TOO_LARGE | validation | no / yes / no | Correct the SDK response input or policy identified by RESPONSE_TOO_LARGE, then resubmit the operation. |
| sdk | RETRY_EXPIRED | retry | no / yes / no | Inspect the workflow retry policy and final attempt details before changing policy or input. |
| sdk | RETRY_NON_RETRYABLE | retry | no / yes / no | Inspect the workflow retry policy and final attempt details before changing policy or input. |
| sdk | RETRY_POLICY_INVALID | validation | no / yes / no | Correct the SDK retry policy input or policy identified by RETRY_POLICY_INVALID, then resubmit the operation. |
| sdk | PERSISTED_STATE_CORRUPTED | internal | no / yes / no | Stop automatic recovery and restore the execution from a verified source. |
| sdk | RESOURCE_LIMIT_EXCEEDED | validation | no / yes / no | Reduce the operation's resource use or adjust the supported limit before retrying. |
| sdk | RUNTIME_CLOSED | unavailable | no / yes / no | Restore or enable the SDK runtime closed dependency identified by RUNTIME_CLOSED, then retry when it is available. |
| sdk | RUNTIME_NOT_READY | unavailable | yes / no / no | Restore or enable the SDK runtime not ready dependency identified by RUNTIME_NOT_READY, then retry when it is available. |
| sdk | SLEEP_INVALID | validation | no / yes / no | Correct the SDK sleep input or policy identified by SLEEP_INVALID, then resubmit the operation. |
| sdk | STATE_KEY_REQUIRED | validation | no / yes / no | Correct the SDK state key input or policy identified by STATE_KEY_REQUIRED, then resubmit the operation. |
| sdk | TARGET_REQUIRED | validation | no / yes / no | Correct the SDK target input or policy identified by TARGET_REQUIRED, then resubmit the operation. |
| sdk | TOKEN_EMPTY | validation | no / yes / no | Correct the SDK token empty input or policy identified by TOKEN_EMPTY, then resubmit the operation. |
| sdk | TRANSPORT_ERROR | unavailable | no / no / no | Restore or enable the SDK transport error dependency identified by TRANSPORT_ERROR, then retry when it is available. |
| sdk | TRANSPORT_UNAVAILABLE | unavailable | no / no / no | Restore or enable the SDK transport dependency identified by TRANSPORT_UNAVAILABLE, then retry when it is available. |
| sdk | UNAUTHENTICATED | validation | no / yes / no | Correct the SDK unauthenticated input or policy identified by UNAUTHENTICATED, then resubmit the operation. |
| sdk | VALIDATION_UNSUPPORTED | validation | no / yes / no | Correct the SDK validation unsupported input or policy identified by VALIDATION_UNSUPPORTED, then resubmit the operation. |
| sdk | WATCH_UNSUPPORTED | unavailable | no / no / no | Restore or enable the SDK watch unsupported dependency identified by WATCH_UNSUPPORTED, then retry when it is available. |
| sdk | WORKFLOW_ID_MISMATCH | validation | no / yes / no | Compare documents for the same workflow ID or correct the workflow identity before retrying. |
| sdk | WORKFLOW_NOT_FOUND | unavailable | no / yes / no | Restore or enable the SDK workflow dependency identified by WORKFLOW_NOT_FOUND, then retry when it is available. |
| sdk | WORKFLOW_REF_INVALID | validation | no / yes / no | Correct the SDK workflow ref input or policy identified by WORKFLOW_REF_INVALID, then resubmit the operation. |
| sdk | WORKFLOW_REGISTRATION_FAILED | validation | no / yes / no | Review and correct the workflow or operation input using the structured details. |
| sdk | WORKFLOW_REQUIRED | validation | no / yes / no | Correct the SDK workflow input or policy identified by WORKFLOW_REQUIRED, then resubmit the operation. |
| sdk | WORKFLOW_VALIDATION_FAILED | validation | no / no / no | Review and correct the workflow or operation input using the structured details. |
| engine | MIGRATION_COMMAND_CONFLICT | conflict | no / yes / no | Use the original migration input or submit the changed migration with a new command ID. |
| engine | MIGRATION_FENCE_STALE | conflict | yes / no / no | Read the current execution state and migration plan, then retry with a fresh plan and command ID. |
| engine | MIGRATION_UNSUPPORTED | unavailable | no / yes / no | Use an adapter that advertises atomic migration apply support. |
| engine | ARCHIVE_AUDIT_UNAVAILABLE | unavailable | yes / no / no | Restore the archive audit store and retry with the same command ID. |
| engine | ARCHIVE_COMMAND_CONFLICT | conflict | no / yes / no | Use a new command ID for the changed archive request. |
| engine | ARCHIVE_CORRUPT | internal | no / yes / no | Restore the archived object from a verified copy before retrying the read or restore. |
| engine | ARCHIVE_CURSOR_INVALID | validation | no / yes / no | Restart the archive query without a cursor and use the returned cursor for subsequent pages. |
| engine | ARCHIVE_INCOMPATIBLE | validation | no / yes / no | Use a compatible engine version or an explicit migration path for this archive format. |
| engine | ARCHIVE_INVALID_REQUEST | validation | no / yes / no | Correct the archive request fields and retry with a command ID that matches the intended operation. |
| engine | ARCHIVE_NOT_FOUND | unavailable | no / yes / no | Verify the archive identifier and scope before retrying. |
| engine | ARCHIVE_PERMISSION_DENIED | validation | no / yes / no | Use a principal with the required archive permission for the selected scope. |
| engine | ARCHIVE_QUOTA_EXCEEDED | retry | yes / no / no | Reduce the query page size or read a smaller archived history. |
| engine | ARCHIVE_UNAVAILABLE | unavailable | yes / no / no | Restore the required archive provider and retry the operation. |
| engine | PURGE_BLOCKED | conflict | yes / no / no | Resolve the reported purge blockers and retry with the same command ID. |
| sdk | EXTERNAL_AUTH_FAILED | validation | no / yes / no | Restore the authorized daemon, cluster, or host binding before retrying. |
| sdk | EXTERNAL_CANCELLED | cancelled | no / yes / no | Start a new invocation only when the caller intends to run the external operation again. |
| sdk | EXTERNAL_CAPABILITY_UNAVAILABLE | unavailable | no / yes / no | Restore or enable the required Host capability before retrying. |
| sdk | EXTERNAL_HOST_KEY_MISMATCH | validation | no / yes / no | Verify the configured host fingerprint through a trusted channel before retrying. |
| sdk | EXTERNAL_LIMIT_EXCEEDED | retry | yes / no / no | Retry with the same invocation identity after reserved capacity becomes available. |
| sdk | EXTERNAL_OUTCOME_UNCERTAIN | retry | yes / no / yes | Reconcile the remote resource using the supplied identity before deciding whether to retry. |
| sdk | EXTERNAL_POLICY_DENIED | validation | no / yes / no | Review the allowed target, filesystem boundary, and egress policy before retrying. |
| sdk | EXTERNAL_REMOTE_FAILED | internal | no / yes / no | Inspect the remote operation status and correct its execution configuration before retrying. |
| sdk | EXTERNAL_RESERVATION_UNAVAILABLE | unavailable | yes / no / no | Restore the configured flow-control store and retry with the same invocation identity. |
| sdk | EXTERNAL_SPAWN_FAILED | unavailable | yes / no / no | Inspect the configured executable or remote service availability before retrying with the same invocation identity. |
| sdk | EXTERNAL_TIMEOUT | timeout | yes / no / no | Review the configured deadline and reconcile the remote resource before retrying with the same invocation identity. |
| sdk | DATA_TIMEOUT | timeout | yes / no / no | Review the configured deadline and retry only when the operation declaration permits it. |
| sdk | DATA_CANCELLED | cancelled | no / yes / no | Treat the operation as cancelled; start a new invocation only when the caller intends to. |
| sdk | DATA_CONFLICT | conflict | no / yes / no | Read the current data state and reconcile its identity before repeating the operation. |
| sdk | DATA_LIMIT_EXCEEDED | validation | no / yes / no | Reduce the requested data volume or raise the configured ceiling before retrying. |
| sdk | DATA_CREDENTIAL | validation | no / yes / no | Verify the Host secret handle and provider access policy without exposing credential values. |
| sdk | DATA_TRANSIENT | retry | yes / no / no | Retry only when the operation declaration permits it and preserve the invocation identity. |
| sdk | DATA_UNSUPPORTED | validation | no / yes / no | Choose a declared provider operation and supply the required invocation identity. |
| sdk | DATA_INTERNAL | internal | no / yes / no | Inspect correlated provider diagnostics without logging queries, credentials, or result data. |
| sdk | FLEKTOR.MESSAGING.CLAIM_CHECK_UPLOAD | unavailable | yes / no / no | Check object store availability and request limits, then retry with the same effect identity. |
| sdk | FLEKTOR.MESSAGING.CLAIM_CHECK_PUBLISH_AFTER_UPLOAD | conflict | no / yes / no | Reconcile the message by its effect key before retrying; let bucket lifecycle policy remove unreferenced objects. |
| sdk | FLEKTOR.MESSAGING.CLAIM_CHECK_UNRESOLVED | unavailable | yes / no / no | Verify object retention and access, then allow the broker redelivery or dead-letter policy to proceed. |
| sdk | FLEKTOR.MESSAGING.CLAIM_CHECK_DIGEST | validation | no / yes / no | Restore the referenced object from its authoritative source and publish a verified message reference. |
| sdk | FLEKTOR.MESSAGING.CLAIM_CHECK_TOO_LARGE | validation | no / yes / no | Raise the resolution byte limit within supported bounds or publish an object that fits the consumer binding. |
| sdk | MESSAGING_AUTH_FAILED | validation | no / yes / no | Check the configured secret handles and broker authentication policy without exposing credential values. |
| sdk | MESSAGING_AUTHORIZATION_DENIED | validation | no / yes / no | Grant the configured principal publish and metadata access for the selected topic. |
| sdk | MESSAGING_BACKPRESSURE | retry | yes / no / no | Wait for in-flight publishes to complete, then retry with the same effect identity. |
| sdk | MESSAGING_CANCELLED | cancelled | no / yes / no | Retry only if the workflow cancellation policy permits it and preserve the effect identity. |
| sdk | MESSAGING_CONFIG_INVALID | validation | no / yes / no | Correct the Kafka binding fields and limits before admitting the workflow. |
| sdk | MESSAGING_DESTINATION_NOT_FOUND | unavailable | no / yes / no | Create the topic through the cluster administrative process and verify its name. |
| sdk | MESSAGING_INVALID_REQUEST | validation | no / yes / no | Correct the request fields, topic, headers, effect key, or payload reference. |
| sdk | MESSAGING_OUTCOME_UNCERTAIN | conflict | no / yes / no | Reconcile downstream records by effect key before retrying because Kafka does not provide lookup by that key. |
| sdk | MESSAGING_PAYLOAD_INTEGRITY | validation | no / yes / no | Restore the artifact from its authoritative source and retry with a verified reference. |
| sdk | MESSAGING_PAYLOAD_TOO_LARGE | validation | no / yes / no | Reduce the payload size or raise the binding limit within the supported maximum. |
| sdk | MESSAGING_TIMEOUT | timeout | yes / no / no | Check broker health and retry only with the same effect identity when the result is known not to have been accepted. |
| sdk | NATIVE_BRIDGE_UNSUPPORTED_PLATFORM | validation | no / yes / no | Use Linux with glibc 2.28 or newer or macOS 15.0 or newer before starting a local Host. |
| sdk | NATIVE_BRIDGE_LIBRARY_MISSING | unavailable | yes / yes / no | Run `npx flektor runtime prepare` for the current target, or provide a verified asset directory before starting a local Host. |
