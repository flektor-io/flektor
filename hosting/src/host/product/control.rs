use crate::contracts::ports::{Effects, QueueControlAction, QueueControlRequest, TransitionDelta};
use crate::core_runtime::internal::{ExecutionControlRequest, RemoteControlAction};
use crate::core_runtime::restart::{JournalSequence, RestartRequest};
use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::state::{ExecutionView, HumanTaskCompletion};
use crate::domain::utils::Component;
use crate::engine_core::host::product::FlektorRuntime;
use serde_json::Value;

impl FlektorRuntime {
    /// Enables or disables output capture for an execution at its expected revision.
    pub async fn set_capture_outputs(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        expected_revision: i64,
        command_id: &str,
        enabled: bool,
    ) -> Result<ExecutionView, CoreError> {
        scope.validate()?;
        Component::validate(command_id, "command id")?;
        let metadata = ExecutionContext {
            scope: scope.clone(),
            namespace: scope.project_id.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let store = self
            .host
            .store()
            .cloned()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionStore".into(),
            })?;
        let current = store
            .load(&context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if current.metadata.scope != *scope {
            return Err(CoreError::ScopeNotFound);
        }
        if current.revision != expected_revision {
            return Err(CoreError::ExecutionConflict);
        }
        if current.metadata.include_node_outputs == enabled {
            return Ok(current);
        }
        let now = context.authority_now();
        let mut updated = current.clone();
        updated.revision = updated.revision.saturating_add(1);
        updated.metadata.now = Some(now);
        updated.metadata.include_node_outputs = enabled;
        updated.metadata.capture_outputs_since = enabled.then_some(now);
        let delta = TransitionDelta::from_transition(
            &current,
            &updated,
            format!("set-capture:{command_id}"),
            execution.clone(),
            None,
            None,
            None,
        )?;
        let committed = store
            .commit_delta(&context, delta, Effects::default())
            .await?;
        Ok(committed.view)
    }

    /// Applies a validated operational control command to a durable execution.
    pub async fn control_execution(
        &self,
        request: ExecutionControlRequest,
    ) -> Result<ExecutionView, CoreError> {
        request.validate()?;
        let execution = request.execution.clone();
        let metadata = ExecutionContext {
            namespace: request.scope.namespace.clone(),
            environment: request.scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(&execution, "", &metadata);
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        if matches!(&request.action, RemoteControlAction::RepinExecution { .. }) {
            return worker
                .repin_execution(&context, &execution, request.expected_revision)
                .await;
        }
        let current = worker
            .load(&context, &execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if current.revision != request.expected_revision {
            return Err(CoreError::ExecutionConflict);
        }
        let reason = request.reason.clone();
        match request.action {
            RemoteControlAction::Pause => worker.pause(&context, &execution, reason).await,
            RemoteControlAction::Resume => worker.resume(&context, &execution).await,
            RemoteControlAction::Cancel => worker.cancel(&context, &execution, reason).await,
            RemoteControlAction::Terminate => worker.terminate(&context, &execution, reason).await,
            RemoteControlAction::RerunFrom { node } => {
                worker.rerun(&context, &execution, &node).await
            }
            RemoteControlAction::ResumeFromBreakpoint { node, mode } => {
                worker
                    .resume_from_breakpoint(&context, &execution, &node, mode, reason)
                    .await
            }
            RemoteControlAction::ResumeSaga => worker.resume_saga(&context, &execution).await,
            RemoteControlAction::RepinExecution { expected_revision } => {
                worker
                    .repin_execution(&context, &execution, expected_revision)
                    .await
            }
            RemoteControlAction::WakeWait { node, payload } => {
                worker
                    .wake_wait(&context, &execution, &node, WakeReason::Event, payload)
                    .await
            }
            RemoteControlAction::CompleteHumanTask {
                task_id,
                input,
                principal,
                form_fingerprint,
            } => worker
                .complete_human_task(
                    &context,
                    &execution,
                    &task_id,
                    HumanTaskCompletion {
                        input: Value::Object(input),
                        principal,
                        form_fingerprint,
                        request_correlation: Some(request.command_id),
                        reason: None,
                    },
                )
                .await
                .map(|(_, view)| view),
            RemoteControlAction::RejectHumanTask {
                task_id,
                input,
                reason: rejection,
                principal,
            } => worker
                .reject_human_task(
                    &context,
                    &execution,
                    &task_id,
                    HumanTaskCompletion {
                        input: if input.is_empty() {
                            Value::Null
                        } else {
                            Value::Object(input)
                        },
                        principal,
                        form_fingerprint: None,
                        request_correlation: Some(request.command_id),
                        reason: rejection,
                    },
                )
                .await
                .map(|(_, view)| view),
            RemoteControlAction::CancelHumanTask { task_id, reason } => worker
                .cancel_human_task(&context, &execution, &task_id, &reason)
                .await
                .map(|(_, view)| view),
            RemoteControlAction::RestartFromPrefix {
                up_to_sequence,
                target_definition,
                target_version,
                preview_token,
            } => {
                worker
                    .restart_from_prefix(
                        &context,
                        &execution,
                        RestartRequest {
                            up_to_sequence: JournalSequence(up_to_sequence),
                            target_definition: target_definition.map(|document| *document),
                            target_version,
                            preview_token,
                            profile_override: None,
                            reason,
                        },
                    )
                    .await
            }
            RemoteControlAction::RestartAsNew {
                derive,
                target_definition,
                target_version,
            } => {
                let receipt = worker
                    .restart_as_new(
                        &context,
                        &execution,
                        derive,
                        target_definition.map(|document| *document),
                        target_version,
                        reason,
                    )
                    .await?;
                worker
                    .load(&context, &receipt.new_execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)
            }
            RemoteControlAction::ResetToPoint {
                up_to_sequence,
                preview_token,
            } => {
                worker
                    .reset_to_point(&context, &execution, up_to_sequence, preview_token, reason)
                    .await
            }
            RemoteControlAction::Reschedule {
                item_id,
                expected_revision,
                run_at,
                reason,
                actor,
                idempotency_key,
            } => {
                worker
                    .control_queue_item(
                        &context,
                        QueueControlRequest {
                            item_id,
                            expected_revision,
                            reason,
                            actor,
                            idempotency_key,
                            action: QueueControlAction::Reschedule { run_at },
                        },
                    )
                    .await?;
                worker
                    .load(&context, &execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)
            }
            RemoteControlAction::Dequeue {
                item_id,
                expected_revision,
                reason,
                actor,
                idempotency_key,
            } => {
                worker
                    .control_queue_item(
                        &context,
                        QueueControlRequest {
                            item_id,
                            expected_revision,
                            reason,
                            actor,
                            idempotency_key,
                            action: QueueControlAction::Dequeue,
                        },
                    )
                    .await?;
                worker
                    .load(&context, &execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::FlektorRuntime;
    use super::*;
    use crate::core_runtime::internal::{
        BreakpointResumeMode, ControlScope, ExecutionControlRequest, RemoteControlAction,
        RestartAsNewSelector, StartOptions,
    };
    use crate::core_runtime::restart::PreviewToken;
    use crate::domain::context::{ExecutionRef, ProductScope};
    use crate::domain::workflow::WorkflowDocument;
    use crate::engine_core::internal::WorkflowSource;
    use chrono::{Duration as ChronoDuration, Utc};
    use serde_json::json;
    use std::time::Duration;

    #[tokio::test]
    async fn durable_control_dispatches_every_supported_action_for_loaded_executions() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let document = WorkflowDocument::from_json_str(
            r#"{"api_version":"1.0.0","workflow":{"id":"control-test","entry":["start"],"event_schema":{"type":"object"}},"nodes":[{"id":"start","operation":"mapping"}]}"#,
        )
        .expect("workflow document");
        let workflow_id = runtime
            .register_dynamic_versioned(WorkflowSource::Document(document), "1.0.0")
            .expect("workflow registration");
        runtime.serve().expect("serve runtime");

        let scope = ControlScope {
            organization: "test-org".into(),
            namespace: "local".into(),
            environment: "local".into(),
        };
        let actions = vec![
            RemoteControlAction::Pause,
            RemoteControlAction::Resume,
            RemoteControlAction::Cancel,
            RemoteControlAction::Terminate,
            RemoteControlAction::RerunFrom {
                node: "start".into(),
            },
            RemoteControlAction::ResumeFromBreakpoint {
                node: "start".into(),
                mode: BreakpointResumeMode::Prefix,
            },
            RemoteControlAction::ResumeSaga,
            RemoteControlAction::WakeWait {
                node: "start".into(),
                payload: Default::default(),
            },
            RemoteControlAction::CompleteHumanTask {
                task_id: "task".into(),
                input: Default::default(),
                principal: None,
                form_fingerprint: None,
            },
            RemoteControlAction::RejectHumanTask {
                task_id: "task".into(),
                input: Default::default(),
                reason: Some("rejected".into()),
                principal: None,
            },
            RemoteControlAction::CancelHumanTask {
                task_id: "task".into(),
                reason: "cancelled".into(),
            },
            RemoteControlAction::RestartFromPrefix {
                up_to_sequence: 0,
                target_definition: None,
                target_version: None,
                preview_token: None,
            },
            RemoteControlAction::RestartAsNew {
                derive: RestartAsNewSelector::default(),
                target_definition: None,
                target_version: None,
            },
            RemoteControlAction::ResetToPoint {
                up_to_sequence: 0,
                preview_token: PreviewToken {
                    digest: "test-digest".into(),
                    expires_at: Utc::now() + ChronoDuration::minutes(1),
                },
            },
            RemoteControlAction::Reschedule {
                item_id: "item".into(),
                expected_revision: 0,
                run_at: Utc::now(),
                reason: "reschedule".into(),
                actor: "operator".into(),
                idempotency_key: "reschedule".into(),
            },
            RemoteControlAction::Dequeue {
                item_id: "item".into(),
                expected_revision: 0,
                reason: "dequeue".into(),
                actor: "operator".into(),
                idempotency_key: "dequeue".into(),
            },
        ];

        for (index, action) in actions.into_iter().enumerate() {
            let execution =
                ExecutionRef::new(format!("control-{index}"), "run-0").expect("execution identity");
            runtime
                .start_durable_with_options(
                    &workflow_id,
                    json!({}),
                    json!({}),
                    StartOptions {
                        execution: Some(execution.clone()),
                        metadata: ExecutionContext {
                            namespace: scope.namespace.clone(),
                            environment: scope.environment.clone(),
                            scope: ProductScope::default(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                )
                .await
                .expect("start durable execution");
            let current = runtime
                .load_execution(&execution)
                .await
                .expect("load execution")
                .expect("execution exists");

            let result = runtime
                .control_execution(ExecutionControlRequest {
                    scope: scope.clone(),
                    execution,
                    command_id: format!("control-command-{index}"),
                    expected_revision: current.revision,
                    reason: "operator request".into(),
                    action,
                })
                .await;

            assert!(
                !matches!(
                    &result,
                    Err(CoreError::AdapterNotConfigured { adapter })
                        if adapter == "durable runtime worker"
                ),
                "the durable control worker must receive action {index}: {result:?}"
            );
        }

        runtime
            .shutdown(Duration::from_secs(1))
            .await
            .expect("shutdown runtime");
    }
}
