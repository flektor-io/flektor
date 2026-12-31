use super::{FlektorRuntime, FlektorRuntimeReadHandle};
use crate::contracts::ports::{ExecutionStore, QueueControlAction, QueueControlRequest};
use crate::core_runtime::execution::Orchestrator;
use crate::core_runtime::internal::{
    ControlScope, ExecutionControlRequest, PendingAdmissionState, PendingExecutionStatus,
    RemoteControlAction,
};
use crate::core_runtime::queues::VQueueId;
use crate::core_runtime::restart::{JournalSequence, RestartRequest};
use crate::domain::context::{ControlReceiptContext, ExecutionContext, ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::state::{ExecutionView, HumanTaskCompletion, STATE_CLAIMS};
use flektor_contracts::domain::context::ProductScope;
use serde_json::Value;

/// Borrows the execution services shared by the writable and read-only product facades.
pub(super) struct RuntimeProductRead<'a> {
    worker: Option<&'a Orchestrator>,
    store: Option<&'a dyn ExecutionStore>,
}

impl RuntimeProductRead<'_> {
    pub(super) async fn load_execution(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let context = NodeContext::new().with_execution(
            execution,
            invocation_id,
            &ExecutionContext::default(),
        );
        if let Some(worker) = self.worker {
            return worker.load(&context, execution).await;
        }
        let Some(store) = self.store else {
            return Ok(None);
        };
        store.load(&context, execution).await
    }

    pub(super) async fn list_executions(
        &self,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        let context = NodeContext::new();
        let Some(store) = self.store else {
            return Ok(Vec::new());
        };
        store
            .list_executions(&context, workflow_id, statuses, limit)
            .await
    }

    pub(super) async fn pending_execution_status(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
    ) -> Result<PendingExecutionStatus, CoreError> {
        scope.validate()?;
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let store = self.store.ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "ExecutionStore".into(),
        })?;
        let view = store
            .load(&context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if view.metadata.namespace != scope.namespace
            || view.metadata.environment != scope.environment
        {
            return Err(CoreError::ScopeNotFound);
        }
        let gate = store.pending_gate(&context, execution).await?;
        let admission = if gate.as_ref().is_some_and(|gate| gate.is_held()) {
            PendingAdmissionState::Held
        } else if view.status.is_terminal() {
            PendingAdmissionState::Terminal
        } else if view
            .state
            .get(STATE_CLAIMS)
            .and_then(Value::as_object)
            .is_some_and(|claims| !claims.is_empty())
        {
            PendingAdmissionState::Running
        } else {
            PendingAdmissionState::Pending
        };
        Ok(PendingExecutionStatus {
            execution: execution.clone(),
            revision: view.revision,
            gate,
            admission,
            blocked_reason: matches!(admission, PendingAdmissionState::Held)
                .then_some("pending_gate".into()),
            queue: Some(
                VQueueId::for_execution(execution, &scope.namespace, &scope.environment)
                    .to_string(),
            ),
        })
    }
}

/// Borrows the durable worker used by both product facades for control dispatch.
pub(super) struct RuntimeProductControl<'a> {
    worker: Option<&'a Orchestrator>,
}

impl RuntimeProductControl<'_> {
    pub(super) async fn control_execution(
        &self,
        request: ExecutionControlRequest,
        receipt: Option<ControlReceiptContext>,
    ) -> Result<ExecutionView, CoreError> {
        self.dispatch_control_execution(request, receipt, false)
            .await
    }

    pub(super) async fn control_execution_with_expected_revision(
        &self,
        request: ExecutionControlRequest,
    ) -> Result<ExecutionView, CoreError> {
        self.dispatch_control_execution(request, None, true).await
    }

    async fn dispatch_control_execution(
        &self,
        request: ExecutionControlRequest,
        receipt: Option<ControlReceiptContext>,
        verify_expected_revision: bool,
    ) -> Result<ExecutionView, CoreError> {
        request.validate()?;
        let execution = request.execution.clone();
        let mut metadata = ExecutionContext {
            namespace: request.scope.namespace.clone(),
            environment: request.scope.environment.clone(),
            ..ExecutionContext::default()
        };
        // The human task store is keyed by all three parts of the product scope. Other actions keep
        // the default one, which the cancellation of workflow-call children depends on.
        if matches!(
            &request.action,
            RemoteControlAction::CompleteHumanTask { .. }
                | RemoteControlAction::RejectHumanTask { .. }
                | RemoteControlAction::CancelHumanTask { .. }
        ) {
            metadata.scope = ProductScope::new(
                request.scope.organization.clone(),
                request.scope.namespace.clone(),
                request.scope.environment.clone(),
            )?;
        }
        let mut context = NodeContext::new().with_execution(&execution, "", &metadata);
        if let Some(receipt) = receipt {
            context = context.with_control_receipt(receipt);
        }
        let worker = self.worker.ok_or_else(|| CoreError::AdapterNotConfigured {
            adapter: "durable runtime worker".into(),
        })?;
        if verify_expected_revision {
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
                        // An empty object is valid input for a form without required fields.
                        input: Value::Object(input),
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

impl FlektorRuntime {
    pub(super) fn product_read(&self) -> RuntimeProductRead<'_> {
        RuntimeProductRead {
            worker: self.worker.as_deref(),
            store: self.host.store().map(|store| store.as_ref()),
        }
    }

    pub(super) fn product_control(&self) -> RuntimeProductControl<'_> {
        RuntimeProductControl {
            worker: self.worker.as_deref(),
        }
    }
}

impl FlektorRuntimeReadHandle {
    pub(super) fn product_read(&self) -> RuntimeProductRead<'_> {
        RuntimeProductRead {
            worker: self.worker.as_deref(),
            store: self.store.as_deref(),
        }
    }

    pub(super) fn product_control(&self) -> RuntimeProductControl<'_> {
        RuntimeProductControl {
            worker: self.worker.as_deref(),
        }
    }
}
