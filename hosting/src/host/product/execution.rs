//! Workflow execution starts, durable reads, and pending-gate operations.

use crate::contracts::ports::{
    OpenWait, PendingGateHoldRequest, PendingGateReceipt, PendingGateReleaseRequest,
};
use crate::core_runtime::internal::{
    ControlScope, PendingAdmissionState, PendingExecutionStatus, StartOptions,
};
use crate::core_runtime::queues::VQueueId;
use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext, ProductScope, RunId};
use crate::domain::error::{CoreError, ErrorPhase, StructuredError};
use crate::domain::state::{ExecutionView, PendingGateScope, STATE_CLAIMS};
use crate::domain::utils::Version;
use crate::domain::workflow::{DocumentHash, WorkflowRegistryPort};
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::product::registry::registration_from_loaded_definition;
use crate::engine_core::host::product::{
    ExecutionHandle, FlektorRuntime, lookup_workflow_definition,
};
use serde_json::Value;

impl FlektorRuntime {
    /// Prepares a process-local execution handle for a registered workflow.
    pub fn start(&self, workflow_id: &str, input: Value) -> Result<ExecutionHandle, CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Started {
            return Err(CoreError::Message {
                message: "runtime must be serving before starting an execution".into(),
            });
        }
        let document = lookup_workflow_definition(
            &self.workflow_registry_ledger,
            &self.workflows,
            &self.versioned_workflows,
            &ProductScope::default(),
            workflow_id,
            None,
        )?
        .ok_or_else(|| CoreError::Message {
            message: format!("workflow \"{workflow_id}\" is not registered"),
        })?;
        let digest =
            DocumentHash::definition_hash(&document).map_err(|_error| CoreError::Message {
                message: format!("workflow digest failed: {error}", error = "<redacted>"),
            })?;
        Ok(ExecutionHandle {
            workflow_id: workflow_id.into(),
            workflow_digest: digest,
            input,
            execution: None,
        })
    }

    /// Starts a durable workflow using the default start options.
    pub async fn start_durable(
        &self,
        workflow_id: &str,
        event: Value,
        context: Value,
    ) -> Result<ExecutionHandle, CoreError> {
        self.start_durable_with_options(workflow_id, event, context, StartOptions::default())
            .await
    }

    /// Starts a durable workflow with caller-selected execution options.
    pub async fn start_durable_with_options(
        &self,
        workflow_id: &str,
        event: Value,
        context: Value,
        start_options: StartOptions,
    ) -> Result<ExecutionHandle, CoreError> {
        self.start_durable_versioned_with_options(workflow_id, None, event, context, start_options)
            .await
    }

    /// Starts a durable workflow at an optional version with caller-selected options.
    pub async fn start_durable_versioned_with_options(
        &self,
        workflow_id: &str,
        workflow_version: Option<&str>,
        event: Value,
        context: Value,
        mut start_options: StartOptions,
    ) -> Result<ExecutionHandle, CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Started {
            return Err(CoreError::Message {
                message: "runtime must be serving before starting an execution".into(),
            });
        }
        self.ensure_internal_queue_healthy().await?;
        let requested_version = workflow_version
            .unwrap_or("1.0.0")
            .parse::<Version>()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        start_options.metadata.workflow_id = workflow_id.into();
        start_options.metadata.version = requested_version.to_string();
        let registry_key = (
            start_options.metadata.scope.clone(),
            workflow_id.to_owned(),
            requested_version.to_string(),
        );
        let mut registration = if let Some(registry) = &self.workflow_registry {
            registry
                .lookup(
                    &start_options.metadata.scope,
                    workflow_id,
                    &requested_version,
                )
                .await
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?
        } else {
            None
        };
        if registration.is_none()
            && self
                .load_workflow_definition(
                    &start_options.metadata.scope,
                    workflow_id,
                    requested_version,
                    start_options.timeout_ms,
                    start_options.metadata.deadline_at,
                )
                .await?
                .is_some()
            && let Some(registry) = &self.workflow_registry
        {
            registration = registry
                .lookup(
                    &start_options.metadata.scope,
                    workflow_id,
                    &requested_version,
                )
                .await
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        if let Some(registration) = registration {
            self.install_registration(&registration)?;
            let event = event
                .as_object()
                .cloned()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "workflow event must be a JSON object".into(),
                })?;
            let workflow_context =
                context
                    .as_object()
                    .cloned()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "workflow context must be a JSON object".into(),
                    })?;
            let worker = self
                .worker
                .as_ref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "durable runtime worker".into(),
                })?;
            let config_snapshot = self.runtime_config.snapshot().await;
            let start_options = StartOptions {
                runtime_config_revision: Some(config_snapshot.revision),
                runtime_config_fingerprint: Some(config_snapshot.fingerprint),
                ..start_options
            };
            let requested_run_id = start_options
                .execution
                .as_ref()
                .map(|execution| execution.run_id.clone());
            let idempotency_key = start_options
                .idempotency
                .key()
                .map(|key| key.as_str().to_owned());
            let workflow_digest = registration.artifact.digest.to_string();
            let tracked = self
                .workflow_registry_ledger
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "workflow registry ledger is poisoned".into(),
                })?
                .start(&registry_key, idempotency_key.as_deref());
            let execution_id = match worker
                .start_registered_with_kernel_options(
                    &NodeContext::default(),
                    registration,
                    event.clone(),
                    workflow_context,
                    start_options,
                )
                .await
            {
                Ok(execution_id) => execution_id,
                Err(error) => {
                    if tracked && let Ok(mut ledger) = self.workflow_registry_ledger.lock() {
                        ledger.finish(&registry_key, idempotency_key.as_deref());
                    }
                    return Err(error);
                }
            };
            return Ok(ExecutionHandle {
                workflow_id: workflow_id.into(),
                workflow_digest,
                input: Value::Object(event),
                execution: Some(ExecutionRef::new(
                    execution_id,
                    requested_run_id
                        .as_ref()
                        .map(RunId::as_str)
                        .unwrap_or("run-0"),
                )?),
            });
        }
        let definition = lookup_workflow_definition(
            &self.workflow_registry_ledger,
            &self.workflows,
            &self.versioned_workflows,
            &start_options.metadata.scope,
            workflow_id,
            workflow_version,
        )?
        .ok_or_else(|| CoreError::Message {
            message: format!("workflow \"{workflow_id}@{requested_version}\" is not registered"),
        })?;
        let event = event
            .as_object()
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "workflow event must be a JSON object".into(),
            })?;
        let context = context
            .as_object()
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "workflow context must be a JSON object".into(),
            })?;
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        let registration = registration_from_loaded_definition(
            &start_options.metadata.scope,
            workflow_id,
            requested_version,
            definition.clone(),
        );
        let node_context = NodeContext::default();
        let input = Value::Object(event.clone());
        let config_snapshot = self.runtime_config.snapshot().await;
        let start_options = StartOptions {
            runtime_config_revision: Some(config_snapshot.revision),
            runtime_config_fingerprint: Some(config_snapshot.fingerprint),
            ..start_options
        };
        let requested_run_id = start_options
            .execution
            .as_ref()
            .map(|execution| execution.run_id.clone());
        let idempotency_key = start_options
            .idempotency
            .key()
            .map(|key| key.as_str().to_owned());
        let tracked = self
            .workflow_registry_ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?
            .start(&registry_key, idempotency_key.as_deref());
        let execution_id = match worker
            .start_registered_with_kernel_options(
                &node_context,
                registration,
                event,
                context,
                start_options,
            )
            .await
        {
            Ok(execution_id) => execution_id,
            Err(error) => {
                if tracked && let Ok(mut ledger) = self.workflow_registry_ledger.lock() {
                    ledger.finish(&registry_key, idempotency_key.as_deref());
                }
                return Err(error);
            }
        };
        let execution = ExecutionRef::new(
            execution_id,
            requested_run_id
                .as_ref()
                .map(RunId::as_str)
                .unwrap_or("run-0"),
        )?;
        Ok(ExecutionHandle {
            workflow_id: workflow_id.into(),
            workflow_digest: DocumentHash::definition_hash(&definition).map_err(|_error| {
                CoreError::Message {
                    message: format!("workflow digest failed: {error}", error = "<redacted>"),
                }
            })?,
            input,
            execution: Some(execution),
        })
    }

    async fn ensure_internal_queue_healthy(&self) -> Result<(), CoreError> {
        let Some(observation) = self.host.ports().queue_observation.as_ref() else {
            return Ok(());
        };
        let health = observation
            .deep_health(&NodeContext::new(), "internal-jobs")
            .await;
        let Ok(health) = health else {
            return Ok(());
        };
        if health.provider != "kafka" || health.ok {
            return Ok(());
        }
        let mut error =
            StructuredError::new("queue.unavailable", "The internal job queue is unavailable")
                .with_origin("flektor.kafka", "broker_unavailable");
        error.phase = Some(ErrorPhase::Dispatch);
        error.retryable = Some(true);
        error.terminal = Some(false);
        Err(CoreError::Structured(Box::new(error)))
    }

    /// Loads the latest durable view for an execution, when storage is configured.
    pub async fn load_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let context =
            NodeContext::new().with_execution(execution, "", &ExecutionContext::default());
        if let Some(worker) = &self.worker {
            return worker.load(&context, execution).await;
        }
        let Some(store) = self.host.store() else {
            return Ok(None);
        };
        store.load(&context, execution).await
    }

    /// Reads pending-gate and admission state for a scoped execution.
    pub async fn pending_execution_status(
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
        let store = self
            .host
            .store()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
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

    /// Holds a pending execution gate using revision and idempotency checks.
    pub async fn hold_pending_gate(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
        gate_id: String,
        reason: String,
        expected_revision: u64,
        idempotency_key: String,
    ) -> Result<PendingGateReceipt, CoreError> {
        scope.validate()?;
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let store = self
            .host
            .store()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionStore".into(),
            })?;
        let now = self
            .host
            .clock()
            .map(|clock| clock.now())
            .unwrap_or_else(chrono::Utc::now);
        store
            .hold_pending_gate(
                &context,
                PendingGateHoldRequest {
                    execution: execution.clone(),
                    scope: PendingGateScope::new(&scope.namespace, &scope.environment),
                    gate_id,
                    reason,
                    expected_revision,
                    idempotency_key,
                    now,
                },
            )
            .await
    }

    /// Releases a pending execution gate using revision and idempotency checks.
    pub async fn release_pending_gate(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
        gate_id: String,
        expected_revision: u64,
        idempotency_key: String,
    ) -> Result<PendingGateReceipt, CoreError> {
        scope.validate()?;
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        let store = self
            .host
            .store()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "ExecutionStore".into(),
            })?;
        let now = self
            .host
            .clock()
            .map(|clock| clock.now())
            .unwrap_or_else(chrono::Utc::now);
        store
            .release_pending_gate(
                &context,
                PendingGateReleaseRequest {
                    execution: execution.clone(),
                    scope: PendingGateScope::new(&scope.namespace, &scope.environment),
                    gate_id,
                    expected_revision,
                    idempotency_key,
                    now,
                },
            )
            .await
    }

    /// Lists durable executions matching the optional workflow and status filters.
    pub async fn list_executions(
        &self,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        let context = NodeContext::new();
        let Some(store) = self.host.store() else {
            return Ok(Vec::new());
        };
        store
            .list_executions(&context, workflow_id, statuses, limit)
            .await
    }

    /// Lists open waits currently associated with an execution.
    pub async fn list_open_waits(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<OpenWait>, CoreError> {
        let context = NodeContext::new();
        let Some(store) = self.host.store() else {
            return Ok(Vec::new());
        };
        store.open_waits(&context, execution).await
    }
}

#[cfg(test)]
mod tests {
    use crate::core_runtime::internal::StartOptions;
    use std::sync::Arc;

    use async_trait::async_trait;
    use flektor_contracts::ports::{
        QueueHealth, QueueHealthStatus, QueueObservationPort, QueueObservationSnapshot,
    };
    use serde_json::json;

    use super::FlektorRuntime;
    use crate::{
        domain::{context::NodeContext, error::CoreError},
        engine_core::host::HostBuilder,
    };

    struct UnavailableQueue;

    #[async_trait]
    impl QueueObservationPort for UnavailableQueue {
        async fn observe_queue(
            &self,
            _context: &NodeContext,
            _queue: &str,
        ) -> Result<QueueObservationSnapshot, CoreError> {
            Err(CoreError::Queue {
                reason: "probe unavailable".into(),
            })
        }

        async fn deep_health(
            &self,
            _context: &NodeContext,
            _queue: &str,
        ) -> Result<QueueHealth, CoreError> {
            Ok(QueueHealth {
                provider: "kafka".into(),
                status: QueueHealthStatus::Unavailable,
                ok: false,
                latency_ms: Some(1),
                last_success_at: None,
                reason: "unavailable".into(),
            })
        }
    }

    struct UnknownQueueHealth;

    #[async_trait]
    impl QueueObservationPort for UnknownQueueHealth {
        async fn observe_queue(
            &self,
            _context: &NodeContext,
            _queue: &str,
        ) -> Result<QueueObservationSnapshot, CoreError> {
            Err(CoreError::Queue {
                reason: "probe unavailable".into(),
            })
        }

        async fn deep_health(
            &self,
            _context: &NodeContext,
            _queue: &str,
        ) -> Result<QueueHealth, CoreError> {
            Err(CoreError::Queue {
                reason: "health probe unavailable".into(),
            })
        }
    }

    #[tokio::test]
    async fn durable_start_is_rejected_with_retryable_error_when_queue_is_unhealthy() {
        // Arrange
        let host = HostBuilder::in_memory()
            .queue_observation(Arc::new(UnavailableQueue))
            .build()
            .expect("build Host");
        let mut runtime = FlektorRuntime::from_host(host).expect("build runtime");
        runtime.host.start().expect("start Host");

        // Act
        let result = runtime
            .start_durable_with_options("workflow", json!({}), json!({}), StartOptions::default())
            .await;
        let readiness = runtime.host.readiness().await;

        // Assert
        let CoreError::Structured(error) = result.expect_err("unhealthy queue rejects start")
        else {
            panic!("queue failure should be structured and retryable");
        };
        assert_eq!(error.code, "queue.unavailable");
        assert_eq!(error.retryable, Some(true));
        assert!(!readiness.ready);
        assert!(readiness.diagnostics.iter().any(|diagnostic| {
            diagnostic.selector == "internal-jobs"
                && diagnostic.code.as_str() == "unhealthy_resource"
        }));
    }

    #[tokio::test]
    async fn unclassified_queue_health_error_does_not_block_durable_start() {
        // Arrange
        let host = HostBuilder::in_memory()
            .queue_observation(Arc::new(UnknownQueueHealth))
            .build()
            .expect("build Host");
        let mut runtime = FlektorRuntime::from_host(host).expect("build runtime");
        runtime.host.start().expect("start Host");

        // Act
        let result = runtime
            .start_durable_with_options("workflow", json!({}), json!({}), StartOptions::default())
            .await;

        // Assert
        assert!(!matches!(
            result,
            Err(CoreError::Structured(error)) if error.code == "queue.unavailable"
        ));
    }
}
