//! Read-only runtime facade and registry views.

use crate::application::plan::{
    Options as PlannerOptions, Planner, WorkflowCompiler, weighted_choices_from_timeline,
};
use crate::application::validate::{ValidatedDocumentCache, WorkflowDocumentValidationExt};
#[cfg(feature = "code")]
use crate::contracts::durable_record::DurableExecution;
#[cfg(feature = "code")]
use crate::contracts::durable_signals::UpdateCompletion;
use crate::contracts::ports::{EngineMembershipState, ExecutionStore, InvocationOutcome};
use crate::core_runtime::execution::Orchestrator;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::core_runtime::internal::WorkerLifecycle;
use crate::core_runtime::internal::{
    ControlScope, EngineClusterMembershipStatus, ExecutionControlRequest, PendingExecutionStatus,
    StartOptions,
};
use crate::domain::context::ControlReceiptContext;
use crate::domain::context::{
    ExecutionContext, ExecutionRef, NodeContext, ProductScope, RunId, WorkerDescriptor,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::{AdmissionSelector, PinnedProtocol};
use crate::domain::state::{ExecutionPins, ExecutionView};
use crate::domain::utils::Version;
#[cfg(feature = "code")]
use crate::domain::workflow::MessageHandlerKind;
use crate::domain::workflow::{
    DocumentHash, MigrationBlocker, NodeStatus, RegistrationDecision, VersionSelector,
    WorkflowDocument, WorkflowProgram, WorkflowRegistration, WorkflowRegistryError,
    WorkflowRegistryPort,
};
#[cfg(feature = "code")]
use crate::engine_api::WorkflowOwnerKey;
use crate::engine_core::host::HostDiagnosticCode;
use crate::engine_core::host::diagnostics::ReadinessDiagnostic;
use crate::engine_core::host::host_state::HostReadiness;
use crate::engine_core::host::product::registry::WorkflowRegistryKey;
use crate::engine_core::host::product::registry::registration_from_loaded_definition;
use crate::engine_core::host::product::{
    ExecutionHandle, FlektorRuntimeReadHandle, lookup_workflow_definition,
};
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use flektor_host::plugin_manager::{PackagePinIdentity, PluginError, PluginPins};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;

impl FlektorRuntimeReadHandle {
    fn cache_workflow_registration(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        let WorkflowProgram::Graph { document } = &registration.program else {
            return Ok(());
        };
        let key = (
            registration.scope.clone(),
            registration.definition_id.clone(),
            registration.version.to_string(),
        );
        let evicted = self
            .workflow_registry_ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?
            .record_dynamic(key, document.clone())?;
        for (evicted_key, evicted_document) in evicted {
            self.remove_registry_maps(&evicted_key, &evicted_document)?;
        }
        self.source_workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .insert(
                (
                    registration.scope.clone(),
                    registration.definition_id.clone(),
                    registration.version.to_string(),
                ),
                document.clone(),
            );
        Ok(())
    }

    fn remove_registry_maps(
        &self,
        key: &WorkflowRegistryKey,
        document: &WorkflowDocument,
    ) -> Result<(), CoreError> {
        self.source_workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .remove(key);
        if let Ok(digest) = DocumentHash::definition_hash(document) {
            WorkflowCompiler::global().remove_definition(&digest);
            ValidatedDocumentCache::global().remove_definition(&digest);
        }
        Ok(())
    }

    pub async fn cluster_membership_status(&self) -> EngineClusterMembershipStatus {
        match &self.worker {
            Some(worker) => worker.cluster_membership_status().await,
            None => EngineClusterMembershipStatus::default(),
        }
    }

    pub(crate) async fn workers(&self) -> Result<Vec<WorkerDescriptor>, CoreError> {
        let placement = self
            .placement
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "PlacementPort".into(),
            })?;
        placement.workers(&NodeContext::new()).await
    }

    #[cfg(feature = "code")]
    pub(crate) fn signal_handler_declared(
        &self,
        owner_key: &str,
        workflow_id: &str,
        version: &str,
        name: &str,
    ) -> bool {
        let Ok(owner_key) = WorkflowOwnerKey::new(owner_key) else {
            return false;
        };
        self.workflow_extensions
            .signal_declared(&owner_key, workflow_id, version, name)
    }

    #[cfg(feature = "code")]
    pub(crate) fn message_handler_declared(
        &self,
        owner_key: &str,
        kind: MessageHandlerKind,
        workflow_id: &str,
        version: &str,
        name: &str,
    ) -> bool {
        let Ok(owner_key) = WorkflowOwnerKey::new(owner_key) else {
            return false;
        };
        match kind {
            MessageHandlerKind::Signal => {
                self.workflow_extensions
                    .signal_declared(&owner_key, workflow_id, version, name)
            }
            MessageHandlerKind::Query => {
                self.workflow_extensions
                    .query_declared(&owner_key, workflow_id, version, name)
            }
            MessageHandlerKind::Update => {
                self.workflow_extensions
                    .update_declared(&owner_key, workflow_id, version, name)
            }
        }
    }

    #[cfg(feature = "code")]
    pub(crate) fn query_message_handler(
        &self,
        owner_key: &str,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<Value, CoreError> {
        let owner_key =
            WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        self.workflow_extensions
            .query_message(&owner_key, snapshot, name, payload)
    }

    #[cfg(feature = "code")]
    pub(crate) fn validate_message_update_handler(
        &self,
        owner_key: &str,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<(), CoreError> {
        let owner_key =
            WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        self.workflow_extensions
            .validate_message_update(&owner_key, snapshot, name, payload)
    }

    #[cfg(feature = "code")]
    pub(crate) fn execute_message_update_handler(
        &self,
        owner_key: &str,
        snapshot: &DurableExecution,
        name: &str,
        payload: &Value,
    ) -> Result<UpdateCompletion, CoreError> {
        let owner_key =
            WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        self.workflow_extensions
            .execute_message_update(&owner_key, snapshot, name, payload)
    }

    /// Looks up an exact workflow version in the durable registry.
    pub async fn lookup_workflow(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        version: &str,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let version = version
            .parse::<Version>()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let registry = self.workflow_registry.as_ref().ok_or_else(|| {
            WorkflowRegistryError::Persistence("ExecutionStore is required".into())
        })?;
        registry.lookup(scope, workflow_id, &version).await
    }

    /// Looks up a registered workflow through the common version, latest, or tag selector.
    pub async fn lookup_workflow_selector(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let registry = self.workflow_registry.as_ref().ok_or_else(|| {
            WorkflowRegistryError::Persistence("ExecutionStore is required".into())
        })?;
        registry
            .lookup_for_start(scope, workflow_id, selector)
            .await
    }

    /// Registers a workflow through the durable registry owned by the host.
    pub async fn register_workflow(
        &self,
        registration: WorkflowRegistration,
    ) -> Result<RegistrationDecision, WorkflowRegistryError> {
        if let Some(authorization) = &self.tenant_operator_authorization {
            authorization
                .authorize_registration(&registration, self.registry.as_operator_registry())
                .await
                .map_err(WorkflowRegistryError::from_core_error)?;
        }
        self.workflow_extensions
            .validate_if_mounted(&registration)
            .map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        if let WorkflowProgram::Graph { document } = &registration.program {
            document
                .validate_expression_functions(
                    self.expression_functions.as_ref(),
                    self.expression_function_port.as_deref(),
                )
                .map_err(WorkflowRegistryError::DefinitionValidation)?;
            let validated = ValidatedDocumentCache::global()
                .get_or_validate_with_decimal_policy(
                    document,
                    self.registry.as_operator_registry(),
                    self.decimal_expressions_enabled,
                )
                .map_err(WorkflowRegistryError::DefinitionValidation)?;
            WorkflowCompiler::global()
                .get_or_compile(&validated)
                .map_err(WorkflowRegistryError::from_core_error)?;
        }
        let registry = self.workflow_registry.as_ref().ok_or_else(|| {
            WorkflowRegistryError::Persistence("ExecutionStore is required".into())
        })?;
        registry.register(registration).await
    }
}

impl FlektorRuntimeReadHandle {
    pub async fn readiness(&self) -> HostReadiness {
        let mut readiness = self.readiness.readiness().await;
        if let Some(worker) = &self.worker {
            let paused = worker.has_paused_admission().await.unwrap_or(true);
            if paused {
                readiness.ready = false;
                readiness.diagnostics.push(ReadinessDiagnostic::error(
                    HostDiagnosticCode::AdmissionPaused,
                    "admission",
                    "host",
                    "Host admission is paused",
                    "resume admission before routing new work to this Host",
                ));
            }
            if worker.handle().lifecycle() == WorkerLifecycle::Failed {
                readiness.ready = false;
                readiness.diagnostics.push(ReadinessDiagnostic::error(
                    HostDiagnosticCode::UnhealthyResource,
                    "worker",
                    "worker",
                    "The worker stopped after an error and processes no jobs",
                    "restart this Host",
                ));
            }
            let (membership_configured, membership_state, _) = worker.membership_status().await;
            if membership_configured
                && membership_state != Some(EngineMembershipState::Draining)
                && (membership_state != Some(EngineMembershipState::Active)
                    || !worker.has_current_membership().await)
            {
                readiness.ready = false;
                let authority_unavailable = worker.membership_authority_unavailable();
                readiness.diagnostics.push(ReadinessDiagnostic::error(
                    if authority_unavailable {
                        HostDiagnosticCode::AuthorityUnreachable
                    } else {
                        HostDiagnosticCode::MembershipLost
                    },
                    "membership",
                    "engine-membership",
                    if authority_unavailable {
                        "The engine membership authority is unreachable"
                    } else {
                        "The engine membership lease is no longer current"
                    },
                    if authority_unavailable {
                        "restore connectivity to the membership authority"
                    } else {
                        "allow this Host to register with a current engine epoch"
                    },
                ));
            }
            if worker
                .admission_state(&AdmissionSelector::Host)
                .await
                .is_ok_and(|state| state.is_paused())
            {
                readiness.diagnostics.push(ReadinessDiagnostic::error(
                    HostDiagnosticCode::Maintenance,
                    "admission",
                    "host",
                    "Host is in maintenance mode",
                    "resume Host admission after maintenance is complete",
                ));
            }
        }
        readiness
    }

    pub fn execution_store(&self) -> Option<Arc<dyn ExecutionStore>> {
        self.store.clone()
    }

    pub(crate) fn recovery_validation_worker(&self) -> Option<Arc<Orchestrator>> {
        self.worker.clone()
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    pub(crate) async fn plugin_pin_usage_snapshot(
        &self,
        identity: &PackagePinIdentity,
    ) -> Result<PluginPins, PluginError> {
        let store = self
            .store
            .as_ref()
            .ok_or(PluginError::PinUsageUnavailable)?;
        let executions = store
            .active_execution_pins_for_package(
                &identity.package.package_id,
                &identity.package.version,
                &identity.package.target_triple,
                &identity.artifact_digest,
            )
            .await
            .map_err(|_| PluginError::PinUsageUnavailable)?;

        let mut pins = PluginPins::default();
        for execution in executions {
            pins.pin_verified(
                identity.package.package_id.clone(),
                identity.package.version.clone(),
                identity.artifact_digest.clone(),
                format!("{}/{}", execution.execution_id, execution.run_id),
            );
        }
        Ok(pins)
    }

    /// Returns the cleanup coordinator of a volatile Host, if its in-memory stores are in use.
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    pub fn volatile_cleanup(&self) -> Option<Arc<VolatileExecutionCleanup>> {
        self.volatile_cleanup.clone()
    }

    pub async fn load_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.load_execution_with_invocation(execution, "").await
    }

    pub(crate) async fn load_execution_for_repin(
        &self,
        execution: &ExecutionRef,
        scope: &ControlScope,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        let metadata = ExecutionContext {
            namespace: scope.namespace.clone(),
            environment: scope.environment.clone(),
            scope: ProductScope::new(&scope.organization, &scope.namespace, &scope.environment)?,
            ..ExecutionContext::default()
        };
        let context = NodeContext::new().with_execution(execution, "", &metadata);
        worker.load_for_repin(&context, execution).await
    }

    pub(crate) fn plan_migration_pins(
        &self,
        definition: &WorkflowDocument,
        protocol: Option<PinnedProtocol>,
    ) -> Result<(ExecutionPins, Vec<MigrationBlocker>), CoreError> {
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        worker.plan_migration_pins(definition, protocol)
    }

    pub async fn explain_readiness(
        &self,
        execution: &ExecutionRef,
        requested_node: Option<&str>,
    ) -> Result<Value, CoreError> {
        let view = self
            .load_execution(execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let validated = ValidatedDocumentCache::global()
            .get_or_validate_with_decimal_policy(
                &view.definition,
                self.registry.as_operator_registry(),
                self.decimal_expressions_enabled,
            )
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        let options = PlannerOptions {
            variables: (*view.variables).clone(),
            extensions_state: view.extensions_state.clone(),
            config: view.config.as_ref().clone(),
            execution: view.metadata.clone(),
            weighted_choices: weighted_choices_from_timeline(&view.timeline),
            ..PlannerOptions::default()
        };
        let mut planner = Planner::new_with_options(
            &validated,
            view.event.as_ref().clone(),
            view.context.as_ref().clone(),
            options,
        )?;
        let statuses = view
            .nodes
            .iter()
            .map(|(name, state)| (name.clone(), state.status))
            .collect::<HashMap<_, _>>();
        planner.restore_with_variables(&statuses, view.node_outputs(), (*view.variables).clone());
        planner.restore_skip_reasons(view.nodes.iter().filter_map(|(name, state)| {
            (state.status == NodeStatus::Skipped)
                .then(|| {
                    state
                        .skip_reason
                        .clone()
                        .map(|reason| (name.clone(), reason))
                })
                .flatten()
        }));
        planner.set_execution_context(view.metadata.clone());

        let nodes = if let Some(node_id) = requested_node {
            if view
                .nodes
                .get(node_id)
                .is_some_and(|state| state.status != NodeStatus::Pending)
            {
                return Err(CoreError::InvalidCommand {
                    reason: "readiness can only be explained for a pending node".into(),
                });
            }
            vec![planner.explain_readiness(node_id)?]
        } else {
            view.definition
                .nodes
                .iter()
                .filter(|node| !planner.is_compensation_only(&node.id))
                .filter(|node| {
                    view.nodes
                        .get(&node.id)
                        .is_none_or(|state| state.status == NodeStatus::Pending)
                })
                .map(|node| planner.explain_readiness(&node.id))
                .collect::<Result<Vec<_>, _>>()?
        };
        Ok(json!({
            "execution": view.execution,
            "nodes": nodes,
        }))
    }

    pub(crate) async fn load_execution_with_invocation(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.product_read()
            .load_execution(execution, invocation_id)
            .await
    }

    /// Loads the complete view only once the execution is terminal; a non-terminal or missing
    /// execution yields `None` after a status read that copies no history.
    pub(crate) async fn load_terminal_execution_with_invocation(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<ExecutionView>, CoreError> {
        let context = NodeContext::new().with_execution(
            execution,
            invocation_id,
            &ExecutionContext::default(),
        );
        let status = if let Some(worker) = &self.worker {
            worker.load_status(&context, execution).await?
        } else if let Some(store) = &self.store {
            store
                .load_delivery_view(&context, execution)
                .await?
                .map(|view| view.status)
        } else {
            None
        };
        if !status.is_some_and(|status| status.is_terminal()) {
            return Ok(None);
        }
        self.load_execution_with_invocation(execution, invocation_id)
            .await
    }

    pub async fn list_executions(
        &self,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        self.product_read()
            .list_executions(workflow_id, statuses, limit)
            .await
    }

    pub async fn pending_execution_status(
        &self,
        scope: &ControlScope,
        execution: &ExecutionRef,
    ) -> Result<PendingExecutionStatus, CoreError> {
        self.product_read()
            .pending_execution_status(scope, execution)
            .await
    }

    pub async fn preview_keyless_start_execution_id(
        &self,
        workflow_id: &str,
        workflow_version: &str,
        event: Value,
        context: Value,
        start_options: StartOptions,
    ) -> Result<String, CoreError> {
        let version =
            workflow_version
                .parse::<Version>()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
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
        let registration = if let Some(registry) = &self.workflow_registry {
            registry
                .lookup(&start_options.metadata.scope, workflow_id, &version)
                .await
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?
        } else {
            None
        };
        if let Some(registration) = registration {
            return worker
                .preview_registered_keyless_start_execution_id(
                    registration,
                    event,
                    workflow_context,
                    start_options,
                )
                .await;
        }
        let definition = lookup_workflow_definition(
            &self.workflow_registry_ledger,
            &self.workflows,
            &self.versioned_workflows,
            &start_options.metadata.scope,
            workflow_id,
            Some(workflow_version),
        )?
        .ok_or_else(|| CoreError::Message {
            message: format!("workflow \"{workflow_id}@{workflow_version}\" is not registered"),
        })?;
        worker
            .preview_keyless_start_execution_id(definition, event, workflow_context, start_options)
            .await
    }

    pub async fn start_durable_versioned_with_options(
        &self,
        workflow_id: &str,
        workflow_version: &str,
        event: Value,
        context: Value,
        start_options: StartOptions,
    ) -> Result<ExecutionHandle, CoreError> {
        Box::pin(self.start_versioned_with_outcome(
            workflow_id,
            workflow_version,
            event,
            context,
            start_options,
        ))
        .await
        .map(|(handle, _)| handle)
    }

    /// Starts a workflow and also returns whether this call created the execution.
    pub(crate) async fn start_versioned_with_outcome(
        &self,
        workflow_id: &str,
        workflow_version: &str,
        event: Value,
        context: Value,
        mut start_options: StartOptions,
    ) -> Result<(ExecutionHandle, bool), CoreError> {
        let requested_version =
            workflow_version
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
        let registration = if let Some(registry) = &self.workflow_registry {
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
        if let Some(registration) = registration {
            self.cache_workflow_registration(&registration)?;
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
            let receipt = match worker
                .start_registered_with_kernel_options_receipt(
                    &NodeContext::default(),
                    registration,
                    event.clone(),
                    workflow_context,
                    start_options,
                )
                .await
            {
                Ok(receipt) => receipt,
                Err(error) => {
                    if tracked && let Ok(mut ledger) = self.workflow_registry_ledger.lock() {
                        ledger.finish(&registry_key, idempotency_key.as_deref());
                    }
                    return Err(error);
                }
            };
            let created = matches!(receipt.outcome, InvocationOutcome::Created);
            let handle = ExecutionHandle {
                workflow_id: workflow_id.into(),
                workflow_digest,
                input: Value::Object(event),
                execution: Some(ExecutionRef::new(
                    &receipt.execution.execution_id,
                    requested_run_id
                        .as_ref()
                        .map(RunId::as_str)
                        .unwrap_or("run-0"),
                )?),
            };
            return Ok((handle, created));
        }
        let definition = lookup_workflow_definition(
            &self.workflow_registry_ledger,
            &self.workflows,
            &self.versioned_workflows,
            &start_options.metadata.scope,
            workflow_id,
            Some(workflow_version),
        )?
        .ok_or_else(|| CoreError::Message {
            message: format!("workflow \"{workflow_id}@{workflow_version}\" is not registered"),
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
            &definition,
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
        let receipt = match worker
            .start_registered_with_kernel_options_receipt(
                &node_context,
                registration,
                event,
                context,
                start_options,
            )
            .await
        {
            Ok(receipt) => receipt,
            Err(error) => {
                if tracked && let Ok(mut ledger) = self.workflow_registry_ledger.lock() {
                    ledger.finish(&registry_key, idempotency_key.as_deref());
                }
                return Err(error);
            }
        };
        let execution = ExecutionRef::new(
            &receipt.execution.execution_id,
            requested_run_id
                .as_ref()
                .map(RunId::as_str)
                .unwrap_or("run-0"),
        )?;
        let created = matches!(receipt.outcome, InvocationOutcome::Created);
        let handle = ExecutionHandle {
            workflow_id: workflow_id.into(),
            workflow_digest: DocumentHash::definition_hash(&definition).map_err(|_error| {
                CoreError::Message {
                    message: format!("workflow digest failed: {error}", error = "<redacted>"),
                }
            })?,
            input,
            execution: Some(execution),
        };
        Ok((handle, created))
    }

    pub async fn control_execution(
        &self,
        request: ExecutionControlRequest,
    ) -> Result<ExecutionView, CoreError> {
        self.control_execution_with_context(request, None).await
    }

    #[cfg(feature = "protocol")]
    pub(crate) async fn control_execution_with_receipt(
        &self,
        request: ExecutionControlRequest,
        receipt: ControlReceiptContext,
    ) -> Result<ExecutionView, CoreError> {
        self.control_execution_with_context(request, Some(receipt))
            .await
    }

    async fn control_execution_with_context(
        &self,
        request: ExecutionControlRequest,
        receipt: Option<ControlReceiptContext>,
    ) -> Result<ExecutionView, CoreError> {
        self.product_control()
            .control_execution(request, receipt)
            .await
    }
}
