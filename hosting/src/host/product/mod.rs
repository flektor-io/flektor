//! Workflow and execution facade over a composed host.
//!
//! Constructors wire local registries and source triggers; operation families
//! live in adjacent modules and keep the established facade method paths.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle as TaskJoinHandle;

use crate::contracts::configuration::{RuntimeConfigContext, RuntimeConfigProvider};
use crate::contracts::ports::{
    BatchBufferAdmission, BatchBufferPort, BatchBufferRequest, DeploymentMutationIdentity,
    ExecutionStore, ExpressionFunctionPort, IngressEnvelope, InvocationOutcome, PlacementPort,
    Registry, SourceBinding, TenantOperatorAuthorizationPort, WorkflowCallPort,
    WorkflowCallRequest, WorkflowCallResponse,
};
use crate::contracts::telemetry::Metrics;
use crate::core_runtime::execution::{
    Orchestrator, ShutdownOutcome, TerminalCallback, WorkerHandle,
};
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::core_runtime::internal::{
    ConfigOrigin, DurableEntityRegistry, DurableWorkflowRegistry, EngineRuntimeConfig,
    EntityInvoker, RuntimeConfigManager, RuntimeConfigReloadOptions, RuntimeConfigStatusView,
    StartOptions,
};
use crate::core_runtime::source_ingress::{
    DurableSourceBindingRegistry, ReferenceEventSource, SourceTriggerPort, source_trigger_context,
    source_trigger_event,
};
use crate::core_runtime::trigger_expressions::{
    BatchControlEvaluation, InvocationTriggerEvaluation,
};
use crate::domain::context::{
    ExecutionContext, ExecutionRef, InvocationTarget, MAX_WORKFLOW_CALL_DEPTH, NodeContext,
    ProductScope,
};
use crate::domain::error::CoreError;
use crate::domain::node::WakeReason;
use crate::domain::runtime::{
    Idempotency, IdempotencyKey, RequestFingerprint, RuntimeConfigRejection,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::{
    ClosedBatch, ReceiptOutcome, SourceBindingTarget, TriggerAdmissionOutcome, VersionSelector,
    WorkflowDocument, WorkflowRegistryError, WorkflowRegistryPort, WorkflowStatus,
};
use crate::engine_core::internal::FunctionResolver;
use async_trait::async_trait;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use flektor_host::plugin_manager::{
    PackagePinIdentity, PluginError, PluginInstaller, PluginVersionRef,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::runtime::Handle as TokioHandle;
#[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
use tokio::task;

use crate::domain::state::ExecutionView;
use crate::engine_api::{WorkflowExtension, WorkflowExtensionRegistry, WorkflowOwnerKey};
#[cfg(any(test, feature = "testing"))]
use crate::engine_core::host::StderrLogSink;
use crate::engine_core::host::builder::HostBuilder;
use crate::engine_core::host::config::HostConfig;
use crate::engine_core::host::host_state::{Host, HostLifecycleState, HostReadinessHandle};
use crate::engine_core::host::plugin_status::HostPluginStatusProvider;
use crate::engine_core::host::status::{
    HOST_STATUS_ENTRY_LIMIT, PackageCompositionState, PackageStatus,
};
use registry::{
    RegistryLimits, WorkflowDefinitionLoadMap, WorkflowRegistryKey, WorkflowRegistryLedger,
};
mod circuit_breaker;
mod control;
mod entity;
mod execution;
mod ingress;
mod lifecycle;
mod product_services;
mod read_handle;
mod registry;
mod replay;
mod source;
mod status;
mod workflow;
pub use circuit_breaker::WorkflowCircuitBreakerControl;
pub use registry::{
    DefinitionLoadClassification, DefinitionLoadError, DefinitionLoader, LoadedWorkflowDefinition,
    RegistryEviction, RegistryLimits as WorkflowRegistryLimits,
};
pub use source::WorkflowSource;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Runtime configuration profile used to initialize a composed Host.
pub enum RuntimeProfile {
    /// Local test profile with deterministic in-memory defaults.
    #[default]
    Test,
    /// Local development profile.
    Development,
    /// Profile intended for conformance workloads.
    Conformance,
    /// Profile intended for production deployment.
    Production,
    /// Custom profile with caller-supplied Host settings.
    Custom,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Host configuration and profile selected when creating a runtime.
pub struct RuntimeConfig {
    /// Profile that determines runtime defaults.
    #[serde(default)]
    pub profile: RuntimeProfile,
    /// Host configuration used to compose runtime services.
    #[serde(default)]
    pub host: HostConfig,
}

impl RuntimeConfig {
    /// Creates a configuration with the test profile.
    pub fn test() -> Self {
        Self {
            profile: RuntimeProfile::Test,
            ..Self::default()
        }
    }

    /// Creates a configuration with the development profile.
    pub fn development() -> Self {
        Self {
            profile: RuntimeProfile::Development,
            ..Self::default()
        }
    }

    /// Creates a conformance configuration with explicit Host settings.
    pub fn conformance(host: HostConfig) -> Self {
        Self {
            profile: RuntimeProfile::Conformance,
            host,
        }
    }

    /// Creates a production configuration with explicit Host settings.
    pub fn production(host: HostConfig) -> Self {
        Self {
            profile: RuntimeProfile::Production,
            host,
        }
    }

    /// Creates a custom configuration with explicit Host settings.
    pub fn custom(host: HostConfig) -> Self {
        Self {
            profile: RuntimeProfile::Custom,
            host,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
/// Workflow identity, input, and optional execution reference returned by runtime APIs.
pub struct ExecutionHandle {
    /// Identifier of the registered workflow.
    pub workflow_id: String,
    /// Digest of the workflow definition used by the handle.
    pub workflow_digest: String,
    /// Input supplied when the workflow execution was created.
    pub input: Value,
    /// Durable execution reference, when the workflow has been started.
    pub execution: Option<ExecutionRef>,
}

/// High-level workflow registration and execution API over a composed host.
///
/// The runtime facade validates workflow sources, coordinates registration,
/// starts executions, and manages the worker lifecycle. Durable semantics and
/// persistence remain owned by the lower runtime and contract layers.
///
/// # Invariants
///
/// - Workflow sources are normalized before they are registered or started.
/// - Durable starts use the host's configured execution and queue ports.
/// - Idempotency and registration identity are preserved across facade calls.
/// - Worker and host lifecycle ownership remains explicit.
///
/// # Errors
///
/// Construction, registration, and start operations return [`CoreError`] for
/// invalid workflow input, missing capabilities, registry conflicts, and
/// durable execution failures.
///
/// # Examples
///
/// ```
/// use flektor_host::host::FlektorRuntime;
///
/// let runtime = FlektorRuntime::in_memory().expect("in-memory runtime");
/// drop(runtime);
/// ```
pub struct FlektorRuntime {
    host: Host,
    decimal_expressions_enabled: bool,
    runtime_config: Arc<RuntimeConfigManager>,
    runtime_config_reload_task: Option<TaskJoinHandle<()>>,
    #[cfg(feature = "host")]
    process_memory_task: Option<TaskJoinHandle<()>>,
    worker: Option<Arc<Orchestrator>>,
    worker_handle: Option<WorkerHandle>,
    worker_task: Option<TaskJoinHandle<Result<ShutdownOutcome, CoreError>>>,
    terminal_callback: Option<TerminalCallback>,
    workflows: Arc<BTreeMap<String, WorkflowDocument>>,
    versioned_workflows: Arc<BTreeMap<(ProductScope, String, String), WorkflowDocument>>,
    workflow_registry_ledger: Arc<Mutex<WorkflowRegistryLedger>>,
    workflow_registry: Option<Arc<DurableWorkflowRegistry>>,
    definition_loader: Option<Arc<dyn DefinitionLoader>>,
    definition_loads: WorkflowDefinitionLoadMap,
    workflow_extensions: WorkflowExtensionRegistry,
    entity_registry: Option<Arc<DurableEntityRegistry>>,
    workflow_call_worker: Arc<Mutex<Option<Arc<Orchestrator>>>>,
    workflow_call_waiters: WorkflowCallWaiters,
    source_workflows: SourceWorkflowMap,
    entity_invoker: EntityInvokerSlot,
    plugin_status_provider: Option<Arc<dyn HostPluginStatusProvider>>,
}

pub(crate) struct RuntimeConfigAdminOutcome {
    pub revision: Option<u64>,
    pub pending_restart_paths: Vec<String>,
    pub rejection: Option<RuntimeConfigRejection>,
    pub rolled_back: bool,
}

impl RuntimeConfigAdminOutcome {
    pub(crate) fn applied(status: RuntimeConfigStatusView, rolled_back: bool) -> Self {
        Self {
            revision: Some(status.configuration_revision),
            pending_restart_paths: status.pending_restart_paths,
            rejection: None,
            rolled_back,
        }
    }

    pub(crate) fn rejected(status: RuntimeConfigStatusView) -> Self {
        Self {
            revision: None,
            pending_restart_paths: status.pending_restart_paths,
            rejection: status.last_rejection,
            rolled_back: false,
        }
    }
}

#[derive(Clone)]
pub struct FlektorRuntimeReadHandle {
    decimal_expressions_enabled: bool,
    worker: Option<Arc<Orchestrator>>,
    worker_handle: Option<WorkerHandle>,
    store: Option<Arc<dyn ExecutionStore>>,
    placement: Option<Arc<dyn PlacementPort>>,
    readiness: HostReadinessHandle,
    host_lifecycle: HostLifecycleState,
    catalog_fingerprint: String,
    registry: Arc<dyn Registry>,
    expression_functions: Arc<dyn FunctionResolver>,
    expression_function_port: Option<Arc<dyn ExpressionFunctionPort>>,
    tenant_operator_authorization: Option<Arc<dyn TenantOperatorAuthorizationPort>>,
    membership_configured: bool,
    packages: Vec<PackageStatus>,
    packages_truncated: bool,
    workflows: Arc<BTreeMap<String, WorkflowDocument>>,
    versioned_workflows: Arc<BTreeMap<(ProductScope, String, String), WorkflowDocument>>,
    source_workflows: SourceWorkflowMap,
    workflow_registry_ledger: Arc<Mutex<WorkflowRegistryLedger>>,
    runtime_config: Arc<RuntimeConfigManager>,
    workflow_registry: Option<Arc<DurableWorkflowRegistry>>,
    definition_loader: Option<Arc<dyn DefinitionLoader>>,
    definition_loads: WorkflowDefinitionLoadMap,
    workflow_extensions: WorkflowExtensionRegistry,
    plugin_status_provider: Option<Arc<dyn HostPluginStatusProvider>>,
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    volatile_cleanup: Option<Arc<VolatileExecutionCleanup>>,
}

type WorkflowCallWorker = Arc<Mutex<Option<Arc<Orchestrator>>>>;
const MAX_WORKFLOW_CALL_COMPLETION_WAITERS: usize = 16_384;

#[derive(Clone)]
struct WorkflowCallWaiter {
    context: NodeContext,
    parent: ExecutionRef,
    node_id: String,
}

#[derive(Default)]
struct WorkflowCallWaiterRegistry {
    by_child: HashMap<ExecutionRef, Vec<WorkflowCallWaiter>>,
    count: usize,
}

type WorkflowCallWaiters = Arc<Mutex<WorkflowCallWaiterRegistry>>;
type SourceWorkflowMap = Arc<Mutex<BTreeMap<(ProductScope, String, String), WorkflowDocument>>>;
type EntityInvokerSlot = Arc<Mutex<Option<Arc<EntityInvoker>>>>;

pub(crate) fn lookup_workflow_definition(
    ledger: &Mutex<WorkflowRegistryLedger>,
    workflows: &BTreeMap<String, WorkflowDocument>,
    versioned_workflows: &BTreeMap<(ProductScope, String, String), WorkflowDocument>,
    scope: &ProductScope,
    workflow_id: &str,
    version: Option<&str>,
) -> Result<Option<WorkflowDocument>, CoreError> {
    if let Some(version) = version {
        let key = (scope.clone(), workflow_id.to_owned(), version.to_owned());
        if let Some(document) = versioned_workflows.get(&key) {
            return Ok(Some(document.clone()));
        }
        return ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })
            .map(|ledger| ledger.get(&key).map(|entry| entry.document.clone()));
    }
    if scope == &ProductScope::default()
        && let Some(document) = workflows.get(workflow_id)
    {
        return Ok(Some(document.clone()));
    }
    let key = (scope.clone(), workflow_id.to_owned(), "1.0.0".into());
    ledger
        .lock()
        .map_err(|_| CoreError::Store {
            reason: "workflow registry ledger is poisoned".into(),
        })
        .map(|ledger| ledger.get(&key).map(|entry| entry.document.clone()))
}

fn workflow_registry_key(
    scope: &ProductScope,
    workflow_id: &str,
    version: &Version,
) -> WorkflowRegistryKey {
    (scope.clone(), workflow_id.to_owned(), version.to_string())
}

fn start_registry_execution(
    ledger: &Mutex<WorkflowRegistryLedger>,
    key: &WorkflowRegistryKey,
    idempotency_key: &str,
) -> Result<bool, CoreError> {
    ledger
        .lock()
        .map_err(|_| CoreError::Store {
            reason: "workflow registry ledger is poisoned".into(),
        })
        .map(|mut ledger| ledger.start(key, Some(idempotency_key)))
}

fn finish_registry_execution(
    ledger: &Mutex<WorkflowRegistryLedger>,
    key: &WorkflowRegistryKey,
    idempotency_key: &str,
    tracked: bool,
) -> Result<(), CoreError> {
    if tracked {
        ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?
            .finish(key, Some(idempotency_key));
    }
    Ok(())
}

struct LocalWorkflowCallPort {
    registry: Arc<DurableWorkflowRegistry>,
    worker: WorkflowCallWorker,
    waiters: WorkflowCallWaiters,
    workflow_registry_ledger: Arc<Mutex<WorkflowRegistryLedger>>,
    runtime_config: Arc<RuntimeConfigManager>,
}

struct LocalSourceTriggerPort {
    worker: WorkflowCallWorker,
    workflows: SourceWorkflowMap,
    batch_buffer: Option<Arc<dyn BatchBufferPort>>,
    entity_invoker: EntityInvokerSlot,
    workflow_registry_ledger: Arc<Mutex<WorkflowRegistryLedger>>,
}

fn take_workflow_call_waiters(
    waiters: &WorkflowCallWaiters,
    child: &ExecutionRef,
) -> Vec<WorkflowCallWaiter> {
    let Ok(mut registry) = waiters.lock() else {
        return Vec::new();
    };
    let pending = registry.by_child.remove(child).unwrap_or_default();
    registry.count = registry.count.saturating_sub(pending.len());
    pending
}

fn remove_workflow_call_waiter(
    waiters: &WorkflowCallWaiters,
    child: &ExecutionRef,
    parent: &ExecutionRef,
    node_id: &str,
) -> Option<WorkflowCallWaiter> {
    let mut registry = waiters.lock().ok()?;
    let (waiter, empty) = {
        let pending = registry.by_child.get_mut(child)?;
        let index = pending
            .iter()
            .position(|waiter| waiter.parent == *parent && waiter.node_id == node_id)?;
        let waiter = pending.swap_remove(index);
        (waiter, pending.is_empty())
    };
    registry.count = registry.count.saturating_sub(1);
    if empty {
        registry.by_child.remove(child);
    }
    Some(waiter)
}

fn dispatch_workflow_call_waiters(
    waiters: &WorkflowCallWaiters,
    worker_slot: &WorkflowCallWorker,
    child: &ExecutionRef,
) {
    let pending = take_workflow_call_waiters(waiters, child);
    if pending.is_empty() {
        return;
    }
    let Ok(handle) = TokioHandle::try_current() else {
        return;
    };
    let worker_slot = Arc::clone(worker_slot);
    handle.spawn(async move {
        let worker = worker_slot.lock().ok().and_then(|worker| worker.clone());
        let Some(worker) = worker else {
            return;
        };
        for waiter in pending {
            let payload = JsonMap::from_iter([("workflowCallPoll".into(), Value::Bool(true))]);
            let _ = worker
                .wake_wait(
                    &waiter.context,
                    &waiter.parent,
                    &waiter.node_id,
                    WakeReason::Timer,
                    payload,
                )
                .await;
        }
    });
}

#[async_trait]
impl SourceTriggerPort for LocalSourceTriggerPort {
    async fn start(
        &self,
        context: &NodeContext,
        binding: &SourceBinding,
        envelope: &IngressEnvelope,
    ) -> Result<(), CoreError> {
        let trigger_id = match &binding.target {
            SourceBindingTarget::WorkflowTrigger { trigger_id } => trigger_id,
            SourceBindingTarget::EventWait { .. } => {
                return Err(CoreError::InvalidCommand {
                    reason: "event wait bindings cannot start workflows".into(),
                });
            }
            SourceBindingTarget::EntityCommand { .. } => {
                return Err(CoreError::InvalidCommand {
                    reason: "entity command bindings cannot start workflows".into(),
                });
            }
        };
        let (registry_key, document) = self
            .workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .iter()
            .filter(|((scope, _, _), document)| {
                scope == &binding.scope
                    && document
                        .workflow
                        .invocation_triggers
                        .iter()
                        .any(|trigger| trigger.id == *trigger_id)
            })
            .map(|(key, document)| (key.clone(), document.clone()))
            .next()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!("source trigger is not registered: {}", trigger_id),
            })?;
        let trigger = document
            .workflow
            .invocation_triggers
            .iter()
            .find(|trigger| trigger.id == *trigger_id)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!("source trigger is not registered: {}", trigger_id),
            })?;
        if let Some(snapshot) = &document.event_catalog {
            snapshot
                .validate_payload(&envelope.event.event_type, &envelope.event.payload)
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        let event = source_trigger_event(envelope).map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        if let Some(batch) = &trigger.batch {
            if !trigger.matches(&event) || !batch.matches(&event) {
                return Ok(());
            }
            let key = batch.evaluate_key(&event)?;
            let event_id = event
                .get("event_id")
                .and_then(Value::as_str)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "source event id is required".into(),
                })?;
            let request = BatchBufferRequest {
                scope: binding.scope.clone(),
                trigger_id: trigger.id.clone(),
                key,
                event_id: event_id.into(),
                payload: event.get("payload").cloned().unwrap_or(Value::Null),
            };
            request.validate()?;
            let buffer =
                self.batch_buffer
                    .as_ref()
                    .ok_or_else(|| CoreError::AdapterNotConfigured {
                        adapter: "BatchBufferPort".into(),
                    })?;
            match buffer.admit(context, request).await? {
                BatchBufferAdmission::Duplicate | BatchBufferAdmission::Buffered => return Ok(()),
                BatchBufferAdmission::Closed { batch } => {
                    return self
                        .start_closed_batch(context, &binding.scope, &batch)
                        .await;
                }
            }
        }
        let worker = self
            .worker
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source trigger worker lock is poisoned".into(),
            })?
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        let metadata = ExecutionContext {
            workflow_id: document.workflow.id.clone(),
            version: registry_key.2.clone(),
            scope: binding.scope.clone(),
            namespace: binding.scope.project_id.clone(),
            environment: binding.scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let workflow_context = source_trigger_context(binding);
        let source_delivery_id =
            if envelope
                .has_external_delivery_id()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?
            {
                Some(
                    envelope
                        .effective_delivery_id()
                        .map_err(|error| CoreError::InvalidCommand {
                            reason: error.to_string(),
                        })?
                        .to_owned(),
                )
            } else {
                None
            };
        let idempotency_key = match source_delivery_id.as_deref() {
            Some(delivery_id) => format!("source-ingress:{delivery_id}"),
            None => {
                trigger
                    .evaluate(&event)?
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "trigger predicate did not match".into(),
                    })?
                    .idempotency
            }
        };
        let mut options = StartOptions {
            metadata,
            ..StartOptions::default()
        };
        if source_delivery_id.is_some() {
            options.fingerprint = Some(
                RequestFingerprint::new(Component::fingerprint(&envelope.event)?).map_err(
                    |error| CoreError::InvalidCommand {
                        reason: error.to_string(),
                    },
                )?,
            );
        }
        let tracked = start_registry_execution(
            &self.workflow_registry_ledger,
            &registry_key,
            &idempotency_key,
        )?;
        let result = if let Some(delivery_id) = source_delivery_id.as_deref() {
            worker
                .start_with_source_delivery_id(
                    context,
                    document,
                    trigger_id,
                    event,
                    workflow_context,
                    delivery_id,
                    options,
                )
                .await
        } else {
            worker
                .start_with_trigger_options(
                    context,
                    document,
                    trigger_id,
                    event,
                    workflow_context,
                    options,
                )
                .await
        };
        match result {
            Ok(receipt) => {
                if !matches!(
                    receipt.outcome,
                    TriggerAdmissionOutcome::Active | TriggerAdmissionOutcome::Cancelled
                ) {
                    finish_registry_execution(
                        &self.workflow_registry_ledger,
                        &registry_key,
                        &idempotency_key,
                        tracked,
                    )?;
                }
                Ok(())
            }
            Err(error) => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                Err(error)
            }
        }
    }

    async fn start_closed_batch(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        batch: &ClosedBatch,
    ) -> Result<(), CoreError> {
        let (registry_key, document) = self
            .workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .iter()
            .find(|((candidate_scope, _, _), document)| {
                candidate_scope == scope
                    && document
                        .workflow
                        .invocation_triggers
                        .iter()
                        .any(|trigger| trigger.id == batch.trigger_id)
            })
            .map(|(key, document)| (key.clone(), document.clone()))
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!("source trigger is not registered: {}", batch.trigger_id),
            })?;
        let worker = self
            .worker
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source trigger worker lock is poisoned".into(),
            })?
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        let metadata = ExecutionContext {
            workflow_id: document.workflow.id.clone(),
            version: registry_key.2.clone(),
            scope: scope.clone(),
            namespace: scope.project_id.clone(),
            environment: scope.environment.clone(),
            ..ExecutionContext::default()
        };
        let event = batch.trigger_event();
        let trigger = document
            .workflow
            .invocation_triggers
            .iter()
            .find(|trigger| trigger.id == batch.trigger_id)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "source trigger is not registered".into(),
            })?;
        let idempotency_key = trigger
            .evaluate(&event)?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "trigger predicate did not match".into(),
            })?
            .idempotency;
        let tracked = start_registry_execution(
            &self.workflow_registry_ledger,
            &registry_key,
            &idempotency_key,
        )?;
        let result = worker
            .start_with_trigger_options(
                context,
                document,
                &batch.trigger_id,
                event,
                JsonMap::new(),
                StartOptions {
                    metadata,
                    ..StartOptions::default()
                },
            )
            .await;
        match result {
            Ok(receipt) => {
                if !matches!(
                    receipt.outcome,
                    TriggerAdmissionOutcome::Active | TriggerAdmissionOutcome::Cancelled
                ) {
                    finish_registry_execution(
                        &self.workflow_registry_ledger,
                        &registry_key,
                        &idempotency_key,
                        tracked,
                    )?;
                }
                Ok(())
            }
            Err(error) => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                Err(error)
            }
        }
    }

    async fn command(
        &self,
        context: &NodeContext,
        _binding: &SourceBinding,
        _envelope: &IngressEnvelope,
        target: InvocationTarget,
        input: Value,
        command_id: String,
    ) -> Result<(), CoreError> {
        let invoker = self
            .entity_invoker
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "entity invoker slot is poisoned".into(),
            })?
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "EntityInvoker".into(),
            })?;
        let execution_id = format!("source_{}", Component::fingerprint(&command_id)?);
        let execution = ExecutionRef::new(execution_id, "run-0")?;
        invoker
            .invoke(context, &target, input, execution, command_id)
            .await
            .map(|_| ())
    }
}

fn registry_error(error: WorkflowRegistryError) -> CoreError {
    error.into_core_error()
}

fn install_local_workflow_call_port(
    host: &mut Host,
    registry: Option<&Arc<DurableWorkflowRegistry>>,
    worker: &WorkflowCallWorker,
    waiters: &WorkflowCallWaiters,
    workflow_registry_ledger: &Arc<Mutex<WorkflowRegistryLedger>>,
    runtime_config: &Arc<RuntimeConfigManager>,
) {
    if host.ports().workflow.is_none()
        && let Some(registry) = registry
    {
        host.install_workflow_call_port(Arc::new(LocalWorkflowCallPort {
            registry: Arc::clone(registry),
            worker: Arc::clone(worker),
            waiters: Arc::clone(waiters),
            workflow_registry_ledger: Arc::clone(workflow_registry_ledger),
            runtime_config: Arc::clone(runtime_config),
        }));
    }
}

fn entity_invoker_from_host(host: &Host) -> Option<Arc<EntityInvoker>> {
    match (
        host.ports().entity_store.clone(),
        host.ports().entity_inbox.clone(),
        host.ports().entity_handler.clone(),
    ) {
        (Some(store), Some(inbox), Some(handler)) => Some(Arc::new(EntityInvoker {
            store,
            inbox,
            handler,
        })),
        _ => None,
    }
}

fn update_local_entity_invoker(host: &Host, slot: &EntityInvokerSlot) -> Result<(), CoreError> {
    *slot.lock().map_err(|_| CoreError::Store {
        reason: "entity invoker slot is poisoned".into(),
    })? = entity_invoker_from_host(host);
    Ok(())
}

fn install_local_event_source(
    host: &mut Host,
    workflow_call_worker: &WorkflowCallWorker,
    source_workflows: &SourceWorkflowMap,
    entity_invoker: &EntityInvokerSlot,
    workflow_registry_ledger: &Arc<Mutex<WorkflowRegistryLedger>>,
) {
    if host.ports().source_bindings.is_none()
        && let Some(store) = host.store()
    {
        host.install_source_binding_registry(DurableSourceBindingRegistry::new(store.clone()));
    }
    if host.ports().event_source.is_some() {
        return;
    }
    let (Some(registry), Some(ingress)) = (
        host.ports().source_bindings.clone(),
        host.event_ingress().cloned(),
    ) else {
        return;
    };
    let trigger = Arc::new(LocalSourceTriggerPort {
        worker: Arc::clone(workflow_call_worker),
        workflows: Arc::clone(source_workflows),
        batch_buffer: host.ports().batch_buffer.clone(),
        entity_invoker: Arc::clone(entity_invoker),
        workflow_registry_ledger: Arc::clone(workflow_registry_ledger),
    });
    host.install_event_source_port(ReferenceEventSource::new(registry, ingress, Some(trigger)));
}

fn install_local_entity_invocation(host: &mut Host) {
    if host.ports().entity_invocation.is_some() {
        return;
    }
    let (Some(store), Some(inbox), Some(handler)) = (
        host.ports().entity_store.clone(),
        host.ports().entity_inbox.clone(),
        host.ports().entity_handler.clone(),
    ) else {
        return;
    };
    host.install_entity_invocation_port(Arc::new(EntityInvoker {
        store,
        inbox,
        handler,
    }));
}

pub(crate) fn terminal_output(view: &ExecutionView) -> Result<JsonMap, CoreError> {
    if view.status == WorkflowStatus::ShortCircuited {
        return view
            .workflow_circuit_admission
            .as_ref()
            .and_then(|record| record.short_circuited_output.as_ref())
            .and_then(Value::as_object)
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "short-circuited workflow output is missing".into(),
            });
    }
    if view
        .program
        .as_ref()
        .is_some_and(|program| program.owner_key != WorkflowOwnerKey::GRAPH)
    {
        if !matches!(
            view.status,
            WorkflowStatus::Succeeded | WorkflowStatus::Compensated
        ) {
            return Ok(Default::default());
        }
        return view
            .nodes
            .get("__flektor_workflow_extension")
            .map(|node| node.output.as_ref().clone())
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "terminal workflow extension output is missing".into(),
            });
    }
    view.definition
        .resolve_terminal_with_variables(&view.nodes, &view.variables)?
        .map_or_else(|| Ok(Default::default()), |result| Ok(result.payload))
}

#[async_trait]
impl WorkflowCallPort for LocalWorkflowCallPort {
    fn fallback_poll_interval(&self) -> Duration {
        self.runtime_config
            .try_config()
            .map(|config| Duration::from_millis(config.workflow_call_poll_interval_ms))
            .unwrap_or_else(|_| Duration::from_millis(250))
    }

    async fn call(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        request: WorkflowCallRequest,
    ) -> Result<WorkflowCallResponse, CoreError> {
        let detached = request.detached;
        let requested_workflow_id = request.workflow_id.clone();
        let requested_version = request.version.clone();
        let parent = context.execution.execution_ref()?;
        if parent != request.parent {
            return Err(CoreError::InvalidCommand {
                reason: "workflow call parent does not match the current execution".into(),
            });
        }
        let child_depth = context.execution.workflow_call_depth.saturating_add(1);
        if child_depth > MAX_WORKFLOW_CALL_DEPTH {
            return Err(CoreError::WorkflowCallDepthExceeded {
                depth: child_depth,
                limit: MAX_WORKFLOW_CALL_DEPTH,
            });
        }
        let scope = context.execution.scope.clone();
        scope.validate()?;
        if request.workflow_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "workflow call workflow id is required".into(),
            });
        }
        if detached && !request.async_ {
            return Err(CoreError::InvalidCommand {
                reason: "detached workflow calls require async mode".into(),
            });
        }
        let selector = match (request.version.trim(), request.version_tag.as_deref()) {
            (version, None) if !version.is_empty() => {
                VersionSelector::Version(version.parse::<Version>().map_err(|error| {
                    CoreError::InvalidCommand {
                        reason: error.to_string(),
                    }
                })?)
            }
            ("", Some(tag)) if !tag.trim().is_empty() => VersionSelector::Tag(tag.into()),
            (version, Some(_)) if !version.is_empty() => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call must specify either version or versionTag".into(),
                });
            }
            _ => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call requires version or versionTag".into(),
                });
            }
        };
        let registration = self
            .registry
            .lookup_for_start(&scope, &request.workflow_id, selector)
            .await
            .map_err(registry_error)?;
        let Some(registration) = registration else {
            if detached {
                Metrics::workflow_call_detached_result("version_not_found");
                return Ok(WorkflowCallResponse {
                    workflow_id: requested_workflow_id,
                    version: requested_version,
                    started: false,
                    reason: Some("VERSION_NOT_FOUND".into()),
                    ..WorkflowCallResponse::default()
                });
            }
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "workflow {} is not registered in scope {}",
                    request.workflow_id,
                    scope.canonical_key()
                ),
            });
        };
        let target = InvocationTarget::WorkflowRun {
            workflow_id: registration.definition_id.clone(),
            version: registration.version,
            scope: None,
        };
        target.validate()?;
        target.ensure_invokable()?;
        let call_resource = resource.unwrap_or("workflow_call");
        let key = IdempotencyKey::new(format!(
            "workflow-call/{}/{}/{}/{}",
            parent.execution_id, parent.run_id, context.execution.invocation_id, call_resource
        ))
        .map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        let mut metadata = context.execution.clone();
        metadata.execution = ExecutionContext::default().execution;
        metadata.invocation_id = format!("workflow-call:{}", context.execution.invocation_id);
        metadata.workflow_id = registration.definition_id.clone();
        metadata.version = registration.version.to_string();
        metadata.scope = scope.clone();
        metadata.namespace = scope.project_id.clone();
        metadata.environment = scope.environment.clone();
        metadata.root_execution = context
            .execution
            .root_execution
            .clone()
            .or_else(|| Some(parent.clone()));
        metadata.parent_execution = Some(parent.clone());
        metadata.workflow_call_depth = child_depth;
        metadata.principal = request.principal;
        metadata.baggage = request.baggage;
        metadata.propagated_headers = request.headers;
        metadata.idempotency_key = key.as_str().into();
        let idempotency_key = key.as_str().to_owned();
        let registry_key =
            workflow_registry_key(&scope, &registration.definition_id, &registration.version);
        let tracked = start_registry_execution(
            &self.workflow_registry_ledger,
            &registry_key,
            &idempotency_key,
        )?;
        let options = StartOptions {
            metadata,
            idempotency: Idempotency::Key(key),
            variables: request.variables,
            ..StartOptions::default()
        };
        let worker = self
            .worker
            .lock()
            .map_err(|_| CoreError::Message {
                message: "workflow call worker lock is poisoned".into(),
            })?
            .clone()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            });
        let worker = match worker {
            Ok(worker) => worker,
            Err(_error) if detached => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                Metrics::workflow_call_detached_result("child_start_failed");
                return Ok(WorkflowCallResponse {
                    workflow_id: requested_workflow_id,
                    version: requested_version,
                    started: false,
                    reason: Some("CHILD_START_FAILED".into()),
                    ..WorkflowCallResponse::default()
                });
            }
            Err(error) => return Err(error),
        };
        let start_result = if detached {
            worker
                .start_registered_best_effort_with_kernel_options_receipt(
                    context,
                    registration.clone(),
                    request.event,
                    request.context,
                    options,
                )
                .await
        } else {
            worker
                .start_registered_with_kernel_options_receipt(
                    context,
                    registration.clone(),
                    request.event,
                    request.context,
                    options,
                )
                .await
                .map(Some)
        };
        let receipt = match start_result {
            Ok(Some(receipt)) => receipt,
            Ok(None) if detached => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                Metrics::workflow_call_detached_result("host_saturated");
                return Ok(WorkflowCallResponse {
                    workflow_id: requested_workflow_id,
                    version: requested_version,
                    started: false,
                    reason: Some("HOST_SATURATED".into()),
                    ..WorkflowCallResponse::default()
                });
            }
            Ok(None) => {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call admission returned no receipt".into(),
                });
            }
            Err(_error) if detached => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                Metrics::workflow_call_detached_result("child_start_failed");
                return Ok(WorkflowCallResponse {
                    workflow_id: requested_workflow_id,
                    version: requested_version,
                    started: false,
                    reason: Some("CHILD_START_FAILED".into()),
                    ..WorkflowCallResponse::default()
                });
            }
            Err(error) => {
                finish_registry_execution(
                    &self.workflow_registry_ledger,
                    &registry_key,
                    &idempotency_key,
                    tracked,
                )?;
                return Err(error);
            }
        };
        if !matches!(&receipt.outcome, InvocationOutcome::Created) {
            finish_registry_execution(
                &self.workflow_registry_ledger,
                &registry_key,
                &idempotency_key,
                tracked,
            )?;
        }
        let workflow_status = receipt.view.status.as_str().to_string();
        let output = if detached {
            JsonMap::new()
        } else {
            terminal_output(&receipt.view)?
        };
        let receipt_outcome = match receipt.outcome {
            InvocationOutcome::Created => ReceiptOutcome::Created,
            InvocationOutcome::Deduplicated => ReceiptOutcome::Deduplicated,
            InvocationOutcome::Conflict { .. } => ReceiptOutcome::Conflict,
        };
        if detached {
            Metrics::workflow_call_detached_result("started");
        }
        Ok(WorkflowCallResponse {
            workflow_id: registration.definition_id,
            execution: receipt.execution,
            version: registration.version.to_string(),
            workflow_status,
            output,
            variables: receipt.view.variables.into_inner(),
            receipt_outcome,
            started: true,
            reason: None,
        })
    }

    async fn register_completion_waiter(
        &self,
        context: &NodeContext,
        parent: &ExecutionRef,
        node_id: &str,
        child: &ExecutionRef,
    ) -> Result<bool, CoreError> {
        let waiter = WorkflowCallWaiter {
            context: context.clone(),
            parent: parent.clone(),
            node_id: node_id.to_owned(),
        };
        {
            let Ok(mut registry) = self.waiters.lock() else {
                return Ok(false);
            };
            if registry.by_child.get(child).is_some_and(|pending| {
                pending
                    .iter()
                    .any(|registered| registered.parent == *parent && registered.node_id == node_id)
            }) {
                return Ok(true);
            }
            if registry.count >= MAX_WORKFLOW_CALL_COMPLETION_WAITERS {
                return Ok(false);
            }
            registry
                .by_child
                .entry(child.clone())
                .or_default()
                .push(waiter);
            registry.count += 1;
        }
        let worker = self.worker.lock().ok().and_then(|worker| worker.clone());
        let Some(worker) = worker else {
            let _ = remove_workflow_call_waiter(&self.waiters, child, parent, node_id);
            return Ok(false);
        };
        let child_view = worker.load(context, child).await;
        let Ok(Some(child_view)) = child_view else {
            let _ = remove_workflow_call_waiter(&self.waiters, child, parent, node_id);
            return Ok(false);
        };
        if !child_view.status.is_terminal() {
            return Ok(true);
        }
        let Some(waiter) = remove_workflow_call_waiter(&self.waiters, child, parent, node_id)
        else {
            return Ok(true);
        };
        let payload = JsonMap::from_iter([("workflowCallPoll".into(), Value::Bool(true))]);
        let wake = worker
            .wake_wait(
                &waiter.context,
                &waiter.parent,
                &waiter.node_id,
                WakeReason::Timer,
                payload,
            )
            .await;
        Ok(wake.is_ok())
    }
}

impl FlektorRuntime {
    /// Configures process-local workflow registry limits before the Host starts.
    pub fn set_workflow_registry_limits(
        &mut self,
        limits: RegistryLimits,
    ) -> Result<(), CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::InvalidCommand {
                reason: "workflow registry limits must be configured before serving".into(),
            });
        }
        let limits = limits.validate()?;
        let mut ledger = self
            .workflow_registry_ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?;
        ledger.set_limits(limits);
        if let Some(registry) = &self.workflow_registry {
            registry
                .set_cache_capacity(limits.registered_workflow_versions)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        Ok(())
    }

    /// Installs an application-owned loader for workflow versions missing from this Host.
    pub fn set_definition_loader(
        &mut self,
        loader: Arc<dyn DefinitionLoader>,
    ) -> Result<(), CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::InvalidCommand {
                reason: "workflow definition loader must be configured before serving".into(),
            });
        }
        self.definition_loader = Some(loader);
        Ok(())
    }

    pub(crate) fn set_terminal_callback(
        &mut self,
        callback: TerminalCallback,
    ) -> Result<(), CoreError> {
        if self.worker.is_some() || self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::InvalidCommand {
                reason: "terminal callback must be configured before the runtime starts".into(),
            });
        }
        self.terminal_callback = Some(callback);
        Ok(())
    }

    pub(crate) fn terminal_callback_with_registry(&self) -> TerminalCallback {
        let callback = self.terminal_callback.clone();
        let ledger = Arc::clone(&self.workflow_registry_ledger);
        let waiters = Arc::clone(&self.workflow_call_waiters);
        let worker = Arc::clone(&self.workflow_call_worker);
        Arc::new(move |context, view| {
            dispatch_workflow_call_waiters(&waiters, &worker, &view.execution);
            let callback_result = callback
                .as_ref()
                .map_or(Ok(()), |callback| callback(context, view));
            let key = (
                view.metadata.scope.clone(),
                view.metadata.workflow_id.clone(),
                view.metadata.version.clone(),
            );
            let idempotency_key = (!view.metadata.idempotency_key.is_empty())
                .then_some(view.metadata.idempotency_key.as_str());
            let release_result = ledger
                .lock()
                .map(|mut ledger| ledger.finish(&key, idempotency_key))
                .map_err(|_| CoreError::Store {
                    reason: "workflow registry ledger is poisoned".into(),
                });
            callback_result.and(release_result)
        })
    }

    /// Returns the worker's deployment mutation identity when a worker is running.
    pub async fn deployment_mutation_identity(&self) -> Option<DeploymentMutationIdentity> {
        self.worker.as_ref()?.deployment_mutation_identity().await
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "plugin-manager"))]
    #[doc(hidden)]
    pub async fn uninstall_plugin_package(
        &self,
        installer: PluginInstaller,
        package: PluginVersionRef,
    ) -> Result<(), PluginError> {
        let (installer, installed) = task::spawn_blocking(move || {
            let installed = installer.verified_installed_package(&package)?;
            Ok::<_, PluginError>((installer, installed))
        })
        .await
        .map_err(|_| PluginError::PinUsageUnavailable)??;
        let identity = PackagePinIdentity {
            package: installed.package().clone(),
            artifact_digest: installed.artifact_digest().to_owned(),
        };
        let pins = self
            .read_handle()
            .plugin_pin_usage_snapshot(&identity)
            .await?;
        let package = installed.package().clone();
        task::spawn_blocking(move || installer.uninstall(&package, &pins))
            .await
            .map_err(|_| PluginError::PinUsageUnavailable)?
    }

    /// Returns a read-only handle for runtime status and registry queries.
    pub fn read_handle(&self) -> FlektorRuntimeReadHandle {
        let mut packages = self
            .host
            .package_manifests()
            .iter()
            .take(HOST_STATUS_ENTRY_LIMIT + 1)
            .map(|manifest| PackageStatus {
                package_id: manifest.package_id.clone(),
                version: manifest.version.clone(),
                state: PackageCompositionState::ComposedInProcess,
            })
            .collect::<Vec<_>>();
        let packages_truncated = packages.len() > HOST_STATUS_ENTRY_LIMIT;
        packages.truncate(HOST_STATUS_ENTRY_LIMIT);
        FlektorRuntimeReadHandle {
            decimal_expressions_enabled: self.decimal_expressions_enabled,
            worker: self.worker.clone(),
            worker_handle: self.worker_handle.clone(),
            store: self.host.store().cloned(),
            placement: self.host.placement().cloned(),
            readiness: self.host.readiness_handle(),
            host_lifecycle: self.host.lifecycle_state(),
            catalog_fingerprint: self
                .host
                .registry()
                .as_operator_registry()
                .catalog_fingerprint(),
            registry: self.host.registry().clone(),
            expression_functions: self.host.expression_function_resolver(),
            expression_function_port: self.host.expression_function_port(),
            tenant_operator_authorization: self.host.ports().tenant_operator_authorization.clone(),
            membership_configured: self.host.ports().engine_membership().is_some(),
            packages,
            packages_truncated,
            workflows: Arc::clone(&self.workflows),
            versioned_workflows: Arc::clone(&self.versioned_workflows),
            source_workflows: Arc::clone(&self.source_workflows),
            workflow_registry_ledger: Arc::clone(&self.workflow_registry_ledger),
            runtime_config: Arc::clone(&self.runtime_config),
            workflow_registry: self.workflow_registry.clone(),
            definition_loader: self.definition_loader.clone(),
            definition_loads: Arc::clone(&self.definition_loads),
            workflow_extensions: self.workflow_extensions.clone(),
            plugin_status_provider: self.plugin_status_provider.clone(),
            #[cfg(any(test, feature = "testing", feature = "protocol"))]
            volatile_cleanup: self.host.volatile_cleanup().cloned(),
        }
    }

    /// Mounts a workflow authoring/execution extension before the Host starts serving.
    ///
    /// The extension registry is part of the common Host composition. It does not change
    /// worker streams or lifecycle; it supplies owner-specific registration and execution
    /// dispatch for workflow modules installed in this SDK build.
    /// Mounts a workflow extension before the runtime begins serving requests.
    pub fn mount_workflow_extension(
        &mut self,
        extension: WorkflowExtension,
    ) -> Result<(), CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::Message {
                message: "workflow extensions can only be mounted before the runtime is serving"
                    .into(),
            });
        }
        self.workflow_extensions.mount(extension)
    }

    #[cfg(any(test, feature = "testing"))]
    /// Creates an in-memory runtime with built-in operators for tests.
    pub fn in_memory() -> Result<Self, CoreError> {
        let host = HostBuilder::in_memory()
            .log_sink(Arc::new(StderrLogSink))
            .builtins_all()
            .build()?;
        Self::from_host(host)
    }

    /// Creates a runtime using the Host settings in the supplied configuration.
    pub fn create(config: RuntimeConfig) -> Result<Self, CoreError> {
        let runtime_config = RuntimeConfigManager::from_config_with_origins(
            EngineRuntimeConfig::host_default(),
            ConfigOrigin::Default,
            &[("worker.concurrency", ConfigOrigin::DefaultDerived)],
        )?;
        let mut host = HostBuilder::new().load(config.host).build()?;
        let workflow_registry = host
            .store()
            .map(|store| DurableWorkflowRegistry::new(store.clone()));
        let entity_registry = host
            .store()
            .map(|store| DurableEntityRegistry::new(store.clone()));
        let workflow_call_worker = Arc::new(Mutex::new(None));
        let workflow_call_waiters = Arc::new(Mutex::new(WorkflowCallWaiterRegistry::default()));
        let source_workflows = Arc::new(Mutex::new(BTreeMap::new()));
        let entity_invoker = Arc::new(Mutex::new(None));
        let workflow_registry_ledger = Arc::new(Mutex::new(WorkflowRegistryLedger::default()));
        install_local_workflow_call_port(
            &mut host,
            workflow_registry.as_ref(),
            &workflow_call_worker,
            &workflow_call_waiters,
            &workflow_registry_ledger,
            &runtime_config,
        );
        install_local_entity_invocation(&mut host);
        update_local_entity_invoker(&host, &entity_invoker)?;
        install_local_event_source(
            &mut host,
            &workflow_call_worker,
            &source_workflows,
            &entity_invoker,
            &workflow_registry_ledger,
        );
        Ok(Self {
            host,
            decimal_expressions_enabled: true,
            runtime_config,
            runtime_config_reload_task: None,
            #[cfg(feature = "host")]
            process_memory_task: None,
            worker: None,
            worker_handle: None,
            worker_task: None,
            terminal_callback: None,
            workflows: Arc::default(),
            versioned_workflows: Arc::default(),
            workflow_registry_ledger,
            workflow_registry,
            definition_loader: None,
            definition_loads: WorkflowDefinitionLoadMap::default(),
            workflow_extensions: WorkflowExtensionRegistry::default(),
            entity_registry,
            workflow_call_worker,
            workflow_call_waiters,
            source_workflows,
            entity_invoker,
            plugin_status_provider: None,
        })
    }

    /// Creates a runtime with explicit Host and engine runtime settings.
    pub fn create_with_engine_config(
        config: RuntimeConfig,
        engine_config: EngineRuntimeConfig,
    ) -> Result<Self, CoreError> {
        let mut host = HostBuilder::new().load(config.host).build()?;
        let runtime_config = RuntimeConfigManager::from_config(engine_config)?;
        let workflow_registry = host
            .store()
            .map(|store| DurableWorkflowRegistry::new(store.clone()));
        let entity_registry = host
            .store()
            .map(|store| DurableEntityRegistry::new(store.clone()));
        let workflow_call_worker = Arc::new(Mutex::new(None));
        let workflow_call_waiters = Arc::new(Mutex::new(WorkflowCallWaiterRegistry::default()));
        let source_workflows = Arc::new(Mutex::new(BTreeMap::new()));
        let entity_invoker = Arc::new(Mutex::new(None));
        let workflow_registry_ledger = Arc::new(Mutex::new(WorkflowRegistryLedger::default()));
        install_local_workflow_call_port(
            &mut host,
            workflow_registry.as_ref(),
            &workflow_call_worker,
            &workflow_call_waiters,
            &workflow_registry_ledger,
            &runtime_config,
        );
        install_local_entity_invocation(&mut host);
        update_local_entity_invoker(&host, &entity_invoker)?;
        install_local_event_source(
            &mut host,
            &workflow_call_worker,
            &source_workflows,
            &entity_invoker,
            &workflow_registry_ledger,
        );
        Ok(Self {
            host,
            decimal_expressions_enabled: true,
            runtime_config,
            runtime_config_reload_task: None,
            #[cfg(feature = "host")]
            process_memory_task: None,
            worker: None,
            worker_handle: None,
            worker_task: None,
            terminal_callback: None,
            workflows: Arc::default(),
            versioned_workflows: Arc::default(),
            workflow_registry_ledger,
            workflow_registry,
            definition_loader: None,
            definition_loads: WorkflowDefinitionLoadMap::default(),
            workflow_extensions: WorkflowExtensionRegistry::default(),
            entity_registry,
            workflow_call_worker,
            workflow_call_waiters,
            source_workflows,
            entity_invoker,
            plugin_status_provider: None,
        })
    }

    /// Creates a runtime whose engine settings are loaded from a provider and reloaded over time.
    pub async fn create_with_provider(
        config: RuntimeConfig,
        provider: Arc<dyn RuntimeConfigProvider>,
        context: RuntimeConfigContext,
        reload_options: RuntimeConfigReloadOptions,
    ) -> Result<Self, CoreError> {
        let mut host = HostBuilder::new().load(config.host).build()?;
        let runtime_config =
            RuntimeConfigManager::from_provider(provider, context, reload_options).await?;
        let workflow_registry = host
            .store()
            .map(|store| DurableWorkflowRegistry::new(store.clone()));
        let entity_registry = host
            .store()
            .map(|store| DurableEntityRegistry::new(store.clone()));
        let workflow_call_worker = Arc::new(Mutex::new(None));
        let workflow_call_waiters = Arc::new(Mutex::new(WorkflowCallWaiterRegistry::default()));
        let source_workflows = Arc::new(Mutex::new(BTreeMap::new()));
        let entity_invoker = Arc::new(Mutex::new(None));
        let workflow_registry_ledger = Arc::new(Mutex::new(WorkflowRegistryLedger::default()));
        install_local_workflow_call_port(
            &mut host,
            workflow_registry.as_ref(),
            &workflow_call_worker,
            &workflow_call_waiters,
            &workflow_registry_ledger,
            &runtime_config,
        );
        install_local_entity_invocation(&mut host);
        update_local_entity_invoker(&host, &entity_invoker)?;
        install_local_event_source(
            &mut host,
            &workflow_call_worker,
            &source_workflows,
            &entity_invoker,
            &workflow_registry_ledger,
        );
        Ok(Self {
            host,
            decimal_expressions_enabled: true,
            runtime_config,
            runtime_config_reload_task: None,
            #[cfg(feature = "host")]
            process_memory_task: None,
            worker: None,
            worker_handle: None,
            worker_task: None,
            terminal_callback: None,
            workflows: Arc::default(),
            versioned_workflows: Arc::default(),
            workflow_registry_ledger,
            workflow_registry,
            definition_loader: None,
            definition_loads: WorkflowDefinitionLoadMap::default(),
            workflow_extensions: WorkflowExtensionRegistry::default(),
            entity_registry,
            workflow_call_worker,
            workflow_call_waiters,
            source_workflows,
            entity_invoker,
            plugin_status_provider: None,
        })
    }

    /// Creates a runtime around an already composed Host using default engine settings.
    pub fn from_host(host: Host) -> Result<Self, CoreError> {
        let runtime_config = RuntimeConfigManager::from_config_with_origins(
            EngineRuntimeConfig::host_default(),
            ConfigOrigin::Default,
            &[("worker.concurrency", ConfigOrigin::DefaultDerived)],
        )?;
        Self::from_host_with_runtime_manager(host, runtime_config)
    }

    /// Creates a runtime around a Host with explicit engine runtime settings.
    pub fn from_host_with_runtime_config(
        host: Host,
        engine_config: EngineRuntimeConfig,
    ) -> Result<Self, CoreError> {
        Self::from_host_with_runtime_manager(
            host,
            RuntimeConfigManager::from_config(engine_config)?,
        )
    }

    /// Builds the runtime around a manager created earlier, so components bound before the Host
    /// exists (connector ceilings) observe the same live configuration.
    pub fn from_host_with_runtime_manager(
        host: Host,
        runtime_config: Arc<RuntimeConfigManager>,
    ) -> Result<Self, CoreError> {
        Self::from_host_with_runtime_manager_and_plugin_status(host, runtime_config, None)
    }

    #[doc(hidden)]
    pub fn from_host_with_runtime_manager_and_plugin_status(
        host: Host,
        runtime_config: Arc<RuntimeConfigManager>,
        plugin_status_provider: Option<Arc<dyn HostPluginStatusProvider>>,
    ) -> Result<Self, CoreError> {
        Self::from_host_with_runtime_manager_and_plugin_status_and_decimal_policy(
            host,
            runtime_config,
            plugin_status_provider,
            true,
        )
    }

    #[doc(hidden)]
    pub fn from_host_with_runtime_manager_and_plugin_status_and_decimal_policy(
        mut host: Host,
        runtime_config: Arc<RuntimeConfigManager>,
        plugin_status_provider: Option<Arc<dyn HostPluginStatusProvider>>,
        decimal_expressions_enabled: bool,
    ) -> Result<Self, CoreError> {
        host.ports()
            .workflow_metrics
            .apply(runtime_config.try_config()?.observability.metrics.workflow);
        let workflow_registry = host
            .store()
            .map(|store| DurableWorkflowRegistry::new(store.clone()));
        let entity_registry = host
            .store()
            .map(|store| DurableEntityRegistry::new(store.clone()));
        let workflow_call_worker = Arc::new(Mutex::new(None));
        let workflow_call_waiters = Arc::new(Mutex::new(WorkflowCallWaiterRegistry::default()));
        let source_workflows = Arc::new(Mutex::new(BTreeMap::new()));
        let entity_invoker = Arc::new(Mutex::new(None));
        let workflow_registry_ledger = Arc::new(Mutex::new(WorkflowRegistryLedger::default()));
        install_local_workflow_call_port(
            &mut host,
            workflow_registry.as_ref(),
            &workflow_call_worker,
            &workflow_call_waiters,
            &workflow_registry_ledger,
            &runtime_config,
        );
        install_local_entity_invocation(&mut host);
        update_local_entity_invoker(&host, &entity_invoker)?;
        install_local_event_source(
            &mut host,
            &workflow_call_worker,
            &source_workflows,
            &entity_invoker,
            &workflow_registry_ledger,
        );
        Ok(Self {
            host,
            decimal_expressions_enabled,
            runtime_config,
            runtime_config_reload_task: None,
            #[cfg(feature = "host")]
            process_memory_task: None,
            worker: None,
            worker_handle: None,
            worker_task: None,
            terminal_callback: None,
            workflows: Arc::default(),
            versioned_workflows: Arc::default(),
            workflow_registry_ledger,
            workflow_registry,
            definition_loader: None,
            definition_loads: WorkflowDefinitionLoadMap::default(),
            workflow_extensions: WorkflowExtensionRegistry::default(),
            entity_registry,
            workflow_call_worker,
            workflow_call_waiters,
            source_workflows,
            entity_invoker,
            plugin_status_provider,
        })
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
