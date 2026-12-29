use crate::application::plan::WorkflowCompiler;
use crate::domain::node::WakeReason as DomainWakeReason;

use crate::kernel::{complete, lifecycle, start, suspend};
use chrono::{DateTime, Utc};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use crate::application::plan as planner;
use crate::application::validate::ValidatedDocumentCache;
use crate::config::{EngineRuntimeConfig, RuntimeConfigError};
use crate::contracts::platform::ExecutionPlatform;
use crate::contracts::ports::RuntimePorts;
use crate::contracts::ports::{BuiltinRegistry, CacheProvider};
use crate::contracts::ports::{ExecutionStore, IdGenerator, JobQueue};
use crate::contracts::ports::{InvocationReceipt, Registry};
use crate::contracts::telemetry::Metrics;
use crate::control::BreakpointResumeMode;
use crate::domain::context::ExecutionContext;
use crate::domain::context::NodeContext;
use crate::domain::context::{Clock, ExecutionRef, ProfileSelector};
use crate::domain::error::CoreError;
use crate::domain::runtime::{Idempotency, RequestFingerprint};
use crate::domain::state::{
    ExecutionView, FeatureDecisionCatalogDigest, Job, RunResult, WakePayload,
};
use crate::domain::state::{
    FeatureDecisionSnapshot, HumanTaskCompletion, HumanTaskReceipt, HumanTaskView,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::{WorkflowDocument, WorkflowRegistration};
use crate::durable::router::RedactionPlanCacheRegistry;
use crate::engine::{
    Engine, EngineIdentityOptions, Options as EngineOptions, StartOptions as EngineStartOptions,
    configure_cas_retry_policy,
};
use crate::engine_api::WorkflowExtensionRegistry;
use crate::execution_platform::TokioPlatform;
use crate::local::Runner;
use crate::restart::{PreviewToken, RestartAsNewSelector, RestartPreview};

#[derive(Debug, Clone)]
pub enum Signal {
    Start {
        definition: WorkflowDocument,
        event: JsonMap,
        context: JsonMap,
        options: Box<StartOptions>,
    },
    Run {
        job: Job,
    },
    Wake {
        job: Job,
        reason: WakeReason,
        payload: WakePayload,
    },
    Compensate {
        job: Job,
    },
    Control(ControlCommand),
}

#[derive(Debug, Clone)]
pub enum ControlCommand {
    Pause {
        reason: String,
    },
    Resume,
    Cancel {
        reason: String,
    },
    Terminate {
        reason: String,
    },
    ResolveIncident {
        incident_id: u64,
        expected_revision: i64,
    },
    Rerun {
        from_node: Option<String>,
    },
    ResumeFromBreakpoint {
        node: String,
        mode: BreakpointResumeMode,
        reason: String,
    },

    PreviewRestart {
        up_to_sequence: u64,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        profile_override: Option<ProfileSelector>,
    },
    RestartFromPrefix {
        up_to_sequence: u64,

        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,

        preview_token: Option<PreviewToken>,
        profile_override: Option<ProfileSelector>,
        reason: String,
    },
    RestartAsNew {
        derive: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        reason: String,
    },
    ResetToPoint {
        up_to_sequence: u64,
        preview_token: PreviewToken,
        reason: String,
    },
    Reschedule {
        item_id: String,
        expected_revision: i64,
        run_at: DateTime<Utc>,
        reason: String,
        actor: String,
        idempotency_key: String,
    },
    Dequeue {
        item_id: String,
        expected_revision: i64,
        reason: String,
        actor: String,
        idempotency_key: String,
    },
    ResumeSaga,
    RepinExecution {
        expected_revision: i64,
    },
    WakeWait {
        node: String,
        payload: JsonMap,
    },
    CompleteHumanTask {
        task_id: String,
        completion: HumanTaskCompletion,
    },
    RejectHumanTask {
        task_id: String,
        completion: HumanTaskCompletion,
    },
    CancelHumanTask {
        task_id: String,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WakeReason {
    Timer,
    Event { event: String },
    Promise,
    Repeat,
    Timeout,
    Lock,
    HumanTask,
}

impl From<WakeReason> for DomainWakeReason {
    fn from(reason: WakeReason) -> Self {
        match reason {
            WakeReason::Timer => Self::Timer,
            WakeReason::Event { .. } => Self::Event,
            WakeReason::Promise => Self::Promise,
            WakeReason::Repeat => Self::Repeat,
            WakeReason::Timeout => Self::Timeout,
            WakeReason::Lock => Self::Lock,
            WakeReason::HumanTask => Self::HumanTask,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ExecutionResult {
    Started {
        execution: ExecutionRef,
        snapshot: Box<ExecutionView>,
    },
    Applied {
        snapshot: Box<ExecutionView>,
    },

    Previewed {
        execution: ExecutionRef,
        preview: Box<RestartPreview>,
    },
    Finished(Box<RunResult>),
}

impl ExecutionResult {
    pub fn execution_id(&self) -> &str {
        match self {
            Self::Started { execution, .. } | Self::Previewed { execution, .. } => {
                &execution.execution_id
            }
            Self::Applied { snapshot } => &snapshot.execution.execution_id,
            Self::Finished(result) => &result.execution.execution_id,
        }
    }

    pub fn snapshot(&self) -> Option<&ExecutionView> {
        match self {
            Self::Started { snapshot, .. } | Self::Applied { snapshot } => Some(snapshot),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    pub include_node_outputs: bool,
    pub timeout_ms: Option<u64>,
    pub execution: Option<ExecutionRef>,
    pub metadata: ExecutionContext,
    pub variables: JsonMap,
    pub idempotency: Idempotency,
    pub keyless_bucket_count: Option<u16>,
    pub keyless_bucket: Option<u16>,
    pub fingerprint: Option<RequestFingerprint>,
    pub idempotency_expires_at: Option<DateTime<Utc>>,
    pub profile: Option<ProfileSelector>,
    pub runtime_config_revision: Option<String>,
    pub runtime_config_fingerprint: Option<String>,
    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: FeatureDecisionSnapshot,
}

pub struct KernelContext<'a> {
    pub ctx: &'a NodeContext,
    pub execution: ExecutionRef,
    pub signal: Signal,
}

impl<'a> KernelContext<'a> {
    pub fn new(ctx: &'a NodeContext, execution: ExecutionRef, signal: Signal) -> Self {
        Self {
            ctx,
            execution,
            signal,
        }
    }

    pub fn start(ctx: &'a NodeContext, signal: Signal) -> Self {
        Self {
            ctx,
            execution: ctx.execution.execution.clone(),
            signal,
        }
    }
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum KernelError {
    #[error("execution not found")]
    ExecutionNotFound,
    #[error("execution revision conflict")]
    ExecutionConflict,
    #[error("persisted workflow state is corrupted")]
    PersistedStateCorrupted,
    #[error("unsupported node: <redacted>")]
    UnsupportedNode(String),
    #[error("response node '<redacted>' unreachable")]
    UnreachableResponseNode(String),
    #[error("signal not supported by this driver: <redacted>")]
    UnsupportedSignal(String),
    #[error("<redacted>")]
    Other(String),
}

impl From<CoreError> for KernelError {
    fn from(err: CoreError) -> Self {
        match err {
            CoreError::ExecutionNotFound => Self::ExecutionNotFound,
            CoreError::ExecutionConflict => Self::ExecutionConflict,
            CoreError::Structured(error) if error.code == "PERSISTED_STATE_CORRUPTED" => {
                Self::PersistedStateCorrupted
            }
            CoreError::UnsupportedNode => Self::UnsupportedNode(String::new()),
            other => Self::Other(other.detail()),
        }
    }
}

impl KernelError {
    /// Returns the message together with the reason that the display text hides.
    pub fn detail(&self) -> String {
        match self {
            Self::UnsupportedNode(node) => ["unsupported node: ", node].concat(),
            Self::UnreachableResponseNode(node) => {
                ["response node '", node, "' unreachable"].concat()
            }
            Self::UnsupportedSignal(signal) => {
                ["signal not supported by this driver: ", signal].concat()
            }
            Self::Other(message) => message.clone(),
            other => other.to_string(),
        }
    }
}

pub struct DurableOptions {
    pub store: Arc<dyn ExecutionStore>,
    pub queue: Arc<dyn JobQueue>,
    pub registry: Arc<dyn Registry>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_generator: Option<Arc<dyn IdGenerator>>,
    pub ports: RuntimePorts,
    pub claim_lease: Duration,
    pub owner_id: String,
    pub planner: planner::Options,
}

pub struct InProcessOptions {
    pub registry: Arc<dyn Registry>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_generator: Option<Arc<dyn IdGenerator>>,
    pub ports: RuntimePorts,
    pub concurrency: usize,
    pub planner: planner::Options,
}

impl DurableOptions {
    pub fn apply_runtime_config(
        &mut self,
        config: &EngineRuntimeConfig,
    ) -> Result<(), RuntimeConfigError> {
        let limits = config.validated_limits()?;
        self.queue.set_capacity(config.queue.capacity);
        self.claim_lease = config.worker.claim_lease();
        self.owner_id.clone_from(&config.worker.owner_id);
        self.ports.blob_offload = config.blob_offload.clone();
        self.ports.retention = config
            .retention
            .clone()
            .normalize()
            .map_err(|error| RuntimeConfigError::Retention(error.to_string()))?;
        self.ports.limits = limits;
        self.ports.decision_trace_level = config.decision_trace.level;
        self.ports.decision_trace_limits = config.decision_trace.limits.clone();
        self.ports
            .workflow_metrics
            .apply(config.observability.metrics.workflow.clone());
        self.ports.span_sampling_enabled = config.telemetry.spans.enabled;
        self.ports.span_sampling_rate_basis_points =
            config.telemetry.spans.sample_rate_basis_points;
        self.ports.telemetry_sink_timeout =
            Duration::from_millis(config.observability.sink_timeout_ms);
        Metrics::configure_workflow_label_limit(config.observability.max_workflow_labels);
        WorkflowCompiler::global().set_capacity(config.workflow_compiler_capacity);
        ValidatedDocumentCache::global().set_capacity(config.validated_document_capacity);
        RedactionPlanCacheRegistry::set_capacity(config.redaction_plan_capacity);
        configure_cas_retry_policy(&config.cas_retry_policy);
        Ok(())
    }
}

impl InProcessOptions {
    pub fn apply_runtime_config(
        &mut self,
        config: &EngineRuntimeConfig,
    ) -> Result<(), RuntimeConfigError> {
        let limits = config.validated_limits()?;
        self.concurrency = config.worker.concurrency;
        self.ports.blob_offload = config.blob_offload.clone();
        self.ports.retention = config
            .retention
            .clone()
            .normalize()
            .map_err(|error| RuntimeConfigError::Retention(error.to_string()))?;
        self.ports.limits = limits;
        self.ports.decision_trace_level = config.decision_trace.level;
        self.ports.decision_trace_limits = config.decision_trace.limits.clone();
        self.ports
            .workflow_metrics
            .apply(config.observability.metrics.workflow.clone());
        self.ports.span_sampling_enabled = config.telemetry.spans.enabled;
        self.ports.span_sampling_rate_basis_points =
            config.telemetry.spans.sample_rate_basis_points;
        self.ports.telemetry_sink_timeout =
            Duration::from_millis(config.observability.sink_timeout_ms);
        Metrics::configure_workflow_label_limit(config.observability.max_workflow_labels);
        WorkflowCompiler::global().set_capacity(config.workflow_compiler_capacity);
        ValidatedDocumentCache::global().set_capacity(config.validated_document_capacity);
        RedactionPlanCacheRegistry::set_capacity(config.redaction_plan_capacity);
        configure_cas_retry_policy(&config.cas_retry_policy);
        Ok(())
    }
}

impl Default for InProcessOptions {
    fn default() -> Self {
        Self {
            registry: Arc::new(BuiltinRegistry::new()),
            cache: None,
            clock: None,
            id_generator: None,
            ports: RuntimePorts::default(),
            concurrency: 1,
            planner: planner::Options::default(),
        }
    }
}

pub(crate) enum Backend {
    Durable(Box<Engine>),
    InProcess(Box<Runner>),
}

/// Applies workflow signals through an in-process or durable execution backend.
///
/// The kernel dispatches start, run, wake, compensation, and control signals to
/// the appropriate lifecycle operation. Durable storage and queue effects are
/// supplied through [`DurableOptions`].
///
/// # Invariants
///
/// - Durable operations use the configured execution and queue ports.
/// - In-process execution does not claim durable persistence or suspension.
/// - Control and wake signals preserve execution identity and revision checks.
/// - Backend selection is explicit; there is no fallback between modes.
///
/// # Errors
///
/// Constructors and [`ExecutionKernel::apply`] return [`KernelError`] for
/// invalid configuration, unsupported signals, persistence conflicts, and
/// execution failures.
///
/// # Panics
///
/// Malformed workflow input and durable records must be returned as typed
/// errors, not panics.
///
/// # Examples
///
/// ```
/// use flektor_runtime::execution::{ExecutionKernel, InProcessOptions};
///
/// let kernel = ExecutionKernel::in_process(InProcessOptions::default()).unwrap();
/// assert!(!kernel.supports_suspension());
/// ```
pub struct ExecutionKernel {
    pub(crate) backend: Backend,
}

impl ExecutionKernel {
    pub fn durable(options: DurableOptions) -> Result<Self, KernelError> {
        Self::durable_with_execution_platform(options, Arc::new(TokioPlatform))
    }

    #[doc(hidden)]
    pub fn durable_with_workflow_extensions(
        options: DurableOptions,
        workflow_extensions: WorkflowExtensionRegistry,
    ) -> Result<Self, KernelError> {
        Self::durable_with_workflow_extensions_and_execution_platform(
            options,
            workflow_extensions,
            Arc::new(TokioPlatform),
        )
    }

    #[doc(hidden)]
    pub fn durable_with_execution_platform(
        options: DurableOptions,
        execution_platform: Arc<dyn ExecutionPlatform>,
    ) -> Result<Self, KernelError> {
        Self::durable_with_workflow_extensions_and_execution_platform(
            options,
            WorkflowExtensionRegistry::default(),
            execution_platform,
        )
    }

    #[doc(hidden)]
    pub fn durable_with_workflow_extensions_and_execution_platform(
        options: DurableOptions,
        workflow_extensions: WorkflowExtensionRegistry,
        execution_platform: Arc<dyn ExecutionPlatform>,
    ) -> Result<Self, KernelError> {
        let engine = Engine::new_with_workflow_extensions_and_platform(
            EngineOptions {
                store: options.store,
                queue: options.queue,
                registry: options.registry,
                cache: options.cache,
                clock: options.clock,
                id_gen: options.id_generator,
                ports: options.ports,
                claim_lease: options.claim_lease,
                owner_id: options.owner_id,
                planner: options.planner,
            },
            workflow_extensions,
            execution_platform,
            &EngineIdentityOptions::default(),
        )?;
        Ok(Self {
            backend: Backend::Durable(Box::new(engine)),
        })
    }

    pub fn in_process(options: InProcessOptions) -> Result<Self, KernelError> {
        Self::in_process_with_execution_platform(options, Arc::new(TokioPlatform))
    }

    #[doc(hidden)]
    pub fn in_process_with_execution_platform(
        options: InProcessOptions,
        execution_platform: Arc<dyn ExecutionPlatform>,
    ) -> Result<Self, KernelError> {
        let mut runner = Runner::new()
            .with_registry(options.registry)
            .with_ports(options.ports)
            .with_planner_options(options.planner)
            .with_concurrency(options.concurrency.max(1))
            .with_execution_platform(execution_platform);
        if let Some(cache) = options.cache {
            runner = runner.with_cache(cache);
        }
        if let Some(clock) = options.clock {
            runner = runner.with_clock(clock);
        }
        if let Some(id_gen) = options.id_generator {
            runner = runner.with_id_gen(id_gen);
        }
        Ok(Self {
            backend: Backend::InProcess(Box::new(runner)),
        })
    }

    pub fn supports_suspension(&self) -> bool {
        matches!(self.backend, Backend::Durable(_))
    }

    pub async fn apply(&self, ctx: KernelContext<'_>) -> Result<ExecutionResult, KernelError> {
        let KernelContext {
            ctx: node_ctx,
            execution,
            signal,
        } = ctx;
        match signal {
            Signal::Start {
                definition,
                event,
                context,
                options,
            } => {
                Box::pin(start::handle_start(
                    &self.backend,
                    node_ctx,
                    definition,
                    event,
                    context,
                    *options,
                ))
                .await
            }
            Signal::Run { job } => {
                Box::pin(complete::handle_complete(&self.backend, node_ctx, job)).await
            }
            Signal::Wake {
                job,
                reason,
                payload,
            } => {
                Box::pin(suspend::handle_wake(
                    &self.backend,
                    node_ctx,
                    job,
                    reason,
                    payload,
                ))
                .await
            }
            Signal::Compensate { job } => {
                Box::pin(suspend::handle_compensate(&self.backend, node_ctx, job)).await
            }
            Signal::Control(command) => {
                Box::pin(lifecycle::handle_control(
                    &self.backend,
                    node_ctx,
                    &execution,
                    command,
                ))
                .await
            }
        }
    }

    pub async fn start_registered_workflow(
        &self,
        context: &NodeContext,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        options: StartOptions,
    ) -> Result<InvocationReceipt, KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine
                .start_registered_workflow(
                    context,
                    registration,
                    input,
                    workflow_context,
                    engine_start_options(options),
                )
                .await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not start extension workflows".into(),
            )),
        }
    }

    pub async fn load(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine.load(ctx, execution).await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not persist execution views between signals".into(),
            )),
        }
    }

    pub async fn list_human_tasks(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine.list_human_tasks(ctx, execution).await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not persist human task views".into(),
            )),
        }
    }

    pub async fn complete_human_task(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine
                .complete_human_task(ctx, execution, task_id, completion)
                .await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not support durable human task commands".into(),
            )),
        }
    }

    pub async fn reject_human_task(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<(HumanTaskReceipt, ExecutionView), KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine
                .reject_human_task(ctx, execution, task_id, completion)
                .await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not support durable human task commands".into(),
            )),
        }
    }

    pub async fn cancel_human_task(
        &self,
        ctx: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<(HumanTaskReceipt, ExecutionView), KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine
                .cancel_human_task(ctx, execution, task_id, reason)
                .await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not support durable human task commands".into(),
            )),
        }
    }

    pub async fn sweep_unreferenced_blobs(
        &self,
        ctx: &NodeContext,
        live_hashes: &BTreeSet<String>,
        minimum_age: Duration,
    ) -> Result<usize, KernelError> {
        match &self.backend {
            Backend::Durable(engine) => Ok(engine
                .sweep_unreferenced_blobs(ctx, live_hashes, minimum_age)
                .await?),
            Backend::InProcess(_) => Err(KernelError::UnsupportedSignal(
                "in-process kernel does not own durable blob objects".into(),
            )),
        }
    }
}

pub(crate) fn engine_start_options(options: StartOptions) -> EngineStartOptions {
    EngineStartOptions {
        include_node_outputs: options.include_node_outputs,
        timeout_ms: options.timeout_ms,
        execution: options.execution,
        target: None,
        metadata: options.metadata,
        variables: options.variables,
        idempotency: options.idempotency,
        keyless_bucket_count: options.keyless_bucket_count,
        keyless_bucket: options.keyless_bucket,
        fingerprint: options.fingerprint,
        idempotency_expires_at: options.idempotency_expires_at,
        pinned_protocol: None,
        profile: options.profile,
        runtime_config_revision: options.runtime_config_revision,
        runtime_config_fingerprint: options.runtime_config_fingerprint,
        feature_decision_catalog_digest: options.feature_decision_catalog_digest,
        feature_decision_snapshot: options.feature_decision_snapshot,
        workflow_registration: None,
        graph_registration_binding: None,
    }
}

#[cfg(test)]
mod tests {
    use super::WakeReason;
    use crate::application::operators::BuiltinOperators;
    use crate::clock::TestIdGen;
    use crate::config::{EngineRuntimeConfig, RuntimeConfigError};
    use crate::contracts::ports::RuntimePorts;
    use crate::domain::context::ExecutionRef;
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::state::RunResult;
    use crate::domain::utils::JsonMap;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::kernel::engine::DomainWakeReason;
    use crate::kernel::engine::{
        DurableOptions, ExecutionKernel, ExecutionResult, InProcessOptions, KernelContext,
        KernelError, Signal, StartOptions,
    };
    use crate::local::volatile::{
        VolatileCache, VolatileClock, VolatileExecutionStore, VolatileJobQueue,
    };
    use crate::restart::RestartPreview;
    use crate::runtime_config::RUNTIME_CONFIG_APPLY_TEST_LOCK;
    use serde_json::{json, to_value};
    use std::sync::Arc;
    use std::time::Duration;

    fn definition() -> WorkflowDocument {
        WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "kernel-engine".into(),
                entry: vec!["mapping".into()],
                event_schema: Some(serde_json::from_value(json!({"type": "object"})).unwrap()),
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                ..Default::default()
            }],
        )
    }

    fn durable_options() -> DurableOptions {
        let queue = VolatileJobQueue::new(8);
        DurableOptions {
            store: VolatileExecutionStore::new(Some(queue.clone())),
            queue,
            registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
            cache: None,
            clock: None,
            id_generator: None,
            ports: RuntimePorts::default(),
            claim_lease: Duration::ZERO,
            owner_id: String::new(),
            planner: Default::default(),
        }
    }

    #[test]
    fn kernel_options_apply_runtime_configuration_and_optional_in_process_ports() {
        // Arrange
        let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
        let mut config = EngineRuntimeConfig::default();
        config.worker.concurrency = 3;
        config.worker.claim_lease_ms = 4_000;
        config.worker.owner_id = "configured".into();
        config.workflow_compiler_capacity = 3;
        config.validated_document_capacity = 5;
        config.observability.sink_timeout_ms = 250;

        let mut in_process = InProcessOptions {
            cache: Some(VolatileCache::new(None)),
            clock: Some(Arc::new(VolatileClock::default())),
            id_generator: Some(Arc::new(TestIdGen::default())),
            concurrency: 0,
            ..InProcessOptions::default()
        };
        let mut durable = durable_options();

        // Act
        in_process.apply_runtime_config(&config).unwrap();
        durable.apply_runtime_config(&config).unwrap();
        let in_process_sink_timeout = in_process.ports.telemetry_sink_timeout;
        let durable_sink_timeout = durable.ports.telemetry_sink_timeout;
        let kernel = ExecutionKernel::in_process(in_process).unwrap();
        let durable_kernel = ExecutionKernel::durable(durable).unwrap();

        // Assert
        assert!(!kernel.supports_suspension());
        assert!(durable_kernel.supports_suspension());
        assert_eq!(in_process_sink_timeout, Duration::from_millis(250));
        assert_eq!(durable_sink_timeout, Duration::from_millis(250));
    }

    #[test]
    fn installers_store_the_normalized_limits_and_keep_them_after_a_rejection() {
        // Arrange
        let _guard = RUNTIME_CONFIG_APPLY_TEST_LOCK.blocking_lock();
        let mut requested = EngineRuntimeConfig::default();
        requested.limits.transport_bytes = 1_000;
        requested.limits.view_bytes = 5_000;
        requested.limits.state_bytes = 5_000;
        let serialized = to_value(&requested).unwrap();
        let mut contradictory = requested.clone();
        contradictory.limits.event_bytes = 100;
        let effective = requested.limits.clone().normalize().unwrap();
        let mut in_process = InProcessOptions::default();
        let mut durable = durable_options();

        // Act
        in_process.apply_runtime_config(&requested).unwrap();
        durable.apply_runtime_config(&requested).unwrap();
        let in_process_rejection = in_process.apply_runtime_config(&contradictory);
        let durable_rejection = durable.apply_runtime_config(&contradictory);

        // Assert
        let rejected = Err(RuntimeConfigError::Limits(
            "limits are contradictory".into(),
        ));
        assert_eq!(in_process_rejection, rejected);
        assert_eq!(durable_rejection, rejected);
        assert_eq!(in_process.ports.limits, effective);
        assert_eq!(durable.ports.limits, effective);
        assert_eq!(to_value(&requested).unwrap(), serialized);
    }

    #[test]
    fn execution_result_covers_finished_preview_and_snapshot_absence() {
        let execution = ExecutionRef::new("result", "run-0").unwrap();
        let finished = ExecutionResult::Finished(Box::new(RunResult {
            execution: execution.clone(),
            ..RunResult::default()
        }));
        let preview: RestartPreview = serde_json::from_value(json!({
            "sourceExecution": {"executionId": "result", "runId": "run-0"},
            "sourceDefinitionFingerprint": "source",
            "targetDefinitionFingerprint": "target",
            "prefix": {"firstSequence": 0, "lastSequence": 0},
            "seed": 0,
            "entries": [],
            "blockers": [],
            "warnings": [],
            "token": {"digest": "digest", "expiresAt": "2030-01-01T00:00:00Z"}
        }))
        .unwrap();
        let previewed = ExecutionResult::Previewed {
            execution,
            preview: Box::new(preview),
        };

        // Act
        let finished_id = finished.execution_id().to_owned();
        let preview_id = previewed.execution_id().to_owned();

        // Assert
        assert_eq!(finished_id, "result");
        assert_eq!(preview_id, "result");
        assert!(finished.snapshot().is_none());
        assert!(previewed.snapshot().is_none());
    }

    #[tokio::test]
    async fn in_process_start_dispatches_to_the_runner_and_durable_load_dispatches_to_store() {
        // Arrange
        let kernel = ExecutionKernel::in_process(InProcessOptions {
            registry: Arc::new(BuiltinOperators::with_builtins().unwrap()),
            ..InProcessOptions::default()
        })
        .unwrap();
        let context = NodeContext::default();

        // Act
        let finished = kernel
            .apply(KernelContext::start(
                &context,
                Signal::Start {
                    definition: definition(),
                    event: JsonMap::new(),
                    context: JsonMap::new(),
                    options: Box::new(StartOptions::default()),
                },
            ))
            .await
            .unwrap();
        let durable = ExecutionKernel::durable(durable_options()).unwrap();
        let missing = durable
            .load(
                &context,
                &ExecutionRef::new("missing-execution", "missing-run").expect("valid identity"),
            )
            .await
            .unwrap();

        // Assert
        assert!(matches!(finished, ExecutionResult::Finished(_)));
        assert!(missing.is_none());
    }

    #[test]
    fn kernel_value_conversions_cover_all_wake_reasons_and_core_errors() {
        let reasons = [
            (WakeReason::Timer, "timer"),
            (
                WakeReason::Event {
                    event: "event".into(),
                },
                "event",
            ),
            (WakeReason::Promise, "promise"),
            (WakeReason::Repeat, "repeat"),
            (WakeReason::Timeout, "timeout"),
            (WakeReason::Lock, "lock"),
            (WakeReason::HumanTask, "human_task"),
        ];
        let converted = reasons
            .into_iter()
            .map(|(reason, _)| DomainWakeReason::from(reason))
            .collect::<Vec<_>>();

        assert!(matches!(converted[0], DomainWakeReason::Timer));
        assert!(matches!(converted[1], DomainWakeReason::Event));
        assert!(matches!(converted[2], DomainWakeReason::Promise));
        assert!(matches!(converted[3], DomainWakeReason::Repeat));
        assert!(matches!(converted[4], DomainWakeReason::Timeout));
        assert!(matches!(converted[5], DomainWakeReason::Lock));
        assert!(matches!(converted[6], DomainWakeReason::HumanTask));

        let errors = [
            KernelError::from(CoreError::ExecutionNotFound),
            KernelError::from(CoreError::ExecutionConflict),
            KernelError::from(CoreError::UnsupportedNode),
            KernelError::from(CoreError::Message {
                message: "other".into(),
            }),
        ];
        assert!(matches!(errors[0], KernelError::ExecutionNotFound));
        assert!(matches!(errors[1], KernelError::ExecutionConflict));
        assert!(matches!(errors[2], KernelError::UnsupportedNode(_)));
        assert!(matches!(errors[3], KernelError::Other(_)));
    }
}
