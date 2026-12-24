//! Worker orchestration, job processing, and shutdown lifecycle.

use crate::contracts::ports::{DeploymentMutationIdentity, EngineMembershipState, PlacementPort};
use crate::contracts::telemetry::Metrics;
use crate::domain::context::WorkerDescriptor;
use tokio::time::Instant as TimeInstant;
use tokio::time::MissedTickBehavior as TimeMissedTickBehavior;
use tokio::time::interval as TimeInterval;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;
use tokio::time::timeout_at as TimeTimeoutAt;

use crate::application::plan::Options as PlannerOptions;
use crate::application::plan::WorkflowCompiler;
use crate::application::validate::ValidatedDocumentCache;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::clock::SystemClock;
use crate::config::{
    DEFAULT_EVENT_DISPATCH_LIMIT, DEFAULT_IDLE_RECEIVE_WAIT_MS, DEFAULT_OUTBOX_SWEEP_INTERVAL_MS,
    DEFAULT_RECEIVE_BATCH_SIZE, EngineRuntimeConfig, RuntimeConfigError, WorkerConfig,
};
use crate::contracts::ports::Registry;
use crate::contracts::ports::{
    AuthorizationDecision, AuthorizationDenyReason, AuthorizationMode, AuthorizationPermission,
    AuthorizationRequest, AuthorizationResource,
};
use crate::contracts::ports::{CacheProvider, ResourceLifecycle, RuntimePorts};
use crate::contracts::ports::{ExecutionStore, IdGenerator, JobConsumer, JobDelivery, JobQueue};
use crate::domain::context::ExecutionContext;
use crate::domain::context::NodeContext;
use crate::domain::context::WorkerSelector;
use crate::domain::context::{Clock, ExecutionRef};
use crate::domain::error::{CoreError, StorageFailureKind};
use crate::domain::state::{ExecutionView, Job, JobKind};
use crate::domain::workflow::WorkflowStatus;
use crate::durable::router::RedactionPlanCacheRegistry;
use crate::engine::{Engine, EngineIdentityOptions, Options as EngineOptions};
use crate::engine::{EngineClusterMembershipStatus, configure_cas_retry_policy};
use crate::placement::PlacementEnforcement;
use crate::policy::admission::{AdmissionConfig, AdmissionController, ResourceRequest};
use crate::runtime_config_registry::MAX_RUNTIME_WORKER_CONCURRENCY;
use crate::worker::slot::DeliverySlot;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine_api::WorkflowExtensionRegistry;

mod lifecycle;
pub use lifecycle::{ShutdownOutcome, WorkerHandle, WorkerLifecycle};

mod admission;
mod control;
mod start;

pub struct Options {
    pub queue: Arc<dyn JobQueue>,
    pub consumer: Arc<dyn JobConsumer>,
    pub store: Arc<dyn ExecutionStore>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub registry: Arc<dyn Registry>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_gen: Option<Arc<dyn IdGenerator>>,
    pub ports: RuntimePorts,
    pub on_terminal: Option<TerminalCallback>,
    pub concurrency: usize,
    pub max_in_flight_activations: Option<usize>,
    pub claim_lease: Duration,
    pub owner_id: String,
    pub delivery_retry_delay: Duration,
    pub shutdown_grace: Duration,
    pub idle_receive_wait: Duration,
    pub receive_batch_size: usize,
    pub event_dispatch_limit: usize,
    pub outbox_sweep_interval: Duration,

    pub authorization: AuthorizationMode,

    pub placement: Option<Arc<dyn PlacementPort>>,

    pub worker_descriptor: Option<WorkerDescriptor>,

    pub placement_enforcement: PlacementEnforcement,
    pub planner: PlannerOptions,
}

pub type TerminalCallback =
    Arc<dyn Fn(&NodeContext, &ExecutionView) -> Result<(), CoreError> + Send + Sync>;

/// Ports and adapters a worker runs on, independent of its runtime configuration.
pub struct WorkerResources {
    pub queue: Arc<dyn JobQueue>,
    pub consumer: Arc<dyn JobConsumer>,
    pub store: Arc<dyn ExecutionStore>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub registry: Arc<dyn Registry>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_gen: Option<Arc<dyn IdGenerator>>,
    pub ports: RuntimePorts,
    pub authorization: AuthorizationMode,
    pub placement: Option<Arc<dyn PlacementPort>>,
    pub planner: PlannerOptions,
}

#[derive(Clone)]
struct PlacementGate {
    placement: Option<Arc<dyn PlacementPort>>,
    descriptor: Option<WorkerDescriptor>,
    enforcement: PlacementEnforcement,
}

impl Options {
    /// Builds worker options whose tunables come only from `config.worker`.
    ///
    /// This is the single source of the worker defaults. The worker descriptor and placement
    /// enforcement stay unset until a runtime configuration is applied
    /// with [`Options::apply_runtime_config`].
    #[must_use]
    pub fn from_config(config: &EngineRuntimeConfig, resources: WorkerResources) -> Self {
        resources.queue.set_capacity(config.queue.capacity);
        Self {
            queue: resources.queue,
            consumer: resources.consumer,
            store: resources.store,
            cache: resources.cache,
            registry: resources.registry,
            clock: resources.clock,
            id_gen: resources.id_gen,
            ports: {
                let ports = resources.ports;
                ports
                    .workflow_metrics
                    .apply(config.observability.metrics.workflow.clone());
                ports
            },
            on_terminal: None,
            concurrency: config.worker.concurrency,
            max_in_flight_activations: config.worker.max_in_flight_activations,
            claim_lease: config.worker.claim_lease(),
            owner_id: config.worker.owner_id.clone(),
            delivery_retry_delay: config.worker.delivery_retry_delay(),
            shutdown_grace: config.worker.shutdown_grace(),
            idle_receive_wait: Duration::from_millis(config.worker.idle_receive_wait_ms),
            receive_batch_size: config.worker.receive_batch_size,
            event_dispatch_limit: config.worker.event_dispatch_limit,
            outbox_sweep_interval: Duration::from_millis(config.worker.outbox_sweep_interval_ms),
            authorization: resources.authorization,
            placement: resources.placement,
            planner: resources.planner,
            worker_descriptor: None,
            placement_enforcement: PlacementEnforcement::default(),
        }
    }

    pub fn apply_runtime_config(
        &mut self,
        config: &EngineRuntimeConfig,
    ) -> Result<(), RuntimeConfigError> {
        config.validate()?;
        self.queue.set_capacity(config.queue.capacity);
        self.concurrency = config.worker.concurrency;
        self.max_in_flight_activations = config.worker.max_in_flight_activations;
        self.claim_lease = config.worker.claim_lease();
        self.owner_id.clone_from(&config.worker.owner_id);
        self.delivery_retry_delay = config.worker.delivery_retry_delay();
        self.shutdown_grace = config.worker.shutdown_grace();
        self.idle_receive_wait = Duration::from_millis(config.worker.idle_receive_wait_ms);
        self.receive_batch_size = config.worker.receive_batch_size;
        self.event_dispatch_limit = config.worker.event_dispatch_limit;
        self.outbox_sweep_interval = Duration::from_millis(config.worker.outbox_sweep_interval_ms);
        self.placement_enforcement = config.placement.enforcement;
        let now = self
            .clock
            .as_ref()
            .map_or_else(|| SystemClock.now(), |clock| clock.now());
        self.worker_descriptor = Some(config.worker.descriptor(now));
        self.ports.blob_offload = config.blob_offload.clone();
        self.ports.retention = config
            .retention
            .clone()
            .normalize()
            .map_err(|error| RuntimeConfigError::Retention(error.to_string()))?;
        self.ports.limits = config
            .limits
            .clone()
            .normalize()
            .map_err(|error| RuntimeConfigError::Limits(error.to_string()))?;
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
        self.ports.minimum_log_level = config.observability.minimum_log_level;
        self.ports.summary_events_enabled = config.observability.summary_events_enabled;
        Metrics::configure_workflow_label_limit(config.observability.max_workflow_labels);
        WorkflowCompiler::global().set_capacity(config.workflow_compiler_capacity);
        ValidatedDocumentCache::global().set_capacity(config.validated_document_capacity);
        RedactionPlanCacheRegistry::set_capacity(config.redaction_plan_capacity);
        configure_cas_retry_policy(&config.cas_retry_policy);
        Ok(())
    }
}

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Claims and executes durable work with bounded concurrency and graceful shutdown.
///
/// The orchestrator owns worker admission, in-flight accounting, claim
/// lifecycle, and resource shutdown. Workflow semantics remain in the runtime
/// engine, while the host supplies durable queue and execution ports.
///
/// # Invariants
///
/// - New admissions stop before graceful draining begins.
/// - Each owned claim is completed, released, or recovered exactly once.
/// - Running activations remain bounded by configured concurrency, and admitted activations,
///   including those suspended on external capability calls, by `maxInFlightActivations`.
/// - Cancellation is not reported as successful completion.
/// - Resource shutdown is idempotent.
///
/// # Errors
///
/// Construction and run methods return [`CoreError`] when required ports,
/// admission settings, or worker operations fail.
///
/// # Examples
///
/// ```no_run
/// use flektor_runtime::execution::Orchestrator;
///
/// fn worker_is_host_managed(worker: &Orchestrator) {
///     let _worker = worker;
/// }
/// ```
pub struct Orchestrator {
    engine: Arc<Engine>,
    consumer: Arc<dyn JobConsumer>,
    on_terminal: Option<TerminalCallback>,
    delivery_retry_delay: Duration,
    shutdown_grace: Duration,
    delivery_failures: Arc<AtomicUsize>,
    outbox_recovered: Arc<AtomicUsize>,
    admission: CancellationToken,
    work: CancellationToken,
    in_flight: Arc<AtomicUsize>,
    drain_notify: Arc<Notify>,
    resources: Arc<Vec<Arc<dyn ResourceLifecycle>>>,
    resources_quiesced: Arc<AtomicBool>,
    resources_shutdown: Arc<AtomicBool>,
    lifecycle: Arc<AtomicUsize>,
    admission_controller: Arc<AdmissionController>,
    max_in_flight_activations: AtomicUsize,
    idle_receive_wait: Duration,
    receive_batch_size: usize,
    event_dispatch_limit: usize,
    outbox_sweep_interval: Duration,

    placement: Option<Arc<dyn PlacementPort>>,
    worker_descriptor: Option<WorkerDescriptor>,
    placement_enforcement: PlacementEnforcement,
    authorization: AuthorizationMode,
}

impl Orchestrator {
    pub fn new(options: Options) -> Result<Self, CoreError> {
        Self::new_with_workflow_extensions(options, WorkflowExtensionRegistry::default())
    }

    pub fn new_with_workflow_extensions(
        options: Options,
        workflow_extensions: WorkflowExtensionRegistry,
    ) -> Result<Self, CoreError> {
        Self::new_with_workflow_extensions_and_identity(
            options,
            workflow_extensions,
            EngineIdentityOptions::default(),
        )
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Published constructor signature is deferred to CQ-1 WP5"
    )]
    pub fn new_with_workflow_extensions_and_identity(
        options: Options,
        workflow_extensions: WorkflowExtensionRegistry,
        engine_identity: EngineIdentityOptions,
    ) -> Result<Self, CoreError> {
        let concurrency = options.concurrency.max(1);
        let resources = Arc::new(options.ports.resources.clone());
        let admission_controller = AdmissionController::new(AdmissionConfig::resizable(
            concurrency,
            MAX_RUNTIME_WORKER_CONCURRENCY,
        ))
        .map_err(|error| CoreError::Message {
            message: error.into(),
        })?;
        Metrics::worker_admission_limit(admission_controller.limit());
        let max_in_flight_activations = Self::max_in_flight_bound(
            options.max_in_flight_activations,
            admission_controller.limit(),
        );
        let engine = Engine::new_with_workflow_extensions_and_identity(
            EngineOptions {
                store: options.store,
                queue: options.queue,
                registry: options.registry,
                cache: options.cache,
                clock: options.clock,
                id_gen: options.id_gen,
                ports: options.ports,
                claim_lease: options.claim_lease,
                owner_id: options.owner_id,
                planner: options.planner,
            },
            workflow_extensions,
            &engine_identity,
        )?;
        Ok(Self {
            engine: Arc::new(engine),
            consumer: options.consumer,
            on_terminal: options.on_terminal,
            delivery_retry_delay: if options.delivery_retry_delay.is_zero() {
                Duration::from_millis(200)
            } else {
                options.delivery_retry_delay
            },
            shutdown_grace: if options.shutdown_grace.is_zero() {
                SHUTDOWN_GRACE
            } else {
                options.shutdown_grace
            },
            delivery_failures: Arc::new(AtomicUsize::new(0)),
            outbox_recovered: Arc::new(AtomicUsize::new(0)),
            admission: CancellationToken::new(),
            work: CancellationToken::new(),
            in_flight: Arc::new(AtomicUsize::new(0)),
            drain_notify: Arc::new(Notify::new()),
            resources,
            resources_quiesced: Arc::new(AtomicBool::new(false)),
            resources_shutdown: Arc::new(AtomicBool::new(false)),
            lifecycle: Arc::new(AtomicUsize::new(WorkerLifecycle::Starting as usize)),
            admission_controller,
            max_in_flight_activations: AtomicUsize::new(max_in_flight_activations),
            idle_receive_wait: if options.idle_receive_wait.is_zero() {
                Duration::from_millis(DEFAULT_IDLE_RECEIVE_WAIT_MS)
            } else {
                options.idle_receive_wait
            },
            receive_batch_size: options.receive_batch_size.max(DEFAULT_RECEIVE_BATCH_SIZE),
            event_dispatch_limit: options
                .event_dispatch_limit
                .max(DEFAULT_EVENT_DISPATCH_LIMIT),
            outbox_sweep_interval: if options.outbox_sweep_interval.is_zero() {
                Duration::from_millis(DEFAULT_OUTBOX_SWEEP_INTERVAL_MS)
            } else {
                options.outbox_sweep_interval
            },
            placement: options.placement,
            worker_descriptor: options.worker_descriptor,
            placement_enforcement: options.placement_enforcement,
            authorization: options.authorization,
        })
    }

    pub fn handle(&self) -> WorkerHandle {
        WorkerHandle {
            admission: self.admission.clone(),
            work: self.work.clone(),
            in_flight: self.in_flight.clone(),
            drain_notify: self.drain_notify.clone(),
            resources: self.resources.clone(),
            resources_quiesced: self.resources_quiesced.clone(),
            resources_shutdown: self.resources_shutdown.clone(),
            lifecycle: self.lifecycle.clone(),
        }
    }

    /// Returns the current admission limit after runtime configuration is applied.
    pub fn effective_concurrency(&self) -> usize {
        self.admission_controller.limit()
    }

    fn max_in_flight_bound(configured: Option<usize>, admission_limit: usize) -> usize {
        configured
            .unwrap_or_else(|| WorkerConfig::derived_max_in_flight_activations(admission_limit))
            .max(admission_limit)
    }

    /// Returns the bound on admitted activations, including those suspended on external work.
    pub fn effective_max_in_flight_activations(&self) -> usize {
        self.max_in_flight_activations.load(Ordering::Acquire)
    }

    /// Returns the latest observed membership lease state and epoch.
    pub async fn membership_status(&self) -> (bool, Option<EngineMembershipState>, Option<u64>) {
        self.engine.membership_status().await
    }

    /// Returns bounded cluster membership counts without exposing registered instance IDs.
    pub async fn cluster_membership_status(&self) -> EngineClusterMembershipStatus {
        self.engine.cluster_membership_status().await
    }

    /// Reports whether the latest membership request could not reach its authority.
    pub fn membership_authority_unavailable(&self) -> bool {
        self.engine.membership_authority_unavailable()
    }

    pub async fn deployment_mutation_identity(&self) -> Option<DeploymentMutationIdentity> {
        self.engine.deployment_mutation_identity().await
    }

    pub async fn has_current_membership(&self) -> bool {
        self.engine.has_current_membership().await
    }

    pub fn apply_runtime_config(&self, config: &EngineRuntimeConfig) -> Result<(), CoreError> {
        config.validate().map_err(|error| CoreError::Message {
            message: error.to_string(),
        })?;
        self.engine.set_queue_capacity(config.queue.capacity);
        self.engine
            .apply_workflow_metrics(config.observability.metrics.workflow.clone());
        self.engine.apply_telemetry_config(
            config.telemetry.spans.enabled,
            config.telemetry.spans.sample_rate_basis_points,
        );
        WorkflowCompiler::global().set_capacity(config.workflow_compiler_capacity);
        ValidatedDocumentCache::global().set_capacity(config.validated_document_capacity);
        RedactionPlanCacheRegistry::set_capacity(config.redaction_plan_capacity);
        configure_cas_retry_policy(&config.cas_retry_policy);
        let effective_limit = self
            .admission_controller
            .set_limit(config.worker.concurrency);
        Metrics::worker_admission_limit(effective_limit);
        self.max_in_flight_activations.store(
            Self::max_in_flight_bound(config.worker.max_in_flight_activations, effective_limit),
            Ordering::Release,
        );
        Ok(())
    }

    pub fn delivery_failures(&self) -> usize {
        self.delivery_failures.load(Ordering::Relaxed)
    }

    pub fn outbox_recovered(&self) -> usize {
        self.outbox_recovered.load(Ordering::Relaxed)
    }

    async fn authorize(
        &self,
        context: &ExecutionContext,
        permission: AuthorizationPermission,
        resource_kind: &str,
        resource_id: &str,
    ) -> Result<(), CoreError> {
        let AuthorizationMode::Protected(provider) = &self.authorization else {
            return Ok(());
        };
        let correlation_id = if !context.invocation_id.trim().is_empty() {
            context.invocation_id.clone()
        } else if !context.execution.execution_id.trim().is_empty() {
            context.execution.execution_id.to_string()
        } else {
            resource_id.to_owned()
        };
        context
            .scope
            .validate()
            .map_err(|error| CoreError::ScopeInvalid {
                reason: error.to_string(),
            })?;
        let request = AuthorizationRequest {
            principal: context.principal.clone(),
            scope: context.scope.clone(),
            permission,
            resource: AuthorizationResource::new(resource_kind, resource_id)?,
            correlation_id,
        };
        request.validate()?;
        let decision = provider.authorize(request).await.map_err(|error| {
            CoreError::AuthorizationUnavailable {
                reason: error.code.to_string(),
            }
        })?;
        decision.validate_for(permission)?;
        match decision {
            AuthorizationDecision::Allow { .. } => Ok(()),
            AuthorizationDecision::Deny {
                decision_id,
                reason,
            } => match reason {
                AuthorizationDenyReason::PermissionDenied => Err(CoreError::AuthorizationDenied {
                    permission: permission.as_str().into(),
                    decision_id,
                }),
                AuthorizationDenyReason::ScopeNotFound => Err(CoreError::ScopeNotFound),
                AuthorizationDenyReason::Unavailable => Err(CoreError::AuthorizationUnavailable {
                    reason: "provider returned unavailable".into(),
                }),
                AuthorizationDenyReason::InvalidRequest => Err(CoreError::ScopeInvalid {
                    reason: "provider rejected the product scope".into(),
                }),
            },
        }
    }

    pub async fn handle_job(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.engine.handle_job(context, job).await
    }

    pub async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowRead,
            "execution",
            &execution.execution_id,
        )
        .await?;
        self.engine.load(context, execution).await
    }

    /// Reads the status of `execution` without cloning its view. Unlike [`Orchestrator::load`],
    /// it does not validate execution pins; callers load the full view before acting on it.
    #[doc(hidden)]
    pub async fn load_status(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<WorkflowStatus>, CoreError> {
        self.authorize(
            &context.execution,
            AuthorizationPermission::WorkflowRead,
            "execution",
            &execution.execution_id,
        )
        .await?;
        Ok(self
            .engine
            .load_delivery_view(context, execution)
            .await?
            .map(|view| view.status))
    }

    pub async fn run_worker(&self, context: &NodeContext) -> Result<ShutdownOutcome, CoreError> {
        let outcome = self.process_jobs(context).await;
        if outcome.is_err() {
            self.lifecycle
                .store(WorkerLifecycle::Failed as usize, Ordering::Release);
        }
        outcome
    }

    async fn process_jobs(&self, context: &NodeContext) -> Result<ShutdownOutcome, CoreError> {
        self.engine.ensure_membership(context).await?;
        let _ = self.engine.drain_flow_control_releases(context).await;
        self.engine.recover_artifact_promotions(context).await?;
        self.engine.recover_event_ingress(context).await?;
        if self.admission.is_cancelled() {
            self.quiesce_resources();
        }
        let mut joins = JoinSet::new();

        if context.is_cancelled() {
            self.admission.cancel();
            self.work.cancel();
        }

        let gate = PlacementGate {
            placement: self.placement.clone(),
            descriptor: self.worker_descriptor.clone(),
            enforcement: self.placement_enforcement,
        };
        if let Some(placement) = &gate.placement
            && let Some(descriptor) = &gate.descriptor
        {
            placement.register(context, descriptor.clone()).await?;
        }

        self.lifecycle
            .store(WorkerLifecycle::Running as usize, Ordering::Release);

        let linker = {
            let host = context.cancellation.clone();
            let admission = self.admission.clone();
            let work = self.work.clone();
            tokio::spawn(async move {
                host.cancelled().await;
                admission.cancel();
                work.cancel();
            })
        };

        let sweeper = {
            let engine = self.engine.clone();
            let context = context.clone();
            let recovered = self.outbox_recovered.clone();
            let admission = self.admission.clone();
            let sweep_interval = self.outbox_sweep_interval;
            let event_dispatch_limit = self.event_dispatch_limit;
            tokio::spawn(async move {
                let mut ticker = TimeInterval(sweep_interval);
                ticker.set_missed_tick_behavior(TimeMissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        () = admission.cancelled() => break,
                        _ = ticker.tick() => {
                            let _ = engine.observe_durable_backlog(&context).await;
                            if let Ok(published) = engine.sweep_outbox(&context).await
                                && published > 0
                            {
                                recovered.fetch_add(published, Ordering::Relaxed);
                            }
                            let _ = engine
                                .dispatch_event_deliveries(&context, event_dispatch_limit)
                                .await;
                        }
                    }
                }
            })
        };

        let mut storage_is_away = false;
        loop {
            if self.admission.is_cancelled() {
                break;
            }

            let max_in_flight = self.max_in_flight_activations.load(Ordering::Acquire);
            if joins.len() >= max_in_flight {
                tokio::select! {
                    biased;
                    Some(_) = joins.join_next() => {}
                    () = self.admission.cancelled() => {
                        break;
                    }
                }
                continue;
            }
            let free_permits = self
                .admission_controller
                .limit()
                .saturating_sub(self.admission_controller.permits_in_use());
            let batch_limit = self
                .receive_batch_size
                .min(max_in_flight - joins.len())
                .min(free_permits)
                .max(1);
            let mut admission_permits = Vec::with_capacity(batch_limit);
            let admission_started = Instant::now();
            let admission_permit = self
                .admission_controller
                .acquire(&self.admission, ResourceRequest::default())
                .await;
            Metrics::worker_admission_wait(admission_started.elapsed().as_secs_f64());
            let Some(admission_permit) = admission_permit else {
                Metrics::worker_admission_saturated();
                break;
            };
            Metrics::admission_acquired();
            admission_permits.push(admission_permit);
            for _ in 1..batch_limit {
                let admission_started = Instant::now();
                let Some(permit) = self
                    .admission_controller
                    .acquire(&self.admission, ResourceRequest::default())
                    .await
                else {
                    Metrics::worker_admission_wait(admission_started.elapsed().as_secs_f64());
                    break;
                };
                Metrics::worker_admission_wait(admission_started.elapsed().as_secs_f64());
                Metrics::admission_acquired();
                admission_permits.push(permit);
            }
            let admitted_batch_size = admission_permits.len();

            match self
                .receive_while_reaping(context, &mut joins, admitted_batch_size)
                .await
            {
                ReceiveOutcome::Stopped(deliveries) => {
                    let error = CoreError::Cancelled;
                    for delivery in deliveries {
                        let _ = delivery
                            .control
                            .retry(context, &error, Duration::ZERO)
                            .await;
                    }
                    break;
                }
                ReceiveOutcome::Received(result) => {
                    let deliveries = match result {
                        Ok(deliveries) => deliveries,
                        Err(err) => {
                            if self.admission.is_cancelled() || context.is_cancelled() {
                                break;
                            }
                            // The heartbeat keeps this Host in the cluster after an outage, so the
                            // worker must also come back. The jobs are still in the storage.
                            if matches!(
                                err,
                                CoreError::Store { .. }
                                    | CoreError::StorageFailure(StorageFailureKind::Retryable)
                            ) {
                                if !storage_is_away {
                                    tracing::warn!("worker cannot receive jobs from the storage");
                                }
                                storage_is_away = true;
                                drop(admission_permits);
                                self.admission
                                    .run_until_cancelled(TimeSleep(self.delivery_retry_delay))
                                    .await;
                                continue;
                            }
                            return Err(err);
                        }
                    };
                    if storage_is_away {
                        tracing::info!("worker receives jobs from the storage again");
                        storage_is_away = false;
                    }
                    Metrics::worker_batch(deliveries.len(), admitted_batch_size);
                    if deliveries.is_empty() {
                        drop(admission_permits);
                        continue;
                    }
                    let mut permits = admission_permits.into_iter();
                    for delivery in deliveries {
                        let Some(admission_permit) = permits.next() else {
                            let error = CoreError::Message {
                                message: "provider returned more deliveries than were admitted"
                                    .into(),
                            };
                            delivery
                                .control
                                .retry(context, &error, self.delivery_retry_delay)
                                .await?;
                            continue;
                        };
                        let engine = self.engine.clone();
                        let mut delivery_context = context.clone();
                        delivery_context.cancellation = self.work.child_token();
                        let slot =
                            DeliverySlot::new(self.admission_controller.clone(), admission_permit);
                        delivery_context.executor_slot = Some(slot.clone());
                        let on_terminal = self.on_terminal.clone();
                        let retry_delay = self.delivery_retry_delay;
                        let gate = gate.clone();
                        let failures = self.delivery_failures.clone();
                        let in_flight = self.in_flight.clone();
                        let drain_notify = self.drain_notify.clone();
                        in_flight.fetch_add(1, Ordering::Relaxed);
                        Metrics::worker_in_flight(in_flight.load(Ordering::Acquire));

                        joins.spawn(async move {
                            let _guard = InFlightGuard {
                                in_flight,
                                drain_notify,
                            };
                            let result = process_delivery(
                                &engine,
                                &delivery_context,
                                delivery,
                                on_terminal.as_ref(),
                                retry_delay,
                                &gate,
                            )
                            .await;
                            slot.finish();
                            if result.is_err() {
                                failures.fetch_add(1, Ordering::Relaxed);
                            }
                        });
                    }
                }
            }
        }

        sweeper.abort();
        self.quiesce_resources();
        self.lifecycle
            .store(WorkerLifecycle::Draining as usize, Ordering::Release);

        self.engine.begin_membership_drain(context, None).await?;
        self.mark_draining(context).await;

        let mut outcome = ShutdownOutcome::default();
        let mut drained = 0usize;
        let shutdown_deadline = TimeInstant::now() + self.shutdown_grace;
        let timed_out = {
            let drain = async {
                while joins.join_next().await.is_some() {
                    drained += 1;
                }
            };
            TimeTimeoutAt(shutdown_deadline, drain).await.is_err()
        };
        outcome.drained = drained;
        let aborted = timed_out;
        if aborted {
            outcome.aborted = joins.len();
            joins.abort_all();
            while joins.join_next().await.is_some() {}
        }

        let sweep_context = context.detached();
        if let Ok(published) = self.engine.sweep_outbox(&sweep_context).await
            && published > 0
        {
            self.outbox_recovered
                .fetch_add(published, Ordering::Relaxed);
            outcome.outbox_published = published;
        }
        let _ = self
            .engine
            .dispatch_event_deliveries(&sweep_context, self.event_dispatch_limit)
            .await;

        if aborted {
            outcome.claims_released = self.engine.release_all_claims(&sweep_context).await;
        }

        let remaining = shutdown_deadline.saturating_duration_since(TimeInstant::now());
        let _ = self.shutdown_resources(remaining).await;
        self.engine.terminate_membership(&sweep_context).await?;

        self.lifecycle
            .store(WorkerLifecycle::Stopped as usize, Ordering::Release);

        linker.abort();
        Ok(outcome)
    }

    /// Waits for one batch without dropping or cancelling the receive. A consumer may lease or
    /// read jobs before it returns them, so ending an in-flight receive early can strand them: a
    /// PostgreSQL lease stays ownerless until it expires, and a Kafka message read before its
    /// offset is registered is not delivered again in that session. Completed deliveries are
    /// reaped meanwhile without touching the receive; the next poll starts once it returns, after
    /// at most the idle wait. Only shutdown cancels the receive, through a child token of its own
    /// context clone, and its result is then handed back to the queue.
    async fn receive_while_reaping(
        &self,
        context: &NodeContext,
        joins: &mut JoinSet<()>,
        limit: usize,
    ) -> ReceiveOutcome {
        let shutdown = context.cancellation.child_token();
        let mut receive_context = context.clone();
        receive_context.cancellation = shutdown.clone();
        let receive =
            self.consumer
                .receive_batch_wait(&receive_context, limit, self.idle_receive_wait);
        tokio::pin!(receive);
        loop {
            tokio::select! {
                biased;
                Some(_) = joins.join_next(), if !joins.is_empty() => {}
                () = self.admission.cancelled() => {
                    shutdown.cancel();
                    let deliveries = TimeTimeout(self.shutdown_grace, &mut receive)
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .unwrap_or_default();
                    return ReceiveOutcome::Stopped(deliveries);
                }
                result = &mut receive => {
                    if context.is_cancelled() {
                        return ReceiveOutcome::Stopped(result.unwrap_or_default());
                    }
                    return ReceiveOutcome::Received(result);
                }
            }
        }
    }

    fn quiesce_resources(&self) {
        if !self.resources_quiesced.swap(true, Ordering::AcqRel) {
            for resource in self.resources.iter() {
                resource.quiesce();
            }
        }
    }

    async fn mark_draining(&self, context: &NodeContext) {
        if let Some(placement) = &self.placement
            && let Some(descriptor) = &self.worker_descriptor
            && placement
                .set_draining(context, &descriptor.worker_id, true)
                .await
                .is_ok()
        {
            Metrics::placement_worker_draining(true);
        }
    }

    async fn shutdown_resources(&self, deadline: Duration) -> Result<(), CoreError> {
        if self.resources_shutdown.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        for resource in self.resources.iter() {
            resource.shutdown(deadline).await?;
        }
        Ok(())
    }
}

struct InFlightGuard {
    in_flight: Arc<AtomicUsize>,
    drain_notify: Arc<Notify>,
}

enum ReceiveOutcome {
    Received(Result<Vec<JobDelivery>, CoreError>),
    Stopped(Vec<JobDelivery>),
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Release);
        Metrics::worker_in_flight(self.in_flight.load(Ordering::Acquire));
        self.drain_notify.notify_one();
    }
}

async fn process_delivery(
    engine: &Engine,
    context: &NodeContext,
    delivery: JobDelivery,
    on_terminal: Option<&TerminalCallback>,
    retry_delay: Duration,
    gate: &PlacementGate,
) -> Result<(), CoreError> {
    let dispatch_started = Instant::now();
    let delivery_metadata = ExecutionContext {
        execution: delivery.job.execution.clone(),
        invocation_id: delivery.job.invocation_id.to_string(),
        namespace: delivery.job.namespace.clone(),
        environment: delivery.job.environment.clone(),
        ..Default::default()
    };
    let delivery_context = context.with_execution(
        &delivery.job.execution,
        &delivery.job.invocation_id,
        &delivery_metadata,
    );
    let before = match engine
        .load_delivery_view(&delivery_context, &delivery.job.execution)
        .await
    {
        Ok(snapshot) => snapshot,
        Err(err) => {
            delivery
                .control
                .retry(&delivery_context, &err, retry_delay)
                .await?;
            return Ok(());
        }
    };

    let workflow_call_cancellation = matches!(delivery.job.kind, JobKind::WorkflowCallCancellation);
    if !workflow_call_cancellation && gate.enforcement == PlacementEnforcement::Enforce {
        let pinned_build = before.as_ref().and_then(|view| view.deployment.as_ref());
        let deployment_compatible = pinned_build.is_none_or(|decision| {
            gate.descriptor
                .as_ref()
                .is_some_and(|descriptor| descriptor.build_id == decision.build_id)
        });
        let selector = before.as_ref().and_then(|view| {
            view.definition
                .node(&delivery.job.node.id)
                .and_then(|definition| definition.placement.as_ref())
                .or(view.definition.workflow.placement.as_ref())
        });
        let compatible = selector.is_none_or(|selector| {
            gate.descriptor.as_ref().is_some_and(|descriptor| {
                WorkerSelector::match_selector(selector, descriptor).matched
            })
        });
        if !compatible || !deployment_compatible {
            Metrics::placement_delivery_blocked();
            let error = if deployment_compatible {
                CoreError::Message {
                    message: format!("no matching worker for node '{}'", delivery.job.node.id),
                }
            } else {
                CoreError::NoCompatibleBuild
            };
            delivery
                .control
                .retry(&delivery_context, &error, retry_delay)
                .await?;
            return Ok(());
        }
    }

    if !workflow_call_cancellation
        && let Some(placement) = &gate.placement
        && let Some(descriptor) = &gate.descriptor
        && let Err(error) = placement
            .observe(&delivery_context, &descriptor.worker_id, engine.now())
            .await
    {
        delivery
            .control
            .retry(&delivery_context, &error, retry_delay)
            .await?;
        return Ok(());
    }

    Metrics::worker_dispatch_observed(dispatch_started.elapsed());
    if let Err(err) = Box::pin(engine.handle_job(&delivery_context, delivery.job.clone())).await {
        delivery
            .control
            .retry(&delivery_context, &err, retry_delay)
            .await?;
        return Ok(());
    }

    let after = match engine
        .load_delivery_view(&delivery_context, &delivery.job.execution)
        .await
    {
        Ok(Some(after)) => after,
        Ok(None) => {
            delivery
                .control
                .retry(
                    &delivery_context,
                    &CoreError::ExecutionNotFound,
                    retry_delay,
                )
                .await?;
            return Ok(());
        }
        Err(error) => {
            delivery
                .control
                .retry(&delivery_context, &error, retry_delay)
                .await?;
            return Ok(());
        }
    };
    let terminal = if after.status.is_terminal() {
        match engine
            .load_for_delivery(&delivery_context, &delivery.job.execution)
            .await
        {
            Ok(Some(terminal)) => Some(terminal),
            Ok(None) => {
                delivery
                    .control
                    .retry(
                        &delivery_context,
                        &CoreError::ExecutionNotFound,
                        retry_delay,
                    )
                    .await?;
                return Ok(());
            }
            Err(error) => {
                delivery
                    .control
                    .retry(&delivery_context, &error, retry_delay)
                    .await?;
                return Ok(());
            }
        }
    } else {
        None
    };
    if let Some(terminal) = &terminal
        && let Err(error) = engine.schedule_defers(&delivery_context, terminal).await
    {
        delivery
            .control
            .retry(&delivery_context, &error, retry_delay)
            .await?;
        return Ok(());
    }

    if let Err(error) = delivery.control.ack(&delivery_context).await {
        if matches!(&error, CoreError::StorageFailure(_)) {
            delivery
                .control
                .retry(&delivery_context, &error, retry_delay)
                .await?;
            return Ok(());
        }
        return Err(error);
    }

    if let Some(on_terminal) = on_terminal
        && let Some(terminal) = &terminal
    {
        let before_terminal = before
            .as_ref()
            .is_some_and(|snapshot| snapshot.status.is_terminal());
        if !before_terminal {
            on_terminal(&delivery_context, terminal)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
