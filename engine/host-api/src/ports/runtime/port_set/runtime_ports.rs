//! Composition and lifecycle management for runtime capabilities.

use crate::configuration::DecisionBudgetConfig;
use crate::domain::context::Clock;
use crate::domain::state::RetentionPolicy;
use crate::domain::workflow::{LimitMode, LimitSet};
use crate::durable::{ExecutionCommandPort, InvocationPort};
use crate::entity::{EntityCommandOutboxPort, EntityInboxPort};
#[cfg(feature = "egress-policy")]
use crate::ports::TenantEgressPolicyPort;
use crate::ports::runtime::{
    BatchBufferPort, CacheControlPort, CacheProvider, CircuitBreakerStore, ConfigProvider,
    ConnectorEntry, DecisionTracePort, DurablePromisePort, EventIngressPort, EventPort,
    HumanTaskPort, LockPort, LogLevel, LogSink, MetricsSink, PublicationSink, QuarantineStorePort,
    ResourceLifecycle, RuntimeEventSink, RuntimeEventSource, SchedulerAdapter,
    SourceBindingRegistryPort, TelemetrySpanSink, TimerPort, WorkflowCallPort,
    WorkflowCircuitBreakerStore,
};
use crate::ports::{
    ArtifactStorePort, AssetResolverPort, BlobOffloadConfig, BlobStorePort, EntityHandlerPort,
    EntityInvocationPort, EntityStorePort, EventDeliveryPolicy, FlowControlStorePort,
    QueueObservationPort, RuntimeProfilePort, SchemaResolverPort, SecretProvider, SecretStorePort,
    StateStorePort, StreamDestinationPort, StreamHostLimits, StreamSourcePort,
    TenantOperatorAuthorizationPort, TenantQuotaLimits, ToolProvisioningPort,
};
use crate::telemetry::{
    DecisionTraceLevel, DecisionTraceLimits, NodeMetricsObserver, WorkflowMetricsControl,
};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Set of runtime capabilities installed into a composed host.
///
/// Optional fields describe available adapters; a missing field remains an
/// explicit capability gap for admission and execution paths to report.
/// [`RuntimePorts::default`] creates an empty set with domain defaults for
/// limits and delivery policies.
///
/// # Examples
///
/// ```
/// use flektor_contracts::ports::RuntimePorts;
///
/// let ports = RuntimePorts::default();
/// assert!(ports.control.is_none());
/// ```
#[derive(Clone)]
#[allow(missing_docs)]
pub struct RuntimePorts {
    pub control: Option<Arc<dyn ExecutionCommandPort>>,
    pub invocations: Option<Arc<dyn InvocationPort>>,
    pub lock: Option<Arc<dyn LockPort>>,
    pub cache: Option<Arc<dyn CacheProvider>>,
    pub circuit_breaker: Option<Arc<dyn CircuitBreakerStore>>,
    pub workflow_circuit_breaker: Option<Arc<dyn WorkflowCircuitBreakerStore>>,
    pub workflow: Option<Arc<dyn WorkflowCallPort>>,
    pub timer: Option<Arc<dyn TimerPort>>,
    pub scheduler: Option<Arc<dyn SchedulerAdapter>>,
    pub state: Option<Arc<dyn StateStorePort>>,
    pub flow_control: Option<Arc<dyn FlowControlStorePort>>,
    pub tenant_quota_defaults: TenantQuotaLimits,
    pub tenant_operator_authorization: Option<Arc<dyn TenantOperatorAuthorizationPort>>,
    pub tenant_default_organization: Option<String>,
    #[cfg(feature = "egress-policy")]
    pub tenant_egress_policy: Option<Arc<dyn TenantEgressPolicyPort>>,
    pub events: Option<Arc<dyn EventPort>>,
    pub event_ingress: Option<Arc<dyn EventIngressPort>>,
    pub event_source: Option<Arc<dyn RuntimeEventSource>>,
    pub batch_buffer: Option<Arc<dyn BatchBufferPort>>,
    pub source_bindings: Option<Arc<dyn SourceBindingRegistryPort>>,
    pub promises: Option<Arc<dyn DurablePromisePort>>,
    pub human_tasks: Option<Arc<dyn HumanTaskPort>>,
    pub quarantine: Option<Arc<dyn QuarantineStorePort>>,
    pub secrets: Option<Arc<dyn SecretProvider>>,
    pub secret_store: Option<Arc<dyn SecretStorePort>>,
    pub runtime_profiles: Option<Arc<dyn RuntimeProfilePort>>,
    pub blob_store: Option<Arc<dyn BlobStorePort>>,
    pub tool_provisioning: Option<Arc<dyn ToolProvisioningPort>>,
    pub artifact_store: Option<Arc<dyn ArtifactStorePort>>,
    pub stream_source: Option<Arc<dyn StreamSourcePort>>,
    pub stream_destination: Option<Arc<dyn StreamDestinationPort>>,
    pub stream_limits: StreamHostLimits,
    pub limits: LimitSet,
    /// Largest number of transitions of one execution that a completion may commit as one chain,
    /// counting the completing node. `0` and `1` disable inlining of pure successors.
    pub inline_chain_limit: usize,
    pub blob_offload: BlobOffloadConfig,
    pub retention: RetentionPolicy,
    pub event_sink: Option<Arc<dyn RuntimeEventSink>>,
    pub publication_sink: Option<Arc<dyn PublicationSink>>,
    pub span_sink: Option<Arc<dyn TelemetrySpanSink>>,
    pub workflow_metrics: WorkflowMetricsControl,
    pub node_metrics_observer: Option<Arc<dyn NodeMetricsObserver>>,
    pub span_sampling_enabled: bool,
    pub span_sampling_rate_basis_points: u16,
    pub telemetry_sink_timeout: Duration,
    pub log_sink: Option<Arc<dyn LogSink>>,
    pub minimum_log_level: Option<LogLevel>,
    pub summary_events_enabled: bool,
    pub metrics: Option<Arc<dyn MetricsSink>>,
    pub queue_observation: Option<Arc<dyn QueueObservationPort>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub decision_trace: Option<Arc<dyn DecisionTracePort>>,
    pub decision_trace_level: DecisionTraceLevel,
    pub decision_trace_limits: DecisionTraceLimits,
    pub decision_budget: DecisionBudgetConfig,
    pub event_delivery: EventDeliveryPolicy,
    pub cache_control: Option<Arc<dyn CacheControlPort>>,
    #[doc(hidden)]
    pub node_cache_policy_disabled: bool,
    pub config: Option<Arc<dyn ConfigProvider>>,
    pub schema_registry: Option<Arc<dyn SchemaResolverPort>>,
    pub asset_registry: Option<Arc<dyn AssetResolverPort>>,
    pub entity_store: Option<Arc<dyn EntityStorePort>>,
    pub entity_inbox: Option<Arc<dyn EntityInboxPort>>,
    pub entity_invocation: Option<Arc<dyn EntityInvocationPort>>,
    pub entity_command_outbox: Option<Arc<dyn EntityCommandOutboxPort>>,
    pub entity_handler: Option<Arc<dyn EntityHandlerPort>>,
    pub connector_ports: BTreeMap<String, ConnectorEntry>,
    pub available_extensions: BTreeSet<String>,
    pub resources: Vec<Arc<dyn ResourceLifecycle>>,
}
impl Default for RuntimePorts {
    fn default() -> Self {
        Self {
            control: None,
            invocations: None,
            lock: None,
            cache: None,
            circuit_breaker: None,
            workflow_circuit_breaker: None,
            workflow: None,
            timer: None,
            scheduler: None,
            state: None,
            flow_control: None,
            tenant_quota_defaults: TenantQuotaLimits::default(),
            tenant_operator_authorization: None,
            tenant_default_organization: Some("local".into()),
            #[cfg(feature = "egress-policy")]
            tenant_egress_policy: None,
            events: None,
            event_ingress: None,
            event_source: None,
            batch_buffer: None,
            source_bindings: None,
            promises: None,
            human_tasks: None,
            quarantine: None,
            secrets: None,
            secret_store: None,
            runtime_profiles: None,
            blob_store: None,
            tool_provisioning: None,
            artifact_store: None,
            stream_source: None,
            stream_destination: None,
            stream_limits: StreamHostLimits::default(),
            limits: LimitSet::default().with_mode(LimitMode::Enforce),
            inline_chain_limit: 0,
            blob_offload: BlobOffloadConfig::default(),
            retention: RetentionPolicy::default(),
            event_sink: None,
            publication_sink: None,
            span_sink: None,
            workflow_metrics: WorkflowMetricsControl::default(),
            node_metrics_observer: None,
            span_sampling_enabled: false,
            span_sampling_rate_basis_points: 10_000,
            telemetry_sink_timeout: Duration::from_secs(5),
            log_sink: None,
            minimum_log_level: None,
            summary_events_enabled: false,
            metrics: None,
            queue_observation: None,
            clock: None,
            decision_trace: None,
            decision_trace_level: DecisionTraceLevel::Off,
            decision_trace_limits: DecisionTraceLimits::default(),
            decision_budget: DecisionBudgetConfig::default(),
            event_delivery: EventDeliveryPolicy::default(),
            cache_control: None,
            node_cache_policy_disabled: false,
            config: None,
            schema_registry: None,
            asset_registry: None,
            entity_store: None,
            entity_inbox: None,
            entity_invocation: None,
            entity_command_outbox: None,
            entity_handler: None,
            connector_ports: BTreeMap::new(),
            available_extensions: BTreeSet::new(),
            resources: Vec::new(),
        }
    }
}

mod connections;
mod resources;

impl fmt::Debug for RuntimePorts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimePorts")
            .field(
                "control",
                &self.control.as_ref().map(|_| "<ExecutionCommandPort>"),
            )
            .field(
                "invocations",
                &self.invocations.as_ref().map(|_| "<InvocationPort>"),
            )
            .field("lock", &self.lock.as_ref().map(|_| "<LockPort>"))
            .field("cache", &self.cache.as_ref().map(|_| "<CacheProvider>"))
            .field(
                "circuit_breaker",
                &self
                    .circuit_breaker
                    .as_ref()
                    .map(|_| "<CircuitBreakerStore>"),
            )
            .field(
                "workflow_circuit_breaker",
                &self
                    .workflow_circuit_breaker
                    .as_ref()
                    .map(|_| "<WorkflowCircuitBreakerStore>"),
            )
            .field(
                "workflow",
                &self.workflow.as_ref().map(|_| "<WorkflowCallPort>"),
            )
            .field("timer", &self.timer.as_ref().map(|_| "<TimerPort>"))
            .field(
                "scheduler",
                &self.scheduler.as_ref().map(|_| "<SchedulerAdapter>"),
            )
            .field("state", &self.state.as_ref().map(|_| "<StateStorePort>"))
            .field(
                "tool_provisioning",
                &self
                    .tool_provisioning
                    .as_ref()
                    .map(|_| "<ToolProvisioningPort>"),
            )
            .field(
                "flow_control",
                &self.flow_control.as_ref().map(|_| "<FlowControlStorePort>"),
            )
            .field(
                "connector_ports",
                &self.connector_ports.keys().collect::<Vec<_>>(),
            )
            .field("events", &self.events.as_ref().map(|_| "<EventPort>"))
            .field(
                "event_ingress",
                &self.event_ingress.as_ref().map(|_| "<EventIngressPort>"),
            )
            .field(
                "event_source",
                &self.event_source.as_ref().map(|_| "<RuntimeEventSource>"),
            )
            .field(
                "batch_buffer",
                &self.batch_buffer.as_ref().map(|_| "<BatchBufferPort>"),
            )
            .field(
                "source_bindings",
                &self
                    .source_bindings
                    .as_ref()
                    .map(|_| "<SourceBindingRegistryPort>"),
            )
            .field(
                "promises",
                &self.promises.as_ref().map(|_| "<DurablePromisePort>"),
            )
            .field(
                "secrets",
                &self.secrets.as_ref().map(|_| "<SecretProvider>"),
            )
            .field(
                "secret_store",
                &self.secret_store.as_ref().map(|_| "<SecretStorePort>"),
            )
            .field(
                "blob_store",
                &self.blob_store.as_ref().map(|_| "<BlobStorePort>"),
            )
            .field(
                "artifact_store",
                &self.artifact_store.as_ref().map(|_| "<ArtifactStorePort>"),
            )
            .field(
                "stream_source",
                &self.stream_source.as_ref().map(|_| "<StreamSourcePort>"),
            )
            .field(
                "stream_destination",
                &self
                    .stream_destination
                    .as_ref()
                    .map(|_| "<StreamDestinationPort>"),
            )
            .field("stream_limits", &self.stream_limits)
            .field("limits", &self.limits)
            .field("blob_offload", &self.blob_offload)
            .field("retention", &self.retention)
            .field(
                "event_sink",
                &self.event_sink.as_ref().map(|_| "<RuntimeEventSink>"),
            )
            .field(
                "span_sink",
                &self.span_sink.as_ref().map(|_| "<TelemetrySpanSink>"),
            )
            .field("span_sampling_enabled", &self.span_sampling_enabled)
            .field(
                "span_sampling_rate_basis_points",
                &self.span_sampling_rate_basis_points,
            )
            .field("log_sink", &self.log_sink.as_ref().map(|_| "<LogSink>"))
            .field("minimum_log_level", &self.minimum_log_level)
            .field("summary_events_enabled", &self.summary_events_enabled)
            .field(
                "decision_trace",
                &self.decision_trace.as_ref().map(|_| "<DecisionTracePort>"),
            )
            .field("decision_budget", &self.decision_budget)
            .field("event_delivery", &self.event_delivery)
            .field(
                "cache_control",
                &self.cache_control.as_ref().map(|_| "<CacheControlPort>"),
            )
            .field("config", &self.config.as_ref().map(|_| "<ConfigProvider>"))
            .field(
                "schema_registry",
                &self
                    .schema_registry
                    .as_ref()
                    .map(|_| "<SchemaResolverPort>"),
            )
            .field(
                "asset_registry",
                &self.asset_registry.as_ref().map(|_| "<AssetResolverPort>"),
            )
            .field("available_extensions", &self.available_extensions)
            .field("resources", &self.resources.len())
            .finish()
    }
}
