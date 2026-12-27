//! Typed views that expose capability groups to runtime consumers.

use crate::configuration::DecisionBudgetConfig;
use crate::domain::context::Clock;
use crate::domain::error::CoreError;
use crate::domain::state::RetentionPolicy;
use crate::domain::workflow::LimitSet;
use crate::durable::{ExecutionCommandPort, InvocationPort};
use crate::entity::{EntityCommandOutboxPort, EntityInboxPort};
use crate::ports::runtime::port_set::RuntimePortSet;
use crate::ports::runtime::port_set::runtime_ports::RuntimePorts;
use crate::ports::runtime::{
    BatchBufferPort, CacheControlPort, CacheProvider, CircuitBreakerStore, ConfigProvider,
    DecisionTracePort, DurablePromisePort, EventIngressPort, EventPort, HumanTaskPort, LockPort,
    LogSink, MetricsSink, RuntimeEventSink, RuntimeEventSource, SchedulerAdapter,
    SourceBindingRegistryPort, TelemetrySpanSink, TimerPort, WorkflowCallPort,
    WorkflowCircuitBreakerStore,
};
use crate::ports::{
    ArtifactStorePort, AssetResolverPort, BlobOffloadConfig, BlobStorePort, EngineMembershipPort,
    EntityHandlerPort, EntityInvocationPort, EntityStorePort, EventDeliveryPolicy,
    FlowControlStorePort, QueueObservationPort, RuntimeProfilePort, SchemaResolverPort,
    SecretProvider, SecretStorePort, StateStorePort, StreamDestinationPort, StreamHostLimits,
    StreamSourcePort, ToolProvisioningPort,
};
use crate::telemetry::{DecisionTraceLevel, DecisionTraceLimits};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
pub struct DurablePorts<'a> {
    ports: &'a RuntimePorts,
}

#[derive(Debug)]
pub struct SuspensionPorts<'a> {
    ports: &'a RuntimePorts,
}

#[derive(Debug)]
pub struct TelemetryPorts<'a> {
    ports: &'a RuntimePorts,
}

#[derive(Debug)]
pub struct ExecutionPorts<'a> {
    ports: &'a RuntimePorts,
}

#[derive(Debug)]
pub struct StreamPorts<'a> {
    ports: &'a RuntimePorts,
}

impl<'a> StreamPorts<'a> {
    pub fn source(&self) -> Option<&'a dyn StreamSourcePort> {
        self.ports.stream_source.as_deref()
    }

    pub fn destination(&self) -> Option<&'a dyn StreamDestinationPort> {
        self.ports.stream_destination.as_deref()
    }

    pub fn limits(&self) -> &'a StreamHostLimits {
        &self.ports.stream_limits
    }
}

impl<'a> DurablePorts<'a> {
    pub fn control(&self) -> Option<&'a dyn ExecutionCommandPort> {
        self.ports.control.as_deref()
    }

    pub fn invocations(&self) -> Option<&'a dyn InvocationPort> {
        self.ports.invocations.as_deref()
    }

    pub fn lock(&self) -> Option<&'a dyn LockPort> {
        self.ports.lock.as_deref()
    }

    pub fn workflow(&self) -> Option<&'a dyn WorkflowCallPort> {
        self.ports.workflow.as_deref()
    }

    pub fn timer(&self) -> Option<&'a dyn TimerPort> {
        self.ports.timer.as_deref()
    }

    pub fn scheduler(&self) -> Option<&'a dyn SchedulerAdapter> {
        self.ports.scheduler.as_deref()
    }

    pub fn state(&self) -> Option<&'a dyn StateStorePort> {
        self.ports.state.as_deref()
    }

    pub fn flow_control(&self) -> Option<&'a dyn FlowControlStorePort> {
        self.ports.flow_control.as_deref()
    }

    pub fn events(&self) -> Option<&'a dyn EventPort> {
        self.ports.events.as_deref()
    }

    pub fn event_ingress(&self) -> Option<&'a dyn EventIngressPort> {
        self.ports.event_ingress.as_deref()
    }

    pub fn event_source(&self) -> Option<&'a dyn RuntimeEventSource> {
        self.ports.event_source.as_deref()
    }

    pub fn batch_buffer(&self) -> Option<&'a dyn BatchBufferPort> {
        self.ports.batch_buffer.as_deref()
    }

    pub fn source_bindings(&self) -> Option<&'a dyn SourceBindingRegistryPort> {
        self.ports.source_bindings.as_deref()
    }

    pub fn promises(&self) -> Option<&'a dyn DurablePromisePort> {
        self.ports.promises.as_deref()
    }

    pub fn human_tasks(&self) -> Option<&'a dyn HumanTaskPort> {
        self.ports.human_tasks.as_deref()
    }

    pub fn secrets(&self) -> Option<&'a dyn SecretProvider> {
        self.ports.secrets.as_deref()
    }

    pub fn secrets_arc(&self) -> Option<Arc<dyn SecretProvider>> {
        self.ports.secrets.clone()
    }

    pub fn clock(&self) -> Option<&'a dyn Clock> {
        self.ports.clock.as_deref()
    }

    pub fn queue_observation(&self) -> Option<&'a dyn QueueObservationPort> {
        self.ports.queue_observation.as_deref()
    }

    pub fn secret_store(&self) -> Option<&'a dyn SecretStorePort> {
        self.ports.secret_store.as_deref()
    }

    pub fn runtime_profiles(&self) -> Option<&'a dyn RuntimeProfilePort> {
        self.ports.runtime_profiles.as_deref()
    }

    pub fn blob_store(&self) -> Option<&'a dyn BlobStorePort> {
        self.ports.blob_store.as_deref()
    }

    pub fn tool_provisioning(&self) -> Option<&'a dyn ToolProvisioningPort> {
        self.ports.tool_provisioning.as_deref()
    }

    pub fn artifact_store(&self) -> Option<&'a dyn ArtifactStorePort> {
        self.ports.artifact_store.as_deref()
    }

    pub fn cache_control(&self) -> Option<&'a dyn CacheControlPort> {
        self.ports.cache_control.as_deref()
    }

    pub fn config(&self) -> Option<&'a dyn ConfigProvider> {
        self.ports.config.as_deref()
    }

    pub fn schema_registry(&self) -> Option<&'a dyn SchemaResolverPort> {
        self.ports.schema_registry.as_deref()
    }

    pub fn asset_registry(&self) -> Option<&'a dyn AssetResolverPort> {
        self.ports.asset_registry.as_deref()
    }

    pub fn entity_store(&self) -> Option<&'a dyn EntityStorePort> {
        self.ports.entity_store.as_deref()
    }

    pub fn entity_inbox(&self) -> Option<&'a dyn EntityInboxPort> {
        self.ports.entity_inbox.as_deref()
    }

    pub fn entity_invocation(&self) -> Option<&'a dyn EntityInvocationPort> {
        self.ports.entity_invocation.as_deref()
    }

    pub fn entity_command_outbox(&self) -> Option<&'a dyn EntityCommandOutboxPort> {
        self.ports.entity_command_outbox.as_deref()
    }

    pub fn entity_handler(&self) -> Option<&'a dyn EntityHandlerPort> {
        self.ports.entity_handler.as_deref()
    }

    pub fn engine_membership(&self) -> Option<Arc<dyn EngineMembershipPort>> {
        self.ports.engine_membership()
    }

    pub fn limits(&self) -> &'a LimitSet {
        &self.ports.limits
    }

    pub fn blob_offload(&self) -> &'a BlobOffloadConfig {
        &self.ports.blob_offload
    }

    pub fn retention(&self) -> &'a RetentionPolicy {
        &self.ports.retention
    }

    pub fn event_delivery(&self) -> &'a EventDeliveryPolicy {
        &self.ports.event_delivery
    }

    pub fn decision_budget(&self) -> &'a DecisionBudgetConfig {
        &self.ports.decision_budget
    }
}

impl<'a> SuspensionPorts<'a> {
    pub fn lock(&self) -> Option<&'a dyn LockPort> {
        self.ports.lock.as_deref()
    }

    pub fn control(&self) -> Option<&'a dyn ExecutionCommandPort> {
        self.ports.control.as_deref()
    }

    pub fn timer(&self) -> Option<&'a dyn TimerPort> {
        self.ports.timer.as_deref()
    }

    pub fn scheduler(&self) -> Option<&'a dyn SchedulerAdapter> {
        self.ports.scheduler.as_deref()
    }

    pub fn events(&self) -> Option<&'a dyn EventPort> {
        self.ports.events.as_deref()
    }

    pub fn promises(&self) -> Option<&'a dyn DurablePromisePort> {
        self.ports.promises.as_deref()
    }

    pub fn human_tasks(&self) -> Option<&'a dyn HumanTaskPort> {
        self.ports.human_tasks.as_deref()
    }
}

impl<'a> TelemetryPorts<'a> {
    pub fn event_sink(&self) -> Option<&'a dyn RuntimeEventSink> {
        self.ports.event_sink.as_deref()
    }

    pub fn span_sink(&self) -> Option<&'a dyn TelemetrySpanSink> {
        self.ports.span_sink.as_deref()
    }

    pub fn span_sampling_enabled(&self) -> bool {
        self.ports.span_sampling_enabled
    }

    pub fn span_sampling_rate_basis_points(&self) -> u16 {
        self.ports.span_sampling_rate_basis_points
    }

    pub fn sink_timeout(&self) -> Duration {
        self.ports.telemetry_sink_timeout
    }

    pub fn log_sink(&self) -> Option<&'a dyn LogSink> {
        self.ports.log_sink.as_deref()
    }

    pub fn metrics(&self) -> Option<&'a dyn MetricsSink> {
        self.ports.metrics.as_deref()
    }

    pub fn decision_trace(&self) -> Option<&'a dyn DecisionTracePort> {
        self.ports.decision_trace.as_deref()
    }

    pub fn decision_trace_level(&self) -> DecisionTraceLevel {
        self.ports.decision_trace_level
    }

    pub fn decision_trace_limits(&self) -> &'a DecisionTraceLimits {
        &self.ports.decision_trace_limits
    }
}

impl<'a> ExecutionPorts<'a> {
    pub fn cache(&self) -> Option<&'a dyn CacheProvider> {
        self.ports.cache.as_deref()
    }

    pub fn circuit_breaker(&self) -> Option<&'a dyn CircuitBreakerStore> {
        self.ports.circuit_breaker.as_deref()
    }

    pub fn workflow_circuit_breaker(&self) -> Option<&'a dyn WorkflowCircuitBreakerStore> {
        self.ports.workflow_circuit_breaker.as_deref()
    }

    pub fn workflow(&self) -> Option<&'a dyn WorkflowCallPort> {
        self.ports.workflow.as_deref()
    }

    pub fn state(&self) -> Option<&'a dyn StateStorePort> {
        self.ports.state.as_deref()
    }

    pub fn blob_store(&self) -> Option<&'a dyn BlobStorePort> {
        self.ports.blob_store.as_deref()
    }

    pub fn artifact_store(&self) -> Option<&'a dyn ArtifactStorePort> {
        self.ports.artifact_store.as_deref()
    }

    pub fn cache_control(&self) -> Option<&'a dyn CacheControlPort> {
        self.ports.cache_control.as_deref()
    }

    pub fn cache_control_arc(&self) -> Option<Arc<dyn CacheControlPort>> {
        self.ports.cache_control.clone()
    }

    pub fn limits(&self) -> &'a LimitSet {
        &self.ports.limits
    }

    pub fn event_delivery(&self) -> &'a EventDeliveryPolicy {
        &self.ports.event_delivery
    }

    pub fn decision_budget(&self) -> &'a DecisionBudgetConfig {
        &self.ports.decision_budget
    }
}

impl RuntimePorts {
    /// Borrows the streaming port view without checking for a required subset.
    pub fn streaming(&self) -> StreamPorts<'_> {
        StreamPorts { ports: self }
    }

    /// Borrows the streaming view after verifying the requested ports are present.
    pub fn streaming_for(&self, required: &RuntimePortSet) -> Result<StreamPorts<'_>, CoreError> {
        self.ensure_required_view("stream", required)?;
        Ok(StreamPorts { ports: self })
    }

    /// Borrows the durable storage port view.
    pub fn durable(&self) -> Result<DurablePorts<'_>, CoreError> {
        Ok(DurablePorts { ports: self })
    }

    /// Borrows the durable view after verifying the requested ports are present.
    pub fn durable_for(&self, required: &RuntimePortSet) -> Result<DurablePorts<'_>, CoreError> {
        self.ensure_required_view("durable", required)?;
        Ok(DurablePorts { ports: self })
    }

    /// Borrows the suspension port view.
    pub fn suspension(&self) -> Result<SuspensionPorts<'_>, CoreError> {
        Ok(SuspensionPorts { ports: self })
    }

    /// Borrows the suspension view after verifying the requested ports are present.
    pub fn suspension_for(
        &self,
        required: &RuntimePortSet,
    ) -> Result<SuspensionPorts<'_>, CoreError> {
        self.ensure_required_view("suspension", required)?;
        Ok(SuspensionPorts { ports: self })
    }

    /// Borrows the telemetry port view.
    pub fn telemetry(&self) -> Result<TelemetryPorts<'_>, CoreError> {
        Ok(TelemetryPorts { ports: self })
    }

    /// Borrows the telemetry view after verifying the requested ports are present.
    pub fn telemetry_for(
        &self,
        required: &RuntimePortSet,
    ) -> Result<TelemetryPorts<'_>, CoreError> {
        self.ensure_required_view("telemetry", required)?;
        Ok(TelemetryPorts { ports: self })
    }

    /// Borrows the execution port view.
    pub fn execution(&self) -> Result<ExecutionPorts<'_>, CoreError> {
        Ok(ExecutionPorts { ports: self })
    }

    /// Borrows the execution view after verifying the requested ports are present.
    pub fn execution_for(
        &self,
        required: &RuntimePortSet,
    ) -> Result<ExecutionPorts<'_>, CoreError> {
        self.ensure_required_view("execution", required)?;
        Ok(ExecutionPorts { ports: self })
    }

    fn ensure_required_view(
        &self,
        _view: &str,
        required: &RuntimePortSet,
    ) -> Result<(), CoreError> {
        let missing = self.missing_required_ports(required);
        if missing.is_empty() {
            return Ok(());
        }
        Err(CoreError::AdapterNotConfigured {
            adapter: format!(
                "{view} ports are not configured: {}",
                missing.join(", "),
                view = "<redacted>"
            ),
        })
    }
}
