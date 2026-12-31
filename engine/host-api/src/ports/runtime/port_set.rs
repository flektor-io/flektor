//! Runtime capability names, sets, and host port composition.

use crate::domain::error::CoreError;
use crate::domain::node::NodeDefinition;
use crate::domain::workflow::WorkflowDocument;
use crate::ports::{OperatorDescriptor, OperatorRegistry};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Runtime capability requested by a workflow or supplied by a host adapter.
#[allow(missing_docs)]
pub enum RuntimePort {
    /// Execution command and state-transition authority.
    Control,
    /// Workflow invocation dispatch.
    Invocations,
    /// Distributed locking.
    Lock,
    /// Runtime cache storage.
    Cache,
    /// Cache policy and administration controls.
    CacheControl,
    /// Circuit-breaker state storage.
    CircuitBreaker,
    /// Shared workflow-version circuit-breaker state.
    WorkflowCircuitBreaker,
    /// Cross-workflow invocation service.
    Workflow,
    /// Durable timer storage.
    Timer,
    /// Durable schedule storage and dispatch.
    Scheduler,
    /// Durable workflow state storage.
    State,
    /// Durable workflow flow-control state.
    FlowControl,
    /// Event delivery and correlation.
    Events,
    /// Event ingress from external sources.
    EventIngress,
    /// Runtime event source subscriptions.
    EventSource,
    /// Batch trigger buffering.
    BatchBuffer,
    /// Durable source-binding lookup and updates.
    SourceBindings,
    /// Durable promises and composition state.
    Promises,
    /// Human task state and completion.
    HumanTasks,
    /// Poisoned ingress records that operators list and reprocess.
    Quarantine,
    /// Secret lookup for workflow execution.
    Secrets,
    /// Secret storage and administration.
    SecretStore,

    /// Runtime profile lookup.
    RuntimeProfile,
    /// Blob storage for workflow payloads and state.
    BlobStore,
    /// Immutable artifact storage.
    ArtifactStore,
    /// Stream event source.
    StreamSource,
    /// Stream event destination.
    StreamDestination,
    /// Runtime event publication sink.
    EventSink,
    /// Structured log sink.
    LogSink,
    /// Metrics aggregation sink.
    Metrics,
    /// Queue observation and health reporting.
    QueueObservation,
    /// Wall-clock provider.
    Clock,
    /// Runtime configuration provider.
    Config,
    /// JSON schema registry and resolver.
    SchemaRegistry,
    /// Asset catalog and resolver.
    AssetRegistry,
    /// Durable entity state.
    EntityStore,
    /// Durable entity inbox.
    EntityInbox,
    /// Entity invocation dispatch.
    EntityInvocation,
    /// Entity command outbox.
    EntityCommandOutbox,
    /// Entity handler registry and execution.
    EntityHandler,
    /// Engine membership and instance discovery.
    EngineMembership,
    /// Connector-specific capability identified by its stable string.
    Extension(String),
}

impl RuntimePort {
    /// Parses a stable runtime-port name, preserving unknown names as extension ports.
    pub fn parse(value: &str) -> Result<Self, CoreError> {
        let value = value.trim();
        if value.is_empty() {
            return Err(CoreError::Message {
                message: "runtime port must not be empty".into(),
            });
        }
        Ok(match value {
            "control" => Self::Control,
            "invocations" => Self::Invocations,
            "lock" => Self::Lock,
            "cache" => Self::Cache,
            "cache_control" => Self::CacheControl,
            "circuit_breaker" => Self::CircuitBreaker,
            "workflow_circuit_breaker" => Self::WorkflowCircuitBreaker,
            "workflow" => Self::Workflow,
            "timer" => Self::Timer,
            "scheduler" => Self::Scheduler,
            "state" => Self::State,
            "flow_control" => Self::FlowControl,
            "events" => Self::Events,
            "event_ingress" => Self::EventIngress,
            "event_source" => Self::EventSource,
            "batch_buffer" => Self::BatchBuffer,
            "source_bindings" => Self::SourceBindings,
            "promises" => Self::Promises,
            "human_tasks" => Self::HumanTasks,
            "quarantine" => Self::Quarantine,
            "secrets" => Self::Secrets,
            "runtime_profile" | "runtime_profiles" => Self::RuntimeProfile,
            "secret_store" => Self::SecretStore,
            "blob_store" => Self::BlobStore,
            "artifact" | "artifact_store" => Self::ArtifactStore,
            "stream_source" => Self::StreamSource,
            "stream_destination" => Self::StreamDestination,
            "event_sink" => Self::EventSink,
            "log_sink" => Self::LogSink,
            "metrics" => Self::Metrics,
            "queue_observation" => Self::QueueObservation,
            "clock" => Self::Clock,
            "config" => Self::Config,
            "schema_registry" | "schemas" => Self::SchemaRegistry,
            "asset_registry" | "assets" => Self::AssetRegistry,
            "entity_store" => Self::EntityStore,
            "entity_inbox" => Self::EntityInbox,
            "entity_invocation" => Self::EntityInvocation,
            "entity_command_outbox" => Self::EntityCommandOutbox,
            "entity_handler" => Self::EntityHandler,
            "engine_membership" => Self::EngineMembership,
            extension => Self::Extension(extension.to_owned()),
        })
    }

    /// Returns the durability module that installs this port, when one does.
    pub fn durability_module(&self) -> Option<&'static str> {
        Some(match self {
            Self::Lock => "locks",
            Self::Timer => "timers",
            Self::Scheduler => "schedules",
            Self::State => "state",
            Self::Events | Self::EventIngress | Self::EventSource => "events",
            Self::Promises => "promises",
            Self::HumanTasks => "human-tasks",
            Self::Quarantine => "quarantine",
            Self::BlobStore | Self::ArtifactStore => "artifacts",
            Self::EntityStore
            | Self::EntityInbox
            | Self::EntityInvocation
            | Self::EntityCommandOutbox => "entities",
            _ => return None,
        })
    }

    /// Returns the stable snake-case name used by the wire contract.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Control => "control",
            Self::Invocations => "invocations",
            Self::Lock => "lock",
            Self::Cache => "cache",
            Self::CacheControl => "cache_control",
            Self::CircuitBreaker => "circuit_breaker",
            Self::WorkflowCircuitBreaker => "workflow_circuit_breaker",
            Self::Workflow => "workflow",
            Self::Timer => "timer",
            Self::Scheduler => "scheduler",
            Self::State => "state",
            Self::FlowControl => "flow_control",
            Self::Events => "events",
            Self::EventIngress => "event_ingress",
            Self::EventSource => "event_source",
            Self::BatchBuffer => "batch_buffer",
            Self::SourceBindings => "source_bindings",
            Self::Promises => "promises",
            Self::HumanTasks => "human_tasks",
            Self::Quarantine => "quarantine",
            Self::Secrets => "secrets",
            Self::RuntimeProfile => "runtime_profile",
            Self::SecretStore => "secret_store",
            Self::BlobStore => "blob_store",
            Self::ArtifactStore => "artifact_store",
            Self::StreamSource => "stream_source",
            Self::StreamDestination => "stream_destination",
            Self::EventSink => "event_sink",
            Self::LogSink => "log_sink",
            Self::Metrics => "metrics",
            Self::QueueObservation => "queue_observation",
            Self::Clock => "clock",
            Self::Config => "config",
            Self::SchemaRegistry => "schema_registry",
            Self::AssetRegistry => "asset_registry",
            Self::EntityStore => "entity_store",
            Self::EntityInbox => "entity_inbox",
            Self::EntityInvocation => "entity_invocation",
            Self::EntityCommandOutbox => "entity_command_outbox",
            Self::EntityHandler => "entity_handler",
            Self::EngineMembership => "engine_membership",
            Self::Extension(value) => value,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
/// Deduplicated set of runtime capabilities.
pub struct RuntimePortSet(BTreeSet<RuntimePort>);

impl RuntimePortSet {
    /// Parses stable runtime-port names into a deduplicated set.
    pub fn parse(values: &[String]) -> Result<Self, CoreError> {
        values
            .iter()
            .map(|value| RuntimePort::parse(value))
            .collect::<Result<BTreeSet<_>, _>>()
            .map(Self)
    }

    /// Adds one runtime port to the set.
    pub fn insert(&mut self, port: RuntimePort) {
        self.0.insert(port);
    }

    /// Returns whether the set contains the requested port.
    pub fn contains(&self, port: &RuntimePort) -> bool {
        self.0.contains(port)
    }

    /// Returns whether the set contains no ports.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates over runtime ports in stable sorted order.
    pub fn iter(&self) -> impl Iterator<Item = &RuntimePort> {
        self.0.iter()
    }

    /// Iterates over stable wire names in sorted order.
    pub fn wire_names(&self) -> impl Iterator<Item = String> + '_ {
        self.iter().map(|port| port.as_str().to_owned())
    }

    /// Infers ports required by a workflow and the supplied operator registry.
    pub fn required_for_workflow(
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Result<Self, CoreError> {
        let mut required = Self::default();
        let mut has_circuit_breaker = false;

        for (_, node) in document.located_nodes() {
            if node.policies.circuit_breaker.is_some() {
                has_circuit_breaker = true;
            }
            if node.flow_control.is_some() {
                required.insert(RuntimePort::FlowControl);
            }
            if node.operation.kind() == "stream" {
                required.insert(RuntimePort::StreamSource);
                required.insert(RuntimePort::StreamDestination);
                required.insert(RuntimePort::Scheduler);
            }
            if let Some(descriptor) = registry.descriptor_for(Self::effective_kind(&node).as_ref())
            {
                for port in descriptor.typed_required_ports()?.iter() {
                    required.insert(port.clone());
                }
            }
        }

        if has_circuit_breaker {
            required.insert(RuntimePort::CircuitBreaker);
        }
        if document.workflow.policies.circuit_breaker.is_some() {
            required.insert(RuntimePort::WorkflowCircuitBreaker);
        }
        if document
            .workflow
            .invocation_triggers
            .iter()
            .any(|trigger| trigger.batch.is_some())
        {
            required.insert(RuntimePort::BatchBuffer);
        }
        Ok(required)
    }
}

#[cfg(test)]
mod tests {
    use super::{RuntimePort, RuntimePortSet};
    use crate::domain::{
        node::{NodeDefinition, Operation},
        workflow::WorkflowDocument,
    };

    #[test]
    fn stream_workflows_require_source_destination_and_durable_scheduler_ports() {
        // Arrange
        let document = WorkflowDocument {
            nodes: vec![NodeDefinition {
                operation: Operation::Stream,
                ..NodeDefinition::default()
            }],
            ..WorkflowDocument::default()
        };

        // Act
        let required = RuntimePortSet::required_runtime_port_set(&document, &[])
            .expect("stream port requirements");

        // Assert
        assert!(required.contains(&RuntimePort::StreamSource));
        assert!(required.contains(&RuntimePort::StreamDestination));
        assert!(required.contains(&RuntimePort::Scheduler));
    }
}
mod runtime_ports;
mod views;

pub use runtime_ports::RuntimePorts;
pub use views::{DurablePorts, ExecutionPorts, StreamPorts, SuspensionPorts, TelemetryPorts};

impl RuntimePortSet {
    /// Returns the effective operator kind for a node definition.
    pub fn effective_kind(spec: &NodeDefinition) -> Cow<'_, str> {
        spec.execution_kind()
    }

    /// Infers required ports from a workflow and explicit operator descriptors.
    pub fn required_runtime_port_set(
        document: &WorkflowDocument,
        descriptors: &[OperatorDescriptor],
    ) -> Result<RuntimePortSet, CoreError> {
        let mut by_kind = HashMap::with_capacity(descriptors.len());
        for descriptor in descriptors {
            by_kind.insert(
                OperatorDescriptor::normalize_kind(&descriptor.kind),
                descriptor.typed_required_ports()?,
            );
        }

        let mut required = RuntimePortSet::default();
        let mut has_circuit_breaker = false;

        for (_, node) in document.located_nodes() {
            if node.policies.circuit_breaker.is_some() {
                has_circuit_breaker = true;
            }
            if node.flow_control.is_some() {
                required.insert(RuntimePort::FlowControl);
            }
            if node.operation.kind() == "stream" {
                required.insert(RuntimePort::StreamSource);
                required.insert(RuntimePort::StreamDestination);
                required.insert(RuntimePort::Scheduler);
            }

            if let Some(ports) = by_kind.get(RuntimePortSet::effective_kind(&node).as_ref()) {
                for port in ports.iter() {
                    required.insert(port.clone());
                }
            }
        }

        if has_circuit_breaker {
            required.insert(RuntimePort::CircuitBreaker);
        }
        if document.workflow.policies.circuit_breaker.is_some() {
            required.insert(RuntimePort::WorkflowCircuitBreaker);
        }

        if document
            .workflow
            .invocation_triggers
            .iter()
            .any(|trigger| trigger.batch.is_some())
        {
            required.insert(RuntimePort::BatchBuffer);
        }

        Ok(required)
    }

    /// Returns the required wire names, or an empty vector when descriptor validation fails.
    pub fn required_runtime_ports(
        document: &WorkflowDocument,
        descriptors: &[OperatorDescriptor],
    ) -> Vec<String> {
        RuntimePortSet::required_runtime_port_set(document, descriptors)
            .map(|required| {
                required
                    .iter()
                    .map(|port| port.as_str().to_owned())
                    .collect()
            })
            .unwrap_or_default()
    }
}
