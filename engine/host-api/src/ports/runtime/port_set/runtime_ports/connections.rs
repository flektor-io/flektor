//! Connector registration, extension capabilities, and port availability.

use crate::domain::error::CoreError;
use crate::domain::workflow::LimitSet;
use crate::ports::runtime::port_set::runtime_ports::RuntimePorts;
use crate::ports::runtime::port_set::{RuntimePort, RuntimePortSet};
use crate::ports::runtime::{ConnectorEntry, ConnectorKey, ConnectorLookupError};
use crate::ports::{EngineMembershipConnectorKey, EngineMembershipPort};
use std::any::{Any, type_name};
use std::collections::BTreeSet;
use std::sync::Arc;

impl RuntimePorts {
    /// Registers a typed connector port using its connector key.
    pub fn insert_connector<K>(&mut self, port: Arc<K::Port>)
    where
        K: ConnectorKey,
    {
        self.insert_connector_entry(K::NAME, Arc::new(port), type_name::<K::Port>());
    }

    /// Looks up a typed connector port, reporting missing or mismatched registrations.
    pub fn connector<K>(&self) -> Result<Arc<K::Port>, ConnectorLookupError>
    where
        K: ConnectorKey,
    {
        let entry =
            self.connector_ports
                .get(K::NAME)
                .ok_or_else(|| ConnectorLookupError::Missing {
                    name: K::NAME.to_owned(),
                    expected: type_name::<K::Port>(),
                })?;
        Arc::downcast::<Arc<K::Port>>(entry.value.clone())
            .map(|port| (*port).clone())
            .map_err(|_| ConnectorLookupError::TypeMismatch {
                name: K::NAME.to_owned(),
                expected: type_name::<K::Port>(),
                actual: entry.type_name.to_owned(),
            })
    }

    /// Registers a connector port by name for later typed lookup.
    pub fn insert_named_connector<T>(&mut self, name: impl Into<String>, port: Arc<T>)
    where
        T: Any + Send + Sync,
    {
        let name = name.into();
        self.insert_connector_entry(&name, port, type_name::<T>());
    }

    /// Registers a type-erased connector port by name.
    pub fn insert_named_connector_erased(
        &mut self,
        name: impl Into<String>,
        port: Arc<dyn Any + Send + Sync>,
    ) {
        let name = name.into();
        self.insert_connector_entry(&name, port, "<erased connector>");
    }

    /// Returns the optional engine membership connector port.
    pub fn engine_membership(&self) -> Option<Arc<dyn EngineMembershipPort>> {
        self.connector::<EngineMembershipConnectorKey>().ok()
    }

    fn insert_connector_entry(
        &mut self,
        name: &str,
        port: Arc<dyn Any + Send + Sync>,
        type_name: &'static str,
    ) {
        self.available_extensions.insert(name.to_owned());
        self.connector_ports.insert(
            name.to_owned(),
            ConnectorEntry {
                value: port,
                type_name,
            },
        );
    }

    /// Returns a copy of these ports using normalized runtime limits.
    pub fn with_limits(mut self, limits: LimitSet) -> Result<Self, CoreError> {
        self.limits = limits.normalize().map_err(|_error| CoreError::Message {
            message: format!("runtime limits: {error}", error = "<redacted>"),
        })?;
        Ok(self)
    }

    /// Registers multiple extension names and validates each as it is added.
    pub fn with_extensions<I, S>(mut self, extensions: I) -> Result<Self, CoreError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for extension in extensions {
            self.register_extension(extension)?;
        }
        Ok(self)
    }

    /// Adds one non-built-in extension name to the available port set.
    pub fn register_extension<S: Into<String>>(&mut self, extension: S) -> Result<(), CoreError> {
        let extension = RuntimePort::parse(&extension.into())?;
        match extension {
            RuntimePort::Extension(extension) => {
                self.available_extensions.insert(extension);
                Ok(())
            }
            _ => Err(CoreError::Message {
                message: "available runtime extensions must not use a built-in port name".into(),
            }),
        }
    }

    /// Reports whether a typed built-in port or extension is available.
    pub fn has_port(&self, port: &RuntimePort) -> bool {
        match port {
            RuntimePort::Control => self.control.is_some(),
            RuntimePort::Invocations => self.invocations.is_some(),
            RuntimePort::Lock => self.lock.is_some(),
            RuntimePort::Cache => self.cache.is_some(),
            RuntimePort::CacheControl => self.cache_control.is_some(),
            RuntimePort::CircuitBreaker => self.circuit_breaker.is_some(),
            RuntimePort::WorkflowCircuitBreaker => self.workflow_circuit_breaker.is_some(),
            RuntimePort::Workflow => self.workflow.is_some(),
            RuntimePort::Timer => self.timer.is_some(),
            RuntimePort::Scheduler => self.scheduler.is_some(),
            RuntimePort::State => self.state.is_some(),
            RuntimePort::FlowControl => self.flow_control.is_some(),
            RuntimePort::Events => self.events.is_some(),
            RuntimePort::EventIngress => self.event_ingress.is_some(),
            RuntimePort::EventSource => self.event_source.is_some(),
            RuntimePort::BatchBuffer => self.batch_buffer.is_some(),
            RuntimePort::SourceBindings => self.source_bindings.is_some(),
            RuntimePort::Promises => self.promises.is_some(),
            RuntimePort::HumanTasks => self.human_tasks.is_some(),
            RuntimePort::Quarantine => self.quarantine.is_some(),
            RuntimePort::Secrets => self.secrets.is_some(),
            RuntimePort::SecretStore => self.secret_store.is_some(),
            RuntimePort::RuntimeProfile => self.runtime_profiles.is_some(),
            RuntimePort::BlobStore => self.blob_store.is_some(),
            RuntimePort::ArtifactStore => self.artifact_store.is_some(),
            RuntimePort::StreamSource => self.stream_source.is_some(),
            RuntimePort::StreamDestination => self.stream_destination.is_some(),
            RuntimePort::EventSink => self.event_sink.is_some(),
            RuntimePort::LogSink => self.log_sink.is_some(),
            RuntimePort::Metrics => self.metrics.is_some(),
            RuntimePort::QueueObservation => self.queue_observation.is_some(),
            RuntimePort::Clock => self.clock.is_some(),
            RuntimePort::Config => self.config.is_some(),
            RuntimePort::SchemaRegistry => self.schema_registry.is_some(),
            RuntimePort::AssetRegistry => self.asset_registry.is_some(),
            RuntimePort::EntityStore => self.entity_store.is_some(),
            RuntimePort::EntityInbox => self.entity_inbox.is_some(),
            RuntimePort::EntityInvocation => self.entity_invocation.is_some(),
            RuntimePort::EntityCommandOutbox => self.entity_command_outbox.is_some(),
            RuntimePort::EntityHandler => self.entity_handler.is_some(),
            RuntimePort::EngineMembership => self.engine_membership().is_some(),
            RuntimePort::Extension(extension) => {
                self.available_extensions.contains(extension)
                    || self.connector_ports.contains_key(extension)
            }
        }
    }

    /// Reports whether a built-in port or extension name is available.
    pub fn has(&self, port: &str) -> bool {
        RuntimePort::parse(port).is_ok_and(|port| self.has_port(&port))
    }

    /// Lists required ports that are absent from this runtime port set.
    pub fn missing_required_ports(&self, required: &RuntimePortSet) -> Vec<String> {
        required
            .iter()
            .filter(|port| !self.has_port(port))
            .map(|port| port.as_str().to_owned())
            .collect()
    }

    /// Parses and lists required port names that are absent from this set.
    pub fn missing_required(&self, required: &[String]) -> Vec<String> {
        let typed = required
            .iter()
            .filter_map(|port| RuntimePort::parse(port).ok())
            .collect::<BTreeSet<_>>();
        self.missing_required_ports(&RuntimePortSet(typed))
    }

    /// Returns all built-in and registered extension ports available here.
    pub fn available_port_set(&self) -> RuntimePortSet {
        let builtins = [
            RuntimePort::Control,
            RuntimePort::Invocations,
            RuntimePort::Lock,
            RuntimePort::Cache,
            RuntimePort::CacheControl,
            RuntimePort::CircuitBreaker,
            RuntimePort::WorkflowCircuitBreaker,
            RuntimePort::Workflow,
            RuntimePort::Timer,
            RuntimePort::Scheduler,
            RuntimePort::State,
            RuntimePort::FlowControl,
            RuntimePort::Events,
            RuntimePort::EventIngress,
            RuntimePort::EventSource,
            RuntimePort::BatchBuffer,
            RuntimePort::SourceBindings,
            RuntimePort::Promises,
            RuntimePort::HumanTasks,
            RuntimePort::Quarantine,
            RuntimePort::Secrets,
            RuntimePort::SecretStore,
            RuntimePort::RuntimeProfile,
            RuntimePort::BlobStore,
            RuntimePort::ArtifactStore,
            RuntimePort::StreamSource,
            RuntimePort::StreamDestination,
            RuntimePort::EventSink,
            RuntimePort::LogSink,
            RuntimePort::Metrics,
            RuntimePort::QueueObservation,
            RuntimePort::Clock,
            RuntimePort::Config,
            RuntimePort::SchemaRegistry,
            RuntimePort::EntityStore,
            RuntimePort::EntityInbox,
            RuntimePort::EntityInvocation,
            RuntimePort::EntityCommandOutbox,
            RuntimePort::EntityHandler,
            RuntimePort::EngineMembership,
        ];
        let mut available = RuntimePortSet::default();
        for port in builtins {
            if self.has_port(&port) {
                available.insert(port);
            }
        }
        for extension in &self.available_extensions {
            available.insert(RuntimePort::Extension(extension.clone()));
        }
        available
    }
}
