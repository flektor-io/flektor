//! Construction and installation of the complete typed remote-port bundle.

use crate::adapters::remote::DEFAULT_CLOCK_REFRESH_MS;
use crate::adapters::remote::activation::RemoteDurableActivationPort;
use crate::adapters::remote::blob::RemoteBlobStorePort;
use crate::adapters::remote::bridge::{RemotePortAdapter, RemotePortCatalog};
use crate::adapters::remote::clock::RemoteClock;
use crate::adapters::remote::deployment::RemoteDeploymentRegistryPort;
use crate::adapters::remote::execution::RemoteExecutionStore;
use crate::adapters::remote::expression_functions::RemoteExpressionFunctionPort;
use crate::adapters::remote::jobs_events::{
    RemoteEventIngressPort, RemoteEventPort, RemoteJobPort,
};
use crate::adapters::remote::services::{
    RemoteAssetResolver, RemoteCacheProvider, RemoteCircuitBreakerStore, RemoteConfigProvider,
    RemoteDecisionTracePort, RemoteLogSink, RemoteMetricsSink, RemotePlacementPort,
    RemoteQueueObservation, RemoteRuntimeEventSink, RemoteSchemaResolver, RemoteSecretProvider,
};
use crate::adapters::remote::state::RemoteStateStore;
use crate::adapters::remote::{
    RemoteArtifactStorePort, RemoteCacheControlPort, RemoteDurablePromisePort,
    RemoteEngineMembershipPort, RemoteEntityCommandOutboxPort, RemoteEntityHandlerPort,
    RemoteEntityInboxPort, RemoteEntityInvocationPort, RemoteEntityStorePort,
    RemoteExecutionCommandPort, RemoteFlowControlStore, RemoteHumanTaskPort, RemoteInvocationPort,
    RemoteLockPort, RemoteRuntimeProfilePort, RemoteSchedulerAdapter, RemoteSecretStorePort,
    RemoteTimerPort, RemoteWorkflowCallPort,
};

use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    BlobTransferConfig, DeploymentRegistryConnectorKey, DurableActivationConnectorKey,
    EngineMembershipConnectorKey, ExpressionFunctionConnectorKey, RuntimePorts,
};
use std::sync::Arc;
use std::time::Duration;

/// Bundle of typed remote port implementations over a shared bridge transport.
///
/// Each field adapts one contract family. Constructing the bundle does not
/// imply that every remote capability is authorized or available; host
/// admission and the remote provider remain responsible for those checks.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use flektor_sdk::adapters::remote::RemotePortBundle;
/// use flektor_contracts::port_bridge::PortBridgeTransport;
///
/// fn compose(transport: Arc<dyn PortBridgeTransport>) -> RemotePortBundle {
///     RemotePortBundle::new(transport)
/// }
/// ```
pub struct RemotePortBundle {
    pub catalog: Arc<RemotePortCatalog>,
    pub execution_store: Arc<RemoteExecutionStore>,
    pub durable_activation: Arc<RemoteDurableActivationPort>,
    pub state_store: Arc<RemoteStateStore>,
    pub flow_control_store: Arc<RemoteFlowControlStore>,
    pub jobs: Arc<RemoteJobPort>,
    pub control: Arc<RemoteExecutionCommandPort>,
    pub invocations: Arc<RemoteInvocationPort>,
    pub lock: Arc<RemoteLockPort>,
    pub workflow: Arc<RemoteWorkflowCallPort>,
    pub timer: Arc<RemoteTimerPort>,
    pub scheduler: Arc<RemoteSchedulerAdapter>,
    pub events: Arc<RemoteEventPort>,
    pub event_ingress: Arc<RemoteEventIngressPort>,
    pub promises: Arc<RemoteDurablePromisePort>,
    pub human_tasks: Arc<RemoteHumanTaskPort>,
    pub secrets: Arc<RemoteSecretProvider>,
    pub secret_store: Arc<RemoteSecretStorePort>,
    pub runtime_profiles: Arc<RemoteRuntimeProfilePort>,
    pub blob_store: Arc<RemoteBlobStorePort>,
    pub artifact_store: Arc<RemoteArtifactStorePort>,
    pub clock: Arc<RemoteClock>,
    pub logs: Arc<RemoteLogSink>,
    pub metrics: Arc<RemoteMetricsSink>,
    pub runtime_events: Arc<RemoteRuntimeEventSink>,
    pub queue_observation: Arc<RemoteQueueObservation>,
    pub placement: Arc<RemotePlacementPort>,
    pub cache: Arc<RemoteCacheProvider>,
    pub cache_control: Arc<RemoteCacheControlPort>,
    pub circuit_breaker: Arc<RemoteCircuitBreakerStore>,
    pub config: Arc<RemoteConfigProvider>,
    pub schema_registry: Arc<RemoteSchemaResolver>,
    pub asset_registry: Arc<RemoteAssetResolver>,
    pub decision_trace: Arc<RemoteDecisionTracePort>,
    pub entity_store: Arc<RemoteEntityStorePort>,
    pub entity_inbox: Arc<RemoteEntityInboxPort>,
    pub entity_invocation: Arc<RemoteEntityInvocationPort>,
    pub entity_command_outbox: Arc<RemoteEntityCommandOutboxPort>,
    pub entity_handler: Arc<RemoteEntityHandlerPort>,
    pub engine_membership: Arc<RemoteEngineMembershipPort>,
    pub deployment_registry: Arc<RemoteDeploymentRegistryPort>,
    pub expression_functions: Arc<RemoteExpressionFunctionPort>,
}

impl RemotePortBundle {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self::with_clock_refresh(transport, Duration::from_millis(DEFAULT_CLOCK_REFRESH_MS))
    }

    pub fn with_clock_refresh(
        transport: Arc<dyn PortBridgeTransport>,
        refresh_interval: Duration,
    ) -> Self {
        Self::with_clock_refresh_and_blob_transfer(
            transport,
            refresh_interval,
            BlobTransferConfig::default(),
        )
    }

    pub fn with_clock_refresh_and_blob_transfer(
        transport: Arc<dyn PortBridgeTransport>,
        refresh_interval: Duration,
        blob_transfer: BlobTransferConfig,
    ) -> Self {
        let jobs = Arc::new(RemoteJobPort::new(transport.clone()));
        Self {
            catalog: Arc::new(RemotePortCatalog::new(transport.clone())),
            execution_store: Arc::new(RemoteExecutionStore::new(transport.clone())),
            durable_activation: Arc::new(RemoteDurableActivationPort::new(transport.clone())),
            state_store: Arc::new(RemoteStateStore::new(transport.clone())),
            flow_control_store: Arc::new(RemoteFlowControlStore::new(transport.clone())),
            jobs: jobs.clone(),
            control: Arc::new(RemoteExecutionCommandPort::new(transport.clone())),
            invocations: Arc::new(RemoteInvocationPort::new(transport.clone())),
            lock: Arc::new(RemoteLockPort::new(transport.clone())),
            workflow: Arc::new(RemoteWorkflowCallPort::new(transport.clone())),
            timer: Arc::new(RemoteTimerPort::new(transport.clone())),
            scheduler: Arc::new(RemoteSchedulerAdapter::new(transport.clone())),
            events: Arc::new(RemoteEventPort::new(transport.clone())),
            event_ingress: Arc::new(RemoteEventIngressPort::new(transport.clone())),
            promises: Arc::new(RemoteDurablePromisePort::new(transport.clone())),
            human_tasks: Arc::new(RemoteHumanTaskPort::new(transport.clone())),
            secrets: Arc::new(RemoteSecretProvider::new(transport.clone())),
            secret_store: Arc::new(RemoteSecretStorePort::new(transport.clone())),
            runtime_profiles: Arc::new(RemoteRuntimeProfilePort::new(transport.clone())),
            blob_store: Arc::new(RemoteBlobStorePort::with_config(
                transport.clone(),
                blob_transfer,
            )),
            artifact_store: Arc::new(RemoteArtifactStorePort::new(transport.clone())),
            clock: RemoteClock::remote(transport.clone(), refresh_interval),
            logs: Arc::new(RemoteLogSink::new(transport.clone())),
            metrics: Arc::new(RemoteMetricsSink::new(transport.clone())),
            runtime_events: Arc::new(RemoteRuntimeEventSink::new(transport.clone())),
            queue_observation: Arc::new(RemoteQueueObservation::new(transport.clone())),
            placement: Arc::new(RemotePlacementPort::new(transport.clone())),
            cache: Arc::new(RemoteCacheProvider::new(transport.clone())),
            cache_control: Arc::new(RemoteCacheControlPort::new(transport.clone())),
            circuit_breaker: Arc::new(RemoteCircuitBreakerStore::new(transport.clone())),
            config: Arc::new(RemoteConfigProvider::new(transport.clone())),
            schema_registry: Arc::new(RemoteSchemaResolver::new(transport.clone())),
            asset_registry: Arc::new(RemoteAssetResolver::new(transport.clone())),
            decision_trace: Arc::new(RemoteDecisionTracePort::new(transport.clone())),
            entity_store: Arc::new(RemoteEntityStorePort::new(transport.clone())),
            entity_inbox: Arc::new(RemoteEntityInboxPort::new(transport.clone())),
            entity_invocation: Arc::new(RemoteEntityInvocationPort::new(transport.clone())),
            entity_command_outbox: Arc::new(RemoteEntityCommandOutboxPort::new(transport.clone())),
            entity_handler: Arc::new(RemoteEntityHandlerPort::new(transport.clone())),
            engine_membership: Arc::new(RemoteEngineMembershipPort::new(transport.clone())),
            deployment_registry: Arc::new(RemoteDeploymentRegistryPort::new(transport.clone())),
            expression_functions: Arc::new(RemoteExpressionFunctionPort::new(transport)),
        }
    }

    pub fn install_runtime_ports(&self, ports: &mut RuntimePorts) {
        self.install_runtime_ports_with_engine_membership(ports, true, true);
    }

    #[doc(hidden)]
    pub fn install_runtime_ports_with_engine_membership(
        &self,
        ports: &mut RuntimePorts,
        include_engine_membership: bool,
        include_durable_activation: bool,
    ) {
        self.install_runtime_ports_with_options(
            ports,
            include_engine_membership,
            include_durable_activation,
            false,
        );
    }

    #[doc(hidden)]
    pub fn install_runtime_ports_with_options(
        &self,
        ports: &mut RuntimePorts,
        include_engine_membership: bool,
        include_durable_activation: bool,
        include_deployment_registry: bool,
    ) {
        ports.control = Some(self.control.clone());
        ports.invocations = Some(self.invocations.clone());
        ports.lock = Some(self.lock.clone());
        ports.workflow = Some(self.workflow.clone());
        ports.timer = Some(self.timer.clone());
        ports.scheduler = Some(self.scheduler.clone());
        ports.state = Some(self.state_store.clone());
        ports.flow_control = Some(self.flow_control_store.clone());
        ports.events = Some(self.events.clone());
        ports.event_ingress = Some(self.event_ingress.clone());
        ports.promises = Some(self.promises.clone());
        ports.human_tasks = Some(self.human_tasks.clone());
        ports.secrets = Some(self.secrets.clone());
        ports.secret_store = Some(self.secret_store.clone());
        ports.runtime_profiles = Some(self.runtime_profiles.clone());
        ports.blob_store = Some(self.blob_store.clone());
        ports.artifact_store = Some(self.artifact_store.clone());
        ports.clock = Some(self.clock.clone());
        ports.log_sink = Some(self.logs.clone());
        ports.metrics = Some(self.metrics.clone());
        ports.event_sink = Some(self.runtime_events.clone());
        ports.queue_observation = Some(self.queue_observation.clone());
        ports.cache = Some(self.cache.clone());
        ports.cache_control = Some(self.cache_control.clone());
        ports.circuit_breaker = Some(self.circuit_breaker.clone());
        ports.config = Some(self.config.clone());
        ports.schema_registry = Some(self.schema_registry.clone());
        ports.asset_registry = Some(self.asset_registry.clone());
        ports.decision_trace = Some(self.decision_trace.clone());
        ports.entity_store = Some(self.entity_store.clone());
        ports.entity_inbox = Some(self.entity_inbox.clone());
        ports.entity_invocation = Some(self.entity_invocation.clone());
        ports.entity_command_outbox = Some(self.entity_command_outbox.clone());
        ports.entity_handler = Some(self.entity_handler.clone());
        if include_durable_activation {
            ports
                .insert_connector::<DurableActivationConnectorKey>(self.durable_activation.clone());
        }
        if include_engine_membership {
            ports.insert_connector::<EngineMembershipConnectorKey>(self.engine_membership.clone());
        }
        if include_deployment_registry {
            ports.insert_connector::<DeploymentRegistryConnectorKey>(
                self.deployment_registry.clone(),
            );
        }
        ports.insert_connector::<ExpressionFunctionConnectorKey>(self.expression_functions.clone());
    }

    pub fn port(&self, name: &str) -> Option<Arc<RemotePortAdapter>> {
        self.catalog.get(name)
    }
}
