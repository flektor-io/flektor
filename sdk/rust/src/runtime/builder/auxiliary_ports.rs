//! Remote ports that a Host can use without moving its persistence or queues.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::port_bridge::PortBridgeTransport;
use flektor_contracts::ports::{
    ArtifactStorePort, AssetResolverPort, BlobStorePort, CacheControlPort, CacheProvider,
    CircuitBreakerStore, ConfigProvider, HumanTaskPort, LockPort, ResourceLifecycle,
    SchemaResolverPort, SecretStorePort,
};
use flektor_host::host::{HostBuilder, ObservabilityBundle};
use tokio::time::timeout;

use crate::adapters::remote::RemotePortBundle;

/// A remote port that works on its own, whatever persistence and queues the Host uses.
///
/// The execution store, the state store and the queues commit together, so they and the ports
/// that depend on them are not listed here. Install those with
/// [`RuntimeBuilder::with_remote_ports`](super::RuntimeBuilder::with_remote_ports).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub enum RemoteAuxiliaryPort {
    ArtifactStore,
    AssetResolver,
    BlobStore,
    CacheControl,
    CacheProvider,
    CircuitBreakerStore,
    ConfigProvider,
    DecisionTrace,
    HumanTask,
    Lock,
    LogSink,
    MetricsSink,
    RuntimeEventSink,
    SchemaResolver,
    SecretProvider,
    SecretStore,
}

impl RemoteAuxiliaryPort {
    const ALL: [Self; 16] = [
        Self::ArtifactStore,
        Self::AssetResolver,
        Self::BlobStore,
        Self::CacheControl,
        Self::CacheProvider,
        Self::CircuitBreakerStore,
        Self::ConfigProvider,
        Self::DecisionTrace,
        Self::HumanTask,
        Self::Lock,
        Self::LogSink,
        Self::MetricsSink,
        Self::RuntimeEventSink,
        Self::SchemaResolver,
        Self::SecretProvider,
        Self::SecretStore,
    ];

    /// Finds the port with this name in the bridge protocol, such as `logSink`.
    ///
    /// Returns `None` for an unknown port and for one that needs the whole durable set.
    #[must_use]
    pub fn from_wire_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|port| port.wire_name() == name)
    }

    /// Finds every named port, or returns `None` when one of them needs the whole durable set.
    #[must_use]
    pub fn from_wire_names<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<Vec<Self>> {
        names.into_iter().map(Self::from_wire_name).collect()
    }

    /// Returns the name of the port in the bridge protocol.
    #[must_use]
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::ArtifactStore => "artifactStorePort",
            Self::AssetResolver => "assetResolverPort",
            Self::BlobStore => "blobStorePort",
            Self::CacheControl => "cacheControlPort",
            Self::CacheProvider => "cacheProvider",
            Self::CircuitBreakerStore => "circuitBreakerStore",
            Self::ConfigProvider => "configProvider",
            Self::DecisionTrace => "decisionTracePort",
            Self::HumanTask => "humanTaskPort",
            Self::Lock => "lockPort",
            Self::LogSink => "logSink",
            Self::MetricsSink => "metricsSink",
            Self::RuntimeEventSink => "runtimeEventSink",
            Self::SchemaResolver => "schemaResolverPort",
            Self::SecretProvider => "secretProvider",
            Self::SecretStore => "secretStorePort",
        }
    }

    fn install(
        self,
        host: HostBuilder,
        remote: &RemotePortBundle,
    ) -> Result<HostBuilder, CoreError> {
        match self {
            Self::ArtifactStore => {
                let store: Arc<dyn ArtifactStorePort> = remote.artifact_store.clone();
                host.port("artifact_store", store)
            }
            Self::AssetResolver => {
                let resolver: Arc<dyn AssetResolverPort> = remote.asset_registry.clone();
                host.port("asset_registry", resolver)
            }
            Self::BlobStore => {
                let store: Arc<dyn BlobStorePort> = remote.blob_store.clone();
                host.port("blob_store", store)
            }
            Self::CacheControl => {
                let control: Arc<dyn CacheControlPort> = remote.cache_control.clone();
                host.port("cache_control", control)
            }
            Self::CacheProvider => {
                let provider: Arc<dyn CacheProvider> = remote.cache.clone();
                host.port("cache", provider)
            }
            Self::CircuitBreakerStore => {
                let store: Arc<dyn CircuitBreakerStore> = remote.circuit_breaker.clone();
                host.port("circuit_breaker", store)
            }
            Self::ConfigProvider => {
                let provider: Arc<dyn ConfigProvider> = remote.config.clone();
                host.port("config", provider)
            }
            Self::DecisionTrace => {
                Ok(host.decision_trace(Some(remote.decision_trace.clone()), None, None))
            }
            Self::HumanTask => {
                let tasks: Arc<dyn HumanTaskPort> = remote.human_tasks.clone();
                host.port("human_tasks", tasks)
            }
            Self::Lock => {
                let lock: Arc<dyn LockPort> = remote.lock.clone();
                host.port("lock", lock)
            }
            Self::LogSink => Ok(host.log_sink(remote.logs.clone())),
            Self::MetricsSink => Ok(host.observability(ObservabilityBundle {
                metrics: Some(remote.metrics.clone()),
                ..ObservabilityBundle::default()
            })),
            Self::RuntimeEventSink => Ok(host.event_sink(remote.runtime_events.clone())),
            Self::SchemaResolver => {
                let resolver: Arc<dyn SchemaResolverPort> = remote.schema_registry.clone();
                host.port("schema_registry", resolver)
            }
            Self::SecretProvider => Ok(host.secrets(remote.secrets.clone())),
            Self::SecretStore => {
                let store: Arc<dyn SecretStorePort> = remote.secret_store.clone();
                host.port("secret_store", store)
            }
        }
    }
}

/// The auxiliary ports of one bridge, and the lifecycle of its connection.
pub(super) struct AuxiliaryPortBridge {
    transport: Arc<dyn PortBridgeTransport>,
    ports: Vec<RemoteAuxiliaryPort>,
}

impl AuxiliaryPortBridge {
    pub(super) fn new(
        transport: Arc<dyn PortBridgeTransport>,
        ports: Vec<RemoteAuxiliaryPort>,
    ) -> Self {
        Self { transport, ports }
    }

    pub(super) fn install(self, mut host: HostBuilder) -> Result<HostBuilder, CoreError> {
        let remote = RemotePortBundle::new(Arc::clone(&self.transport));
        for port in &self.ports {
            host = port.install(host, &remote)?;
        }
        Ok(host.resource(Arc::new(self)))
    }
}

#[async_trait]
impl ResourceLifecycle for AuxiliaryPortBridge {
    fn name(&self) -> &str {
        "auxiliary_port_bridge"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        timeout(Duration::from_secs(5), async {
            let health = self.transport.health().await?;
            let capabilities = self.transport.capabilities_detailed().await?;
            let offers_every_port = self.ports.iter().all(|port| {
                capabilities
                    .iter()
                    .any(|capability| capability == port.wire_name())
            });
            if !health.ok || !offers_every_port {
                return Err(CoreError::Store {
                    reason: "auxiliary port bridge is not ready".into(),
                });
            }
            Ok(())
        })
        .await
        .map_err(|_| CoreError::Store {
            reason: "auxiliary port bridge health check exceeded its deadline".into(),
        })?
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        timeout(deadline, self.transport.close())
            .await
            .map_err(|_| CoreError::Store {
                reason: "auxiliary port bridge close exceeded its deadline".into(),
            })?
    }
}

#[cfg(test)]
mod tests;
