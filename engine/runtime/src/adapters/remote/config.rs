use crate::adapters::remote::DEFAULT_CLOCK_REFRESH_MS;
use crate::contracts::port_bridge::{
    PortBridgeTransport, validate_durable_port_bridge_with_activation,
};
use crate::contracts::ports::{BlobTransferConfig, ResourceLifecycle};
use crate::domain::error::CoreError;
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout as TimeTimeout;
use tokio::time::timeout;

const DEFAULT_HEALTH_TIMEOUT: Duration = Duration::from_secs(5);

/// Configures remote invocation of contract ports through a port bridge.
///
/// The configuration carries the endpoint, request timeout, optional bearer
/// authorization, clock refresh interval, blob transfer limits, and optional
/// injected transport.
///
/// # Invariants
///
/// - The timeout and blob transfer limits bound remote work and buffering.
/// - Authorization is propagated by the bridge and must not be logged.
/// - The refresh interval has a minimum of 100 milliseconds.
/// - Remote adapters preserve request identity and typed error classification.
///
/// # Examples
///
/// ```
/// use flektor_sdk::adapters::remote::RemotePortBridgeConfig;
///
/// let config = RemotePortBridgeConfig::new("https://engine.example.test", 5_000)
///     .with_clock_refresh_ms(500);
/// assert_eq!(config.endpoint, "https://engine.example.test");
/// assert_eq!(config.clock_refresh_ms, 500);
/// ```
pub struct RemotePortBridgeConfig {
    pub endpoint: String,
    pub timeout_ms: u64,
    pub clock_refresh_ms: u64,
    pub authorization: Option<String>,
    pub blob_transfer: BlobTransferConfig,
    pub transport: Option<Arc<dyn PortBridgeTransport>>,
    pub durable_activation_required: bool,
    pub deployment_registry_enabled: bool,
}

impl RemotePortBridgeConfig {
    pub fn new(endpoint: impl Into<String>, timeout_ms: u64) -> Self {
        Self {
            endpoint: endpoint.into(),
            timeout_ms,
            clock_refresh_ms: DEFAULT_CLOCK_REFRESH_MS,
            authorization: None,
            blob_transfer: BlobTransferConfig::default(),
            transport: None,
            durable_activation_required: false,
            deployment_registry_enabled: false,
        }
    }

    pub fn with_transport(mut self, transport: Arc<dyn PortBridgeTransport>) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn with_authorization(mut self, token: impl Into<String>) -> Self {
        self.authorization = Some(token.into());
        self
    }

    pub fn with_optional_authorization(self, token: Option<String>) -> Self {
        match token {
            Some(token) if !token.trim().is_empty() => self.with_authorization(token),
            _ => self,
        }
    }

    pub fn with_clock_refresh_ms(mut self, refresh_ms: u64) -> Self {
        self.clock_refresh_ms = refresh_ms.max(100);
        self
    }

    pub fn with_blob_transfer_config(mut self, config: BlobTransferConfig) -> Self {
        self.blob_transfer = config;
        self
    }

    /// Requires the exact durable activation v1 port and guarantees during bridge preflight.
    pub fn with_durable_activation_required(mut self, required: bool) -> Self {
        self.durable_activation_required = required;
        self
    }

    pub fn with_deployment_registry_enabled(mut self, enabled: bool) -> Self {
        self.deployment_registry_enabled = enabled;
        self
    }
}

/// Exposes the durable bridge's health and declared guarantees through Host readiness.
pub struct RemotePortBridgeLifecycle {
    transport: Arc<dyn PortBridgeTransport>,
    engine_membership: bool,
    durable_activation_required: bool,
    deployment_registry_required: bool,
    health_timeout: Duration,
}

impl RemotePortBridgeLifecycle {
    pub fn new(
        transport: Arc<dyn PortBridgeTransport>,
        engine_membership: bool,
        durable_activation_required: bool,
    ) -> Self {
        Self {
            transport,
            engine_membership,
            durable_activation_required,
            deployment_registry_required: false,
            health_timeout: DEFAULT_HEALTH_TIMEOUT,
        }
    }

    pub fn with_deployment_registry_required(mut self, required: bool) -> Self {
        self.deployment_registry_required = required;
        self
    }

    /// Sets the total deadline for PortBridge health and capability validation.
    ///
    /// The default is five seconds. A zero duration is normalized to one millisecond so health
    /// checks always have a bounded opportunity to complete.
    pub fn with_health_timeout(mut self, timeout: Duration) -> Self {
        self.health_timeout = timeout.max(Duration::from_millis(1));
        self
    }
}

#[async_trait]
impl ResourceLifecycle for RemotePortBridgeLifecycle {
    fn name(&self) -> &str {
        "port_bridge"
    }

    fn quiesce(&self) {}

    async fn health(&self) -> Result<(), CoreError> {
        timeout(self.health_timeout, async {
            let capabilities = validate_durable_port_bridge_with_activation(
                self.transport.as_ref(),
                self.engine_membership,
                self.durable_activation_required,
            )
            .await?;
            if self.deployment_registry_required
                && !capabilities
                    .iter()
                    .any(|capability| capability == "deploymentRegistry")
            {
                return Err(CoreError::Store {
                    reason: "port bridge is missing the deployment registry capability".into(),
                });
            }
            Ok(())
        })
        .await
        .map_err(|_| CoreError::Store {
            reason: "port bridge health check exceeded its deadline".into(),
        })?
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        TimeTimeout(deadline, self.transport.close())
            .await
            .map_err(|_| CoreError::Store {
                reason: "port bridge close exceeded its deadline".into(),
            })?
    }
}

#[cfg(test)]
mod tests {
    use super::RemotePortBridgeLifecycle;
    use crate::contracts::port_bridge::{PortBridgeHealth, PortBridgeRequest, PortBridgeTransport};
    use crate::contracts::ports::ResourceLifecycle;
    use crate::domain::error::CoreError;
    use async_trait::async_trait;
    use serde_json::Value;
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct ShutdownTransport {
        close_count: AtomicUsize,
        hangs: bool,
    }

    #[async_trait]
    impl PortBridgeTransport for ShutdownTransport {
        async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
            Ok(Value::Null)
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }

        async fn close(&self) -> Result<(), CoreError> {
            self.close_count.fetch_add(1, Ordering::Relaxed);
            if self.hangs {
                pending::<Result<(), CoreError>>().await
            } else {
                Ok(())
            }
        }
    }

    #[derive(Clone, Copy)]
    enum StalledOperation {
        Health,
        Capabilities,
    }

    struct StalledPreflightTransport(StalledOperation);

    #[async_trait]
    impl PortBridgeTransport for StalledPreflightTransport {
        async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
            Ok(Value::Null)
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            if matches!(self.0, StalledOperation::Capabilities) {
                pending().await
            } else {
                Ok(Vec::new())
            }
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            if matches!(self.0, StalledOperation::Health) {
                pending().await
            } else {
                Ok(PortBridgeHealth {
                    ok: true,
                    status: "ready".into(),
                    reason: None,
                })
            }
        }
    }

    #[tokio::test]
    async fn shutdown_closes_the_client_transport() {
        // Arrange
        let transport = Arc::new(ShutdownTransport {
            close_count: AtomicUsize::new(0),
            hangs: false,
        });
        let lifecycle = RemotePortBridgeLifecycle::new(transport.clone(), true, false);

        // Act
        let result = lifecycle.shutdown(Duration::from_secs(1)).await;

        // Assert
        assert_eq!(result, Ok(()));
        assert_eq!(transport.close_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shutdown_stops_waiting_at_the_host_deadline() {
        // Arrange
        let transport = Arc::new(ShutdownTransport {
            close_count: AtomicUsize::new(0),
            hangs: true,
        });
        let lifecycle = RemotePortBridgeLifecycle::new(transport.clone(), true, false);

        // Act
        let result = lifecycle.shutdown(Duration::ZERO).await;

        // Assert
        assert!(
            matches!(result, Err(CoreError::Store { reason: message }) if message == "port bridge close exceeded its deadline")
        );
        assert_eq!(transport.close_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn health_stops_waiting_when_service_health_exceeds_its_deadline() {
        // Arrange
        let transport = Arc::new(StalledPreflightTransport(StalledOperation::Health));
        let lifecycle = RemotePortBridgeLifecycle::new(transport, false, false)
            .with_health_timeout(Duration::from_millis(10));

        // Act
        let result = lifecycle.health().await;

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::Store { reason: message })
                if message == "port bridge health check exceeded its deadline"
        ));
    }

    #[tokio::test]
    async fn health_stops_waiting_when_capability_validation_exceeds_its_deadline() {
        // Arrange
        let transport = Arc::new(StalledPreflightTransport(StalledOperation::Capabilities));
        let lifecycle = RemotePortBridgeLifecycle::new(transport, false, false)
            .with_health_timeout(Duration::from_millis(10));

        // Act
        let result = lifecycle.health().await;

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::Store { reason: message })
                if message == "port bridge health check exceeded its deadline"
        ));
    }
}
