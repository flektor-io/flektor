//! Engine listener configuration, authentication policy, and serve lifecycle.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tonic::transport::Error as TransportError;

use tokio_stream::StreamExt;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use crate::contracts::host::{ListenerConnectionBudget, ListenerKind};
use crate::engine_core::internal::{
    DEFAULT_SERVER_BODY_READ_TIMEOUT_MS, DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION,
    DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS, DEFAULT_SERVER_HTTP2_KEEPALIVE_S,
    DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S, DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS,
    DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES, DEFAULT_SERVER_TCP_KEEPALIVE_S, DEFAULT_TRANSPORT_BYTES,
    LimitMode, LimitSet,
};
use crate::transport_impl::engine_service::engine_worker::{
    WorkerActivationAdmission, WorkerActivationBroker,
};
use crate::transport_impl::engine_service::{
    EngineAuthenticator, EngineDispatcher, EngineGrpcService, flektor_engine_v1,
};
use crate::transport_impl::panic_containment::PanicContainmentLayer;
use crate::transport_impl::transport_io::{
    DEFAULT_RESPONSE_WRITE_TIMEOUT, ResponseWriteTimeoutIo, limit_tcp_incoming,
};

const DEFAULT_MAX_LISTENER_CONNECTIONS: usize = 1_024;
const MAX_LISTENER_CONNECTIONS: usize = 65_536;

#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error(
        "non-loopback listeners require an authenticator and TLS terminated by an external component"
    )]
    AuthenticationRequired,
    #[error("engine transport failed: <redacted>")]
    Transport(#[from] TransportError),
    #[error("engine configuration failed: <redacted>")]
    Configuration(String),
}

/// Transport-level limits for the engine gRPC and Connect JSON listeners.
///
/// `ConnectJsonServer` applies the header-read timeout to HTTP/1 connections and the body-read
/// timeout is applied by the Connect JSON router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServerTransportLimits {
    pub max_engine_connections: usize,
    pub max_control_connections: usize,
    pub max_admin_connections: usize,
    pub max_message_bytes: usize,
    pub concurrency_per_connection: usize,
    pub http2_max_concurrent_streams: u32,
    pub max_stream_chunk_bytes: usize,
    pub http2_keepalive_interval: Duration,
    pub http2_keepalive_timeout: Duration,
    pub tcp_keepalive: Duration,
    pub header_read_timeout: Duration,
    pub body_read_timeout: Duration,
}

impl Default for ServerTransportLimits {
    fn default() -> Self {
        Self {
            max_engine_connections: DEFAULT_MAX_LISTENER_CONNECTIONS,
            max_control_connections: DEFAULT_MAX_LISTENER_CONNECTIONS,
            max_admin_connections: DEFAULT_MAX_LISTENER_CONNECTIONS,
            max_message_bytes: DEFAULT_TRANSPORT_BYTES,
            concurrency_per_connection: usize::try_from(DEFAULT_SERVER_CONCURRENCY_PER_CONNECTION)
                .unwrap_or(usize::MAX),
            http2_max_concurrent_streams: u32::try_from(
                DEFAULT_SERVER_HTTP2_MAX_CONCURRENT_STREAMS,
            )
            .unwrap_or(u32::MAX),
            max_stream_chunk_bytes: usize::try_from(DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES)
                .unwrap_or(usize::MAX),
            http2_keepalive_interval: Duration::from_secs(DEFAULT_SERVER_HTTP2_KEEPALIVE_S),
            http2_keepalive_timeout: Duration::from_secs(DEFAULT_SERVER_HTTP2_KEEPALIVE_TIMEOUT_S),
            tcp_keepalive: Duration::from_secs(DEFAULT_SERVER_TCP_KEEPALIVE_S),
            header_read_timeout: Duration::from_millis(DEFAULT_SERVER_HEADER_READ_TIMEOUT_MS),
            body_read_timeout: Duration::from_millis(DEFAULT_SERVER_BODY_READ_TIMEOUT_MS),
        }
    }
}

impl ServerTransportLimits {
    /// Default total timeout for reading a Connect JSON request body.
    pub const DEFAULT_BODY_READ_TIMEOUT: Duration =
        Duration::from_millis(DEFAULT_SERVER_BODY_READ_TIMEOUT_MS);

    /// Rejects zero limits and clamps the gRPC message size to the domain transport ceiling.
    pub fn normalize(self, limits: &LimitSet) -> Result<Self, ServeError> {
        if self.max_engine_connections == 0
            || self.max_control_connections == 0
            || self.max_admin_connections == 0
            || self.max_engine_connections > MAX_LISTENER_CONNECTIONS
            || self.max_control_connections > MAX_LISTENER_CONNECTIONS
            || self.max_admin_connections > MAX_LISTENER_CONNECTIONS
            || self.max_message_bytes == 0
            || self.concurrency_per_connection == 0
            || self.http2_max_concurrent_streams == 0
            || self.max_stream_chunk_bytes == 0
            || self.http2_keepalive_interval.is_zero()
            || self.http2_keepalive_timeout.is_zero()
            || self.tcp_keepalive.is_zero()
            || self.header_read_timeout.is_zero()
            || self.body_read_timeout.is_zero()
            || limits.transport_bytes == 0
        {
            return Err(ServeError::Configuration(
                "server transport limits must be greater than zero".into(),
            ));
        }

        Ok(Self {
            max_message_bytes: self.max_message_bytes.min(limits.transport_bytes),
            max_stream_chunk_bytes: self
                .max_stream_chunk_bytes
                .min(self.max_message_bytes)
                .min(limits.transport_bytes),
            ..self
        })
    }

    fn apply_stream_chunk_limit(self, service: &mut EngineGrpcService) {
        service.server.max_stream_chunk_bytes =
            u64::try_from(self.max_stream_chunk_bytes).unwrap_or(u64::MAX);
    }
}

pub fn validate_listener(address: SocketAddr, authenticated: bool) -> Result<(), ServeError> {
    if !address.ip().is_loopback() && !authenticated {
        return Err(ServeError::AuthenticationRequired);
    }
    Ok(())
}

pub async fn serve(
    address: SocketAddr,
    dispatcher: Arc<dyn EngineDispatcher>,
) -> Result<(), ServeError> {
    validate_listener(address, false)?;
    serve_with_options(address, EngineServerOptions::new(dispatcher)).await
}

pub async fn serve_with_authenticator(
    address: SocketAddr,
    dispatcher: Arc<dyn EngineDispatcher>,
    authenticator: Option<Arc<dyn EngineAuthenticator>>,
) -> Result<(), ServeError> {
    serve_with_options(
        address,
        EngineServerOptions::new(dispatcher).with_authenticator(authenticator),
    )
    .await
}

/// Configuration for composing the engine gRPC server.
///
/// Construct options with [`EngineServerOptions::new`] and use the consuming `with_*` methods to
/// add optional authentication, worker admission, a durable activation broker, a contract digest,
/// or payload limits. The dispatcher is always required.
///
/// A non-loopback address is valid only when `authenticator` is `Some`. Worker admission and the
/// worker broker are independent: admission selects eligible workers, while the broker owns
/// activation stream delivery and requires a durable authority in production.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use flektor_host::protocol_impl::{EngineDispatcher, EngineServerOptions};
///
/// fn server_options(dispatcher: Arc<dyn EngineDispatcher>) -> EngineServerOptions {
///     EngineServerOptions::new(dispatcher)
///         .with_contract_digest("sha256:contract-digest")
/// }
/// ```
pub struct EngineServerOptions {
    /// Required engine operation dispatcher.
    pub dispatcher: Arc<dyn EngineDispatcher>,
    /// Authenticator for request identity metadata; required off loopback.
    pub authenticator: Option<Arc<dyn EngineAuthenticator>>,
    /// Optional policy that admits workers to activation streams.
    pub worker_admission: Option<Arc<dyn WorkerActivationAdmission>>,
    /// Optional broker for connected worker activation streams.
    pub worker_broker: Option<Arc<WorkerActivationBroker>>,
    /// Optional digest of the host's versioned engine contract bundle.
    pub contract_digest: Option<String>,
    /// Request and response limits normalized before the listener starts.
    pub limits: LimitSet,
    pub transport_limits: ServerTransportLimits,
}

impl EngineServerOptions {
    pub fn new(dispatcher: Arc<dyn EngineDispatcher>) -> Self {
        Self {
            dispatcher,
            authenticator: None,
            worker_admission: None,
            worker_broker: None,
            contract_digest: None,
            limits: LimitSet::default().with_mode(LimitMode::Enforce),
            transport_limits: ServerTransportLimits::default(),
        }
    }

    pub fn with_authenticator(
        mut self,
        authenticator: Option<Arc<dyn EngineAuthenticator>>,
    ) -> Self {
        self.authenticator = authenticator;
        self
    }

    pub fn with_worker_admission(mut self, admission: Arc<dyn WorkerActivationAdmission>) -> Self {
        self.worker_admission = Some(admission);
        self
    }

    pub fn with_worker_broker(mut self, broker: Arc<WorkerActivationBroker>) -> Self {
        self.worker_broker = Some(broker);
        self
    }

    pub fn with_contract_digest(mut self, digest: impl Into<String>) -> Self {
        self.contract_digest = Some(digest.into());
        self
    }

    pub fn with_limits(mut self, limits: LimitSet) -> Self {
        self.limits = limits;
        self
    }

    /// Configures transport limits for the engine gRPC listener.
    pub fn with_transport_limits(mut self, limits: ServerTransportLimits) -> Self {
        self.transport_limits = limits;
        self
    }
}

/// Validates options, binds the engine service, and serves until the transport exits.
///
/// Listener authentication is checked before binding. The server also normalizes [`LimitSet`]
/// and applies the optional worker admission and broker configuration to [`EngineGrpcService`].
/// This function owns the listener for the duration of the future; hosts that need coordinated
/// shutdown should run it in a task and cancel or abort that task as part of their lifecycle.
///
/// # Errors
///
/// Returns [`ServeError::AuthenticationRequired`] for an unauthenticated non-loopback listener,
/// [`ServeError::Configuration`] for an invalid contract digest or limit set, and
/// [`ServeError::Transport`] if serving the gRPC transport fails.
///
/// # Panics
///
/// This function does not intentionally panic. A panic in a dispatcher or runtime task is not
/// converted into [`ServeError`].
///
/// # Examples
///
/// ```
/// use std::{net::SocketAddr, sync::Arc};
/// use flektor_host::protocol_impl::{
///     EngineDispatcher, EngineServerOptions, ServeError, serve_with_options,
/// };
///
/// fn options(dispatcher: Arc<dyn EngineDispatcher>) -> EngineServerOptions {
///     EngineServerOptions::new(dispatcher)
///         .with_contract_digest("sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
/// }
///
/// async fn serve_local(
///     dispatcher: Arc<dyn EngineDispatcher>,
/// ) -> Result<(), ServeError> {
///     let address = "127.0.0.1:50053".parse::<SocketAddr>().unwrap();
///     serve_with_options(address, options(dispatcher)).await
/// }
///
/// let _serve_local = serve_local;
/// ```
pub async fn serve_with_options(
    address: SocketAddr,
    options: EngineServerOptions,
) -> Result<(), ServeError> {
    validate_listener(address, options.authenticator.is_some())?;
    let mut service = match options.authenticator {
        Some(authenticator) => {
            EngineGrpcService::with_authenticator(options.dispatcher, authenticator)
        }
        None => EngineGrpcService::new(options.dispatcher),
    };
    if let Some(admission) = options.worker_admission {
        service = service.with_worker_admission(admission);
    }
    if let Some(broker) = options.worker_broker {
        service = service.with_worker_broker(broker);
    }
    if let Some(digest) = options.contract_digest {
        service = service
            .with_contract_digest(digest)
            .map_err(ServeError::Configuration)?;
    }
    service.limits = options
        .limits
        .normalize()
        .map_err(|error| ServeError::Configuration(error.to_string()))?;
    let transport_limits = options.transport_limits.normalize(&service.limits)?;
    transport_limits.apply_stream_chunk_limit(&mut service);
    let connection_budget = ListenerConnectionBudget::new(
        ListenerKind::Engine,
        transport_limits.max_engine_connections,
    );
    let incoming = limit_tcp_incoming(
        TcpIncoming::bind(address)
            .map_err(|_error| {
                ServeError::Configuration(format!(
                    "engine listener failed: {error}",
                    error = "<redacted>"
                ))
            })?
            .with_nodelay(Some(true))
            .with_keepalive(Some(transport_limits.tcp_keepalive)),
        connection_budget,
    )
    .map(|connection| {
        connection.map(|stream| ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT))
    });

    Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(transport_limits.concurrency_per_connection)
        .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
        .http2_keepalive_interval(Some(transport_limits.http2_keepalive_interval))
        .http2_keepalive_timeout(Some(transport_limits.http2_keepalive_timeout))
        .add_service(
            flektor_engine_v1::engine_service_server::EngineServiceServer::new(service)
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        )
        .serve_with_incoming(incoming)
        .await
        .map_err(ServeError::Transport)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::super::EngineGrpcService;
    use super::{EngineServerOptions, ServeError, ServerTransportLimits};
    use crate::engine_core::internal::{
        DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES, DEFAULT_TRANSPORT_BYTES, EngineCapabilities,
        LimitSet,
    };
    use crate::transport_impl::EngineDispatcher;

    struct EmptyDispatcher;

    #[async_trait::async_trait]
    impl EngineDispatcher for EmptyDispatcher {
        async fn invoke(&self, _operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
            Ok(Vec::new())
        }

        async fn capabilities(&self) -> EngineCapabilities {
            EngineCapabilities {
                protocol: "flektor.engine.v1".into(),
                version: "1.0.0".into(),
                features: Vec::new(),
                operators: Vec::new(),
                control_nodes: Vec::new(),
                operations: Vec::new(),
                ports: Vec::new(),
                modules: Vec::new(),
            }
        }
    }

    #[test]
    fn transport_limits_reject_zero_values() {
        // Arrange
        let limits = LimitSet::default().normalize().expect("limit set");
        let zero_domain_limit = LimitSet {
            transport_bytes: 0,
            ..LimitSet::default()
        };
        let default = ServerTransportLimits::default();
        let invalid = [
            ServerTransportLimits {
                max_engine_connections: 0,
                ..default
            },
            ServerTransportLimits {
                max_control_connections: 0,
                ..default
            },
            ServerTransportLimits {
                max_admin_connections: 0,
                ..default
            },
            ServerTransportLimits {
                max_engine_connections: 65_537,
                ..default
            },
            ServerTransportLimits {
                max_message_bytes: 0,
                ..default
            },
            ServerTransportLimits {
                concurrency_per_connection: 0,
                ..default
            },
            ServerTransportLimits {
                http2_max_concurrent_streams: 0,
                ..default
            },
            ServerTransportLimits {
                max_stream_chunk_bytes: 0,
                ..default
            },
            ServerTransportLimits {
                http2_keepalive_interval: Duration::ZERO,
                ..default
            },
            ServerTransportLimits {
                http2_keepalive_timeout: Duration::ZERO,
                ..default
            },
            ServerTransportLimits {
                tcp_keepalive: Duration::ZERO,
                ..default
            },
            ServerTransportLimits {
                header_read_timeout: Duration::ZERO,
                ..default
            },
            ServerTransportLimits {
                body_read_timeout: Duration::ZERO,
                ..default
            },
        ];

        // Act
        let normalized = invalid.map(|value| value.normalize(&limits));
        let zero_domain_result = ServerTransportLimits::default().normalize(&zero_domain_limit);

        // Assert
        assert!(
            normalized
                .iter()
                .all(|result| matches!(result, Err(ServeError::Configuration(_))))
        );
        assert!(matches!(
            zero_domain_result,
            Err(ServeError::Configuration(_))
        ));
    }

    #[test]
    fn transport_limits_clamp_message_size_to_the_limit_set() {
        // Arrange
        let domain_limits = LimitSet {
            transport_bytes: 1_024,
            ..LimitSet::default()
        }
        .normalize()
        .expect("limit set");
        let transport_limits = ServerTransportLimits {
            max_message_bytes: 2_048,
            ..ServerTransportLimits::default()
        };

        // Act
        let normalized = transport_limits
            .normalize(&domain_limits)
            .expect("transport limits");

        // Assert
        assert_eq!(normalized.max_message_bytes, 1_024);
    }

    #[test]
    fn transport_limits_default_to_the_documented_values() {
        // Arrange
        let limits = ServerTransportLimits::default();

        // Act
        let values = (
            limits.max_message_bytes,
            limits.concurrency_per_connection,
            limits.http2_max_concurrent_streams,
            limits.max_stream_chunk_bytes,
            limits.http2_keepalive_interval,
            limits.http2_keepalive_timeout,
            limits.tcp_keepalive,
            limits.header_read_timeout,
            limits.body_read_timeout,
        );

        // Assert
        assert_eq!(values.0, DEFAULT_TRANSPORT_BYTES);
        assert_eq!(values.1, 128);
        assert_eq!(values.2, 64);
        assert_eq!(
            values.3,
            usize::try_from(DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES).unwrap_or(usize::MAX)
        );
        assert_eq!(values.4, Duration::from_secs(30));
        assert_eq!(values.5, Duration::from_secs(10));
        assert_eq!(values.6, Duration::from_secs(60));
        assert_eq!(values.7, Duration::from_secs(10));
        assert_eq!(values.8, Duration::from_secs(30));
        assert_eq!(limits.max_engine_connections, 1_024);
        assert_eq!(limits.max_control_connections, 1_024);
        assert_eq!(limits.max_admin_connections, 1_024);
    }

    #[test]
    fn engine_server_options_accept_transport_limits() {
        // Arrange
        let dispatcher: Arc<dyn EngineDispatcher> = Arc::new(EmptyDispatcher);
        let limits = ServerTransportLimits {
            concurrency_per_connection: 4,
            http2_max_concurrent_streams: 9,
            max_stream_chunk_bytes: 32_768,
            http2_keepalive_interval: Duration::from_secs(45),
            http2_keepalive_timeout: Duration::from_secs(12),
            tcp_keepalive: Duration::from_secs(90),
            header_read_timeout: Duration::from_secs(15),
            body_read_timeout: Duration::from_secs(45),
            ..ServerTransportLimits::default()
        };

        // Act
        let options = EngineServerOptions::new(dispatcher).with_transport_limits(limits);

        // Assert
        assert_eq!(options.transport_limits, limits);
    }

    #[test]
    fn transport_chunk_limit_is_applied_to_the_engine_service() {
        // Arrange
        let dispatcher: Arc<dyn EngineDispatcher> = Arc::new(EmptyDispatcher);
        let mut service = EngineGrpcService::new(dispatcher);
        let limits = ServerTransportLimits {
            max_stream_chunk_bytes: 4_096,
            ..ServerTransportLimits::default()
        };

        // Act
        limits.apply_stream_chunk_limit(&mut service);

        // Assert
        assert_eq!(service.server.max_stream_chunk_bytes, 4_096);
    }
}
