#[cfg(unix)]
use std::io::Error as IoError;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;

use crate::plugin_host::grpc::execute_event::Event;
use crate::plugin_host::grpc::{
    DescribeRequest as GrpcDescribeRequest, ExecuteRequest as GrpcExecuteRequest,
    HandshakeRequest as GrpcHandshakeRequest, HealthRequest as GrpcHealthRequest,
    ResolveSecretRequest as GrpcResolveSecretRequest, ResumeSignal as GrpcResumeSignal,
    ShutdownRequest as GrpcShutdownRequest, plugin_service_client,
};
use crate::plugin_host::protocol::{
    DescribeRequest, DescribeResponse, ExecuteEvent, ExecuteNodeRequest, ExecuteNodeResponse,
    HandshakeRequest, HandshakeResponse, HealthCheckRequest, HealthCheckResponse,
    MAX_EXECUTE_BUFFER_BYTES, MAX_EXECUTE_EVENTS, ProtocolError, ResolveSecretRequest,
    ResolveSecretResponse, ShutdownRequest, ShutdownResponse, TCP_TRANSPORT_V1,
};
use crate::plugin_host::supervisor::{PluginTransport, SupervisorError};
#[cfg(unix)]
use crate::plugin_host::unix_transport::{check_peer_uid, socket_owner};
use crate::plugin_host::{MAX_GRPC_MESSAGE_BYTES, MAX_PAYLOAD_BYTES};
#[cfg(unix)]
use hyper_util::rt::TokioIo;
#[cfg(unix)]
use tokio::net::UnixStream;
use tonic::transport::Error as TransportError;
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Status};
#[cfg(unix)]
use tower::service_fn;
use url::{Host, Url};

#[derive(Debug, thiserror::Error)]
enum LoopbackRpcError {
    #[error("plugin RPC returned {code:?}: <redacted>")]
    Status { code: tonic::Code, message: String },
}

impl From<LoopbackRpcError> for SupervisorError {
    fn from(error: LoopbackRpcError) -> Self {
        Self::Transport(error.to_string())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LoopbackTransportError {
    #[error("plugin endpoint must be an absolute http(s) loopback URL or Unix socket: <redacted>")]
    InvalidEndpoint(String),
    #[error("plugin launch token must not be empty")]
    EmptyToken,
    #[error("plugin endpoint connection failed: <redacted>")]
    Connect(#[from] TransportError),
}

pub struct LoopbackPluginTransport {
    client: plugin_service_client::PluginServiceClient<Channel>,
    token: String,
}

impl LoopbackPluginTransport {
    pub async fn connect(
        endpoint: impl AsRef<str>,
        token: impl Into<String>,
    ) -> Result<Self, LoopbackTransportError> {
        let endpoint = endpoint.as_ref();
        let token = token.into();
        if token.trim().is_empty() {
            return Err(LoopbackTransportError::EmptyToken);
        }
        let channel = if let Some(path) = endpoint.strip_prefix("unix:") {
            if !Path::new(path).is_absolute() || path.as_bytes().contains(&0) {
                return Err(LoopbackTransportError::InvalidEndpoint(endpoint.into()));
            }
            #[cfg(unix)]
            {
                let path = PathBuf::from(path);
                Endpoint::from_static("http://[::]:50051")
                    .connect_with_connector(service_fn(move |_| {
                        let path = path.clone();
                        async move {
                            let expected_peer_uid = socket_owner(&path)?;
                            let stream = UnixStream::connect(path).await?;
                            check_peer_uid(&stream, expected_peer_uid)?;
                            Ok::<_, IoError>(TokioIo::new(stream))
                        }
                    }))
                    .await?
            }
            #[cfg(not(unix))]
            return Err(LoopbackTransportError::InvalidEndpoint(endpoint.into()));
        } else {
            validate_loopback_endpoint(endpoint)?;
            Endpoint::from_shared(endpoint.to_owned())?
                .connect()
                .await?
        };
        let client = plugin_service_client::PluginServiceClient::new(channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);
        Ok(Self { client, token })
    }

    async fn execute_wire(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        let mut client = self.client.clone();
        let response = client
            .execute(Request::new(GrpcExecuteRequest {
                auth_token: self.token.clone(),
                execution_id: request.execution_id,
                invocation_id: request.invocation_id,
                invocation_token: request.invocation_token,
                node_id: request.node_id,
                extension_id: request.extension_id,
                extension_version: request.extension_version,
                attempt: request.attempt,
                deadline_ms: request.deadline_ms,
                idempotency_key: request.idempotency_key,
                resolved_input: request.resolved_input,
                extension_state: request.extension_state,
                resume_signal: Some(GrpcResumeSignal {
                    topic: request.resume_signal.topic,
                    correlation_digest: request.resume_signal.correlation_digest,
                    payload: request.resume_signal.payload,
                }),
                capabilities: request.capabilities,
                redacted_context: request.redacted_context,
                secret_handles: request.secret_handles,
                operator_kind: request.operator_kind,
                schema_version: request.schema_version,
                traceparent: request.traceparent,
                tracestate: request.tracestate,
                baggage: request.baggage,
                hermetic: request.hermetic,
                egress_policy_json: request.egress_policy_json,
            }))
            .await
            .map_err(status_error)?;
        let mut stream = response.into_inner();
        let mut events = Vec::new();
        let mut buffered_bytes = 0usize;
        let mut terminal_count = 0usize;
        while let Some(event) = stream.message().await.map_err(status_error)? {
            let event = match event.event {
                Some(Event::Progress(progress)) => ExecuteEvent {
                    progress: Some(progress),
                    ..ExecuteEvent::default()
                },
                Some(Event::Complete(complete)) => ExecuteEvent {
                    complete: Some(complete),
                    ..ExecuteEvent::default()
                },
                Some(Event::Suspend(suspend)) => ExecuteEvent {
                    suspend: Some(suspend),
                    ..ExecuteEvent::default()
                },
                Some(Event::Fail(fail)) => ExecuteEvent {
                    fail: Some(fail),
                    ..ExecuteEvent::default()
                },
                None => {
                    return Err(SupervisorError::Protocol(ProtocolError::EmptyResponse));
                }
            };
            let count = events
                .len()
                .checked_add(1)
                .ok_or(SupervisorError::Protocol(ProtocolError::TooManyEvents {
                    actual: usize::MAX,
                    maximum: MAX_EXECUTE_EVENTS,
                }))?;
            if count > MAX_EXECUTE_EVENTS {
                return Err(SupervisorError::Protocol(ProtocolError::TooManyEvents {
                    actual: count,
                    maximum: MAX_EXECUTE_EVENTS,
                }));
            }
            event.validate_payload(MAX_PAYLOAD_BYTES)?;
            buffered_bytes = buffered_bytes.checked_add(event.payload_len()).ok_or(
                SupervisorError::Protocol(ProtocolError::BufferedPayloadSizeOverflow),
            )?;
            if buffered_bytes > MAX_EXECUTE_BUFFER_BYTES {
                return Err(SupervisorError::Protocol(
                    ProtocolError::BufferedPayloadTooLarge {
                        actual: buffered_bytes,
                        maximum: MAX_EXECUTE_BUFFER_BYTES,
                    },
                ));
            }
            if event.is_terminal() {
                terminal_count = terminal_count
                    .checked_add(1)
                    .ok_or(SupervisorError::Protocol(
                        ProtocolError::MultipleTerminalEvents,
                    ))?;
                if terminal_count > 1 {
                    return Err(SupervisorError::Protocol(
                        ProtocolError::MultipleTerminalEvents,
                    ));
                }
            } else if terminal_count == 1 {
                return Err(SupervisorError::Protocol(ProtocolError::DataAfterTerminal));
            }
            events.push(event);
        }
        Ok(events)
    }
}

fn effective_supported_transports(advertised: Vec<String>) -> Vec<String> {
    if advertised.is_empty() {
        vec![TCP_TRANSPORT_V1.into()]
    } else {
        advertised
    }
}

#[async_trait::async_trait]
impl PluginTransport for LoopbackPluginTransport {
    async fn handshake(
        &self,
        request: HandshakeRequest,
    ) -> Result<HandshakeResponse, SupervisorError> {
        let mut client = self.client.clone();
        let response = client
            .handshake(Request::new(GrpcHandshakeRequest {
                auth_token: self.token.clone(),
                protocol: request.protocol,
                host_version: request.host_version,
                package_id: request.package_id,
                package_version: request.package_version,
                nonce: request.nonce,
                required_features: request.required_features,
            }))
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(HandshakeResponse {
            plugin_id: response.plugin_id,
            protocol: response.protocol,
            version: response.version,
            capabilities: response.capabilities,
            nonce: response.nonce,
            execution_mode: response.execution_mode,
            supported_transports: effective_supported_transports(response.supported_transports),
        })
    }

    async fn execute(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<ExecuteNodeResponse, SupervisorError> {
        let events = self.execute_wire(request).await?;
        ExecuteEvent::terminal_response(&events, MAX_PAYLOAD_BYTES).map_err(SupervisorError::from)
    }

    async fn health(
        &self,
        request: HealthCheckRequest,
    ) -> Result<HealthCheckResponse, SupervisorError> {
        let mut client = self.client.clone();
        let response = client
            .health(Request::new(GrpcHealthRequest {
                auth_token: self.token.clone(),
                plugin_id: request.plugin_id,
            }))
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(HealthCheckResponse {
            ready: response.ready,
            message: response.message,
        })
    }

    async fn resolve_secret(
        &self,
        request: ResolveSecretRequest,
    ) -> Result<ResolveSecretResponse, SupervisorError> {
        if request.handle.trim().is_empty() {
            return Err(SupervisorError::Transport("secret handle is empty".into()));
        }
        let mut client = self.client.clone();
        let response = client
            .resolve_secret(Request::new(GrpcResolveSecretRequest {
                auth_token: self.token.clone(),
                handle: request.handle,
            }))
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(ResolveSecretResponse {
            value: response.value,
        })
    }

    async fn describe(
        &self,
        request: DescribeRequest,
    ) -> Result<DescribeResponse, SupervisorError> {
        let mut client = self.client.clone();
        let response = client
            .describe(Request::new(GrpcDescribeRequest {
                auth_token: self.token.clone(),
                package_id: request.package_id,
                package_version: request.package_version,
            }))
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(DescribeResponse {
            package_id: response.package_id,
            package_version: response.package_version,
            operator_descriptors_json: response.operator_descriptors_json,
            descriptors_sha256: response.descriptors_sha256,
        })
    }

    async fn execute_stream(
        &self,
        request: ExecuteNodeRequest,
    ) -> Result<Vec<ExecuteEvent>, SupervisorError> {
        self.execute_wire(request).await
    }

    async fn shutdown(
        &self,
        request: ShutdownRequest,
    ) -> Result<ShutdownResponse, SupervisorError> {
        let mut client = self.client.clone();
        let response = client
            .shutdown(Request::new(GrpcShutdownRequest {
                auth_token: self.token.clone(),
                deadline_ms: request.deadline_ms,
            }))
            .await
            .map_err(status_error)?
            .into_inner();
        Ok(ShutdownResponse {
            accepted: response.accepted,
            message: response.message,
        })
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn status_error(error: Status) -> LoopbackRpcError {
    LoopbackRpcError::Status {
        code: error.code(),
        message: error.message().to_owned(),
    }
}

fn validate_loopback_endpoint(value: &str) -> Result<(), LoopbackTransportError> {
    let url =
        Url::parse(value).map_err(|_| LoopbackTransportError::InvalidEndpoint(value.into()))?;
    let loopback = match url.host() {
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        Some(Host::Domain(_)) | None => false,
    };
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || !loopback
    {
        return Err(LoopbackTransportError::InvalidEndpoint(value.into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;
    #[cfg(target_os = "linux")]
    use std::{fs::create_dir, fs::remove_dir_all, path::Path};
    use tokio::time::timeout as TimeTimeout;

    use tokio::net::TcpListener;
    #[cfg(target_os = "linux")]
    use tokio::net::UnixListener;
    use tokio::sync::{Barrier, Mutex, oneshot};
    #[cfg(target_os = "linux")]
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::TcpListenerStream;
    #[cfg(target_os = "linux")]
    use tokio_stream::wrappers::UnixListenerStream;
    use tonic::{Request, Response, Status, transport::Server};

    use crate::plugin_host::PluginTransport;
    use crate::plugin_host::grpc::execute_event::Event;
    use crate::plugin_host::grpc::{
        DescribeRequest as GrpcDescribeRequest, DescribeResponse as GrpcDescribeResponse,
        ExecuteEvent as GrpcExecuteEvent, ExecuteRequest as GrpcExecuteRequest,
        HandshakeRequest as GrpcHandshakeRequest, HandshakeResponse as GrpcHandshakeResponse,
        HealthRequest as GrpcHealthRequest, HealthResponse as GrpcHealthResponse,
        ResolveSecretRequest as GrpcResolveSecretRequest,
        ResolveSecretResponse as GrpcResolveSecretResponse, ShutdownRequest as GrpcShutdownRequest,
        ShutdownResponse as GrpcShutdownResponse,
        plugin_service_server::{PluginService, PluginServiceServer},
    };
    use crate::plugin_host::protocol::{
        DescribeRequest as LocalDescribeRequest, ExecuteNodeRequest,
        HandshakeRequest as LocalHandshakeRequest, HealthCheckRequest,
        ResolveSecretRequest as LocalResolveSecretRequest, ResumeSignal,
        ShutdownRequest as LocalShutdownRequest,
    };
    use crate::plugin_host::tonic_transport::{
        LoopbackPluginTransport, LoopbackRpcError, LoopbackTransportError,
        effective_supported_transports, status_error, validate_loopback_endpoint,
    };
    #[cfg(target_os = "linux")]
    use crate::plugin_host::unix_transport::{check_peer_uid, socket_owner};

    const TOKEN: &str = "launch-token-for-test";

    #[test]
    fn legacy_handshake_without_transport_declaration_is_tcp_only() {
        assert_eq!(
            effective_supported_transports(Vec::new()),
            ["tcp.v1"].map(str::to_owned)
        );
    }

    #[derive(Clone, Default)]
    struct TokenServer {
        observed: Arc<Mutex<Vec<String>>>,
        invocation_tokens: Arc<Mutex<Vec<String>>>,
        execute_barrier: Option<Arc<Barrier>>,
    }

    impl TokenServer {
        async fn authenticate(&self, token: String) -> Result<(), Status> {
            if token != TOKEN {
                return Err(Status::unauthenticated("invalid plugin launch token"));
            }
            self.observed.lock().await.push(token);
            Ok(())
        }
    }

    #[tonic::async_trait]
    impl PluginService for TokenServer {
        async fn handshake(
            &self,
            request: Request<GrpcHandshakeRequest>,
        ) -> Result<Response<GrpcHandshakeResponse>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            Ok(Response::new(GrpcHandshakeResponse {
                plugin_id: "official.http".into(),
                protocol: "flektor.plugin.v1".into(),
                version: "1.0.0".into(),
                capabilities: vec!["execute".into()],
                nonce: request.nonce,
                execution_mode: "grpc".into(),
                supported_transports: vec!["tcp.v1".into(), "unix.v1".into()],
            }))
        }

        async fn describe(
            &self,
            request: Request<GrpcDescribeRequest>,
        ) -> Result<Response<GrpcDescribeResponse>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            Ok(Response::new(GrpcDescribeResponse {
                package_id: request.package_id,
                package_version: request.package_version,
                operator_descriptors_json: b"[]".to_vec(),
                descriptors_sha256:
                    "sha256:4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945".into(),
            }))
        }

        type ExecuteStream = Pin<
            Box<dyn tokio_stream::Stream<Item = Result<GrpcExecuteEvent, Status>> + Send + 'static>,
        >;

        async fn execute(
            &self,
            request: Request<GrpcExecuteRequest>,
        ) -> Result<Response<Self::ExecuteStream>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            if let Some(barrier) = &self.execute_barrier {
                barrier.wait().await;
            }
            self.invocation_tokens
                .lock()
                .await
                .push(request.invocation_token);
            let events = vec![
                Ok(GrpcExecuteEvent {
                    event: Some(Event::Progress(b"halfway".to_vec())),
                }),
                Ok(GrpcExecuteEvent {
                    event: Some(Event::Complete(b"{}".to_vec())),
                }),
            ];
            Ok(Response::new(Box::pin(tokio_stream::iter(events))))
        }

        async fn health(
            &self,
            request: Request<GrpcHealthRequest>,
        ) -> Result<Response<GrpcHealthResponse>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            Ok(Response::new(GrpcHealthResponse {
                ready: true,
                message: "ready".into(),
            }))
        }

        async fn resolve_secret(
            &self,
            request: Request<GrpcResolveSecretRequest>,
        ) -> Result<Response<GrpcResolveSecretResponse>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            Ok(Response::new(GrpcResolveSecretResponse {
                value: format!("resolved:{}", request.handle).into_bytes(),
            }))
        }

        async fn shutdown(
            &self,
            request: Request<GrpcShutdownRequest>,
        ) -> Result<Response<GrpcShutdownResponse>, Status> {
            let request = request.into_inner();
            self.authenticate(request.auth_token).await?;
            Ok(Response::new(GrpcShutdownResponse {
                accepted: true,
                message: "stopping".into(),
            }))
        }
    }

    #[test]
    fn only_literal_loopback_endpoints_are_accepted() {
        // Arrange
        let ipv4 = "http://127.0.0.1:3210";
        let ipv6 = "http://[::1]:3210";
        let hostname = "http://localhost:3210";
        let remote = "https://plugins.example.test";

        // Act
        let ipv4_result = validate_loopback_endpoint(ipv4);
        let ipv6_result = validate_loopback_endpoint(ipv6);
        let hostname_result = validate_loopback_endpoint(hostname);
        let remote_result = validate_loopback_endpoint(remote);

        // Assert
        assert!(ipv4_result.is_ok());
        assert!(ipv6_result.is_ok());
        assert!(matches!(
            hostname_result,
            Err(LoopbackTransportError::InvalidEndpoint(_))
        ));
        assert!(matches!(
            remote_result,
            Err(LoopbackTransportError::InvalidEndpoint(_))
        ));
    }

    #[tokio::test]
    async fn concrete_transport_authenticates_every_plugin_rpc() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = TokenServer::default();
        let observed = Arc::clone(&server.observed);
        let invocation_tokens = Arc::clone(&server.invocation_tokens);
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(PluginServiceServer::new(server))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = stopped.await;
                })
                .await
                .expect("plugin test server");
        });

        let transport = Arc::new(
            LoopbackPluginTransport::connect(format!("http://{address}"), TOKEN)
                .await
                .expect("loopback transport"),
        );

        // Act
        let handshake = transport
            .handshake(LocalHandshakeRequest {
                protocol: "flektor.plugin.v1".into(),
                host_version: "1.0.0".into(),
                package_id: "official.http".into(),
                package_version: "1.0.0".into(),
                nonce: "nonce-1".into(),
                required_features: vec!["streaming-execute".into()],
            })
            .await
            .expect("handshake");
        let description = transport
            .describe(LocalDescribeRequest {
                package_id: "official.http".into(),
                package_version: "1.0.0".into(),
            })
            .await
            .expect("describe");
        let events = transport
            .execute_stream(ExecuteNodeRequest {
                execution_id: "execution-1".into(),
                invocation_id: "node-1".into(),
                invocation_token: "invocation-token-1".into(),
                node_id: "http".into(),
                extension_id: "official.http".into(),
                extension_version: "1.0.0".into(),
                attempt: 1,
                deadline_ms: 1_000,
                idempotency_key: "execution-1/node-1".into(),
                hermetic: false,
                egress_policy_json: Vec::new(),
                resolved_input: b"{}".to_vec(),
                extension_state: Vec::new(),
                resume_signal: ResumeSignal::default(),
                capabilities: Vec::new(),
                redacted_context: b"{}".to_vec(),
                secret_handles: Vec::new(),
                operator_kind: "OFFICIAL.HTTP:REQUEST".into(),
                schema_version: 1,
                traceparent: String::new(),
                tracestate: String::new(),
                baggage: String::new(),
            })
            .await
            .expect("execute");
        let health = transport
            .health(HealthCheckRequest {
                plugin_id: "official.http".into(),
            })
            .await
            .expect("health");
        let secret = transport
            .resolve_secret(LocalResolveSecretRequest {
                handle: "secret:approval".into(),
            })
            .await
            .expect("resolve secret");
        let shutdown = transport
            .shutdown(LocalShutdownRequest { deadline_ms: 100 })
            .await
            .expect("shutdown");
        let _ = stop.send(());
        let task_result = task.await;
        let observed_tokens = observed.lock().await.clone();
        let observed_invocation_tokens = invocation_tokens.lock().await.clone();

        // Assert
        assert_eq!(handshake.nonce, "nonce-1");
        assert_eq!(description.package_id, "official.http");
        assert_eq!(description.package_version, "1.0.0");
        assert_eq!(events.len(), 2);
        assert!(health.ready);
        assert_eq!(health.message, "ready");
        assert_eq!(secret.value, b"resolved:secret:approval");
        assert!(shutdown.accepted);
        assert_eq!(observed_tokens, [TOKEN, TOKEN, TOKEN, TOKEN, TOKEN, TOKEN]);
        assert_eq!(observed_invocation_tokens, ["invocation-token-1"]);
        task_result.expect("server task");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn concrete_transport_authenticates_over_unix_socket() {
        let directory =
            Path::new("/tmp").join(format!("flektor-plugin-uds-{}", uuid::Uuid::new_v4()));
        create_dir(&directory).expect("create private socket directory");
        let socket_path = directory.join("plugin.sock");
        let listener = UnixListener::bind(&socket_path).expect("bind plugin Unix socket");
        let expected_peer_uid = socket_owner(&socket_path).expect("socket owner");
        let incoming =
            UnixListenerStream::new(listener).filter_map(move |connection| match connection {
                Ok(stream) if check_peer_uid(&stream, expected_peer_uid).is_ok() => {
                    Some(Ok(stream))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            });
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(PluginServiceServer::new(TokenServer::default()))
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = stopped.await;
                })
                .await
                .expect("plugin Unix test server");
        });

        let transport =
            LoopbackPluginTransport::connect(format!("unix:{}", socket_path.display()), TOKEN)
                .await
                .expect("authenticated Unix transport");
        let handshake = transport
            .handshake(LocalHandshakeRequest {
                protocol: "flektor.plugin.v1".into(),
                host_version: "1.0.0".into(),
                package_id: "official.http".into(),
                package_version: "1.0.0".into(),
                nonce: "nonce-unix".into(),
                required_features: vec!["streaming-execute".into()],
            })
            .await
            .expect("Unix handshake");

        assert_eq!(handshake.supported_transports, ["tcp.v1", "unix.v1"]);
        let _ = stop.send(());
        task.await.expect("plugin task");
        remove_dir_all(directory).expect("remove private socket directory");
    }

    #[tokio::test]
    async fn cloned_tonic_clients_allow_health_and_execute_calls_to_progress_concurrently() {
        // Arrange
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let barrier = Arc::new(Barrier::new(2));
        let server = TokenServer {
            execute_barrier: Some(Arc::clone(&barrier)),
            ..TokenServer::default()
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(PluginServiceServer::new(server))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    let _ = stopped.await;
                })
                .await
                .expect("plugin test server");
        });
        let transport = Arc::new(
            LoopbackPluginTransport::connect(format!("http://{address}"), TOKEN)
                .await
                .expect("loopback transport"),
        );
        let request = |invocation_id: &str| ExecuteNodeRequest {
            execution_id: format!("execution-{invocation_id}"),
            invocation_id: invocation_id.into(),
            invocation_token: format!("token-{invocation_id}"),
            node_id: "node".into(),
            extension_id: "official.http".into(),
            extension_version: "1.0.0".into(),
            attempt: 1,
            deadline_ms: 1_000,
            idempotency_key: format!("execution-{invocation_id}/{invocation_id}"),
            hermetic: false,
            egress_policy_json: Vec::new(),
            resolved_input: b"{}".to_vec(),
            extension_state: Vec::new(),
            resume_signal: ResumeSignal::default(),
            capabilities: Vec::new(),
            redacted_context: b"{}".to_vec(),
            secret_handles: Vec::new(),
            operator_kind: "OFFICIAL.HTTP:REQUEST".into(),
            schema_version: 1,
            traceparent: String::new(),
            tracestate: String::new(),
            baggage: String::new(),
        };
        let first_request = request("first");
        let second_request = request("second");
        let first = tokio::spawn({
            let transport = Arc::clone(&transport);
            async move { transport.execute_stream(first_request).await }
        });
        let second = tokio::spawn({
            let transport = Arc::clone(&transport);
            async move { transport.execute_stream(second_request).await }
        });

        // Act
        let health = TimeTimeout(
            Duration::from_secs(1),
            transport.health(HealthCheckRequest {
                plugin_id: "official.http".into(),
            }),
        )
        .await;
        let first_result = TimeTimeout(Duration::from_secs(1), first).await;
        let second_result = TimeTimeout(Duration::from_secs(1), second).await;
        let _ = stop.send(());
        let server_result = task.await;

        // Assert
        assert!(health.expect("health was serialized").is_ok());
        assert!(first_result.expect("first execute was serialized").is_ok());
        assert!(
            second_result
                .expect("second execute was serialized")
                .is_ok()
        );
        server_result.expect("server task");
    }

    #[test]
    fn tonic_status_conversion_retains_the_classification_until_the_boundary() {
        // Arrange
        let status = Status::unavailable("fixture unavailable");

        // Act
        let converted = status_error(status);

        // Assert
        assert!(matches!(
            converted,
            LoopbackRpcError::Status {
                code: tonic::Code::Unavailable,
                message
            } if message == "fixture unavailable"
        ));
    }
}
