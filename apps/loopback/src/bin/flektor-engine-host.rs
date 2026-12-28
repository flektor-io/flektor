use std::error::Error;
use std::future::Future;
use std::io::ErrorKind as IoErrorKind;
use std::io::{Error as IoError, Result as IoResult};
use std::panic::resume_unwind;
use std::path::Path;
use std::thread;
use std::{
    env,
    net::SocketAddr,
    process::ExitCode,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::BufReader as IoBufReader;
use tokio::io::stdin as IoStdin;
use tokio::io::stdout as IoStdout;
use tokio::net::TcpListener as NetTcpListener;
use tokio::runtime::Builder as RuntimeBuilder;
use tokio::signal::ctrl_c as SignalCtrlC;
use tokio::task::JoinHandle as TaskJoinHandle;
use tonic::transport::Error as TransportError;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{
    NodeContext, Principal, PrincipalKind, ProductScope, WorkerSelector,
};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::AdminSelector;
use flektor_contracts::domain::workflow::LimitSet;
use flektor_contracts::host::{ListenerConnectionBudget, ListenerKind};
use flektor_contracts::port_bridge::{
    PortBridgeTransport, validate_durable_port_bridge_with_activation,
};
use flektor_contracts::ports::{
    AcceptedTokens, AdminAuditEvent, AdminAuditPolicy, AdminAuditPort, AdminAuthorizerPort,
    AuthorizationPermission, DeploymentRegistryConnectorKey, DurableActivationConnectorKey,
    IdentityError, RequestIdentitySigner, RequestIdentityVerifier, RevocationList,
    VerifiedIdentity,
};
use flektor_host::host::{FlektorRuntime, HostBuilder, RemotePortBridgeConfig};
#[cfg(feature = "graph-code")]
use flektor_host::protocol_impl::CodeGrpcService;
#[cfg(feature = "graph-code")]
use flektor_host::protocol_impl::flektor_code_v1::code_service_server::CodeServiceServer;
use flektor_host::protocol_impl::panic_containment::PanicContainmentLayer;
use flektor_host::protocol_impl::transport_io::{
    DEFAULT_RESPONSE_WRITE_TIMEOUT, ResponseWriteTimeoutIo, limit_tcp_incoming,
};
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, ControlGrpcService, EmbeddedControlHost, EngineAuthenticator,
    EngineDispatcher, EngineGrpcService, FileIdentitySigner, HostAdminControlBindings,
    HostAdminGrpcService, MAX_HOST_ADMIN_REQUEST_BYTES, PlacementWorkerAdmission,
    RemoteExecutionDispatcher, RequestMetadata, ServerTransportLimits, WorkerActivationBroker,
    WorkerActivationCommands, WorkerActivationEvents, WorkerActivationStreamRequest,
    flektor_admin_v1, flektor_control_v1, flektor_engine_v1, port_bridge::ConnectPortBridgeClient,
};
use flektor_runtime::internal::EngineCapabilities;
use flektor_sdk::{Flektor, HostOptions, Scope, SessionTransport};
use futures::{StreamExt, stream};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, sleep};
use tonic::transport::{Server, server::TcpIncoming};

const HOST_THREAD_STACK_BYTES: usize = 8 * 1024 * 1024;

fn main() -> ExitCode {
    // The default main thread stack is too small to compose a Host, notably 1 MiB on Windows.
    let host = thread::Builder::new()
        .name("flektor-engine-host".into())
        .stack_size(HOST_THREAD_STACK_BYTES)
        .spawn(|| {
            let runtime = RuntimeBuilder::new_multi_thread()
                .thread_stack_size(HOST_THREAD_STACK_BYTES)
                .enable_all()
                .build()
                .map_err(|error| error.to_string())?;
            runtime.block_on(run()).map_err(|error| error.to_string())
        });
    let result = match host {
        Ok(host) => host.join().unwrap_or_else(|payload| resume_unwind(payload)),
        Err(error) => Err(error.to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("flektor-engine-host: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    match env::args().nth(1).as_deref() {
        Some("__managed-sdk-host") => return run_managed_sdk_host().await,
        Some("__managed-loopback-host") => {
            return flektor_host_loopback::run_process_host().await;
        }
        _ => {}
    }
    let configured_admin_bind = env::var("FLEKTOR_ADMIN_BIND")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let service_tokens = resolve_service_tokens(
        env::var("FLEKTOR_ENGINE_AUTH_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty()),
        env::var("FLEKTOR_CONTROL_AUTH_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty()),
        env::var("FLEKTOR_ADMIN_AUTH_TOKEN")
            .ok()
            .filter(|token| !token.trim().is_empty()),
        configured_admin_bind.is_some(),
    )?;
    let execution_endpoint = env::var("FLEKTOR_EXECUTION_ENDPOINT")
        .map_err(|_| "FLEKTOR_EXECUTION_ENDPOINT is required")?;
    if execution_endpoint.trim().is_empty() {
        return Err("FLEKTOR_EXECUTION_ENDPOINT must not be empty".into());
    }
    let listen = env::var("FLEKTOR_ENGINE_BIND")
        .unwrap_or_else(|_| "127.0.0.1:50051".into())
        .parse::<SocketAddr>()?;
    let admin_listen = service_tokens
        .admin
        .as_ref()
        .map(|_| {
            configured_admin_bind
                .unwrap_or_else(|| "127.0.0.1:50052".into())
                .parse::<SocketAddr>()
        })
        .transpose()?;
    if admin_listen.is_some_and(|address| listen.port() == address.port()) {
        return Err("admin and engine listeners must use separate ports".into());
    }
    let port_bridge_endpoint =
        env::var("FLEKTOR_PORT_BRIDGE_URL").unwrap_or_else(|_| "http://127.0.0.1:3001".into());
    if port_bridge_endpoint.trim().is_empty() {
        return Err("FLEKTOR_PORT_BRIDGE_URL must not be empty".into());
    }
    let identity = load_identity_signer()?;
    let identity_subject =
        env::var("FLEKTOR_IDENTITY_SUBJECT").unwrap_or_else(|_| "flektor-engine-host".into());
    let port_bridge_timeout_ms = env::var("FLEKTOR_PORT_BRIDGE_TIMEOUT_MS")
        .unwrap_or_else(|_| "10000".into())
        .parse::<u64>()?;
    let port_bridge_startup_timeout_ms = env::var("FLEKTOR_PORT_BRIDGE_STARTUP_TIMEOUT_MS")
        .unwrap_or_else(|_| "60000".into())
        .parse::<u64>()?;
    let port_bridge = ConnectPortBridgeClient::connect(port_bridge_endpoint.clone())?;
    let port_bridge = match &identity {
        Some(signer) => port_bridge.with_identity_signer(signer.clone(), identity_subject.clone()),
        None => port_bridge,
    };
    wait_for_port_bridge_health(
        &port_bridge,
        &port_bridge_endpoint,
        Duration::from_millis(port_bridge_startup_timeout_ms),
    )
    .await?;
    let transport: Arc<dyn PortBridgeTransport> = Arc::new(port_bridge.clone());
    let bridge_capabilities =
        validate_durable_port_bridge_with_activation(transport.as_ref(), true, true).await?;
    let deployment_registry_enabled = bridge_capabilities
        .iter()
        .any(|capability| capability == "deploymentRegistry");
    let organization = env::var("FLEKTOR_SCOPE_ORGANIZATION").unwrap_or_else(|_| "local".into());
    let runtime_host = HostBuilder::new()
        .tenant_default_organization(organization.clone())
        .remote_port_bridge(
            RemotePortBridgeConfig::new(port_bridge_endpoint, port_bridge_timeout_ms)
                .with_durable_activation_required(true)
                .with_deployment_registry_enabled(deployment_registry_enabled)
                .with_transport(transport),
        )
        .build()?;

    let placement = runtime_host
        .placement()
        .cloned()
        .ok_or("remote placement port is not configured")?;
    let deployment_registry = runtime_host
        .ports()
        .connector::<DeploymentRegistryConnectorKey>()
        .ok();
    let activation_authority = runtime_host
        .ports()
        .connector::<DurableActivationConnectorKey>()
        .map_err(|_error| {
            format!(
                "durable activation authority is unavailable: {error}",
                error = "<redacted>"
            )
        })?;
    let mut runtime = FlektorRuntime::from_host(runtime_host)?;
    runtime.serve()?;
    if !runtime.read_handle().readiness().await.ready {
        return Err("Flektor runtime host is not ready".into());
    }
    let runtime_config = runtime.runtime_config().config().await;
    let shutdown_grace = runtime_config.worker.shutdown_grace();
    let max_worker_slots = runtime_config
        .placement
        .effective_worker_slots(runtime_config.worker.concurrency);
    let worker_scopes = runtime_config.worker.scopes;
    let dispatcher: Arc<dyn EngineDispatcher> = if execution_endpoint == "in-memory" {
        Arc::new(InMemoryExecutionDispatcher)
    } else if let Some(signer) = &identity {
        Arc::new(
            RemoteExecutionDispatcher::connect_with_identity(
                execution_endpoint,
                signer.clone(),
                identity_subject.clone(),
            )
            .await?,
        )
    } else {
        Arc::new(RemoteExecutionDispatcher::connect(execution_endpoint).await?)
    };
    let mut worker_admission = PlacementWorkerAdmission::new(
        placement,
        NodeContext::new(),
        WorkerSelector::default(),
        env::var("FLEKTOR_WORKER_QUEUE").unwrap_or_else(|_| "default".into()),
    )
    .with_capacity_policy(max_worker_slots, worker_scopes);
    if let Some(registry) = deployment_registry {
        let scope = ProductScope::new(
            organization,
            env::var("FLEKTOR_SCOPE_PROJECT").unwrap_or_else(|_| "local".into()),
            env::var("FLEKTOR_SCOPE_ENVIRONMENT").unwrap_or_else(|_| "local".into()),
        )?;
        worker_admission = worker_admission.with_deployment_registry(registry, scope);
    }
    let admission = Arc::new(worker_admission);
    let revocations = Arc::new(RevocationList::default());
    let broker = Arc::new(WorkerActivationBroker::with_port_and_revocations(
        activation_authority,
        Arc::clone(&revocations),
    ));
    let control_host = EmbeddedControlHost::from_runtime_with_broker(
        service_tokens.control,
        runtime,
        Some(Arc::clone(&broker)),
    )?;
    control_host
        .restore_admin_session_revocations(&revocations)
        .await?;
    let engine_authenticator = Arc::new(StaticTokenAuthenticator::new(service_tokens.engine)?)
        as Arc<dyn EngineAuthenticator>;
    let engine_accepted_tokens = engine_authenticator
        .accepted_token_window()
        .ok_or("engine authentication token window is unavailable")?;
    let admin_accepted_tokens = service_tokens
        .admin
        .map(AcceptedTokens::new)
        .transpose()?
        .map(Arc::new);
    let (admin_shutdown_sender, admin_shutdown_receiver) = watch::channel(false);
    let admin_task = match (admin_accepted_tokens, admin_listen) {
        (Some(admin_accepted_tokens), Some(admin_listen)) => Some(
            start_admin_server(
                admin_listen,
                admin_accepted_tokens,
                engine_accepted_tokens,
                Arc::clone(&control_host),
                Arc::clone(&revocations),
                Arc::clone(&broker),
                admin_shutdown_receiver,
            )
            .await?,
        ),
        (None, None) => None,
        _ => return Err("admin listener configuration is inconsistent".into()),
    };
    let engine_service = EngineGrpcService::with_authenticator(dispatcher, engine_authenticator)
        .with_worker_admission(admission)
        .with_worker_broker(Arc::clone(&broker))
        .with_contract_digest(CONTRACT_DIGEST)?;
    let transport_limits = ServerTransportLimits::default().normalize(&LimitSet::default())?;
    let server = Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(transport_limits.concurrency_per_connection)
        .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
        .http2_keepalive_interval(Some(transport_limits.http2_keepalive_interval))
        .http2_keepalive_timeout(Some(transport_limits.http2_keepalive_timeout))
        .add_service(
            flektor_engine_v1::engine_service_server::EngineServiceServer::new(engine_service)
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        )
        .add_service(
            flektor_control_v1::control_service_server::ControlServiceServer::new(
                ControlGrpcService::new(control_host.clone()),
            )
            .max_decoding_message_size(transport_limits.max_message_bytes)
            .max_encoding_message_size(transport_limits.max_message_bytes),
        );
    #[cfg(feature = "graph-code")]
    let server = server.add_service(
        CodeServiceServer::new(CodeGrpcService::new(control_host.clone()))
            .max_decoding_message_size(transport_limits.max_message_bytes)
            .max_encoding_message_size(transport_limits.max_message_bytes),
    );
    let engine_budget = ListenerConnectionBudget::new(
        ListenerKind::Engine,
        transport_limits.max_engine_connections,
    );
    let incoming = limit_tcp_incoming(
        TcpIncoming::bind(listen)?
            .with_nodelay(Some(true))
            .with_keepalive(Some(transport_limits.tcp_keepalive)),
        engine_budget,
    )
    .map(|connection| {
        connection.map(|stream| ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT))
    });
    let (shutdown_result_sender, shutdown_result_receiver) = oneshot::channel();
    let shutdown_host = control_host.clone();
    let shutdown = async move {
        let signal_result = wait_for_shutdown_signal().await;
        let _ = admin_shutdown_sender.send(true);
        let result = match signal_result {
            Ok(()) => shutdown_host.drain(shutdown_grace, "process signal").await,
            Err(error) => Err(error.to_string()),
        };
        let _ = shutdown_result_sender.send(result);
    };
    server
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
    if let Some(admin_task) = admin_task {
        admin_task.await??;
    }
    match shutdown_result_receiver.await {
        Ok(Ok(outcome)) if outcome.aborted == 0 => Ok(()),
        Ok(Ok(_)) => Err("Flektor runtime drain forced an abort".into()),
        Ok(Err(error)) => Err(IoError::other(error).into()),
        Err(_) => Err("Flektor engine server stopped without a shutdown signal".into()),
    }
}

const MAX_MANAGED_HOST_BOOTSTRAP_BYTES: usize = 1024 * 1024;

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManagedSdkHostBootstrap {
    protocol: String,
    version: String,
    scope: Scope,
    options: HostOptions,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManagedSdkHostCommand {
    command: String,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct ManagedSdkHostReadiness<'a> {
    protocol: &'static str,
    version: &'static str,
    endpoint: &'a str,
    token: &'a str,
}

async fn run_managed_sdk_host() -> Result<(), Box<dyn Error>> {
    let mut stdin = IoBufReader::new(IoStdin());
    let bootstrap_frame = read_managed_host_frame(&mut stdin, MAX_MANAGED_HOST_BOOTSTRAP_BYTES)
        .await?
        .ok_or("managed SDK Host bootstrap is missing")?;
    let bootstrap: ManagedSdkHostBootstrap = serde_json::from_slice(&bootstrap_frame)?;
    if bootstrap.protocol != "flektor.managed-host.v1" || bootstrap.version != "1" {
        return Err("managed SDK Host bootstrap protocol is incompatible".into());
    }
    let session = Flektor::builder(bootstrap.scope)
        .options(bootstrap.options)
        .transport(SessionTransport::Loopback)
        .build()
        .await?;
    let endpoint = session
        .endpoint()
        .ok_or("managed SDK Host endpoint is unavailable")?;
    let token = session
        .token()
        .ok_or("managed SDK Host token is unavailable")?;
    let readiness = ManagedSdkHostReadiness {
        protocol: "flektor.managed-host.v1",
        version: "1",
        endpoint,
        token,
    };
    let mut response = serde_json::to_vec(&readiness)?;
    response.push(b'\n');
    let mut stdout = IoStdout();
    stdout.write_all(&response).await?;
    stdout.flush().await?;

    if let Some(command_frame) = read_managed_host_frame(&mut stdin, 64 * 1024).await? {
        let command: ManagedSdkHostCommand = serde_json::from_slice(&command_frame)?;
        if command.command != "shutdown" {
            return Err("managed SDK Host received an unsupported command".into());
        }
    }
    session.close().await?;
    Ok(())
}

async fn read_managed_host_frame<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> IoResult<Option<Vec<u8>>> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if frame.is_empty() {
                Ok(None)
            } else {
                Ok(Some(frame))
            };
        }
        if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
            if frame.len().saturating_add(newline) > max_bytes {
                return Err(IoError::new(
                    IoErrorKind::InvalidData,
                    "managed Host process frame is too large",
                ));
            }
            frame.extend_from_slice(&available[..newline]);
            reader.consume(newline + 1);
            return Ok(Some(frame));
        }
        if frame.len().saturating_add(available.len()) > max_bytes {
            return Err(IoError::new(
                IoErrorKind::InvalidData,
                "managed Host process frame is too large",
            ));
        }
        let consumed = available.len();
        frame.extend_from_slice(available);
        reader.consume(consumed);
    }
}

const HOST_ADMIN_AUDIENCE: &str = "flektor.host-admin.v1";
const MAX_ENGINE_HOST_ADMIN_AUDIT_EVENTS: usize = 4_096;

struct StaticAdminTokenVerifier {
    accepted_tokens: Arc<AcceptedTokens>,
}

#[async_trait]
impl RequestIdentityVerifier for StaticAdminTokenVerifier {
    async fn verify(
        &self,
        token: &str,
        expected_audience: &str,
        now: DateTime<Utc>,
    ) -> Result<VerifiedIdentity, IdentityError> {
        if expected_audience != HOST_ADMIN_AUDIENCE {
            return Err(IdentityError::AudienceMismatch {
                expected: HOST_ADMIN_AUDIENCE.into(),
                got: expected_audience.into(),
            });
        }
        if !self.accepted_tokens.accepts(token, now) {
            return Err(IdentityError::BadSignature);
        }
        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "flektor-engine-host-admin".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "flektor-engine-host".into(),
            key_id: "static-admin-token".into(),
            expires_at: now + ChronoDuration::minutes(5),
        })
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }
}

struct EngineHostAdminAuthorizer;

#[async_trait]
impl AdminAuthorizerPort for EngineHostAdminAuthorizer {
    async fn authorize(
        &self,
        identity: &VerifiedIdentity,
        permission: AuthorizationPermission,
        selector: &AdminSelector,
    ) -> Result<(), CoreError> {
        if identity.issuer == "flektor-engine-host" && matches!(selector, AdminSelector::Host) {
            Ok(())
        } else {
            Err(CoreError::AuthorizationDenied {
                permission: permission.as_str().into(),
                decision_id: "engine-host-admin-policy".into(),
            })
        }
    }
}

#[derive(Default)]
struct EngineHostAdminAudit {
    events: Mutex<Vec<AdminAuditEvent>>,
}

#[async_trait]
impl AdminAuditPort for EngineHostAdminAudit {
    async fn record(
        &self,
        event: AdminAuditEvent,
        _policy: AdminAuditPolicy,
    ) -> Result<(), CoreError> {
        let mut events = self
            .events
            .lock()
            .map_err(|_| CoreError::AdminAuditUnavailable)?;
        if events.len() >= MAX_ENGINE_HOST_ADMIN_AUDIT_EVENTS {
            return Err(CoreError::AdminAuditUnavailable);
        }
        events.push(event);
        Ok(())
    }
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

struct ServiceTokens {
    control: String,
    engine: String,
    admin: Option<String>,
}

fn resolve_service_tokens(
    engine: Option<String>,
    control: Option<String>,
    admin: Option<String>,
    admin_listener_requested: bool,
) -> Result<ServiceTokens, &'static str> {
    let engine = engine.ok_or("FLEKTOR_ENGINE_AUTH_TOKEN is required")?;
    if engine.len() < 64 {
        return Err("FLEKTOR_ENGINE_AUTH_TOKEN must contain at least 64 bytes");
    }
    let control = control.ok_or("FLEKTOR_CONTROL_AUTH_TOKEN is required")?;
    if control.len() < 64 {
        return Err("FLEKTOR_CONTROL_AUTH_TOKEN must contain at least 64 bytes");
    }
    if engine == control {
        return Err("control and engine credentials must be different");
    }
    if admin_listener_requested && admin.is_none() {
        return Err("FLEKTOR_ADMIN_BIND requires FLEKTOR_ADMIN_AUTH_TOKEN");
    }
    if admin.as_ref().is_some_and(|token| token.len() < 64) {
        return Err("FLEKTOR_ADMIN_AUTH_TOKEN must contain at least 64 bytes");
    }
    if admin.as_ref().is_some_and(|token| token == &engine) {
        return Err("admin and engine credentials must be different");
    }
    if admin.as_ref().is_some_and(|token| token == &control) {
        return Err("admin and control credentials must be different");
    }
    Ok(ServiceTokens {
        control,
        engine,
        admin,
    })
}

async fn start_admin_server(
    bind: SocketAddr,
    admin_accepted_tokens: Arc<AcceptedTokens>,
    engine_accepted_tokens: Arc<AcceptedTokens>,
    control_host: Arc<EmbeddedControlHost>,
    revocations: Arc<RevocationList>,
    broker: Arc<WorkerActivationBroker>,
    shutdown: watch::Receiver<bool>,
) -> Result<TaskJoinHandle<Result<(), TransportError>>, Box<dyn Error>> {
    let verifier = Arc::new(StaticAdminTokenVerifier {
        accepted_tokens: Arc::clone(&admin_accepted_tokens),
    });
    let commands = control_host.admin_commands_with_controls(
        Arc::new(EngineHostAdminAuthorizer),
        Some(Arc::new(EngineHostAdminAudit::default())),
        Arc::clone(&admin_accepted_tokens),
        HostAdminControlBindings {
            engine_accepted_tokens: Some(engine_accepted_tokens),
            revocations: Some(revocations),
            session_revoker: Some(broker),
            egress_control: None,
            archive_control: None,
            secret_allowlists: None,
        },
    );
    let service = HostAdminGrpcService::new(commands, verifier)
        .with_accepted_tokens(Arc::clone(&admin_accepted_tokens));
    let listener = NetTcpListener::bind(bind).await?;
    let limits = ServerTransportLimits::default().normalize(&LimitSet::default())?;
    let admin_budget =
        ListenerConnectionBudget::new(ListenerKind::Admin, limits.max_admin_connections);
    let incoming = limit_tcp_incoming(
        TcpIncoming::from(listener)
            .with_nodelay(Some(true))
            .with_keepalive(Some(limits.tcp_keepalive)),
        admin_budget,
    )
    .map(|connection| {
        connection.map(|stream| ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT))
    });
    let server = Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(limits.concurrency_per_connection)
        .max_concurrent_streams(Some(limits.http2_max_concurrent_streams))
        .add_service(
            flektor_admin_v1::host_admin_service_server::HostAdminServiceServer::new(service)
                .max_decoding_message_size(MAX_HOST_ADMIN_REQUEST_BYTES)
                .max_encoding_message_size(MAX_HOST_ADMIN_REQUEST_BYTES),
        );
    Ok(tokio::spawn(async move {
        server
            .serve_with_incoming_shutdown(incoming, wait_for_shutdown(shutdown))
            .await
    }))
}

#[cfg(unix)]
fn shutdown_signal() -> IoResult<impl Future<Output = IoResult<()>>> {
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            result = SignalCtrlC() => result,
            _ = terminate.recv() => Ok(()),
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> impl Future<Output = IoResult<()>> {
    SignalCtrlC()
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() -> Result<(), Box<dyn Error>> {
    shutdown_signal()?.await?;
    Ok(())
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> Result<(), Box<dyn Error>> {
    shutdown_signal().await?;
    Ok(())
}

fn load_identity_signer() -> Result<Option<Arc<dyn RequestIdentitySigner>>, Box<dyn Error>> {
    let mode = env::var("FLEKTOR_IDENTITY_MODE").unwrap_or_else(|_| "disabled".into());
    let path = env::var("FLEKTOR_IDENTITY_PRIVATE_KEY_PATH").unwrap_or_default();
    if mode == "required" && path.trim().is_empty() {
        return Err(
            "FLEKTOR_IDENTITY_MODE=required requires FLEKTOR_IDENTITY_PRIVATE_KEY_PATH".into(),
        );
    }
    if path.trim().is_empty() {
        return Ok(None);
    }
    let key_id = env::var("FLEKTOR_IDENTITY_PRIMARY_KEY_ID")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            Path::new(&path)
                .file_stem()
                .and_then(|value| value.to_str())
                .unwrap_or_default()
                .into()
        });
    let issuer = env::var("FLEKTOR_IDENTITY_ISSUER").unwrap_or_else(|_| "flektor-service".into());
    let signer = FileIdentitySigner::from_file(path, key_id, issuer)
        .map_err(|_| "FLEKTOR_IDENTITY_PRIVATE_KEY_PATH contains invalid Ed25519 key material")?;
    Ok(Some(Arc::new(signer)))
}

struct StaticTokenAuthenticator {
    accepted_tokens: Arc<AcceptedTokens>,
}

impl StaticTokenAuthenticator {
    fn new(token: String) -> Result<Self, &'static str> {
        let accepted_tokens =
            AcceptedTokens::new(token).map_err(|_| "engine authentication token is invalid")?;
        Ok(Self {
            accepted_tokens: Arc::new(accepted_tokens),
        })
    }
}

#[async_trait]
impl EngineAuthenticator for StaticTokenAuthenticator {
    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        if !request
            .identity
            .token
            .as_deref()
            .is_some_and(|token| self.accepted_tokens.accepts(token, Utc::now()))
        {
            return Err("engine authentication failed".into());
        }

        Ok(VerifiedIdentity {
            principal: Principal {
                subject: "flektor-engine-client".into(),
                kind: PrincipalKind::Service,
                on_behalf_of: None,
            },
            issuer: "flektor-engine-host".into(),
            key_id: "static-engine-token".into(),
            expires_at: Utc::now() + ChronoDuration::minutes(5),
        })
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        Some(Arc::clone(&self.accepted_tokens))
    }
}

async fn wait_for_port_bridge_health(
    client: &ConnectPortBridgeClient,
    _endpoint: &str,
    timeout: Duration,
) -> Result<(), Box<dyn Error>> {
    let deadline = Instant::now() + timeout;
    let retry_delay = Duration::from_millis(250);

    loop {
        let _error = match client.health().await {
            Ok(health) if health.ok => return Ok(()),
            Ok(health) => {
                if health.reason.is_empty() {
                    format!("status={}", health.status)
                } else {
                    format!("status={} reason={}", health.status, health.reason)
                }
            }
            Err(error) => error.to_string(),
        };

        if Instant::now() >= deadline {
            return Err(format!(
                "Flektor port bridge at {endpoint} did not become healthy within {} ms: {error}",
                timeout.as_millis(),
                endpoint = "<redacted>",
                error = "<redacted>"
            )
            .into());
        }

        sleep(retry_delay.min(deadline.saturating_duration_since(Instant::now()))).await;
    }
}

struct InMemoryExecutionDispatcher;

#[async_trait]
impl EngineDispatcher for InMemoryExecutionDispatcher {
    async fn invoke(&self, _operation: &str, request: &[u8]) -> Result<Vec<u8>, String> {
        Ok(request.to_vec())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "execution.v1".into(),
            version: "1.0.0".into(),
            features: vec!["in-memory-test-dispatcher".into()],
            operators: vec![],
            control_nodes: vec![],
            operations: vec!["append".into()],
            ports: vec!["execution.v1".into()],
            modules: vec!["flektor-engine-host".into()],
        }
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        mut commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        tokio::spawn(async move { while commands.next().await.is_some() {} });
        Ok(Box::pin(stream::pending()))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::env;
    #[cfg(unix)]
    use std::io::{self, BufRead, BufReader, Write};
    #[cfg(unix)]
    use std::process::{Command, Stdio};
    #[cfg(unix)]
    use std::time::Duration;
    #[cfg(unix)]
    use tokio::task::spawn_blocking as TaskSpawnBlocking;
    #[cfg(unix)]
    use tokio::time::timeout as TimeTimeout;

    use super::resolve_service_tokens;
    #[cfg(unix)]
    use super::shutdown_signal;
    #[cfg(unix)]
    use tokio::sync::oneshot;

    #[cfg(unix)]
    const CHILD_ENV: &str = "FLEKTOR_ENGINE_HOST_SIGNAL_TEST_CHILD";

    #[test]
    fn engine_and_control_tokens_must_be_distinct() {
        let token = "a".repeat(64);
        let result = resolve_service_tokens(Some(token.clone()), Some(token), None, false);
        assert!(matches!(
            result,
            Err("control and engine credentials must be different")
        ));
    }

    #[test]
    fn engine_and_control_tokens_are_required_without_fallbacks() {
        assert!(matches!(
            resolve_service_tokens(None, Some("c".repeat(64)), None, false),
            Err("FLEKTOR_ENGINE_AUTH_TOKEN is required")
        ));
        assert!(matches!(
            resolve_service_tokens(Some("e".repeat(64)), None, None, false),
            Err("FLEKTOR_CONTROL_AUTH_TOKEN is required")
        ));
    }

    #[test]
    fn distinct_service_tokens_are_accepted_and_admin_is_optional() {
        let engine = "e".repeat(64);
        let control = "c".repeat(64);
        let admin = "a".repeat(64);
        let tokens = resolve_service_tokens(
            Some(engine.clone()),
            Some(control.clone()),
            Some(admin.clone()),
            false,
        )
        .expect("distinct credentials");
        assert_eq!(tokens.engine, engine);
        assert_eq!(tokens.control, control);
        assert_eq!(tokens.admin.as_deref(), Some(admin.as_str()));
        assert!(
            resolve_service_tokens(Some("e".repeat(64)), Some("c".repeat(64)), None, false,)
                .is_ok()
        );
    }

    #[test]
    fn explicit_admin_listener_requires_an_admin_credential() {
        let result = resolve_service_tokens(Some("e".repeat(64)), Some("c".repeat(64)), None, true);
        assert!(matches!(
            result,
            Err("FLEKTOR_ADMIN_BIND requires FLEKTOR_ADMIN_AUTH_TOKEN")
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn engine_host_signal_is_handled_in_a_real_process() {
        // Arrange
        if env::var_os(CHILD_ENV).is_some() {
            let shutdown = shutdown_signal().expect("install signal handler");
            println!("signal handler ready");
            io::stdout().flush().expect("flush readiness marker");
            shutdown.await.expect("termination signal handled");
            return;
        }
        let executable = env::current_exe().expect("test executable");
        let mut child = Command::new(executable)
            .args([
                "--exact",
                "tests::engine_host_signal_is_handled_in_a_real_process",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn signal test process");
        let output = child.stdout.take().expect("child stdout");
        let (readiness_sender, readiness_receiver) = oneshot::channel();

        // Act
        let output_reader = TaskSpawnBlocking(move || {
            let mut reader = BufReader::new(output);
            let mut line = String::new();
            let mut readiness_sender = Some(readiness_sender);
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => return,
                    Ok(_) if line.trim() == "signal handler ready" => {
                        if let Some(sender) = readiness_sender.take() {
                            let _ = sender.send(());
                        }
                    }
                    Ok(_) => {}
                }
            }
        });
        let readiness = TimeTimeout(Duration::from_secs(5), readiness_receiver)
            .await
            .is_ok_and(|result| result.is_ok());
        let signal = if readiness { "-TERM" } else { "-KILL" };
        let terminated = Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .expect("send process signal");
        if !readiness || !terminated.success() {
            let _ = Command::new("kill")
                .args(["-KILL", &child.id().to_string()])
                .status();
        }
        let status = TaskSpawnBlocking(move || child.wait())
            .await
            .expect("child wait task")
            .expect("wait for child");
        output_reader.await.expect("child output reader");

        // Assert
        assert!(readiness);
        assert!(terminated.success());
        assert!(status.success());
    }
}
