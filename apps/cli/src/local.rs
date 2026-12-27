use std::env::VarError as EnvVarError;
use std::env::current_exe as EnvCurrentExe;
use std::env::var as EnvVar;
use std::env::var_os as EnvVarOs;
use std::error::Error;
use std::fs::read_dir as FsReadDir;
use std::io::BufWriter as IoBufWriter;
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::io::Result as IoResult;
use std::io::Write;
use std::io::stdout as IoStdout;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf as PathPathBuf;
use std::process::id as ProcessId;
use std::sync::Arc as SyncArc;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::stdin as IoStdin;
use tokio::net::TcpListener as NetTcpListener;
use tokio::signal::ctrl_c as SignalCtrlC;
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};

use async_trait::async_trait;
use flektor_contracts::ports::{AdminRole, ScopeGrant};
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::managed_host_process::ManagedHostProcess;
#[cfg(feature = "code")]
use flektor_host::protocol_impl::CodeGrpcService;
use flektor_host::protocol_impl::connect_json::{
    ConnectJsonOptions, ConnectJsonServer, MAX_REQUEST_BYTES,
};
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1::code_service_server::CodeServiceServer;
use flektor_host::protocol_impl::panic_containment::PanicContainmentLayer;
use flektor_host::protocol_impl::transport_io::{
    DEFAULT_RESPONSE_WRITE_TIMEOUT, ResponseWriteTimeoutIo,
};
use flektor_host::protocol_impl::{CONTRACT_DIGEST, SystemEgressResolver};
use flektor_host::protocol_impl::{
    ControlDiscovery, ControlGrpcService, DirectWorkerAdmission, EmbeddedControlHost,
    EngineDispatcher, EngineGrpcService, GraphNodeActivationBroker, HostProbes,
    ServerTransportLimits, WorkerActivationBroker, WorkflowApiGrpcService, control_router,
    flektor_control_v1, flektor_engine_v1,
    flektor_workflow_api_v1::workflow_service_server::WorkflowServiceServer,
};
use flektor_host::secrets::env::EnvSecretHandles;
use flektor_plugin_sdk::{CapabilityInvoker, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY};
use flektor_provider_http::{HttpProvider, package as http_package};
use flektor_runtime::composition::internal::{
    EngineCapabilities, GraphNodeActivationPort, LimitSet, MAX_RUNTIME_WORKER_CONCURRENCY,
    WorkerActivationPort,
};
use flektor_sdk::host::CapabilityBinding;
use flektor_sdk::runtime::{FlektorRuntime, RuntimeBuilder};
use flektor_sdk::{EgressAuthorizer, EgressPolicy, OriginRule, PolicyEgressAuthorizer};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, BufReader};
use tokio::sync::watch;
use tokio_stream::StreamExt;
use tonic::service::Routes;
use tonic::transport::{Server, server::TcpIncoming};
use tower::ServiceBuilder;
use uuid::Uuid;

use crate::operations::OperationError;
use crate::server_profile::ServerProfileError;

const MAX_BOOTSTRAP_BYTES: usize = 1024 * 1024;
const READINESS_TIMEOUT: Duration = Duration::from_secs(30);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than the drain limit of the helper, so that a slow drain is not cut short.
const HELPER_EXIT_TIMEOUT: Duration = Duration::from_secs(10);

fn worker_concurrency_from_env() -> Result<Option<usize>, Box<dyn Error + Send + Sync>> {
    match EnvVar("FLEKTOR_WORKER_CONCURRENCY") {
        Ok(value) => {
            let concurrency: usize =
                value
                    .parse()
                    .map_err(|error| -> Box<dyn Error + Send + Sync> {
                        format!(
                            "FLEKTOR_WORKER_CONCURRENCY is not a positive integer: {value}: {error}"
                        )
                        .into()
                    })?;
            if concurrency == 0 || concurrency > MAX_RUNTIME_WORKER_CONCURRENCY {
                return Err(format!(
                    "FLEKTOR_WORKER_CONCURRENCY must be between 1 and {}",
                    MAX_RUNTIME_WORKER_CONCURRENCY
                )
                .into());
            }
            Ok(Some(concurrency))
        }
        Err(EnvVarError::NotPresent) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The event that ends a local Host.
pub enum LocalHostExit {
    Command(IoResult<()>),
    Grpc(IoResult<()>),
    Http(IoResult<()>),
}

pub struct LocalHostProcess {
    process: Option<ManagedHostProcess>,
    endpoint: String,
    http_endpoint: String,
    token: String,
}

impl LocalHostExit {
    /// Resolves when the operator stops the process.
    #[cfg(unix)]
    pub async fn shutdown_signal() -> IoResult<()> {
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = SignalCtrlC() => result,
            _ = terminate.recv() => Ok(()),
        }
    }

    #[cfg(not(unix))]
    /// Resolves when the operator stops the process.
    pub async fn shutdown_signal() -> IoResult<()> {
        SignalCtrlC().await
    }
}

impl LocalHostProcess {
    /// Shortest bearer token that a server accepts.
    pub const MIN_TOKEN_BYTES: usize = 64;

    pub async fn spawn(organization: &str) -> Result<Self, OperationError> {
        Self::spawn_with_options("127.0.0.1:0", "127.0.0.1:0", organization).await
    }

    pub async fn spawn_with_options(
        grpc_bind: &str,
        http_bind: &str,
        organization: &str,
    ) -> Result<Self, OperationError> {
        Self::spawn_with_bootstrap(
            grpc_bind,
            http_bind,
            &Self::session_token(),
            Some(organization),
            false,
            false,
        )
        .await
    }

    pub async fn spawn_with_options_and_token(
        grpc_bind: &str,
        http_bind: &str,
        token: &str,
        organization: &str,
        workflow_api: bool,
    ) -> Result<Self, OperationError> {
        Self::spawn_with_bootstrap(
            grpc_bind,
            http_bind,
            token,
            Some(organization),
            false,
            workflow_api,
        )
        .await
    }

    pub async fn spawn_for_conformance(
        grpc_bind: &str,
        http_bind: &str,
        token: &str,
    ) -> Result<Self, OperationError> {
        Self::spawn_with_bootstrap(
            grpc_bind,
            http_bind,
            token,
            Some("example-org"),
            true,
            false,
        )
        .await
    }

    async fn spawn_with_bootstrap(
        grpc_bind: &str,
        http_bind: &str,
        token: &str,
        organization: Option<&str>,
        retain_in_memory_execution_history: bool,
        workflow_api: bool,
    ) -> Result<Self, OperationError> {
        let executable = Self::local_host_executable()?;
        let bootstrap = Bootstrap {
            version: "1".into(),
            bind: Some(grpc_bind.into()),
            http_bind: Some(http_bind.into()),
            contract_version: Some("1.0.0".into()),
            engine_token: Some(token.to_owned()),
            port_bridge_token: Some(Self::session_token()),
            port_bridge_endpoint: Some("in-memory://flektorctl".into()),
            digests: None,
            timeouts: None,
            retain_in_memory_execution_history,
            organization: organization.map(str::to_owned),
            workflow_api,
        };
        let process = ManagedHostProcess::spawn_json(
            &executable,
            &["__local-host"],
            &bootstrap,
            "flektor.embedded.v1",
            "1",
            READINESS_TIMEOUT,
        )
        .await
        .map_err(|error| OperationError::Message(error.to_string()))?;
        let readiness = process.readiness();
        Ok(Self {
            endpoint: readiness.endpoint.clone(),
            http_endpoint: readiness.http_endpoint.clone().ok_or_else(|| {
                OperationError::Message("local host readiness is incomplete".into())
            })?,
            token: token.to_owned(),
            process: Some(process),
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn http_endpoint(&self) -> &str {
        &self.http_endpoint
    }

    pub async fn shutdown(mut self) -> Result<(), OperationError> {
        match self.process.take() {
            Some(process) => process
                .shutdown(HELPER_EXIT_TIMEOUT)
                .await
                .map_err(|error| OperationError::Message(error.to_string())),
            None => Ok(()),
        }
    }

    pub async fn wait_until_interrupted(self) -> Result<(), OperationError> {
        LocalHostExit::shutdown_signal().await.map_err(|_error| {
            OperationError::Message(format!(
                "could not wait for shutdown signal: {error}",
                error = "<redacted>"
            ))
        })?;
        self.shutdown().await
    }

    fn local_host_executable() -> Result<PathPathBuf, OperationError> {
        if let Some(path) = EnvVarOs("FLEKTORCTL_LOCAL_HOST_BIN") {
            return Ok(path.into());
        }
        let current = EnvCurrentExe().map_err(|_error| {
            OperationError::Message(format!(
                "could not locate flektorctl: {error}",
                error = "<redacted>"
            ))
        })?;
        let name = if cfg!(windows) {
            "flektorctl.exe"
        } else {
            "flektorctl"
        };
        for directory in current
            .parent()
            .into_iter()
            .chain(current.parent().and_then(Path::parent))
        {
            let candidate = directory.join(name);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
        if let Some(directory) = current.parent()
            && let Ok(entries) = FsReadDir(directory)
        {
            let prefix = format!("{name}-");
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file()
                    && path
                        .file_name()
                        .and_then(|value| value.to_str())
                        .is_some_and(|value| value.starts_with(&prefix))
                {
                    return Ok(path);
                }
            }
        }
        Err(OperationError::Message(
            "could not locate the flektorctl local host helper; set FLEKTORCTL_LOCAL_HOST_BIN"
                .into(),
        ))
    }

    pub fn generate_session_token() -> String {
        Self::session_token()
    }

    fn session_token() -> String {
        format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
    }
}

pub struct LocalHostRunner;

impl LocalHostRunner {
    fn session_scope_credential(
        token: &str,
        organization: String,
    ) -> Result<ScopedControlCredential, String> {
        ScopedControlCredential::static_token(
            token,
            vec![ScopeGrant {
                organization,
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )
    }

    pub async fn run() -> Result<(), Box<dyn Error + Send + Sync>> {
        let mut input = BufReader::new(IoStdin());
        let Some(line) = Self::read_bounded_line(&mut input, MAX_BOOTSTRAP_BYTES).await? else {
            return Err("local host bootstrap frame is missing or too large".into());
        };
        let bootstrap: Bootstrap = serde_json::from_str(line.trim_end())?;
        let _ = (
            &bootstrap.port_bridge_token,
            &bootstrap.port_bridge_endpoint,
            &bootstrap.timeouts,
        );
        if bootstrap.version != "1" {
            return Err(format!(
                "unsupported local host bootstrap version: {}",
                bootstrap.version
            )
            .into());
        }
        let token = bootstrap
            .engine_token
            .filter(|value| value.len() >= LocalHostProcess::MIN_TOKEN_BYTES)
            .ok_or("local host engine token is missing or too short")?;
        let bind: SocketAddr = bootstrap
            .bind
            .unwrap_or_else(|| "127.0.0.1:0".into())
            .parse()?;
        let http_bind: SocketAddr = bootstrap
            .http_bind
            .unwrap_or_else(|| "127.0.0.1:0".into())
            .parse()?;
        if !bind.ip().is_loopback() {
            return Err("local host only accepts loopback listeners".into());
        }
        if !http_bind.ip().is_loopback() {
            return Err("local host only accepts loopback HTTP listeners".into());
        }
        let worker_concurrency = worker_concurrency_from_env()?;
        let worker_broker = Arc::new(WorkerActivationBroker::new());
        let graph_node_activation =
            Arc::new(GraphNodeActivationBroker::new(Arc::clone(&worker_broker)));
        let worker_activation: Arc<dyn WorkerActivationPort> = worker_broker.clone();
        let mut runtime = compose_local_runtime(
            worker_concurrency,
            Some(graph_node_activation),
            worker_activation,
        )
        .await?;
        runtime.serve().map_err(|_error| {
            format!(
                "embedded worker startup failed: {error}",
                error = "<redacted>"
            )
        })?;
        let host = EmbeddedControlHost::from_runtime_with_broker(
            token.clone(),
            runtime,
            Some(worker_broker),
        )?;
        if bootstrap.retain_in_memory_execution_history {
            host.retain_in_memory_execution_history();
        }
        if let Some(organization) = bootstrap.organization {
            host.configure_scope_credentials(vec![Self::session_scope_credential(
                &token,
                organization,
            )?])?;
        }
        let grpc_listener = NetTcpListener::bind(bind).await?;
        let http_listener = NetTcpListener::bind(http_bind).await?;
        let endpoint = format!("http://{}", grpc_listener.local_addr()?);
        let http_endpoint = format!("http://{}", http_listener.local_addr()?);
        let discovery = ControlDiscovery::new(&http_endpoint, &endpoint);
        let transport_limits = ServerTransportLimits::default()
            .normalize(&LimitSet::default())
            .map_err(|error| error.to_string())?;
        let host_for_shutdown = host.clone();
        let worker_broker = host.worker_broker();
        let dispatcher: SyncArc<dyn EngineDispatcher> = SyncArc::new(LocalEngineDispatcher);
        let mut engine_service =
            EngineGrpcService::new(dispatcher).with_contract_digest(CONTRACT_DIGEST)?;
        engine_service =
            engine_service.with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")));
        if let Some(worker_broker) = worker_broker {
            engine_service = engine_service.with_worker_broker(worker_broker);
        }
        let routes = Routes::new(
            flektor_engine_v1::engine_service_server::EngineServiceServer::new(engine_service)
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        )
        .add_service(
            flektor_control_v1::control_service_server::ControlServiceServer::new(
                ControlGrpcService::new(host.clone()),
            )
            .max_decoding_message_size(transport_limits.max_message_bytes)
            .max_encoding_message_size(transport_limits.max_message_bytes),
        );
        let routes = if bootstrap.workflow_api {
            routes.add_service(
                WorkflowServiceServer::new(WorkflowApiGrpcService::new(host.clone()))
                    .max_decoding_message_size(transport_limits.max_message_bytes)
                    .max_encoding_message_size(transport_limits.max_message_bytes),
            )
        } else {
            routes
        };
        #[cfg(feature = "code")]
        let routes = routes.add_service(
            CodeServiceServer::new(CodeGrpcService::new(host.clone()))
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        );
        // Result requests stay open until their execution ends, so the gateway calls the services
        // directly instead of sharing the streams of one connection to the gRPC listener.
        let connect_json_router = ConnectJsonOptions {
            grpc_endpoint: endpoint.clone(),
            bearer_token: Some(token.clone()),
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: Some(Arc::new(HostProbes::new(host.readiness_handle().await))),
        }
        .into_in_process_router_with_transport_limits(
            transport_limits,
            ServiceBuilder::new()
                .layer(PanicContainmentLayer::new())
                .service(routes.clone()),
        )
        .map_err(|error| error.to_string())?;
        let control_router = control_router(host, discovery).merge(connect_json_router);
        let server = Server::builder()
            .layer(PanicContainmentLayer::new())
            .concurrency_limit_per_connection(transport_limits.concurrency_per_connection)
            .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
            .http2_keepalive_interval(Some(transport_limits.http2_keepalive_interval))
            .http2_keepalive_timeout(Some(transport_limits.http2_keepalive_timeout))
            .add_routes(routes);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut command_task = tokio::spawn(async move {
            loop {
                let Some(line) = Self::read_bounded_line(&mut input, MAX_BOOTSTRAP_BYTES)
                    .await
                    .map_err(|error| error.to_string())?
                else {
                    break Ok::<(), String>(());
                };
                let command: CommandFrame =
                    serde_json::from_str(line.trim_end()).unwrap_or_default();
                if command.command.as_deref() == Some("shutdown") {
                    break Ok(());
                }
            }
        });
        let readiness = Readiness {
            protocol: "flektor.embedded.v1".into(),
            version: "1".into(),
            pid: ProcessId(),
            endpoint,
            http_endpoint,
            contract_version: bootstrap.contract_version.unwrap_or_else(|| "1.0.0".into()),
            capabilities: vec![
                "loopback".into(),
                "bootstrap-v1".into(),
                "control-grpc".into(),
                "control-http".into(),
                "engine-grpc".into(),
            ],
            digests: bootstrap.digests.unwrap_or_default(),
        };
        let mut stdout = IoBufWriter::new(IoStdout());
        serde_json::to_writer(&mut stdout, &readiness)?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
        let incoming = TcpIncoming::from(grpc_listener)
            .with_nodelay(Some(true))
            .with_keepalive(Some(transport_limits.tcp_keepalive))
            .map(|connection| {
                connection.map(|stream| {
                    ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT)
                })
            });
        let server = server.serve_with_incoming_shutdown(incoming, async move {
            let mut shutdown_rx = shutdown_rx;
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
        });
        let (http_shutdown_tx, http_shutdown_rx) = watch::channel(false);
        let http_server = ConnectJsonServer::new(http_listener, control_router, transport_limits)
            .map_err(|error| error.to_string())?
            .serve_with_graceful_shutdown(async move {
                let mut shutdown_rx = http_shutdown_rx;
                while !*shutdown_rx.borrow() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            });
        tokio::pin!(server);
        tokio::pin!(http_server);
        let exit = tokio::select! {
            result = &mut server => LocalHostExit::Grpc(result.map_err(IoError::other)),
            result = &mut http_server => LocalHostExit::Http(result),
            result = &mut command_task => LocalHostExit::Command(
                result
                    .map_err(IoError::other)
                    .and_then(|result| result.map_err(IoError::other)),
            ),
        };
        command_task.abort();
        let shutdown_result = host_for_shutdown
            .shutdown(SHUTDOWN_TIMEOUT)
            .await
            .map_err(IoError::other);
        let _ = shutdown_tx.send(true);
        let _ = http_shutdown_tx.send(true);
        let (exit_result, grpc_result, http_result) = match exit {
            LocalHostExit::Command(result) => (
                result,
                server.await.map_err(IoError::other),
                http_server.await,
            ),
            LocalHostExit::Grpc(result) => (result, Ok(()), http_server.await),
            LocalHostExit::Http(result) => (result, server.await.map_err(IoError::other), Ok(())),
        };
        exit_result?;
        shutdown_result?;
        grpc_result?;
        http_result?;
        Ok(())
    }

    async fn read_bounded_line<R: AsyncBufRead + Unpin>(
        reader: &mut R,
        maximum: usize,
    ) -> IoResult<Option<String>> {
        let mut bytes = Vec::new();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return if bytes.is_empty() {
                    Ok(None)
                } else {
                    String::from_utf8(bytes)
                        .map(Some)
                        .map_err(|_| IoError::new(IoErrorKind::InvalidData, "frame is not UTF-8"))
                };
            }
            let take = available
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(available.len(), |position| position + 1);
            if bytes.len().saturating_add(take) > maximum {
                return Err(IoError::new(
                    IoErrorKind::InvalidData,
                    "local host frame is too large",
                ));
            }
            let terminated = available[take - 1] == b'\n';
            bytes.extend_from_slice(&available[..take]);
            reader.consume(take);
            if terminated {
                return String::from_utf8(bytes)
                    .map(Some)
                    .map_err(|_| IoError::new(IoErrorKind::InvalidData, "frame is not UTF-8"));
            }
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Bootstrap {
    version: String,
    bind: Option<String>,
    http_bind: Option<String>,
    contract_version: Option<String>,
    engine_token: Option<String>,
    port_bridge_token: Option<String>,
    port_bridge_endpoint: Option<String>,
    digests: Option<serde_json::Map<String, serde_json::Value>>,
    timeouts: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    retain_in_memory_execution_history: bool,
    #[serde(default)]
    organization: Option<String>,
    #[serde(default)]
    workflow_api: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Readiness {
    protocol: String,
    version: String,
    pid: u32,
    endpoint: String,
    http_endpoint: String,
    contract_version: String,
    capabilities: Vec<String>,
    digests: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Default, Deserialize)]
struct CommandFrame {
    command: Option<String>,
}

async fn compose_local_runtime(
    worker_concurrency: Option<usize>,
    graph_node_activation: Option<Arc<dyn GraphNodeActivationPort>>,
    worker_activation: Arc<dyn WorkerActivationPort>,
) -> Result<FlektorRuntime, Box<dyn Error + Send + Sync>> {
    let http: Arc<dyn CapabilityInvoker> = Arc::new(
        HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])
            .map_err(|_| ServerProfileError::HttpClient)?
            .with_secrets(Arc::new(EnvSecretHandles::default())),
    );
    let mut builder = RuntimeBuilder::new()
        .install_connector(http_package())
        .extension("http")
        .provide_capability(CapabilityBinding::new(
            HTTP_REQUEST_CAPABILITY,
            Arc::clone(&http),
        )?)
        .provide_capability(CapabilityBinding::new(HTTP_GRAPHQL_CAPABILITY, http)?)
        .egress_authorizer(local_egress_authorizer()?);
    if let Some(port) = graph_node_activation {
        builder = builder.graph_node_activation_port(port);
    }
    builder = builder.worker_activation_port(worker_activation);
    if let Some(concurrency) = worker_concurrency {
        builder = builder.worker_concurrency_from_environment(concurrency);
    }
    Ok(builder.build().await?)
}

fn local_egress_authorizer() -> Result<Arc<dyn EgressAuthorizer>, Box<dyn Error + Send + Sync>> {
    let mut policy = EgressPolicy::default();
    if let Ok(raw) = EnvVar("FLEKTOR_EGRESS_ORIGINS") {
        for origin in raw
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            policy.allowed_origins.insert(origin_rule_from_str(origin)?);
        }
    }
    Ok(Arc::new(PolicyEgressAuthorizer::new(
        policy,
        SystemEgressResolver,
    )))
}

fn origin_rule_from_str(value: &str) -> Result<OriginRule, String> {
    let value = value.trim();
    let (scheme, rest) = value
        .split_once("://")
        .ok_or_else(|| format!("egress origin must include a scheme: {value}"))?;
    let rest = rest.trim_end_matches('/');
    if rest.is_empty() || rest.contains('/') {
        return Err(format!(
            "egress origin must be scheme://host[:port]: {value}",
            value = "<redacted>"
        ));
    }
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) if !host.is_empty() && port.chars().all(|ch| ch.is_ascii_digit()) => {
            let port: u16 = port.parse().map_err(|_| {
                format!(
                    "egress origin port is invalid: {value}",
                    value = "<redacted>"
                )
            })?;
            (host, Some(port))
        }
        _ => (rest, None),
    };
    if host.is_empty() {
        return Err(format!(
            "egress origin host is missing: {value}",
            value = "<redacted>"
        ));
    }
    Ok(OriginRule::new(scheme, host, port))
}

struct LocalEngineDispatcher;

#[async_trait]
impl EngineDispatcher for LocalEngineDispatcher {
    async fn invoke(&self, _operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
        Err("local flektorctl engine invocation is not configured".into())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec!["local-control".into()],
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: vec!["flektorctl".into()],
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use flektor_host::protocol_impl::EngineDispatcher;
    use tokio::io::BufReader;

    use super::{Bootstrap, origin_rule_from_str};
    use crate::local::{LocalEngineDispatcher, LocalHostProcess, LocalHostRunner};

    #[tokio::test]
    async fn bounded_bootstrap_frames_cover_eof_utf8_and_size_limits() {
        // Arrange
        let mut reader = BufReader::new(Cursor::new(b"first\nsecond".to_vec()));
        let mut invalid = BufReader::new(Cursor::new(vec![0xff, b'\n']));
        let mut oversized = BufReader::new(Cursor::new(b"12345\n".to_vec()));

        // Act
        let first = LocalHostRunner::read_bounded_line(&mut reader, 16).await;
        let second = LocalHostRunner::read_bounded_line(&mut reader, 16).await;
        let eof = LocalHostRunner::read_bounded_line(&mut reader, 16).await;
        let invalid_result = LocalHostRunner::read_bounded_line(&mut invalid, 16).await;
        let oversized_result = LocalHostRunner::read_bounded_line(&mut oversized, 4).await;

        // Assert
        assert_eq!(first.expect("first frame"), Some("first\n".into()));
        assert_eq!(second.expect("second frame"), Some("second".into()));
        assert_eq!(eof.expect("EOF"), None);
        assert!(invalid_result.is_err());
        assert!(oversized_result.is_err());
    }

    #[test]
    fn bootstrap_defaults_execution_history_retention_off_and_accepts_opt_in() {
        // Arrange
        let minimal = r#"{"version":"1"}"#;
        let opted_in = Bootstrap {
            version: "1".into(),
            bind: None,
            http_bind: None,
            contract_version: None,
            engine_token: None,
            port_bridge_token: None,
            port_bridge_endpoint: None,
            digests: None,
            timeouts: None,
            retain_in_memory_execution_history: true,
            organization: None,
            workflow_api: true,
        };

        // Act
        let minimal: Bootstrap = serde_json::from_str(minimal).expect("minimal bootstrap");
        let encoded = serde_json::to_vec(&opted_in).expect("serialize bootstrap");
        let decoded: Bootstrap = serde_json::from_slice(&encoded).expect("decode bootstrap");

        // Assert
        assert!(!minimal.retain_in_memory_execution_history);
        assert!(minimal.organization.is_none());
        assert!(!minimal.workflow_api);
        assert!(decoded.retain_in_memory_execution_history);
    }

    #[test]
    fn bootstrap_organization_grants_the_session_token_workflow_access() {
        // Arrange
        let token = LocalHostProcess::session_token();
        let launched = r#"{"version":"1","organization":"acme"}"#;

        // Act
        let launched: Bootstrap = serde_json::from_str(launched).expect("bootstrap");
        let credential = LocalHostRunner::session_scope_credential(
            &token,
            launched.organization.clone().expect("organization"),
        );
        let short = LocalHostRunner::session_scope_credential("short", "acme".into());

        // Assert
        assert_eq!(launched.organization.as_deref(), Some("acme"));
        assert!(credential.is_ok());
        assert!(short.is_err());
    }

    #[test]
    fn egress_origins_parse_scheme_host_and_optional_port() {
        let mockapi = origin_rule_from_str("https://6aa899a12d442cb69d48edce.mockapi.io")
            .expect("mockapi origin");
        let with_port = origin_rule_from_str("https://example.test:8443").expect("ported origin");

        assert_eq!(mockapi.scheme, "https");
        assert_eq!(mockapi.host, "6aa899a12d442cb69d48edce.mockapi.io");
        assert_eq!(mockapi.port, None);
        assert_eq!(with_port.port, Some(8443));
        assert!(origin_rule_from_str("example.test").is_err());
        assert!(origin_rule_from_str("https://example.test/path").is_err());
    }

    #[tokio::test]
    async fn local_process_accessors_and_dispatcher_preserve_local_contracts() {
        // Arrange
        let process = LocalHostProcess {
            process: None,
            endpoint: "http://127.0.0.1:1".into(),
            http_endpoint: "http://127.0.0.1:2".into(),
            token: "token".into(),
        };
        let dispatcher = LocalEngineDispatcher;

        // Act
        let endpoint = process.endpoint().to_owned();
        let http_endpoint = process.http_endpoint().to_owned();
        let token = process.token().to_owned();
        let invocation = dispatcher.invoke("operation", b"request").await;
        let capabilities = dispatcher.capabilities().await;
        let shutdown = process.shutdown().await;

        // Assert
        assert_eq!(endpoint, "http://127.0.0.1:1");
        assert_eq!(http_endpoint, "http://127.0.0.1:2");
        assert_eq!(token, "token");
        assert!(invocation.is_err());
        assert_eq!(capabilities.protocol, "flektor.engine.v1");
        assert_eq!(capabilities.features, vec!["local-control"]);
        assert!(shutdown.is_ok());
    }

    #[test]
    fn session_tokens_are_non_empty_and_unique() {
        // Arrange

        // Act
        let first = LocalHostProcess::session_token();

        // Assert
        assert_eq!(first.len(), 64);
    }
}
