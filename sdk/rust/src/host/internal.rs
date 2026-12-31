use futures::stream::empty as StreamEmpty;
#[cfg(feature = "protocol")]
use std::io::Error as IoError;
#[cfg(feature = "protocol")]
use std::net::SocketAddr;
#[cfg(feature = "protocol")]
use std::sync::Arc;
use std::time::Duration as TimeDuration;
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout_at as TimeTimeoutAt;

#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use crate::host::audit_query::ControlAuditAuthenticator;
#[cfg(feature = "protocol")]
use async_trait::async_trait;
#[cfg(feature = "protocol")]
use axum::Router;
#[cfg(feature = "protocol")]
use chrono::Utc;
#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use flektor_host::business_audit::BusinessAudit;
#[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
use flektor_host::transport_impl::audit_read::audit_query_router;
#[cfg(feature = "protocol")]
#[cfg(feature = "protocol")]
use futures::StreamExt;
#[cfg(feature = "protocol")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "protocol")]
use thiserror::Error;
#[cfg(feature = "protocol")]
use tokio::net::TcpListener;
#[cfg(feature = "protocol")]
use tokio::sync::watch;
#[cfg(feature = "protocol")]
use tonic::service::Routes;
#[cfg(feature = "protocol")]
use tonic::transport::{Server, server::TcpIncoming};
#[cfg(feature = "protocol")]
use tower::ServiceBuilder;

pub(crate) use crate::EgressAuthorizer;
#[cfg(feature = "protocol")]
#[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
pub use crate::host::durability::configured_durability_adapters;
#[cfg(feature = "protocol")]
use crate::runtime::FlektorRuntime;
#[cfg(feature = "protocol")]
#[cfg(feature = "protocol")]
use crate::{FlektorConnection, Scope};
#[cfg(feature = "protocol")]
use flektor_contracts::domain::workflow::LimitSet;
#[cfg(feature = "protocol")]
use flektor_contracts::host::{ListenerConnectionBudget, ListenerKind};
#[cfg(feature = "protocol")]
use flektor_contracts::ports::{
    AcceptedTokens, AdminAuditPort, AdminAuthorizerPort, EgressPolicyControlPort,
    QuarantineReprocessPort, RequestIdentityVerifier,
};
#[cfg(feature = "protocol")]
use flektor_host::admin::{TenantArchiveControlPort, TenantSecretAllowlistControlPort};
#[cfg(feature = "protocol")]
#[cfg(feature = "code")]
use flektor_host::code_control::CodeGrpcService;
#[cfg(feature = "protocol")]
use flektor_host::embedded_host::{
    EmbeddedControlHost, EmbeddedControlOptions, HostAdminControlBindings, ScopedControlCredential,
};
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::connect_json::{ConnectJsonOptions, ConnectJsonServer};
#[cfg(feature = "protocol")]
#[cfg(feature = "code")]
use flektor_host::protocol_impl::flektor_code_v1::code_service_server::CodeServiceServer;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::flektor_workflow_api_v1::workflow_service_server::WorkflowServiceServer;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::panic_containment::PanicContainmentLayer;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::probes::HostProbes;
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::transport_io::{
    DEFAULT_RESPONSE_WRITE_TIMEOUT, ResponseWriteTimeoutIo, limit_tcp_incoming,
};
#[cfg(feature = "protocol")]
use flektor_host::protocol_impl::{
    CONTRACT_DIGEST, ControlDiscovery, ControlGrpcService, ControlHost, DirectWorkerAdmission,
    EngineAuthenticator, EngineCapabilities, EngineDispatcher, EngineGrpcService, EngineHealth,
    HostAdminGrpcService, MAX_HOST_ADMIN_REQUEST_BYTES, RequestMetadata, ServerTransportLimits,
    WorkerActivationCommands, WorkerActivationEvents, WorkerActivationStreamRequest,
    WorkflowApiGrpcService, control_router, flektor_admin_v1, flektor_control_v1,
    flektor_engine_v1,
};
#[cfg(feature = "protocol")]
use flektor_runtime::composition::internal::{Principal, PrincipalKind, VerifiedIdentity};

#[cfg(feature = "protocol")]
/// Bind addresses and loopback policy for the Host transport listeners.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
#[non_exhaustive]
#[allow(missing_docs)]
pub struct HostServerOptions {
    pub grpc_bind: SocketAddr,
    pub http_bind: SocketAddr,
    pub allow_non_loopback: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[cfg_attr(docsrs, doc(cfg(feature = "protocol")))]
    pub probe_endpoints: Option<bool>,
}

#[cfg(feature = "protocol")]
/// Authentication and authorization dependencies for the Host administration listener.
#[non_exhaustive]
#[allow(missing_docs)]
pub struct HostAdminServerOptions {
    pub grpc_bind: SocketAddr,
    pub credential_token: String,
    pub verifier: Arc<dyn RequestIdentityVerifier>,
    pub authorizer: Arc<dyn AdminAuthorizerPort>,
    pub audit: Option<Arc<dyn AdminAuditPort>>,
}

#[cfg(feature = "protocol")]
impl HostAdminServerOptions {
    /// Creates admin listener options with the required verifier and authorizer.
    pub fn new(
        grpc_bind: SocketAddr,
        credential_token: String,
        verifier: Arc<dyn RequestIdentityVerifier>,
        authorizer: Arc<dyn AdminAuthorizerPort>,
    ) -> Self {
        Self {
            grpc_bind,
            credential_token,
            verifier,
            authorizer,
            audit: None,
        }
    }

    /// Installs an audit sink for administrative operations.
    pub fn with_audit(mut self, audit: Arc<dyn AdminAuditPort>) -> Self {
        self.audit = Some(audit);
        self
    }
}

#[cfg(feature = "protocol")]
impl HostServerOptions {
    /// Returns whether HTTP probe endpoints are enabled by explicit configuration or loopback binding.
    pub fn probe_endpoints_enabled(&self) -> bool {
        self.probe_endpoints
            .unwrap_or_else(|| self.http_bind.ip().is_loopback())
    }
}

#[cfg(feature = "protocol")]
#[derive(Debug, Error)]
#[non_exhaustive]
/// Failure to configure, start, or shut down a Host transport server.
#[allow(missing_docs)]
pub enum HostServerError {
    #[error("host server token must contain at least 64 bytes")]
    InvalidToken,
    #[error("admin server credential token is invalid")]
    InvalidAdminToken,
    #[error("scope credential configuration is invalid: <redacted>")]
    InvalidScopeCredentials,
    #[error("non-loopback Host listeners require explicit enablement and authentication")]
    NonLoopbackWithoutAuthenticator,
    #[error("host runtime startup failed: <redacted>")]
    RuntimeStartup(String),
    /// Package and service names come from signed package metadata.
    #[error("connector packages need services that this Host does not provide: {}", missing.join(", "))]
    MissingServices { missing: Vec<String> },
    #[error("engine listener failed: <redacted>")]
    EngineListener(#[source] IoError),
    #[error("control listener failed: <redacted>")]
    ControlListener(#[source] IoError),
    #[error("admin listener failed: <redacted>")]
    AdminListener(#[source] IoError),
    #[error("engine listener address failed: <redacted>")]
    EngineEndpoint(#[source] IoError),
    #[error("control listener address failed: <redacted>")]
    ControlEndpoint(#[source] IoError),
    #[error("admin listener address failed: <redacted>")]
    AdminEndpoint(#[source] IoError),
    #[error("admin transport configuration failed: <redacted>")]
    AdminTransportConfiguration(String),
    #[error("engine contract setup failed: <redacted>")]
    ContractSetup(String),
    #[error("engine transport configuration failed: <redacted>")]
    EngineTransportConfiguration(String),
    #[error("control transport configuration failed: <redacted>")]
    ControlTransportConfiguration(String),
    #[error("{name} server task failed: <redacted>")]
    ServerTask { name: &'static str, reason: String },
    #[error("host shutdown failed: <redacted>")]
    Shutdown(String),
}

#[cfg(feature = "protocol")]
impl Default for HostServerOptions {
    fn default() -> Self {
        Self {
            grpc_bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            http_bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            allow_non_loopback: false,
            probe_endpoints: None,
        }
    }
}

#[cfg(feature = "protocol")]
/// Host transport server composed around a runtime or embedded Control host.
#[non_exhaustive]
pub struct HostServer {
    control: Arc<EmbeddedControlHost>,
    token: String,
    options: HostServerOptions,
    transport_limits: ServerTransportLimits,
    admin: Option<HostAdminServerOptions>,
    egress_control: Option<Arc<dyn EgressPolicyControlPort>>,
    quarantine_reprocessor: Option<Arc<dyn QuarantineReprocessPort>>,
    archive_control: Option<Arc<dyn TenantArchiveControlPort>>,
    secret_allowlists: Option<Arc<dyn TenantSecretAllowlistControlPort>>,
    workflow_api: bool,
    caller_identities: bool,
    #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
    business_audit: Option<BusinessAudit>,
}

#[cfg(feature = "protocol")]
struct LoopbackTokenAuthenticator {
    accepted_tokens: Arc<AcceptedTokens>,
    control: Arc<EmbeddedControlHost>,
    caller_identities: bool,
}

/// Engine operations that a client needs before it calls the control service. Every other one
/// belongs to workers and needs the token of the server.
#[cfg(feature = "protocol")]
const CLIENT_ENGINE_OPERATIONS: [&str; 3] = ["Negotiate", "Capabilities", "Health"];

#[cfg(feature = "protocol")]
#[async_trait]
impl EngineAuthenticator for LoopbackTokenAuthenticator {
    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        if let Some(token) = request.identity.token.as_deref() {
            if self.caller_identities && !self.accepted_tokens.accepts(token, Utc::now()) {
                let caller = if CLIENT_ENGINE_OPERATIONS.contains(&request.operation.as_str()) {
                    self.control.verified_caller(token).await
                } else {
                    None
                };
                return caller.ok_or_else(|| "engine authentication failed".into());
            }
            if let Some(identity) = self.control.scope_identity_for_token(token) {
                return Ok(identity);
            }
            if self.accepted_tokens.accepts(token, Utc::now()) {
                return Ok(VerifiedIdentity {
                    principal: Principal {
                        subject: "loopback-client".into(),
                        kind: PrincipalKind::Service,
                        on_behalf_of: None,
                    },
                    issuer: "flektor-loopback-host".into(),
                    key_id: "loopback-token".into(),
                    expires_at: Utc::now(),
                });
            }
        }
        Err("engine authentication failed".into())
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        (!self.caller_identities).then(|| Arc::clone(&self.accepted_tokens))
    }
}

#[cfg(feature = "protocol")]
impl HostServer {
    /// Creates a server around an already composed Control host.
    pub fn from_embedded_control(
        control: Arc<EmbeddedControlHost>,
        token: impl Into<String>,
    ) -> Result<Self, HostServerError> {
        let token = token.into();
        if token.len() < 64 {
            return Err(HostServerError::InvalidToken);
        }
        Ok(Self {
            control,
            token,
            options: HostServerOptions::default(),
            transport_limits: ServerTransportLimits::default(),
            admin: None,
            egress_control: None,
            quarantine_reprocessor: None,
            archive_control: None,
            secret_allowlists: None,
            workflow_api: false,
            caller_identities: false,
            #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
            business_audit: None,
        })
    }

    /// Creates a loopback Host server with default graph admission settings.
    pub fn new(runtime: FlektorRuntime, token: impl Into<String>) -> Result<Self, HostServerError> {
        Self::new_with_graph_admission(runtime, token, false)
    }

    /// Creates a server with an explicit Graph admission requirement.
    pub fn new_with_graph_admission(
        runtime: FlektorRuntime,
        token: impl Into<String>,
        require_graph_admission: bool,
    ) -> Result<Self, HostServerError> {
        Self::new_with_control_options(
            runtime,
            token,
            EmbeddedControlOptions {
                require_graph_admission,
                ..EmbeddedControlOptions::default()
            },
        )
    }

    /// Serves the runtime behind an embedded Control host composed with `options`.
    /// Creates a server with explicit embedded Control host composition options.
    pub fn new_with_control_options(
        runtime: FlektorRuntime,
        token: impl Into<String>,
        options: EmbeddedControlOptions,
    ) -> Result<Self, HostServerError> {
        Self::new_with_control_options_and_profile(runtime, token, options, None)
    }

    /// Creates a server with embedded Control options and an optional profile selection.
    pub fn new_with_control_options_and_profile(
        mut runtime: FlektorRuntime,
        token: impl Into<String>,
        options: EmbeddedControlOptions,
        profile: Option<(String, u32)>,
    ) -> Result<Self, HostServerError> {
        let token = token.into();
        let missing = runtime
            .host()
            .package_diagnostics()
            .into_iter()
            .map(|diagnostic| match diagnostic.package_id {
                Some(package_id) => [&package_id, " needs ", &diagnostic.selector].concat(),
                None => diagnostic.selector,
            })
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(HostServerError::MissingServices { missing });
        }
        runtime
            .serve()
            .map_err(|error| HostServerError::RuntimeStartup(error.to_string()))?;
        let control = EmbeddedControlHost::from_runtime_with_profile(
            token.clone(),
            runtime,
            None,
            options,
            profile,
        )
        .map_err(HostServerError::RuntimeStartup)?;
        Self::from_embedded_control(control, token)
    }

    /// Sets listener addresses and non-loopback policy.
    pub fn with_options(mut self, options: HostServerOptions) -> Self {
        self.options = options;
        self
    }

    /// Configures scoped credentials accepted by the embedded Control host.
    pub fn with_scope_credentials(
        self,
        credentials: Vec<ScopedControlCredential>,
    ) -> Result<Self, HostServerError> {
        self.control
            .configure_scope_credentials(credentials)
            .map_err(|_| HostServerError::InvalidScopeCredentials)?;
        Ok(self)
    }

    #[cfg(feature = "runtime")]
    pub(crate) fn with_control_identity_verifier(
        self,
        verifier: Arc<dyn RequestIdentityVerifier>,
    ) -> Result<Self, HostServerError> {
        self.control
            .configure_control_identity_verifier(verifier)
            .map_err(|_| HostServerError::InvalidScopeCredentials)?;
        Ok(self)
    }

    /// Sets transport request and response limits.
    pub fn with_transport_limits(mut self, limits: ServerTransportLimits) -> Self {
        self.transport_limits = limits;
        self
    }

    /// Serves the versioned workflow API for clients that are not Flektor SDKs.
    pub fn with_workflow_api(mut self) -> Self {
        self.workflow_api = true;
        self
    }

    /// Lets the HTTP gateway accept any credential that the services verify, and not only the token
    /// of this server. Each service still authenticates every request.
    pub fn with_caller_identities(mut self) -> Self {
        self.caller_identities = true;
        self
    }

    /// Serves `POST /audit/v1/events/query` for the business audit when its query is enabled.
    #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
    pub fn with_business_audit(mut self, audit: BusinessAudit) -> Self {
        self.business_audit = Some(audit);
        self
    }

    /// Installs the optional authenticated administration listener.
    pub fn with_admin_server(mut self, options: HostAdminServerOptions) -> Self {
        self.admin = Some(options);
        self
    }

    /// Installs a worker that can reprocess quarantined work.
    pub fn with_quarantine_reprocessor(
        mut self,
        reprocessor: Arc<dyn QuarantineReprocessPort>,
    ) -> Self {
        self.quarantine_reprocessor = Some(reprocessor);
        self
    }

    /// Installs tenant archive operations for organization offboarding.
    pub fn with_offboarding_archive_control(
        mut self,
        control: Arc<dyn TenantArchiveControlPort>,
    ) -> Self {
        self.archive_control = Some(control);
        self
    }

    /// Installs mutable organization secret allowlists for organization offboarding.
    pub fn with_secret_allowlist_control(
        mut self,
        control: Arc<dyn TenantSecretAllowlistControlPort>,
    ) -> Self {
        self.secret_allowlists = Some(control);
        self
    }

    /// Installs the Host-owned egress policy control used by authenticated administration.
    pub fn with_egress_control(mut self, egress_control: Arc<dyn EgressPolicyControlPort>) -> Self {
        self.egress_control = Some(egress_control);
        self
    }

    /// Starts the configured listeners and returns their endpoints and shutdown controls.
    pub async fn start(self) -> Result<StartedHostServer, HostServerError> {
        if self.token.len() < 64 {
            return Err(HostServerError::InvalidToken);
        }
        if self
            .admin
            .as_ref()
            .is_some_and(|options| options.credential_token.len() < 64)
        {
            return Err(HostServerError::InvalidAdminToken);
        }
        let admin_bind = self.admin.as_ref().map(|options| options.grpc_bind);
        if (!self.options.grpc_bind.ip().is_loopback()
            || !self.options.http_bind.ip().is_loopback()
            || admin_bind.is_some_and(|address| !address.ip().is_loopback()))
            && !self.options.allow_non_loopback
        {
            return Err(HostServerError::NonLoopbackWithoutAuthenticator);
        }
        let transport_limits = self
            .transport_limits
            .normalize(&LimitSet::default())
            .map_err(|error| HostServerError::EngineTransportConfiguration(error.to_string()))?;
        let engine_accepted_tokens = Arc::new(
            AcceptedTokens::new(self.token.clone()).map_err(|_| HostServerError::InvalidToken)?,
        );
        let admin_token = self
            .admin
            .as_ref()
            .map(|options| options.credential_token.clone());
        let admin_accepted_tokens = self
            .admin
            .as_ref()
            .map(|options| {
                match options.verifier.accepted_token_window() {
                    Some(window) => Ok(window),
                    None => AcceptedTokens::new(options.credential_token.clone()).map(Arc::new),
                }
                .map_err(|_| HostServerError::InvalidAdminToken)
            })
            .transpose()?;
        let grpc_listener = TcpListener::bind(self.options.grpc_bind)
            .await
            .map_err(HostServerError::EngineListener)?;
        let http_listener = TcpListener::bind(self.options.http_bind)
            .await
            .map_err(HostServerError::ControlListener)?;
        let admin_listener = match &self.admin {
            Some(options) => Some(
                TcpListener::bind(options.grpc_bind)
                    .await
                    .map_err(HostServerError::AdminListener)?,
            ),
            None => None,
        };
        let engine_budget = ListenerConnectionBudget::new(
            ListenerKind::Engine,
            transport_limits.max_engine_connections,
        );
        let control_budget = ListenerConnectionBudget::new(
            ListenerKind::Control,
            transport_limits.max_control_connections,
        );
        let admin_budget = admin_listener.as_ref().map(|_| {
            ListenerConnectionBudget::new(
                ListenerKind::Admin,
                transport_limits.max_admin_connections,
            )
        });
        let mut listener_budgets = vec![engine_budget.clone(), control_budget.clone()];
        if let Some(budget) = &admin_budget {
            listener_budgets.push(budget.clone());
        }
        let probes = Arc::new(
            HostProbes::new(self.control.readiness_handle().await)
                .with_listener_budgets(listener_budgets),
        );
        let grpc_address = grpc_listener
            .local_addr()
            .map_err(HostServerError::EngineEndpoint)?;
        let http_address = http_listener
            .local_addr()
            .map_err(HostServerError::ControlEndpoint)?;
        let admin_address = admin_listener
            .as_ref()
            .map(TcpListener::local_addr)
            .transpose()
            .map_err(HostServerError::AdminEndpoint)?;
        if admin_address.is_some_and(|address| {
            address.port() == grpc_address.port() || address.port() == http_address.port()
        }) {
            return Err(HostServerError::AdminTransportConfiguration(
                "admin listener must use a separate port".into(),
            ));
        }
        let grpc_endpoint = format!("http://{grpc_address}");
        let http_endpoint = format!("http://{http_address}");
        let admin_endpoint = admin_address.map(|address| format!("http://{address}"));
        let discovery = ControlDiscovery::new(&http_endpoint, &grpc_endpoint);
        let control: Arc<dyn ControlHost> = self.control.clone();
        let gateway_probes = self
            .options
            .probe_endpoints_enabled()
            .then(|| Arc::clone(&probes));
        let routes = self.grpc_routes(transport_limits, &engine_accepted_tokens, probes)?;
        let connect_router = self.gateway_router(
            &grpc_endpoint,
            transport_limits,
            routes.clone(),
            gateway_probes,
        )?;
        let router = control_router(Arc::clone(&control), discovery).merge(connect_router);
        #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
        let router = match self
            .business_audit
            .as_ref()
            .filter(|audit| audit.query_enabled())
        {
            Some(audit) => router.merge(audit_query_router(ControlAuditAuthenticator::service(
                Arc::clone(&self.control),
                audit,
            ))),
            None => router,
        };
        let router = router.layer(PanicContainmentLayer::new());
        let grpc_server = Server::builder()
            .layer(PanicContainmentLayer::new())
            .concurrency_limit_per_connection(transport_limits.concurrency_per_connection)
            .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
            .http2_keepalive_interval(Some(transport_limits.http2_keepalive_interval))
            .http2_keepalive_timeout(Some(transport_limits.http2_keepalive_timeout))
            .add_routes(routes);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let grpc_shutdown = shutdown_rx.clone();
        let incoming = limit_tcp_incoming(
            TcpIncoming::from(grpc_listener)
                .with_nodelay(Some(true))
                .with_keepalive(Some(transport_limits.tcp_keepalive)),
            engine_budget,
        )
        .map(|connection| {
            connection
                .map(|stream| ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT))
        });
        let grpc_task = tokio::spawn(async move {
            grpc_server
                .serve_with_incoming_shutdown(incoming, wait_for_shutdown(grpc_shutdown))
                .await
                .map_err(|error| HostServerError::ServerTask {
                    name: "engine",
                    reason: error.to_string(),
                })
        });
        let http_server = ConnectJsonServer::new_with_connection_budget(
            http_listener,
            router,
            transport_limits,
            control_budget,
        )
        .map_err(|error| HostServerError::ControlTransportConfiguration(error.to_string()))?;
        let admin_shutdown = shutdown_rx.clone();
        let http_task = tokio::spawn(async move {
            http_server
                .serve_with_graceful_shutdown(wait_for_shutdown(shutdown_rx))
                .await
                .map_err(|error| HostServerError::ServerTask {
                    name: "control",
                    reason: error.to_string(),
                })
        });
        let admin_task = match (admin_listener, self.admin, admin_accepted_tokens) {
            (Some(listener), Some(options), Some(accepted_tokens)) => {
                let service = HostAdminGrpcService::new(
                    self.control.admin_commands_with_controls_and_quarantine(
                        options.authorizer,
                        options.audit,
                        Arc::clone(&accepted_tokens),
                        HostAdminControlBindings {
                            engine_accepted_tokens: Some(Arc::clone(&engine_accepted_tokens)),
                            revocations: None,
                            session_revoker: None,
                            egress_control: self.egress_control.clone(),
                            archive_control: self.archive_control.clone(),
                            secret_allowlists: self.secret_allowlists.clone(),
                        },
                        self.quarantine_reprocessor.clone(),
                    ),
                    options.verifier,
                )
                .with_accepted_tokens(accepted_tokens);
                let incoming = limit_tcp_incoming(
                    TcpIncoming::from(listener)
                        .with_nodelay(Some(true))
                        .with_keepalive(Some(transport_limits.tcp_keepalive)),
                    admin_budget.unwrap_or_else(|| {
                        ListenerConnectionBudget::new(
                            ListenerKind::Admin,
                            transport_limits.max_admin_connections,
                        )
                    }),
                )
                .map(|connection| {
                    connection.map(|stream| {
                        ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT)
                    })
                });
                Some(tokio::spawn(async move {
                    Server::builder()
                        .layer(PanicContainmentLayer::new())
                        .concurrency_limit_per_connection(transport_limits.concurrency_per_connection)
                        .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
                        .add_service(
                            flektor_admin_v1::host_admin_service_server::HostAdminServiceServer::new(
                                service,
                            )
                            .max_decoding_message_size(
                                MAX_HOST_ADMIN_REQUEST_BYTES,
                            )
                            .max_encoding_message_size(
                                MAX_HOST_ADMIN_REQUEST_BYTES,
                            ),
                        )
                        .serve_with_incoming_shutdown(
                            incoming,
                            wait_for_shutdown(admin_shutdown),
                        )
                        .await
                        .map_err(|error| HostServerError::ServerTask {
                            name: "host-admin",
                            reason: error.to_string(),
                        })
                }))
            }
            (None, None, None) => None,
            _ => {
                return Err(HostServerError::AdminTransportConfiguration(
                    "admin service configuration is inconsistent".into(),
                ));
            }
        };
        Ok(StartedHostServer {
            grpc_endpoint,
            http_endpoint: http_endpoint.clone(),
            connect_endpoint: http_endpoint,
            admin_endpoint,
            admin_token,
            token: self.token,
            control: self.control,
            shutdown: Some(shutdown_tx),
            grpc_task: Some(grpc_task),
            http_task: Some(http_task),
            admin_task,
        })
    }

    /// Starts the listeners and waits until a listener exits or the server is stopped.
    pub async fn serve(self) -> Result<(), HostServerError> {
        self.start().await?.wait().await
    }

    #[cfg(feature = "runtime")]
    /// Composes the same gateway and gRPC services as [`HostServer::start`] without binding a
    /// listener. Requests reach the services through the returned router, carry the same bearer
    /// token, and pass the same authenticator, scope credentials, and limits.
    pub(crate) async fn start_in_memory(self) -> Result<InMemoryHost, HostServerError> {
        if self.token.len() < 64 {
            return Err(HostServerError::InvalidToken);
        }
        if self.admin.is_some() {
            return Err(HostServerError::AdminTransportConfiguration(
                "the admin service requires loopback listeners".into(),
            ));
        }
        let transport_limits = self
            .transport_limits
            .normalize(&LimitSet::default())
            .map_err(|error| HostServerError::EngineTransportConfiguration(error.to_string()))?;
        let engine_accepted_tokens = Arc::new(
            AcceptedTokens::new(self.token.clone()).map_err(|_| HostServerError::InvalidToken)?,
        );
        let probes = Arc::new(HostProbes::new(self.control.readiness_handle().await));
        let control: Arc<dyn ControlHost> = self.control.clone();
        let discovery = ControlDiscovery::new(IN_MEMORY_ENDPOINT, IN_MEMORY_ENDPOINT);
        let routes = self.grpc_routes(transport_limits, &engine_accepted_tokens, probes)?;
        let connect_router =
            self.gateway_router(IN_MEMORY_ENDPOINT, transport_limits, routes, None)?;
        let router = control_router(control, discovery)
            .merge(connect_router)
            .layer(PanicContainmentLayer::new());
        Ok(InMemoryHost {
            router,
            token: self.token,
            control: self.control,
        })
    }

    /// Builds the Connect JSON gateway over the gRPC services of this process.
    ///
    /// Result requests stay open until their execution ends. Forwarding them through one HTTP/2
    /// connection to the engine listener would let them use every stream and block the start
    /// requests that they wait for. The listener connection budget still bounds the requests.
    fn gateway_router(
        &self,
        grpc_endpoint: &str,
        transport_limits: ServerTransportLimits,
        routes: Routes,
        probes: Option<Arc<HostProbes>>,
    ) -> Result<Router, HostServerError> {
        ConnectJsonOptions {
            grpc_endpoint: grpc_endpoint.into(),
            bearer_token: (!self.caller_identities).then(|| self.token.clone()),
            max_request_bytes: usize::try_from(self.control.server_limits().max_request_bytes)
                .unwrap_or(usize::MAX),
            probes,
        }
        .into_in_process_router_with_transport_limits(
            transport_limits,
            ServiceBuilder::new()
                .layer(PanicContainmentLayer::new())
                .service(routes),
        )
        .map_err(|error| HostServerError::ControlTransportConfiguration(error.to_string()))
    }

    fn grpc_routes(
        &self,
        transport_limits: ServerTransportLimits,
        engine_accepted_tokens: &Arc<AcceptedTokens>,
        probes: Arc<HostProbes>,
    ) -> Result<Routes, HostServerError> {
        let authenticator: Arc<dyn EngineAuthenticator> = Arc::new(LoopbackTokenAuthenticator {
            accepted_tokens: Arc::clone(engine_accepted_tokens),
            control: Arc::clone(&self.control),
            caller_identities: self.caller_identities,
        });
        let mut engine_service = EngineGrpcService::with_authenticator(
            Arc::new(HostEngineDispatcher { probes }),
            authenticator,
        )
        .with_server_limits(self.control.server_limits())
        .with_contract_digest(CONTRACT_DIGEST)
        .map_err(HostServerError::ContractSetup)?;
        if let Some(worker_broker) = self.control.worker_broker() {
            engine_service = engine_service
                .with_worker_admission(Arc::new(DirectWorkerAdmission::new("default")))
                .with_worker_broker(worker_broker);
        }
        let control: Arc<dyn ControlHost> = self.control.clone();
        let routes = Routes::new(
            flektor_engine_v1::engine_service_server::EngineServiceServer::new(engine_service)
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        )
        .add_service(
            flektor_control_v1::control_service_server::ControlServiceServer::new(
                ControlGrpcService::new(control),
            )
            .max_decoding_message_size(transport_limits.max_message_bytes)
            .max_encoding_message_size(transport_limits.max_message_bytes),
        );
        #[cfg(feature = "code")]
        let routes = routes.add_service(
            CodeServiceServer::new(CodeGrpcService::new(Arc::clone(&self.control)))
                .max_decoding_message_size(transport_limits.max_message_bytes)
                .max_encoding_message_size(transport_limits.max_message_bytes),
        );
        let routes = if self.workflow_api {
            routes.add_service(
                WorkflowServiceServer::new(WorkflowApiGrpcService::new(self.control.clone()))
                    .max_decoding_message_size(transport_limits.max_message_bytes)
                    .max_encoding_message_size(transport_limits.max_message_bytes),
            )
        } else {
            routes
        };
        Ok(routes)
    }
}

#[cfg(feature = "runtime")]
/// Base URL of requests that an in-memory Host serves. The `.invalid` name cannot resolve, so a
/// request built for it never leaves the process.
pub(crate) const IN_MEMORY_ENDPOINT: &str = "http://in-memory.flektor.invalid";

#[cfg(feature = "runtime")]
/// A Host composed without listeners. The SDK session owns it and sends requests to `router`.
pub(crate) struct InMemoryHost {
    router: Router,
    token: String,
    control: Arc<EmbeddedControlHost>,
}

#[cfg(feature = "runtime")]
impl InMemoryHost {
    pub(crate) fn router(&self) -> Router {
        self.router.clone()
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    pub(crate) fn embedded_control_host(&self) -> Arc<EmbeddedControlHost> {
        Arc::clone(&self.control)
    }

    /// Closes admission, drains active sessions, and shuts the runtime down.
    pub(crate) async fn stop(self) -> Result<(), HostServerError> {
        let deadline = TimeInstant::now() + TimeDuration::from_secs(5);
        ControlShutdown {
            control: &self.control,
        }
        .run(deadline)
        .await
    }
}

#[cfg(feature = "runtime")]
/// The Host owned by an in-process SDK session: either bound listeners or in-memory services.
pub(crate) enum ManagedHost {
    Listening(StartedHostServer),
    InMemory(InMemoryHost),
}

#[cfg(feature = "runtime")]
impl ManagedHost {
    pub(crate) fn embedded_control_host(&self) -> Arc<EmbeddedControlHost> {
        match self {
            Self::Listening(server) => server.embedded_control_host(),
            Self::InMemory(host) => host.embedded_control_host(),
        }
    }

    /// Returns the Connect endpoint, which exists only when the Host bound listeners.
    pub(crate) fn endpoint(&self) -> Option<&str> {
        match self {
            Self::Listening(server) => Some(server.connect_endpoint()),
            Self::InMemory(_) => None,
        }
    }

    /// Returns the listener bearer token. An in-memory Host has no listener to present it to.
    pub(crate) fn token(&self) -> Option<&str> {
        match self {
            Self::Listening(server) => Some(server.token()),
            Self::InMemory(_) => None,
        }
    }

    pub(crate) fn connection(&self, scope: Scope) -> Option<FlektorConnection> {
        match self {
            Self::Listening(server) => Some(server.connection(scope)),
            Self::InMemory(_) => None,
        }
    }

    pub(crate) async fn stop(self) -> Result<(), HostServerError> {
        match self {
            Self::Listening(server) => server.stop().await,
            Self::InMemory(host) => host.stop().await,
        }
    }
}

#[cfg(feature = "protocol")]
/// Closes worker admission, shuts the runtime down by a deadline, and then closes worker sessions.
/// Listener and in-memory Hosts stop their control host the same way.
struct ControlShutdown<'a> {
    control: &'a EmbeddedControlHost,
}

#[cfg(feature = "protocol")]
impl ControlShutdown<'_> {
    async fn run(self, deadline: TimeInstant) -> Result<(), HostServerError> {
        let broker = self.control.worker_broker();
        if let Some(broker) = &broker {
            broker.close_admission().await;
        }
        let runtime_shutdown = self
            .control
            .shutdown(deadline.saturating_duration_since(TimeInstant::now()))
            .await
            .map_err(HostServerError::Shutdown);
        if let Some(broker) = broker {
            broker.close_sessions().await;
        }
        runtime_shutdown
    }
}

#[cfg(feature = "protocol")]
/// Running Host listeners, endpoint details, and graceful shutdown controls.
#[non_exhaustive]
pub struct StartedHostServer {
    grpc_endpoint: String,
    http_endpoint: String,
    connect_endpoint: String,
    admin_endpoint: Option<String>,
    admin_token: Option<String>,
    token: String,
    control: Arc<EmbeddedControlHost>,
    shutdown: Option<watch::Sender<bool>>,
    grpc_task: Option<TaskJoinHandle<Result<(), HostServerError>>>,
    http_task: Option<TaskJoinHandle<Result<(), HostServerError>>>,
    admin_task: Option<TaskJoinHandle<Result<(), HostServerError>>>,
}

#[cfg(feature = "protocol")]
#[cfg(feature = "protocol")]
impl StartedHostServer {
    /// Returns the embedded control host for in-process SDK integrations.
    pub fn embedded_control_host(&self) -> Arc<EmbeddedControlHost> {
        Arc::clone(&self.control)
    }

    /// Returns a sender that can request a graceful shutdown while another task waits on the
    /// server. This is used by the SDK-managed child Host process after its stdin command arrives.
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: started host server retains its shutdown sender."
    )]
    pub fn shutdown_handle(&self) -> watch::Sender<bool> {
        self.shutdown
            .as_ref()
            .expect("started host server retains its shutdown sender")
            .clone()
    }

    /// Returns the bound engine gRPC endpoint.
    pub fn grpc_endpoint(&self) -> &str {
        &self.grpc_endpoint
    }
    /// Returns the bound control HTTP endpoint.
    pub fn http_endpoint(&self) -> &str {
        &self.http_endpoint
    }
    /// Returns the bound Connect endpoint used by SDK clients.
    pub fn connect_endpoint(&self) -> &str {
        &self.connect_endpoint
    }
    /// Returns the administration endpoint when the admin listener is configured.
    pub fn admin_endpoint(&self) -> Option<&str> {
        self.admin_endpoint.as_deref()
    }
    /// Returns the admin listener credential when that listener is configured.
    pub fn admin_token(&self) -> Option<&str> {
        self.admin_token.as_deref()
    }
    /// Returns the bearer token used by the engine and control endpoints.
    pub fn token(&self) -> &str {
        &self.token
    }

    /// Creates a scoped SDK connection to the running control endpoint.
    pub fn connection(&self, scope: Scope) -> FlektorConnection {
        FlektorConnection {
            endpoint: self.connect_endpoint.clone(),
            token: Some(self.token.clone()),
            timeout: None,
            scope,
        }
    }

    /// Waits for a listener to stop, then shuts down the other listeners and runtime.
    pub async fn wait(mut self) -> Result<(), HostServerError> {
        if self.admin_task.is_some() {
            tokio::select! {
                result = join_host_task(&mut self.grpc_task, "engine") => {
                    self.stop_after_task(result).await
                }
                result = join_host_task(&mut self.http_task, "control") => {
                    self.stop_after_task(result).await
                }
                result = join_host_task(&mut self.admin_task, "host-admin") => {
                    self.stop_after_task(result).await
                }
            }
        } else {
            tokio::select! {
                result = join_host_task(&mut self.grpc_task, "engine") => {
                    self.stop_after_task(result).await
                }
                result = join_host_task(&mut self.http_task, "control") => {
                    self.stop_after_task(result).await
                }
            }
        }
    }

    /// Serves until `stop` completes and then drains, or returns when a listener ends by itself.
    pub async fn serve_until(
        mut self,
        stop: impl Future<Output = ()>,
    ) -> Result<(), HostServerError> {
        let ended = tokio::select! {
            () = stop => None,
            result = join_host_task(&mut self.grpc_task, "engine") => Some(result),
            result = join_host_task(&mut self.http_task, "control") => Some(result),
            result = join_host_task(&mut self.admin_task, "host-admin"), if self.admin_task.is_some() => Some(result),
        };
        self.stop_after_task(ended.unwrap_or(Ok(()))).await
    }

    /// Closes admission, drains active sessions, and stops all listeners.
    pub async fn stop(mut self) -> Result<(), HostServerError> {
        let deadline = TimeInstant::now() + TimeDuration::from_secs(5);
        let runtime_shutdown = ControlShutdown {
            control: &self.control,
        }
        .run(deadline)
        .await;
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        let grpc = join_host_task_until(&mut self.grpc_task, "engine", deadline).await;
        let http = join_host_task_until(&mut self.http_task, "control", deadline).await;
        let admin = join_host_task_until(&mut self.admin_task, "host-admin", deadline).await;
        grpc.and(http).and(admin).and(runtime_shutdown)
    }

    async fn stop_after_task(
        mut self,
        task_result: Result<(), HostServerError>,
    ) -> Result<(), HostServerError> {
        let deadline = TimeInstant::now() + TimeDuration::from_secs(5);
        let runtime_shutdown = ControlShutdown {
            control: &self.control,
        }
        .run(deadline)
        .await;
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        let grpc = join_host_task_until(&mut self.grpc_task, "engine", deadline).await;
        let http = join_host_task_until(&mut self.http_task, "control", deadline).await;
        let admin = join_host_task_until(&mut self.admin_task, "host-admin", deadline).await;
        task_result
            .and(grpc)
            .and(http)
            .and(admin)
            .and(runtime_shutdown)
    }
}

#[cfg(feature = "protocol")]
impl Drop for StartedHostServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(true);
        }
        if let Some(task) = self.grpc_task.take() {
            task.abort();
        }
        if let Some(task) = self.http_task.take() {
            task.abort();
        }
        if let Some(task) = self.admin_task.take() {
            task.abort();
        }
    }
}

#[cfg(feature = "protocol")]
async fn join_host_task(
    task: &mut Option<TaskJoinHandle<Result<(), HostServerError>>>,
    name: &'static str,
) -> Result<(), HostServerError> {
    let Some(running) = task.as_mut() else {
        return Ok(());
    };
    // The handle stays in place until the task ends, so a caller that stops waiting can still drain it.
    let result = running.await;
    *task = None;
    result.map_err(|error| HostServerError::ServerTask {
        name,
        reason: error.to_string(),
    })?
}

#[cfg(feature = "protocol")]
async fn join_host_task_until(
    task: &mut Option<TaskJoinHandle<Result<(), HostServerError>>>,
    name: &'static str,
    deadline: TimeInstant,
) -> Result<(), HostServerError> {
    let Some(mut task) = task.take() else {
        return Ok(());
    };
    match TimeTimeoutAt(deadline, &mut task).await {
        Ok(result) => result.map_err(|error| HostServerError::ServerTask {
            name,
            reason: error.to_string(),
        })?,
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err(HostServerError::Shutdown(format!(
                "{name} server drain exceeded the Host shutdown deadline"
            )))
        }
    }
}

#[cfg(feature = "protocol")]
async fn wait_for_shutdown(mut receiver: watch::Receiver<bool>) {
    while !*receiver.borrow() {
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(feature = "protocol")]
struct HostEngineDispatcher {
    probes: Arc<HostProbes>,
}

#[cfg(feature = "protocol")]
#[async_trait]
impl EngineDispatcher for HostEngineDispatcher {
    async fn invoke(&self, _operation: &str, _request: &[u8]) -> Result<Vec<u8>, String> {
        Err("direct engine invocation is not configured on this host".into())
    }

    async fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            protocol: "flektor.engine.v1".into(),
            version: "1.0.0".into(),
            features: vec!["control".into(), "capability-provider-v1".into()],
            operators: Vec::new(),
            control_nodes: Vec::new(),
            operations: Vec::new(),
            ports: Vec::new(),
            modules: vec!["flektor-sdk-host".into()],
        }
    }

    async fn health(&self) -> EngineHealth {
        self.probes.engine_health("1.0.0").await
    }

    async fn activation_stream_with_commands(
        &self,
        _request: WorkerActivationStreamRequest,
        mut commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        tokio::spawn(async move { while commands.next().await.is_some() {} });
        Ok(Box::pin(StreamEmpty()))
    }
}

#[cfg(all(test, feature = "protocol", feature = "testing"))]
mod tests {
    use std::error::Error;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::Instant as TimeInstant;
    use tokio::time::timeout as TimeTimeout;
    use tonic::transport::Channel as TransportChannel;

    use async_trait::async_trait;
    use axum::Router;
    use axum::body::{Body as AxumBody, to_bytes};
    use axum::http::Request as HttpRequest;
    use futures::StreamExt;
    use reqwest::StatusCode;
    use serde_json::{Value, json};
    use tokio::sync::mpsc;
    use tokio::task::JoinSet;
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Request, metadata::MetadataValue};
    use tower::ServiceExt;

    use crate::client;
    use crate::host::internal::{
        HostAdminServerOptions, HostServer, HostServerError, HostServerOptions,
        ScopedControlCredential,
    };
    use crate::runtime;
    use chrono::Utc;
    use flektor_contracts::domain::context::ProductScope;
    use flektor_contracts::domain::context::{Principal, PrincipalKind};
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::runtime::AdminSelector;
    use flektor_contracts::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use flektor_contracts::domain::utils::Version;
    use flektor_contracts::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration,
    };
    use flektor_contracts::ports::{
        AcceptedTokens, AdminAuthorizerPort, AdminRole, AuthorizationPermission, IdentityError,
        RequestIdentityVerifier, ResourceLifecycle, ScopeGrant, VerifiedIdentity,
    };
    use flektor_host::host::builder::HostBuilder;
    use flektor_host::host::product::FlektorRuntime;
    use flektor_host::protocol_impl::control::ControlRequestContext;
    use flektor_host::protocol_impl::engine::{
        HealthRequest, engine_service_client::EngineServiceClient, worker_activation_frame,
    };
    use flektor_host::protocol_impl::flektor_admin_v1::host_admin_service_server::HostAdminService;
    use flektor_host::protocol_impl::{
        CONTRACT_DIGEST, ControlHost, HostAdminGrpcService, ServerTransportLimits,
        flektor_admin_v1, flektor_control_v1, flektor_engine_v1,
    };

    struct UnavailableHostResource;

    #[async_trait]
    impl ResourceLifecycle for UnavailableHostResource {
        fn name(&self) -> &str {
            "private-resource-sentinel"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "resource unavailable".into(),
            })
        }
    }

    struct AllowAdmin;

    #[async_trait]
    impl AdminAuthorizerPort for AllowAdmin {
        async fn authorize(
            &self,
            _identity: &VerifiedIdentity,
            _permission: AuthorizationPermission,
            _selector: &AdminSelector,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct HostAdminVerifier;

    #[async_trait]
    impl RequestIdentityVerifier for HostAdminVerifier {
        async fn verify(
            &self,
            token: &str,
            expected_audience: &str,
            _now: chrono::DateTime<Utc>,
        ) -> Result<VerifiedIdentity, IdentityError> {
            if token != "admin-token" || expected_audience != "flektor.host-admin.v1" {
                return Err(IdentityError::BadSignature);
            }
            Ok(VerifiedIdentity {
                principal: Principal {
                    subject: "admin-test".into(),
                    kind: PrincipalKind::User,
                    on_behalf_of: None,
                },
                issuer: "test-issuer".into(),
                key_id: "admin-key".into(),
                expires_at: Utc::now() + chrono::Duration::minutes(5),
            })
        }
    }

    #[tokio::test]
    async fn start_reports_dynamic_loopback_endpoints_and_stop_is_explicit() {
        let token = "t".repeat(64);
        let runtime = runtime::FlektorRuntime::in_memory().expect("runtime");
        let started = HostServer::new(runtime, token)
            .expect("host")
            .start()
            .await
            .expect("start");

        assert!(started.grpc_endpoint().starts_with("http://127.0.0.1:"));
        assert!(started.connect_endpoint().starts_with("http://127.0.0.1:"));
        assert_eq!(started.token().len(), 64);
        assert!(started.admin_endpoint().is_none());

        let response = client::test_http_client()
            .post(format!(
                "{}/flektor.engine.v1.EngineService/Negotiate",
                started.connect_endpoint()
            ))
            .bearer_auth(started.token())
            .header("content-type", "application/connect+json")
            .json(&serde_json::json!({
                "clientMinVersion": 1,
                "clientMaxVersion": 1,
                "capabilities": []
            }))
            .send()
            .await
            .expect("connect negotiate");
        assert!(response.status().is_success());

        started.stop().await.expect("stop");
    }

    type ProbeError = Box<dyn Error + Send + Sync>;

    /// One Connect JSON negotiation presenting an optional bearer token, sent to either gateway form.
    struct NegotiateProbe<'a> {
        token: Option<&'a str>,
    }

    impl NegotiateProbe<'_> {
        const METHOD: &'static str = "/flektor.engine.v1.EngineService/Negotiate";

        fn body() -> Value {
            serde_json::json!({
                "clientMinVersion": 1,
                "clientMaxVersion": 1,
                "capabilities": []
            })
        }

        async fn over_listener(&self, endpoint: &str) -> Result<(StatusCode, Value), ProbeError> {
            let mut request = client::test_http_client()
                .post(format!("{endpoint}{}", Self::METHOD))
                .header("content-type", "application/connect+json")
                .json(&Self::body());
            if let Some(token) = self.token {
                request = request.bearer_auth(token);
            }
            let response = request.send().await?;
            let status = response.status();
            let body = response.json().await.unwrap_or(Value::Null);
            Ok((status, body))
        }

        async fn in_memory(&self, router: Router) -> Result<(StatusCode, Value), ProbeError> {
            let mut request =
                HttpRequest::post(Self::METHOD).header("content-type", "application/connect+json");
            if let Some(token) = self.token {
                request = request.header("authorization", format!("Bearer {token}"));
            }
            let request = request.body(AxumBody::from(Self::body().to_string()))?;
            let response = match router.oneshot(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            };
            let status = response.status();
            let bytes = to_bytes(response.into_body(), usize::MAX).await?;
            Ok((
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            ))
        }
    }

    #[tokio::test]
    async fn in_memory_gateway_authenticates_like_the_loopback_listener() {
        // Arrange
        let token = "t".repeat(64);
        let wrong = "w".repeat(64);
        let listening = HostServer::new(
            runtime::FlektorRuntime::in_memory().expect("runtime"),
            token.clone(),
        )
        .expect("listening host")
        .start()
        .await
        .expect("start listeners");
        let in_memory = HostServer::new(
            runtime::FlektorRuntime::in_memory().expect("runtime"),
            token.clone(),
        )
        .expect("in-memory host")
        .start_in_memory()
        .await
        .expect("start in memory");
        let probes = [
            NegotiateProbe {
                token: Some(&token),
            },
            NegotiateProbe { token: None },
            NegotiateProbe {
                token: Some(&wrong),
            },
        ];

        // Act
        let mut listener_answers = Vec::with_capacity(probes.len());
        let mut in_memory_answers = Vec::with_capacity(probes.len());
        for probe in &probes {
            listener_answers.push(
                probe
                    .over_listener(listening.connect_endpoint())
                    .await
                    .expect("listener negotiation"),
            );
            in_memory_answers.push(
                probe
                    .in_memory(in_memory.router())
                    .await
                    .expect("in-memory negotiation"),
            );
        }
        listening.stop().await.expect("stop listeners");
        in_memory.stop().await.expect("stop in-memory host");

        // Assert
        assert_eq!(listener_answers[0].0, StatusCode::OK);
        assert_eq!(in_memory_answers[0].0, StatusCode::OK);
        assert!(!listener_answers[1].0.is_success());
        assert!(!listener_answers[2].0.is_success());
        assert_eq!(in_memory_answers[1..], listener_answers[1..]);
    }

    #[tokio::test]
    async fn pending_results_do_not_block_other_gateway_requests() {
        // Arrange
        let token = "t".repeat(64);
        let host = HostServer::new(
            runtime::FlektorRuntime::in_memory().expect("runtime"),
            token.clone(),
        )
        .expect("host")
        .with_scope_credentials(vec![
            ScopedControlCredential::static_token(
                token.clone(),
                vec![ScopeGrant {
                    organization: "test-org".into(),
                    project: None,
                    environment: None,
                    role: AdminRole::WorkflowUser,
                }],
            )
            .expect("workflow user credential"),
        ])
        .expect("scope credentials")
        .with_transport_limits(ServerTransportLimits {
            concurrency_per_connection: 2,
            http2_max_concurrent_streams: 2,
            ..ServerTransportLimits::default()
        })
        .start()
        .await
        .expect("start listeners");
        let probe = NegotiateProbe {
            token: Some(&token),
        };
        probe
            .over_listener(host.connect_endpoint())
            .await
            .expect("negotiation before the results");
        let http = reqwest::Client::new();
        let mut pending = JoinSet::new();
        for index in 0..8 {
            let request = http
                .post(format!(
                    "{}/flektor.control.v1.ControlService/TakeExecutionResult",
                    host.connect_endpoint()
                ))
                .bearer_auth(&token)
                .json(&json!({
                    "scope": {
                        "organization": "test-org",
                        "project": "gateway",
                        "environment": "local",
                    },
                    "execution": {"executionId": format!("pending-{index}"), "runId": "run-0"},
                }));
            pending.spawn(request.send());
        }
        let early = TimeTimeout(Duration::from_millis(200), pending.join_next()).await;

        // Act
        let answer = TimeTimeout(
            Duration::from_secs(5),
            probe.over_listener(host.connect_endpoint()),
        )
        .await;
        pending.shutdown().await;
        host.stop().await.expect("stop listeners");

        // Assert
        assert!(early.is_err(), "every result request must still be waiting");
        let (status, _) = answer
            .expect("a pending result must not hold the gateway")
            .expect("negotiation");
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn stop_bounds_a_connected_worker_and_execution_watch() {
        let token = "t".repeat(64);
        let document = WorkflowDocument::from_json_str(
            r#"{
                "api_version":"1.0.0",
                "workflow":{"id":"shutdown-watch","entry":["wait"],"event_schema":{"type":"object"}},
                "nodes":[{"id":"wait","operation":"delay","input":{"durationMs":60000}}]
            }"#,
        )
        .expect("waiting workflow document");
        let registration = WorkflowRegistration {
            scope: ProductScope::new("test-org", "shutdown", "local").expect("scope"),
            definition_id: document.workflow.id.clone(),
            version: Version::init(),
            version_tag: Some("production".into()),
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        };
        let mut runtime = runtime::FlektorRuntime::in_memory().expect("runtime");
        runtime
            .register_workflow(registration)
            .await
            .expect("register waiting workflow");
        let workflow_user = ScopedControlCredential::static_token(
            token.clone(),
            vec![ScopeGrant {
                organization: "test-org".into(),
                project: None,
                environment: None,
                role: AdminRole::WorkflowUser,
            }],
        )
        .expect("workflow user credential");
        let host = HostServer::new(runtime, token.clone())
            .expect("host")
            .with_scope_credentials(vec![workflow_user])
            .expect("scope credentials");
        let start = host
            .control
            .start_execution(
                ControlRequestContext {
                    authorization: Some(format!("Bearer {token}")),
                },
                flektor_control_v1::StartExecutionRequest {
                    scope: Some(flektor_control_v1::Scope {
                        organization: "test-org".into(),
                        project: "shutdown".into(),
                        environment: "local".into(),
                    }),
                    request_id: "shutdown-watch-start".into(),
                    input_json: br"{}".to_vec(),
                    feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
                    feature_decision_snapshot_json: serde_json::to_vec(
                        &FeatureDecisionSnapshot::empty(),
                    )
                    .expect("empty feature decision snapshot"),
                    registered_workflow_id: "shutdown-watch".into(),
                    registered_workflow_version: "1.0.0".into(),
                    ..Default::default()
                },
            )
            .await
            .expect("start waiting execution");
        let started = host.start().await.expect("start Host server");

        let channel = TransportChannel::from_shared(started.grpc_endpoint().to_owned())
            .expect("gRPC endpoint")
            .connect()
            .await
            .expect("gRPC channel");
        let mut worker_client = EngineServiceClient::new(channel);
        let (worker_tx, worker_rx) = mpsc::channel(4);
        worker_tx
            .send(flektor_engine_v1::WorkerActivationFrame {
                payload: Some(worker_activation_frame::Payload::Hello(
                    flektor_engine_v1::WorkerHello {
                        worker_id: "shutdown-worker".into(),
                        build_id: "shutdown-test".into(),
                        deployment: None,
                        capabilities: vec![
                            "stream-activation-v1".into(),
                            "durable-worker-activation-v1".into(),
                        ],
                        available_slots: 1,
                        queues: vec!["default".into()],
                        protocol_min: 1,
                        protocol_max: 1,
                        operator_manifests_json: b"[]".to_vec(),
                        workflow_manifests_json: b"[]".to_vec(),
                        draining: false,
                        ports: Vec::new(),
                        worker_instance_id: "shutdown-worker-instance".into(),
                        session_id: "shutdown-worker-session".into(),
                        reconnect_manifest: Vec::new(),
                        contract_digest: CONTRACT_DIGEST.into(),
                    },
                )),
            })
            .await
            .expect("send worker hello");
        let mut worker_request = Request::new(ReceiverStream::new(worker_rx));
        worker_request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).expect("worker bearer"),
        );
        let worker_response = worker_client
            .worker_activation(worker_request)
            .await
            .expect("register connected worker");
        let mut worker_events = worker_response.into_inner();

        let execution = start.execution.as_ref().expect("execution reference");
        let watch_response = client::test_http_client()
            .get(format!(
                "{}/control/v1/watch/{}/{}?organization=test-org&project=shutdown&environment=local",
                started.connect_endpoint(),
                execution.execution_id,
                execution.run_id,
            ))
            .bearer_auth(&token)
            .header("accept", "text/event-stream")
            .send()
            .await
            .expect("open execution watch");
        assert_eq!(watch_response.status(), StatusCode::OK);
        let mut watch_events = watch_response.bytes_stream();
        let initial_watch = TimeTimeout(Duration::from_secs(2), watch_events.next())
            .await
            .expect("initial watch event arrives");
        assert!(
            initial_watch.is_some(),
            "watch stream closed before shutdown"
        );

        let shutdown_started = TimeInstant::now();
        let shutdown_result = TimeTimeout(Duration::from_secs(6), started.stop())
            .await
            .expect("Host stop stays within its five-second contract");
        assert!(shutdown_started.elapsed() < Duration::from_secs(6));
        assert!(
            shutdown_result.is_ok()
                || matches!(
                    shutdown_result,
                    Err(HostServerError::ServerTask { .. }) | Err(HostServerError::Shutdown(_))
                ),
            "shutdown must succeed or report its bounded drain outcome: {shutdown_result:?}"
        );
        let worker_closed = TimeTimeout(Duration::from_secs(1), worker_events.message())
            .await
            .expect("worker stream closes after broker shutdown");
        assert!(
            !matches!(worker_closed, Ok(Some(_))),
            "worker stream remained open after Host shutdown"
        );
        let watch_closed = TimeTimeout(Duration::from_secs(1), async {
            while let Some(event) = watch_events.next().await {
                if event.is_err() {
                    return true;
                }
            }
            true
        })
        .await
        .expect("watch stream closes after Host shutdown");
        assert!(watch_closed);
        drop(worker_tx);
    }

    #[tokio::test]
    async fn non_loopback_admin_listener_requires_explicit_host_enablement() {
        let runtime = runtime::FlektorRuntime::in_memory().expect("runtime");
        let admin = HostAdminServerOptions {
            grpc_bind: "0.0.0.0:0".parse().expect("admin bind"),
            credential_token: "a".repeat(64),
            verifier: Arc::new(HostAdminVerifier),
            authorizer: Arc::new(AllowAdmin),
            audit: None,
        };
        let host = HostServer::new(runtime, "e".repeat(64))
            .expect("host")
            .with_admin_server(admin);

        let result = host.start().await;

        assert!(matches!(
            result,
            Err(HostServerError::NonLoopbackWithoutAuthenticator)
        ));
    }

    #[tokio::test]
    async fn host_admin_service_is_opt_in_and_uses_its_dedicated_audience() {
        // Arrange
        let runtime = runtime::FlektorRuntime::in_memory().expect("runtime");
        let host = HostServer::new(runtime, "e".repeat(64)).expect("host");
        assert!(host.admin.is_none());
        let host = host.with_admin_server(HostAdminServerOptions {
            grpc_bind: "127.0.0.1:0".parse().expect("admin bind"),
            credential_token: "admin-token".into(),
            verifier: Arc::new(HostAdminVerifier),
            authorizer: Arc::new(AllowAdmin),
            audit: None,
        });
        let options = host.admin.as_ref().expect("admin configuration");
        let accepted_tokens = Arc::new(
            AcceptedTokens::new(options.credential_token.clone()).expect("accepted tokens"),
        );
        let service = HostAdminGrpcService::new(
            host.control.admin_commands(
                Arc::clone(&options.authorizer),
                options.audit.clone(),
                Arc::clone(&accepted_tokens),
            ),
            Arc::clone(&options.verifier),
        )
        .with_accepted_tokens(accepted_tokens);
        let mut request = Request::new(flektor_admin_v1::GetAdminStatusRequest {
            scope: Some(flektor_admin_v1::HostAdminScope {
                selector: Some(flektor_admin_v1::host_admin_scope::Selector::Host(
                    flektor_admin_v1::HostScope {},
                )),
            }),
        });
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from("Bearer admin-token").expect("bearer metadata"),
        );

        // Act
        let status = service
            .get_admin_status(request)
            .await
            .expect("authorized admin status")
            .into_inner();

        // Assert
        assert_eq!(status.admission_revision, 0);
        assert!(!status.admission_paused);
    }

    #[tokio::test]
    async fn health_over_grpc_and_connect_json_share_redacted_readiness() {
        // Arrange
        let token = "t".repeat(64);
        let host = HostBuilder::in_memory()
            .resource(Arc::new(UnavailableHostResource))
            .build()
            .expect("host with unavailable resource");
        let runtime = FlektorRuntime::from_host(host).expect("runtime");
        let started = HostServer::new(runtime, token.clone())
            .expect("host server")
            .start()
            .await
            .expect("start server");
        let http = client::test_http_client();

        // Act
        let connect_health = http
            .post(format!(
                "{}/flektor.engine.v1.EngineService/Health",
                started.connect_endpoint()
            ))
            .bearer_auth(&token)
            .header("content-type", "application/connect+json")
            .json(&serde_json::json!({}))
            .send()
            .await
            .expect("Connect JSON health");
        let connect_status = connect_health.status();
        let connect_body: serde_json::Value = connect_health
            .json()
            .await
            .expect("Connect JSON health body");
        let channel = TransportChannel::from_shared(started.grpc_endpoint().to_owned())
            .expect("gRPC endpoint")
            .connect()
            .await
            .expect("gRPC channel");
        let mut grpc = EngineServiceClient::new(channel);
        let mut request = Request::new(HealthRequest {});
        request.metadata_mut().insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).expect("bearer metadata"),
        );
        let grpc_health = grpc
            .health(request)
            .await
            .expect("gRPC health")
            .into_inner();
        let readiness = http
            .get(format!("{}/readyz", started.connect_endpoint()))
            .send()
            .await
            .expect("unauthenticated readiness probe");
        let readiness_status = readiness.status();
        let readiness_body: serde_json::Value =
            readiness.json().await.expect("readiness probe body");

        started.stop().await.expect("stop server");

        // Assert
        assert_eq!(connect_status, StatusCode::OK);
        assert_eq!(connect_body["status"], grpc_health.status);
        assert_eq!(connect_body["status"], "not_ready");
        assert!(connect_body["message"].as_str().is_some_and(|message| {
            message.contains("resource_unhealthy")
                && !message.contains("private-resource-sentinel")
                && !message.contains(&token)
        }));
        assert_eq!(readiness_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            readiness_body,
            serde_json::json!({
                "status": "not_ready",
                "reasons": ["resource_unhealthy"]
            })
        );
        assert!(
            !readiness_body
                .to_string()
                .contains("private-resource-sentinel")
        );
        assert_eq!(grpc_health.message, "resource_unhealthy");
    }

    #[test]
    fn probe_endpoints_default_on_for_loopback_and_off_for_non_loopback() {
        // Arrange
        let loopback = HostServerOptions::default();
        let non_loopback = HostServerOptions {
            grpc_bind: "0.0.0.0:0".parse().expect("gRPC address"),
            http_bind: "0.0.0.0:0".parse().expect("HTTP address"),
            allow_non_loopback: true,
            ..HostServerOptions::default()
        };
        let explicit_non_loopback = HostServerOptions {
            probe_endpoints: Some(true),
            ..non_loopback
        };

        // Act
        let loopback_enabled = loopback.probe_endpoints_enabled();
        let non_loopback_enabled = non_loopback.probe_endpoints_enabled();
        let explicitly_enabled = explicit_non_loopback.probe_endpoints_enabled();

        // Assert
        assert!(loopback_enabled);
        assert!(!non_loopback_enabled);
        assert!(explicitly_enabled);
    }
}
