use crate::contracts::telemetry::Metrics;
#[cfg(test)]
use crate::core_runtime::internal::DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES;
use crate::core_runtime::internal::{DEFAULT_MAX_CONCURRENT_STREAMS, ServerLimitsConfig};
use crate::domain::runtime::ProtocolVersionRange;
pub use crate::engine_core::internal::EngineCapabilities;
use crate::engine_core::internal::negotiate;
use crate::engine_core::internal::{
    Baggage, CoreError, ENGINE_VERSION, ERROR_CONTRACT_VERSION, ErrorPhase, FlowControl, LimitMode,
    LimitSet, MAX_ACTIVATION_TASK_BYTES, MAX_NEGOTIABLE, MIN_NEGOTIABLE, PrincipalKind,
    ProtocolCapability, ProtocolVersion, RequestIdentityVerifier, VerifiedIdentity,
    WorkerActivationSession,
};
use crate::transport_impl::contract_bundle::{COMPATIBLE_CONTRACT_DIGESTS, CONTRACT_DIGEST};
use async_trait::async_trait;
use chrono::Utc;
use flektor_engine_v1::StreamChunk;
use futures::stream::empty as StreamEmpty;
use futures::stream::select as StreamSelect;
use futures::stream::unfold as StreamUnfold;
use futures::{Stream, StreamExt};
use sha2::Digest;
use std::collections::{BTreeSet, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{fmt, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::OwnedSemaphorePermit as SyncOwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::mpsc::channel as SyncMpscChannel;
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout as TimeTimeout;
use tokio::time::timeout_at as TimeTimeoutAt;
use tonic::{Request, Response, Status, metadata::MetadataMap};
use tracing::info;

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_engine_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.engine.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.engine.v1");
}

pub mod engine {
    pub use crate::transport_impl::engine_service::flektor_engine_v1::{
        Activation, ActivationCompletion, ActivationReceipt, CapabilitiesRequest, ErrorEnvelope,
        FlowControl, HealthRequest, HealthResponse, InvokeBatchRequest, InvokeBatchResponse,
        InvokeRequest, InvokeResponse, NegotiateRequest, NegotiateResponse,
        SemanticDecisionDescriptor, StreamAck, StreamCancel, StreamChunk, StreamCommand,
        StreamCompleted, StreamCredit, StreamEvent, StreamInput, StreamItem, StreamOpen,
        StreamOpened, StreamRequest, WireRequest, WireResult, WorkerActivationFrame, WorkerHello,
        engine_service_client, engine_service_server, invoke_response, stream_chunk,
        stream_command, stream_event, wire_result, worker_activation_frame,
    };
    pub use crate::transport_impl::engine_service::{ENGINE_DESCRIPTOR_SET, ENGINE_PROTO_SOURCE};
}

pub const ENGINE_PROTO_SOURCE: &str = include_str!("../../proto/contracts/flektor_engine_v1.proto");
#[cfg(flektor_embedded)]
pub const ENGINE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("OUT_DIR"),
    "/flektor_engine_v1_descriptor.bin"
));
#[cfg(not(flektor_embedded))]
pub const ENGINE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("OUT_DIR"),
    "/flektor_engine_v1_descriptor.bin"
));

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_control_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.control.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.control.v1");
}

#[cfg(feature = "code")]
pub mod flektor {
    pub mod control {
        pub mod v1 {
            pub use crate::transport_impl::flektor_control_v1::*;
        }
    }

    pub mod code {
        #[allow(
            clippy::absolute_paths,
            reason = "Prost and Tonic generate fully qualified paths in this module."
        )]
        pub mod v1 {
            #[cfg(flektor_embedded)]
            include!(concat!(env!("OUT_DIR"), "/flektor.code.v1.rs"));
            #[cfg(not(flektor_embedded))]
            tonic::include_proto!("flektor.code.v1");
        }
    }
}

#[cfg(feature = "code")]
#[doc(hidden)]
pub use flektor::code::v1 as flektor_code_v1;

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_runtime_control_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.workflow.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.workflow.v1");
}

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_execution_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.execution.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.execution.v1");
}

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_admin_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.admin.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.admin.v1");
}

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_workflow_api_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.api.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.api.v1");
}

#[doc(hidden)]
#[allow(
    clippy::absolute_paths,
    reason = "Prost and Tonic generate fully qualified paths in this module."
)]
pub mod flektor_port_bridge_v1 {
    #[cfg(flektor_embedded)]
    include!(concat!(env!("OUT_DIR"), "/flektor.port_bridge.v1.rs"));
    #[cfg(not(flektor_embedded))]
    tonic::include_proto!("flektor.port_bridge.v1");
}

pub const EXECUTION_PROTOCOL: &str = "flektor.execution.v1";
pub const EXECUTION_OPERATIONS: [&str; 5] =
    ["Load", "CommandResult", "Append", "Dispatch", "Negotiate"];
const MAX_CONCURRENT_WORKER_HANDSHAKES: usize = 128;
const WORKER_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

pub mod admin;
pub mod control;
pub mod execution_client;
pub mod port_bridge;
pub mod runtime_control_placement;
pub mod workflow_api;

mod credential_renewal;
mod engine_worker;
mod worker_client;

#[doc(hidden)]
pub mod internal {
    use super::engine_worker;

    pub use engine_worker::BrokerSelectionFixture;
}

use credential_renewal::{CREDENTIAL_RENEWAL_CAPABILITY, CredentialRenewalNotices};
use engine_worker::BrokerCommand;
pub use engine_worker::{
    DirectWorkerAdmission, EngineDuplexCommands, EngineDuplexEvents, EngineStream,
    EngineStreamChunk, GraphNodeActivationBroker, PlacementWorkerAdmission,
    WorkerActivationAdmission, WorkerActivationBinding, WorkerActivationBroker,
    WorkerActivationCommand, WorkerActivationCommands, WorkerActivationEvent,
    WorkerActivationEvents, WorkerActivationStream, WorkerActivationStreamRequest,
    WorkerStreamError, WorkerStreamErrorKind,
};
use flektor_engine_v1::worker_activation_frame::Payload as WorkerFramePayload;
pub use worker_client::{
    WorkerActivationClient, WorkerClientError, WorkerClientEvent, WorkerNegotiationReason,
    WorkerNegotiationRejection,
};

pub mod runtime {
    pub use crate::transport_impl::engine_service::flektor_runtime_control_v1::{
        JsonReply, JsonRequest, runtime_control_service_client, runtime_control_service_server,
    };
    pub use crate::transport_impl::engine_service::runtime_control_placement::{
        RemotePlacementPort, RuntimeControlGrpcClient, RuntimeControlPlacementConfig,
    };
}

pub use crate::contracts::ports::{
    AcceptedTokens, AcceptedTokensError, AcceptedTokensStatus, MAX_ACCEPTED_TOKEN_OVERLAP,
};
pub use admin::{
    HOST_ADMIN_AUDIENCE, HostAdminGrpcService, MAX_HOST_ADMIN_COMMANDS_PER_SECOND,
    MAX_HOST_ADMIN_CREDENTIAL_LIFETIME, MAX_HOST_ADMIN_REQUEST_BYTES, serve_host_admin,
};
pub use execution_client::{ExecutionClient, ExecutionClientError, RemoteExecutionDispatcher};
pub mod types {
    pub use crate::engine_core::internal::{
        AssetResolverPort, ChildLink, CoordinationMessage, DEFAULT_BUDGET_RESERVE_MS,
        DecisionBudgetConfig, DurableExecution, ExecutionCommandPort, ExecutionContextExt,
        ExternalResolution, InvocationPort, JsonMap, LimitPort, PlacementPort, ProfileResolution,
        ResolvedAsset, ResolvedSchema, ResolvedSecret, RuntimeProfilePort, SCHEMA_MAX_ID_BYTES,
        SchemaRef, SchemaResolverPort, StateStorePort, VQueuePort, VersionRange, core_package,
        metrics, task_rules,
    };
}

#[cfg(test)]
const MAX_STREAM_CHUNK_BYTES: usize = DEFAULT_SERVER_MAX_STREAM_CHUNK_BYTES as usize;

pub const INVOCATION_OPERATIONS: [&str; 4] = ["Send", "Attach", "Output", "Lookup"];

pub const STATE_HYDRATION_OPERATIONS: [&str; 2] = ["LoadState", "FetchState"];

#[derive(Clone, Default)]
pub struct EngineTraceContext {
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
    pub baggage: Option<String>,
    pub random_seed: Option<u64>,
    pub idempotency_key: Option<String>,
    pub request_fingerprint: Option<String>,
    pub principal_subject: Option<String>,
    pub principal_kind: Option<String>,
    pub principal_on_behalf_of: Option<String>,
    pub identity_token: Option<String>,
    pub invocation_target: Option<String>,
}

impl fmt::Debug for EngineTraceContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EngineTraceContext")
            .field("traceparent", &self.traceparent)
            .field("tracestate", &self.tracestate)
            .field("baggage", &self.baggage)
            .field("random_seed", &self.random_seed)
            .field("idempotency_key", &self.idempotency_key)
            .field("request_fingerprint", &self.request_fingerprint)
            .field("principal_subject", &self.principal_subject)
            .field("principal_kind", &self.principal_kind)
            .field("principal_on_behalf_of", &self.principal_on_behalf_of)
            .field(
                "identity_token",
                &self.identity_token.as_ref().map(|_| "<redacted>"),
            )
            .field("invocation_target", &self.invocation_target)
            .finish()
    }
}

#[derive(Clone, Default)]
pub struct UnverifiedIdentity {
    pub subject: Option<String>,
    pub kind: Option<String>,
    pub on_behalf_of: Option<String>,
    pub token: Option<String>,
}

impl fmt::Debug for UnverifiedIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UnverifiedIdentity")
            .field("subject", &self.subject)
            .field("kind", &self.kind)
            .field("on_behalf_of", &self.on_behalf_of)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

impl EngineTraceContext {
    pub fn unverified_identity(&self) -> UnverifiedIdentity {
        UnverifiedIdentity {
            subject: self.principal_subject.clone(),
            kind: self.principal_kind.clone(),
            on_behalf_of: self.principal_on_behalf_of.clone(),
            token: self.identity_token.clone(),
        }
    }

    fn with_verified_identity(mut self, identity: &VerifiedIdentity) -> Self {
        self.principal_subject = Some(identity.principal.subject.clone());
        self.principal_kind = Some(
            match identity.principal.kind {
                PrincipalKind::User => "user",
                PrincipalKind::Service => "service",
                PrincipalKind::System => "system",
                PrincipalKind::Delegated => "delegated",
            }
            .into(),
        );
        self.principal_on_behalf_of
            .clone_from(&identity.principal.on_behalf_of);
        self.identity_token = None;
        self
    }

    fn without_identity(mut self) -> Self {
        self.principal_subject = None;
        self.principal_kind = None;
        self.principal_on_behalf_of = None;
        self.identity_token = None;
        self
    }

    fn has_values(&self) -> bool {
        self.traceparent.is_some()
            || self.tracestate.is_some()
            || self.baggage.is_some()
            || self.random_seed.is_some()
            || self.idempotency_key.is_some()
            || self.request_fingerprint.is_some()
            || self.principal_subject.is_some()
            || self.principal_kind.is_some()
            || self.principal_on_behalf_of.is_some()
            || self.identity_token.is_some()
            || self.invocation_target.is_some()
    }
}

#[derive(Clone, Debug)]
pub struct RequestMetadata {
    pub operation: String,
    pub identity: UnverifiedIdentity,
}

#[async_trait]
pub trait EngineAuthenticator: Send + Sync {
    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String>;

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        None
    }
}

pub struct IdentityAuthenticator {
    verifier: Arc<dyn RequestIdentityVerifier>,
    audience: String,
    accepted_tokens: Option<Arc<AcceptedTokens>>,
}

impl IdentityAuthenticator {
    pub fn new(verifier: Arc<dyn RequestIdentityVerifier>, audience: impl Into<String>) -> Self {
        Self {
            verifier,
            audience: audience.into(),
            accepted_tokens: None,
        }
    }

    pub fn with_accepted_tokens(mut self, accepted_tokens: Arc<AcceptedTokens>) -> Self {
        self.accepted_tokens = Some(accepted_tokens);
        self
    }
}

#[async_trait]
impl EngineAuthenticator for IdentityAuthenticator {
    async fn authenticate(&self, request: &RequestMetadata) -> Result<VerifiedIdentity, String> {
        let token = request
            .identity
            .token
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "engine authentication failed".to_string())?;
        self.verifier
            .verify(token, &self.audience, Utc::now())
            .await
            .map_err(|_| "engine authentication failed".to_string())
    }

    fn accepted_token_window(&self) -> Option<Arc<AcceptedTokens>> {
        self.accepted_tokens.as_ref().map(Arc::clone)
    }
}

impl EngineTraceContext {
    pub fn baggage_values(&self) -> (Baggage, Vec<String>) {
        self.baggage
            .as_deref()
            .map(Baggage::from_header)
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct EngineWireRequest {
    pub request_id: String,
    pub operation: String,
    pub request: Vec<u8>,
    pub deadline_ms: Option<u64>,
    pub trace_context: Option<EngineTraceContext>,
}

#[derive(Debug, Clone)]
pub struct EngineWireResult {
    pub request_id: String,
    pub response: Option<Vec<u8>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct EngineStreamRequest {
    pub stream_id: Option<String>,
    pub operation: String,
    pub request: Vec<u8>,
    pub deadline_ms: Option<u64>,
    pub trace_context: Option<EngineTraceContext>,
}

#[derive(Debug, Clone)]
pub struct EngineDuplexStreamRequest {
    pub stream_id: Option<String>,
    pub operation: String,
    pub request: Vec<u8>,
    pub after_cursor: u64,
    pub initial_credit: u32,
    pub durable: bool,
    pub deadline_ms: Option<u64>,
    pub trace_context: Option<EngineTraceContext>,
}

#[derive(Debug, Clone)]
pub enum EngineStreamCommand {
    Input {
        payload: Vec<u8>,
        content_type: String,
    },
    Credit(u32),
    Ack(u64),
    CloseSend,
    Cancel(String),
}

#[derive(Debug, Clone)]
pub enum EngineStreamEvent {
    Opened { stream_id: String, cursor: u64 },
    Item(EngineStreamChunk),
    Completed { cursor: u64 },
    Error(String),
}

#[derive(Debug, Clone)]
pub struct EngineHealth {
    pub status: String,
    pub version: String,
    pub message: Option<String>,
}

#[async_trait]
pub trait EngineDispatcher: Send + Sync + 'static {
    async fn invoke(&self, operation: &str, request: &[u8]) -> Result<Vec<u8>, String>;

    async fn invoke_with_context(
        &self,
        operation: &str,
        request: &[u8],
        _trace_context: Option<EngineTraceContext>,
    ) -> Result<Vec<u8>, String> {
        self.invoke(operation, request).await
    }

    async fn invoke_batch(&self, requests: Vec<EngineWireRequest>) -> Vec<EngineWireResult> {
        let mut results = Vec::with_capacity(requests.len());
        for request in requests {
            let result = invoke_with_deadline(
                self,
                &request.operation,
                &request.request,
                request.deadline_ms,
                request.trace_context,
            )
            .await;
            results.push(match result {
                Ok(response) => EngineWireResult {
                    request_id: request.request_id,
                    response: Some(response),
                    error: None,
                },
                Err(error) => EngineWireResult {
                    request_id: request.request_id,
                    response: None,
                    error: Some(error),
                },
            });
        }
        results
    }

    async fn stream(&self, _request: EngineStreamRequest) -> Result<EngineStream, String> {
        Err("streaming is not supported by this engine dispatcher".into())
    }

    async fn duplex_stream(
        &self,
        _request: EngineDuplexStreamRequest,
        _commands: EngineDuplexCommands,
    ) -> Result<EngineDuplexEvents, String> {
        Err("duplex streaming is not supported by this engine dispatcher".into())
    }

    async fn activation_stream(
        &self,
        _request: WorkerActivationStreamRequest,
    ) -> Result<WorkerActivationStream, String> {
        Err("worker activation streaming is not supported by this engine dispatcher".into())
    }

    async fn activation_stream_with_commands(
        &self,
        request: WorkerActivationStreamRequest,
        _commands: WorkerActivationCommands,
    ) -> Result<WorkerActivationEvents, String> {
        let stream = self.activation_stream(request).await?;
        Ok(Box::pin(
            stream.map(|item| item.map(WorkerActivationEvent::Activation)),
        ))
    }

    async fn capabilities(&self) -> EngineCapabilities;

    async fn protocol_capabilities(&self) -> BTreeSet<ProtocolCapability> {
        BTreeSet::from([
            ProtocolCapability::DeterministicFeatureDecisionsV1,
            ProtocolCapability::ExecutionTraceV1,
        ])
    }

    fn protocol_range(&self) -> ProtocolVersionRange {
        ProtocolVersionRange::new(MIN_NEGOTIABLE, MAX_NEGOTIABLE)
    }

    async fn health(&self) -> EngineHealth {
        let capabilities = self.capabilities().await;
        EngineHealth {
            status: "healthy".into(),
            version: capabilities.version,
            message: None,
        }
    }
}

pub struct EngineGrpcService {
    dispatcher: Arc<dyn EngineDispatcher>,
    stream_limiter: Arc<Semaphore>,
    worker_handshake_limiter: Arc<Semaphore>,
    authenticator: Option<Arc<dyn EngineAuthenticator>>,
    worker_admission: Option<Arc<dyn WorkerActivationAdmission>>,
    worker_broker: Arc<WorkerActivationBroker>,
    limits: LimitSet,
    contract_digest: Option<String>,
    server: ServerLimitsConfig,
}

impl EngineGrpcService {
    pub fn new(dispatcher: Arc<dyn EngineDispatcher>) -> Self {
        Self {
            dispatcher,
            stream_limiter: Arc::new(Semaphore::new(
                usize::try_from(DEFAULT_MAX_CONCURRENT_STREAMS).unwrap_or(usize::MAX),
            )),
            worker_handshake_limiter: Arc::new(Semaphore::new(MAX_CONCURRENT_WORKER_HANDSHAKES)),
            authenticator: None,
            worker_admission: None,
            worker_broker: Arc::new(WorkerActivationBroker::new()),
            limits: LimitSet::default().with_mode(LimitMode::Enforce),
            contract_digest: None,
            server: ServerLimitsConfig::default(),
        }
    }

    pub fn with_authenticator(
        dispatcher: Arc<dyn EngineDispatcher>,
        authenticator: Arc<dyn EngineAuthenticator>,
    ) -> Self {
        Self {
            dispatcher,
            stream_limiter: Arc::new(Semaphore::new(
                usize::try_from(DEFAULT_MAX_CONCURRENT_STREAMS).unwrap_or(usize::MAX),
            )),
            worker_handshake_limiter: Arc::new(Semaphore::new(MAX_CONCURRENT_WORKER_HANDSHAKES)),
            authenticator: Some(authenticator),
            worker_admission: None,
            worker_broker: Arc::new(WorkerActivationBroker::new()),
            limits: LimitSet::default().with_mode(LimitMode::Enforce),
            contract_digest: None,
            server: ServerLimitsConfig::default(),
        }
    }

    pub fn with_server_limits(mut self, server: ServerLimitsConfig) -> Self {
        self.server = server;
        self.stream_limiter = Arc::new(Semaphore::new(
            usize::try_from(server.max_concurrent_streams).unwrap_or(usize::MAX),
        ));
        self
    }

    pub fn with_limits(mut self, limits: LimitSet) -> Result<Self, String> {
        self.limits = limits
            .normalize()
            .map_err(|_error| format!("protocol limits: {error}", error = "<redacted>"))?;
        Ok(self)
    }

    pub fn with_authenticator_and_limits(
        dispatcher: Arc<dyn EngineDispatcher>,
        authenticator: Arc<dyn EngineAuthenticator>,
        limits: LimitSet,
    ) -> Self {
        Self {
            dispatcher,
            stream_limiter: Arc::new(Semaphore::new(
                usize::try_from(DEFAULT_MAX_CONCURRENT_STREAMS).unwrap_or(usize::MAX),
            )),
            worker_handshake_limiter: Arc::new(Semaphore::new(MAX_CONCURRENT_WORKER_HANDSHAKES)),
            authenticator: Some(authenticator),
            worker_admission: None,
            worker_broker: Arc::new(WorkerActivationBroker::new()),
            limits: limits
                .normalize()
                .unwrap_or_else(|_| LimitSet::default().with_mode(LimitMode::Enforce)),
            contract_digest: None,
            server: ServerLimitsConfig::default(),
        }
    }

    pub fn with_worker_admission(mut self, admission: Arc<dyn WorkerActivationAdmission>) -> Self {
        self.worker_admission = Some(admission);
        self
    }

    pub fn with_worker_broker(mut self, broker: Arc<WorkerActivationBroker>) -> Self {
        self.worker_broker = broker;
        self
    }

    pub fn with_contract_digest(
        mut self,
        contract_digest: impl Into<String>,
    ) -> Result<Self, String> {
        let contract_digest = contract_digest.into();
        let valid = contract_digest
            .strip_prefix("sha256:")
            .is_some_and(|value| {
                value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            });
        if !valid {
            return Err(
                "contract digest must be sha256:<64 lowercase-or-uppercase hex characters>".into(),
            );
        }
        self.contract_digest = Some(contract_digest.to_ascii_lowercase());
        Ok(self)
    }

    async fn authenticate_context(
        &self,
        operation: &str,
        context: Option<EngineTraceContext>,
    ) -> Result<Option<EngineTraceContext>, Status> {
        let context = context.unwrap_or_default();
        validate_unverified_identity_kind(&context)?;
        let Some(authenticator) = &self.authenticator else {
            // Principal fields in the protobuf are caller claims. Without verification, strip
            // them before dispatch so an unauthenticated loopback request cannot impersonate an
            // identity that downstream authorization treats as trusted.
            let context = context.without_identity();
            return Ok(context.has_values().then_some(context));
        };
        let unverified_identity = context.unverified_identity();
        if authenticator.accepted_token_window().is_some_and(|tokens| {
            !unverified_identity
                .token
                .as_deref()
                .is_some_and(|token| tokens.accepts(token, Utc::now()))
        }) {
            return Err(Status::unauthenticated("engine authentication failed"));
        }
        let identity = authenticator
            .authenticate(&RequestMetadata {
                operation: operation.into(),
                identity: unverified_identity,
            })
            .await
            .map_err(|_| Status::unauthenticated("engine authentication failed"))?;
        Ok(Some(context.with_verified_identity(&identity)))
    }
}

mod server;
pub use server::*;

async fn receive_worker_activation_hello(
    service: &EngineGrpcService,
    metadata: &MetadataMap,
    inbound: &mut (impl Stream<Item = Result<flektor_engine_v1::WorkerActivationFrame, Status>> + Unpin),
) -> Result<
    (
        flektor_engine_v1::WorkerActivationFrame,
        Option<EngineTraceContext>,
        Option<String>,
        SyncOwnedSemaphorePermit,
    ),
    Status,
> {
    receive_worker_activation_hello_with_timeout(
        service,
        metadata,
        inbound,
        WORKER_HANDSHAKE_TIMEOUT,
    )
    .await
}

async fn receive_worker_activation_hello_with_timeout(
    service: &EngineGrpcService,
    metadata: &MetadataMap,
    inbound: &mut (impl Stream<Item = Result<flektor_engine_v1::WorkerActivationFrame, Status>> + Unpin),
    timeout: Duration,
) -> Result<
    (
        flektor_engine_v1::WorkerActivationFrame,
        Option<EngineTraceContext>,
        Option<String>,
        SyncOwnedSemaphorePermit,
    ),
    Status,
> {
    let permit = Arc::clone(&service.worker_handshake_limiter)
        .try_acquire_owned()
        .map_err(|_| Status::resource_exhausted("worker handshake concurrency limit reached"))?;
    let metadata_trace = metadata_trace_context(metadata);
    let presented_token = metadata_trace.identity_token.clone();
    let deadline = TimeInstant::now() + timeout;
    let trace_context = TimeTimeoutAt(
        deadline,
        service.authenticate_context("WorkerActivation", Some(metadata_trace)),
    )
    .await
    .map_err(|_| Status::deadline_exceeded("worker activation authentication timed out"))??;
    let first = TimeTimeoutAt(deadline, inbound.next())
        .await
        .map_err(|_| Status::deadline_exceeded("worker activation hello timed out"))?
        .ok_or_else(|| Status::invalid_argument("worker activation stream requires hello"))??;
    Ok((first, trace_context, presented_token, permit))
}

#[tonic::async_trait]
impl flektor_engine_v1::engine_service_server::EngineService for EngineGrpcService {
    type StreamStream = Pin<Box<dyn Stream<Item = Result<StreamChunk, Status>> + Send>>;
    type DuplexStreamStream =
        Pin<Box<dyn Stream<Item = Result<flektor_engine_v1::StreamEvent, Status>> + Send>>;
    type WorkerActivationStream = Pin<
        Box<dyn Stream<Item = Result<flektor_engine_v1::WorkerActivationFrame, Status>> + Send>,
    >;

    async fn invoke(
        &self,
        request: Request<flektor_engine_v1::InvokeRequest>,
    ) -> Result<Response<flektor_engine_v1::InvokeResponse>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        let request = request.into_inner();
        self.validate_request_size(&request.request)?;
        let operation = request.operation.clone();
        let trace_context = trace_context_with_identity(TraceContextInput {
            traceparent: request.traceparent,
            tracestate: request.tracestate,
            baggage: request.baggage,
            random_seed: request.random_seed,
            idempotency_key: empty_to_none(request.idempotency_key),
            request_fingerprint: empty_to_none(request.request_fingerprint),
            principal_subject: empty_to_none(request.principal_subject),
            principal_kind: empty_to_none(request.principal_kind),
            principal_on_behalf_of: empty_to_none(request.principal_on_behalf_of),
            identity_token: None,
            invocation_target: empty_to_none(request.invocation_target),
            metadata: &metadata_trace,
        });
        let trace_context = self.authenticate_context(&operation, trace_context).await?;
        let response = invoke_with_deadline(
            self.dispatcher.as_ref(),
            &operation,
            &request.request,
            nonzero(request.deadline_ms),
            trace_context,
        )
        .await;
        Ok(Response::new(flektor_engine_v1::InvokeResponse {
            outcome: Some(match response {
                Ok(response) => flektor_engine_v1::invoke_response::Outcome::Response(response),
                Err(error) => flektor_engine_v1::invoke_response::Outcome::Error(Box::new(
                    semantic_error_envelope(error, ErrorPhase::Dispatch),
                )),
            }),
        }))
    }

    async fn invoke_batch(
        &self,
        request: Request<flektor_engine_v1::InvokeBatchRequest>,
    ) -> Result<Response<flektor_engine_v1::InvokeBatchResponse>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        let request = request.into_inner();
        let max_batch = usize::try_from(self.server.max_batch_requests).unwrap_or(usize::MAX);
        if request.requests.len() > max_batch {
            return Err(Status::invalid_argument(format!(
                "invokeBatch accepts at most {max_batch} requests"
            )));
        }
        let mut ids = HashSet::with_capacity(request.requests.len());
        let mut requests = request
            .requests
            .into_iter()
            .map(|item| {
                self.validate_request_size(&item.request)?;
                if item.request_id.is_empty() || !ids.insert(item.request_id.clone()) {
                    return Err(Status::invalid_argument(
                        "invokeBatch request IDs must be unique and non-empty",
                    ));
                }
                Ok(EngineWireRequest {
                    request_id: item.request_id,
                    operation: item.operation,
                    request: item.request,
                    deadline_ms: nonzero(item.deadline_ms),
                    trace_context: trace_context_with_identity(TraceContextInput {
                        traceparent: item.traceparent,
                        tracestate: item.tracestate,
                        baggage: item.baggage,
                        random_seed: item.random_seed,
                        idempotency_key: empty_to_none(item.idempotency_key),
                        request_fingerprint: empty_to_none(item.request_fingerprint),
                        principal_subject: empty_to_none(item.principal_subject),
                        principal_kind: empty_to_none(item.principal_kind),
                        principal_on_behalf_of: empty_to_none(item.principal_on_behalf_of),
                        identity_token: None,
                        invocation_target: empty_to_none(item.invocation_target),
                        metadata: &metadata_trace,
                    }),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let batch_bytes = requests
            .iter()
            .map(|item| item.request.len())
            .try_fold(0usize, usize::checked_add)
            .ok_or_else(|| Status::invalid_argument("invokeBatch request bytes overflow"))?;
        if batch_bytes > self.limits.transport_bytes {
            return Err(Status::invalid_argument(format!(
                "invokeBatch exceeds the {} byte aggregate limit",
                self.limits.transport_bytes
            )));
        }
        for item in &mut requests {
            item.trace_context = self
                .authenticate_context(&item.operation, item.trace_context.take())
                .await?;
        }
        let results = self.dispatcher.invoke_batch(requests).await;
        Ok(Response::new(flektor_engine_v1::InvokeBatchResponse {
            results: results
                .into_iter()
                .map(|item| flektor_engine_v1::WireResult {
                    request_id: item.request_id,
                    outcome: Some(match (item.response, item.error) {
                        (Some(response), None) => {
                            flektor_engine_v1::wire_result::Outcome::Response(response)
                        }
                        (None, Some(error)) => flektor_engine_v1::wire_result::Outcome::Error(
                            Box::new(semantic_error_envelope(error, ErrorPhase::Dispatch)),
                        ),
                        _ => flektor_engine_v1::wire_result::Outcome::Error(Box::new(
                            semantic_error_envelope(
                                "dispatcher returned an invalid batch result".into(),
                                ErrorPhase::Dispatch,
                            ),
                        )),
                    }),
                })
                .collect(),
        }))
    }

    async fn stream(
        &self,
        request: Request<flektor_engine_v1::StreamRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        let request = request.into_inner();
        self.validate_request_size(&request.request)?;
        let operation = request.operation.clone();
        let deadline_ms = nonzero(request.deadline_ms);
        let permit = self
            .stream_limiter
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("engine stream concurrency limit reached"))?;
        let trace_context = trace_context_with_identity(TraceContextInput {
            traceparent: request.traceparent,
            tracestate: request.tracestate,
            baggage: request.baggage,
            random_seed: request.random_seed,
            idempotency_key: empty_to_none(request.idempotency_key),
            request_fingerprint: empty_to_none(request.request_fingerprint),
            principal_subject: empty_to_none(request.principal_subject),
            principal_kind: empty_to_none(request.principal_kind),
            principal_on_behalf_of: empty_to_none(request.principal_on_behalf_of),
            identity_token: None,
            invocation_target: empty_to_none(request.invocation_target),
            metadata: &metadata_trace,
        });
        let trace_context = self.authenticate_context(&operation, trace_context).await?;
        let stream_request = EngineStreamRequest {
            stream_id: empty_to_none(request.stream_id),
            operation,
            request: request.request,
            deadline_ms,
            trace_context,
        };
        let stream = match deadline_ms {
            Some(deadline_ms) => TimeTimeout(
                remaining_duration(deadline_ms).map_err(Status::deadline_exceeded)?,
                self.dispatcher.stream(stream_request),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("engine stream deadline exceeded"))?
            .map_err(Status::unimplemented)?,
            None => self
                .dispatcher
                .stream(stream_request)
                .await
                .map_err(Status::unimplemented)?,
        };
        let stream_chunk_limit = usize::try_from(self.server.max_stream_chunk_bytes)
            .unwrap_or(usize::MAX)
            .min(self.limits.transport_bytes);
        let stream = StreamUnfold(
            (
                stream,
                permit,
                None::<u64>,
                false,
                false,
                deadline_ms,
                stream_chunk_limit,
            ),
            |(
                mut stream,
                permit,
                expected_sequence,
                finished,
                errored,
                deadline_ms,
                stream_chunk_limit,
            )| async move {
                if errored {
                    return None;
                }
                if finished {
                    return None;
                }
                let item = match next_stream_item(&mut stream, deadline_ms).await {
                    Ok(item) => item,
                    Err(error) => {
                        return Some((
                            Err(error),
                            (
                                stream,
                                permit,
                                expected_sequence,
                                finished,
                                true,
                                deadline_ms,
                                stream_chunk_limit,
                            ),
                        ));
                    }
                };
                let Some(item) = item else {
                    if finished {
                        return None;
                    }
                    return Some((
                        Err(Status::internal("engine stream ended before final chunk")),
                        (
                            stream,
                            permit,
                            expected_sequence,
                            finished,
                            true,
                            deadline_ms,
                            stream_chunk_limit,
                        ),
                    ));
                };
                let (next, next_sequence, next_finished) = match item {
                    Ok(chunk) => match validate_stream_chunk_with_limit(
                        chunk,
                        expected_sequence,
                        stream_chunk_limit,
                    ) {
                        Ok((chunk, next_sequence)) => {
                            let finished = chunk.r#final;
                            (Ok(chunk), Some(next_sequence), finished)
                        }
                        Err(error) => (Err(error), expected_sequence, finished),
                    },
                    Err(error) => {
                        let sequence = expected_sequence.unwrap_or(0);
                        (
                            Ok(semantic_stream_error(sequence, error)),
                            Some(sequence + 1),
                            true,
                        )
                    }
                };
                let next_is_err = next.is_err();
                Some((
                    next,
                    (
                        stream,
                        permit,
                        next_sequence,
                        next_finished,
                        next_is_err,
                        deadline_ms,
                        stream_chunk_limit,
                    ),
                ))
            },
        );
        Ok(Response::new(Box::pin(stream)))
    }

    async fn duplex_stream(
        &self,
        request: Request<tonic::Streaming<flektor_engine_v1::StreamCommand>>,
    ) -> Result<Response<Self::DuplexStreamStream>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        let mut inbound = request.into_inner();
        let first = inbound
            .next()
            .await
            .ok_or_else(|| Status::invalid_argument("duplex stream requires an open command"))??;
        let Some(flektor_engine_v1::stream_command::Command::Open(open)) = first.command else {
            return Err(Status::invalid_argument(
                "first duplex stream command must be open",
            ));
        };
        let Some(stream_request) = open.request else {
            return Err(Status::invalid_argument("stream open request is required"));
        };
        self.validate_request_size(&stream_request.request)?;
        let operation = stream_request.operation.clone();
        let trace_context = trace_context_with_identity(TraceContextInput {
            traceparent: stream_request.traceparent,
            tracestate: stream_request.tracestate,
            baggage: stream_request.baggage,
            random_seed: stream_request.random_seed,
            idempotency_key: empty_to_none(stream_request.idempotency_key),
            request_fingerprint: empty_to_none(stream_request.request_fingerprint),
            principal_subject: empty_to_none(stream_request.principal_subject),
            principal_kind: empty_to_none(stream_request.principal_kind),
            principal_on_behalf_of: empty_to_none(stream_request.principal_on_behalf_of),
            identity_token: None,
            invocation_target: empty_to_none(stream_request.invocation_target),
            metadata: &metadata_trace,
        });
        let trace_context = self.authenticate_context(&operation, trace_context).await?;
        let duplex_request = EngineDuplexStreamRequest {
            stream_id: empty_to_none(stream_request.stream_id),
            operation,
            request: stream_request.request,
            after_cursor: open.after_cursor,
            initial_credit: open.initial_credit,
            durable: open.durable,
            deadline_ms: nonzero(stream_request.deadline_ms),
            trace_context,
        };
        let command_stream = Box::pin(StreamUnfold(inbound, |mut inbound| async move {
            match inbound.next().await {
                Some(Ok(frame)) => Some((decode_stream_command(frame), inbound)),
                Some(Err(error)) => Some((Err(error.to_string()), inbound)),
                None => None,
            }
        }));
        let events = self
            .dispatcher
            .duplex_stream(duplex_request, command_stream)
            .await
            .map_err(Status::unimplemented)?;
        let output = events.map(|event| event.map(stream_event_to_proto).map_err(Status::internal));
        Ok(Response::new(Box::pin(output)))
    }

    async fn worker_activation(
        &self,
        request: Request<tonic::Streaming<flektor_engine_v1::WorkerActivationFrame>>,
    ) -> Result<Response<Self::WorkerActivationStream>, Status> {
        let admission = self.worker_admission.as_ref().ok_or_else(|| {
            Status::failed_precondition(
                "worker activation admission is not configured; use pull delivery",
            )
        })?;
        let metadata = request.metadata().clone();
        let mut inbound = request.into_inner();
        let (first, trace_context, presented_token, handshake_permit) =
            receive_worker_activation_hello(self, &metadata, &mut inbound).await?;
        let renewal_supported = matches!(&first.payload, Some(WorkerFramePayload::Hello(hello)) if hello.capabilities.iter().any(|value| value == CREDENTIAL_RENEWAL_CAPABILITY));
        let mut hello = worker_hello_from_proto(first)?;
        validate_worker_contract_digest(&hello, self.contract_digest.as_deref())?;
        let renewal = if renewal_supported {
            self.authenticator
                .as_ref()
                .and_then(|authenticator| authenticator.accepted_token_window())
                .zip(presented_token)
                .map(|(tokens, presented)| CredentialRenewalNotices::new(tokens, presented))
        } else {
            None
        };
        let (engine_instance_id, engine_epoch) = self.worker_broker.engine_identity();
        let binding = admission
            .admit_for_engine(&hello, engine_instance_id, engine_epoch)
            .await
            .map_err(Status::internal)?
            .ok_or_else(|| {
                Status::failed_precondition(
                    "worker is not eligible for activation streaming; use pull delivery",
                )
            })?;
        let max_worker_slots = binding.max_worker_slots;
        let reconnecting = u32::try_from(hello.reconnect_manifest.len()).unwrap_or(u32::MAX);
        hello.available_slots = hello
            .available_slots
            .min(max_worker_slots.saturating_sub(reconnecting));
        let worker_admission = Arc::clone(admission);
        let input_hello = hello.clone();
        let mut worker_session = WorkerActivationSession::open(binding.admission.clone())
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        worker_session
            .reconcile(&hello.reconnect_manifest)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        let session = Arc::new(SyncMutex::new(worker_session));
        let broker = Arc::clone(&self.worker_broker);
        let worker_id = hello.worker_id.clone();
        let broker_receiver = broker
            .register_with_deployment_build(
                worker_id.clone(),
                hello.clone(),
                binding.deployment_build.clone(),
                max_worker_slots,
            )
            .await
            .map_err(Status::failed_precondition)?;
        drop(handshake_permit);

        let request = WorkerActivationStreamRequest {
            hello,
            queue: binding.queue,
            selector: binding.selector,
            admission: binding.admission,
            trace_context,
        };
        let (command_tx, command_rx) = SyncMpscChannel(64);
        let input_session = Arc::clone(&session);
        let input_broker = Arc::clone(&broker);
        tokio::spawn(async move {
            let mut input_is_draining = input_hello.draining;
            loop {
                let next_frame = inbound.next().await;
                let Some(frame) = next_frame else { break };
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(error) => {
                        let _ = command_tx
                            .send(Err(WorkerStreamError::transport(error.to_string())))
                            .await;
                        break;
                    }
                };
                let command = match worker_command_from_proto(frame) {
                    Ok(command) => command,
                    Err(error) => {
                        let _ = command_tx
                            .send(Err(WorkerStreamError::decode(error.to_string())))
                            .await;
                        break;
                    }
                };
                let session_result = match &command {
                    WorkerActivationCommand::FlowControl(flow_control) => input_session
                        .lock()
                        .await
                        .update_flow_control(*flow_control),
                    WorkerActivationCommand::Receipt(receipt) => {
                        let accepted = receipt.accepted;
                        input_broker
                            .accept(receipt.clone())
                            .await
                            .map_err(|error| CoreError::Message {
                                message: error.to_string(),
                            })?;
                        if !accepted && !input_session.lock().await.complete(&receipt.activation_id)
                        {
                            return Err(CoreError::InvalidCommand {
                                reason:
                                    "rejected activation does not match an in-flight activation"
                                        .into(),
                            });
                        }
                        Ok(())
                    }
                    WorkerActivationCommand::Completion(completion) => {
                        input_broker
                            .complete(completion.clone())
                            .await
                            .map_err(|error| CoreError::Message {
                                message: error.to_string(),
                            })?;
                        if input_session
                            .lock()
                            .await
                            .complete(&completion.activation_id)
                        {
                            Ok(())
                        } else {
                            Err(CoreError::InvalidCommand {
                                reason: "completion does not match an in-flight activation".into(),
                            })
                        }
                    }
                    WorkerActivationCommand::Heartbeat {
                        worker_id,
                        worker_instance_id,
                        session_id,
                        available_slots,
                        draining,
                        active_leases,
                        active_leases_digest: _,
                    } => {
                        let effective_slots = (*available_slots).min(max_worker_slots);
                        let flow_control =
                            input_session.lock().await.update_flow_control(FlowControl {
                                available_slots: effective_slots,
                            });
                        match flow_control {
                            Ok(()) => {
                                input_broker
                                    .heartbeat(
                                        worker_id,
                                        worker_instance_id,
                                        session_id,
                                        effective_slots,
                                        *draining,
                                        active_leases,
                                    )
                                    .await
                                    .map_err(|error| CoreError::Message {
                                        message: error.to_string(),
                                    })?;
                                worker_admission
                                    .heartbeat(
                                        &input_hello,
                                        effective_slots,
                                        u32::try_from(active_leases.len()).unwrap_or(u32::MAX),
                                        *draining,
                                    )
                                    .await
                                    .map_err(|message| CoreError::Message { message })?;
                                if *draining && !input_is_draining {
                                    Metrics::placement_worker_draining(true);
                                    info!(event = "placement_worker_draining");
                                }
                                input_is_draining = *draining;
                                Ok(())
                            }
                            Err(error) => Err(error),
                        }
                    }
                    WorkerActivationCommand::Goodbye {
                        worker_id,
                        worker_instance_id,
                        session_id,
                        ..
                    } => {
                        let current = input_broker
                            .is_current_session(worker_id, worker_instance_id, session_id)
                            .await;
                        let result = if current {
                            worker_admission
                                .goodbye(&input_hello)
                                .await
                                .map_err(|message| CoreError::Message { message })
                        } else {
                            Ok(())
                        };
                        input_session.lock().await.disconnect();
                        input_broker.unregister(worker_id, session_id).await;
                        result
                    }
                    WorkerActivationCommand::Cancel {
                        activation_id,
                        lease_token,
                        fence,
                        reason,
                    } => {
                        let _ = (activation_id, lease_token, fence, reason);
                        Ok(())
                    }
                };
                if let Err(error) = session_result {
                    let _ = command_tx.send(Err(worker_stream_error(&error))).await;
                    break;
                }
                if command_tx.send(Ok(command)).await.is_err() {
                    break;
                }
            }
            input_session.lock().await.disconnect();
            input_broker
                .unregister(&input_hello.worker_id, &input_hello.session_id)
                .await;
            Ok::<(), CoreError>(())
        });
        let commands = Box::pin(StreamUnfold(command_rx, |mut receiver| async {
            receiver.recv().await.map(|item| (item, receiver))
        }));
        let events = match self
            .dispatcher
            .activation_stream_with_commands(request, commands)
            .await
        {
            Ok(events) => events,
            Err(_) => Box::pin(StreamEmpty()),
        };
        let broker_events = StreamUnfold(broker_receiver, |mut receiver| async {
            receiver.recv().await.map(|item| {
                (
                    Ok(match item {
                        BrokerCommand::Activation(activation) => {
                            WorkerActivationEvent::Activation(activation)
                        }
                        BrokerCommand::Cancel {
                            activation_id,
                            lease_token,
                            fence,
                            reason,
                        } => WorkerActivationEvent::Cancel {
                            activation_id,
                            lease_token,
                            fence,
                            reason,
                        },
                    }),
                    receiver,
                )
            })
        });
        let events = StreamSelect(events, Box::pin(broker_events));
        let output = StreamUnfold(
            (events, session, false),
            |(mut events, session, finished)| async move {
                if finished {
                    return None;
                }
                let event = events.next().await?;
                match event {
                    Ok(WorkerActivationEvent::Activation(activation)) => {
                        let connected = { session.lock().await.is_connected() };
                        if !connected {
                            let frame = worker_event_to_proto(WorkerActivationEvent::Error(
                                "activation session is disconnected".into(),
                            ));
                            return Some((Ok(frame), (events, session, true)));
                        }
                        let admission = { session.lock().await.admit(&activation) };
                        if let Err(error) = admission {
                            let frame = worker_event_to_proto(WorkerActivationEvent::Error(
                                error.to_string(),
                            ));
                            return Some((Ok(frame), (events, session, true)));
                        }
                        let frame =
                            worker_event_to_proto(WorkerActivationEvent::Activation(activation));
                        Some((Ok(frame), (events, session, false)))
                    }
                    Ok(event) => Some((Ok(worker_event_to_proto(event)), (events, session, false))),
                    Err(error) => Some((Err(Status::internal(error)), (events, session, true))),
                }
            },
        );
        let renewal = StreamUnfold(renewal, |state| async move {
            let mut notices = state?;
            let frame = notices.next().await;
            let next = frame.is_ok().then_some(notices);
            Some((frame, next))
        });
        Ok(Response::new(Box::pin(StreamSelect(
            output,
            Box::pin(renewal),
        ))))
    }

    async fn capabilities(
        &self,
        request: Request<flektor_engine_v1::CapabilitiesRequest>,
    ) -> Result<Response<flektor_engine_v1::EngineCapabilities>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        self.authenticate_context("Capabilities", Some(metadata_trace))
            .await?;
        let value = self.dispatcher.capabilities().await;
        Ok(Response::new(value.into()))
    }

    async fn activate_workload(
        &self,
        request: Request<flektor_engine_v1::ActivateWorkloadRequest>,
    ) -> Result<Response<flektor_engine_v1::ActivateWorkloadResponse>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        let request = request.into_inner();
        if request.task.len() > MAX_ACTIVATION_TASK_BYTES {
            return Err(Status::resource_exhausted(
                "activation task exceeds the 8 MiB activation limit",
            ));
        }
        self.validate_request_size(&request.task)?;
        self.authenticate_context("ActivateWorkload", Some(metadata_trace))
            .await?;
        let response = self.worker_broker.activate(request).await?;
        Ok(Response::new(response))
    }

    async fn negotiate(
        &self,
        request: Request<flektor_engine_v1::NegotiateRequest>,
    ) -> Result<Response<flektor_engine_v1::NegotiateResponse>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        self.authenticate_context("Negotiate", Some(metadata_trace))
            .await?;
        let request = request.into_inner();
        if !request.handshake {
            return Err(Status::invalid_argument(
                "Negotiate requires handshake=true for an immutable contract session",
            ));
        }
        let server_contract_digest = self.contract_digest.as_deref().ok_or_else(|| {
            Status::failed_precondition(
                "remote negotiation is disabled until the host is configured with a verified contract bundle",
            )
        })?;
        let compatible_digests = if server_contract_digest.eq_ignore_ascii_case(CONTRACT_DIGEST) {
            COMPATIBLE_CONTRACT_DIGESTS
        } else {
            &[]
        };
        let negotiated_contract_digest = negotiate_contract_digest(
            &request.contract_digest,
            server_contract_digest,
            compatible_digests,
        )
        .ok_or_else(|| {
            contract_digest_mismatch(
                "contract digest mismatch",
                server_contract_digest,
                &request.contract_digest,
            )
        })?;
        validate_product_version(&request.product_version, ENGINE_VERSION)?;
        let server_error_contract_version = ERROR_CONTRACT_VERSION.to_string();
        if request.error_contract_version != server_error_contract_version {
            return Err(error_catalog_mismatch(
                &server_error_contract_version,
                &request.error_contract_version,
            ));
        }
        let client_min = ProtocolVersion::from_u16(request.client_min_version as u16)
            .ok_or_else(|| Status::invalid_argument("unknown client minimum protocol version"))?;
        let client_max = ProtocolVersion::from_u16(request.client_max_version as u16)
            .ok_or_else(|| Status::invalid_argument("unknown client maximum protocol version"))?;
        let client_range = ProtocolVersionRange::new(client_min, client_max);
        let server_range = self.dispatcher.protocol_range();
        let client_capabilities = request
            .capabilities
            .iter()
            .filter_map(|value| parse_capability(value))
            .collect();
        let server_capabilities = self.dispatcher.protocol_capabilities().await;
        let negotiated = negotiate(
            client_range,
            server_range,
            &client_capabilities,
            &server_capabilities,
        )
        .map_err(|error| protocol_status(&error))?;
        Ok(Response::new(negotiated_response(
            negotiated,
            negotiated_contract_digest.to_owned(),
        )))
    }

    async fn health(
        &self,
        request: Request<flektor_engine_v1::HealthRequest>,
    ) -> Result<Response<flektor_engine_v1::HealthResponse>, Status> {
        let metadata_trace = metadata_trace_context(request.metadata());
        self.authenticate_context("Health", Some(metadata_trace))
            .await?;
        let value = self.dispatcher.health().await;
        Ok(Response::new(flektor_engine_v1::HealthResponse {
            status: value.status,
            version: value.version,
            message: value.message.unwrap_or_default(),
        }))
    }
}

fn negotiate_contract_digest<'a>(
    peer_digest: &str,
    server_digest: &'a str,
    compatible_digests: &'a [&'a str],
) -> Option<&'a str> {
    if peer_digest.eq_ignore_ascii_case(server_digest) {
        return Some(server_digest);
    }
    compatible_digests
        .iter()
        .copied()
        .find(|digest| digest.eq_ignore_ascii_case(peer_digest))
}

mod conversion;
#[cfg(all(any(fuzzing, test), feature = "plugin-manager"))]
pub mod fuzzing;
use conversion::*;
pub(crate) use conversion::{NegotiationErrorInfo, error_from_proto as decode_worker_error};

async fn invoke_with_deadline<D: EngineDispatcher + ?Sized>(
    dispatcher: &D,
    operation: &str,
    request: &[u8],
    deadline_ms: Option<u64>,
    trace_context: Option<EngineTraceContext>,
) -> Result<Vec<u8>, String> {
    let invocation = dispatcher.invoke_with_context(operation, request, trace_context);
    let Some(deadline_ms) = deadline_ms else {
        return invocation.await;
    };
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_error| {
            format!(
                "system clock is before UNIX epoch: {error}",
                error = "<redacted>"
            )
        })?
        .as_millis() as u64;
    if deadline_ms <= now_ms {
        return Err("engine request deadline exceeded".into());
    }
    TimeTimeout(Duration::from_millis(deadline_ms - now_ms), invocation)
        .await
        .map_err(|_| "engine request deadline exceeded".to_string())?
}

fn remaining_duration(deadline_ms: u64) -> Result<Duration, String> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_error| {
            format!(
                "system clock is before UNIX epoch: {error}",
                error = "<redacted>"
            )
        })?
        .as_millis() as u64;
    if deadline_ms <= now_ms {
        return Err("engine stream deadline exceeded".into());
    }
    Ok(Duration::from_millis(deadline_ms - now_ms))
}

async fn next_stream_item(
    stream: &mut EngineStream,
    deadline_ms: Option<u64>,
) -> Result<Option<Result<EngineStreamChunk, String>>, Status> {
    match deadline_ms {
        Some(deadline_ms) => TimeTimeout(
            remaining_duration(deadline_ms).map_err(Status::deadline_exceeded)?,
            stream.next(),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("engine stream deadline exceeded")),
        None => Ok(stream.next().await),
    }
}

fn validate_request_size_with_limit(request: &[u8], limit: usize) -> Result<(), Status> {
    if request.len() > limit {
        return Err(Status::invalid_argument(format!(
            "request exceeds the {limit} byte limit"
        )));
    }
    Ok(())
}

impl EngineGrpcService {
    fn validate_request_size(&self, request: &[u8]) -> Result<(), Status> {
        validate_request_size_with_limit(
            request,
            usize::try_from(self.server.max_request_bytes)
                .unwrap_or(usize::MAX)
                .min(self.limits.transport_bytes),
        )
    }
}

#[cfg(test)]
fn validate_stream_chunk(
    chunk: EngineStreamChunk,
    expected_sequence: Option<u64>,
) -> Result<(StreamChunk, u64), Status> {
    validate_stream_chunk_with_limit(chunk, expected_sequence, MAX_STREAM_CHUNK_BYTES)
}

fn validate_stream_chunk_with_limit(
    chunk: EngineStreamChunk,
    expected_sequence: Option<u64>,
    max_bytes: usize,
) -> Result<(StreamChunk, u64), Status> {
    let expected_sequence = expected_sequence.unwrap_or(chunk.sequence);
    if chunk.payload.len() > max_bytes {
        return Err(Status::internal(format!(
            "engine stream chunk exceeds the {max_bytes} byte limit"
        )));
    }
    // A sequence gap or checksum mismatch means the receiver cannot safely acknowledge or
    // reassemble this chunk; fail before advancing the expected cursor.
    if chunk.sequence != expected_sequence {
        return Err(Status::internal(format!(
            "engine stream sequence expected {expected_sequence}, got {}",
            chunk.sequence
        )));
    }
    if let Some(checksum) = chunk.checksum.as_deref() {
        let actual = format!(
            "sha256:{}",
            hex::encode(sha2::Sha256::digest(&chunk.payload)),
        );
        if checksum != actual {
            return Err(Status::internal("engine stream chunk checksum mismatch"));
        }
    }
    if let Some(error) = chunk.error {
        return Ok((
            semantic_stream_error(chunk.sequence, error),
            expected_sequence + 1,
        ));
    }
    Ok((
        StreamChunk {
            sequence: chunk.sequence,
            outcome: Some(flektor_engine_v1::stream_chunk::Outcome::Payload(
                chunk.payload,
            )),
            r#final: chunk.final_chunk,
            stream_id: chunk.stream_id.unwrap_or_default(),
            checksum: chunk.checksum.unwrap_or_default(),
        },
        expected_sequence + 1,
    ))
}

fn nonzero(value: u64) -> Option<u64> {
    (value != 0).then_some(value)
}

fn empty_to_none(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

#[cfg(test)]
fn trace_context(
    traceparent: String,
    tracestate: String,
    baggage: String,
    random_seed: Option<u64>,
    idempotency_key: Option<String>,
    request_fingerprint: Option<String>,
    metadata: &EngineTraceContext,
) -> Option<EngineTraceContext> {
    trace_context_with_identity(TraceContextInput {
        traceparent,
        tracestate,
        baggage,
        random_seed,
        idempotency_key,
        request_fingerprint,
        principal_subject: None,
        principal_kind: None,
        principal_on_behalf_of: None,
        identity_token: None,
        invocation_target: None,
        metadata,
    })
}

struct TraceContextInput<'a> {
    traceparent: String,
    tracestate: String,
    baggage: String,
    random_seed: Option<u64>,
    idempotency_key: Option<String>,
    request_fingerprint: Option<String>,
    principal_subject: Option<String>,
    principal_kind: Option<String>,
    principal_on_behalf_of: Option<String>,
    identity_token: Option<String>,
    invocation_target: Option<String>,
    metadata: &'a EngineTraceContext,
}

fn trace_context_with_identity(input: TraceContextInput<'_>) -> Option<EngineTraceContext> {
    let TraceContextInput {
        traceparent,
        tracestate,
        baggage,
        random_seed,
        idempotency_key,
        request_fingerprint,
        principal_subject,
        principal_kind,
        principal_on_behalf_of,
        identity_token,
        invocation_target,
        metadata,
    } = input;
    let context = EngineTraceContext {
        traceparent: empty_to_none(traceparent).or_else(|| metadata.traceparent.clone()),
        tracestate: empty_to_none(tracestate).or_else(|| metadata.tracestate.clone()),
        baggage: empty_to_none(baggage).or_else(|| metadata.baggage.clone()),
        random_seed: random_seed.or(metadata.random_seed),
        idempotency_key: idempotency_key.or_else(|| metadata.idempotency_key.clone()),
        request_fingerprint: request_fingerprint.or_else(|| metadata.request_fingerprint.clone()),
        principal_subject: principal_subject.or_else(|| metadata.principal_subject.clone()),
        principal_kind: principal_kind.or_else(|| metadata.principal_kind.clone()),
        principal_on_behalf_of: principal_on_behalf_of
            .or_else(|| metadata.principal_on_behalf_of.clone()),
        identity_token: identity_token.or_else(|| metadata.identity_token.clone()),
        invocation_target: invocation_target.or_else(|| metadata.invocation_target.clone()),
    };
    (context.traceparent.is_some()
        || context.tracestate.is_some()
        || context.baggage.is_some()
        || context.random_seed.is_some()
        || context.idempotency_key.is_some()
        || context.request_fingerprint.is_some()
        || context.principal_subject.is_some()
        || context.principal_kind.is_some()
        || context.principal_on_behalf_of.is_some()
        || context.identity_token.is_some()
        || context.invocation_target.is_some())
    .then_some(context)
}

fn metadata_trace_context(metadata: &MetadataMap) -> EngineTraceContext {
    EngineTraceContext {
        traceparent: metadata_trace_value(metadata, "traceparent"),
        tracestate: metadata_trace_value(metadata, "tracestate"),
        baggage: metadata_trace_value(metadata, "baggage"),
        random_seed: None,
        idempotency_key: metadata_trace_value(metadata, "idempotency-key"),
        request_fingerprint: metadata_trace_value(metadata, "request-fingerprint"),
        principal_subject: metadata_trace_value(metadata, "principal-subject"),
        principal_kind: metadata_trace_value(metadata, "principal-kind"),
        principal_on_behalf_of: metadata_trace_value(metadata, "principal-on-behalf-of"),
        identity_token: metadata_trace_value(metadata, "x-flektor-identity-v1")
            .or_else(|| bearer_token(metadata)),
        invocation_target: metadata_trace_value(metadata, "x-flektor-invocation-target"),
    }
}

fn metadata_trace_value(metadata: &MetadataMap, name: &str) -> Option<String> {
    metadata
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn bearer_token(metadata: &MetadataMap) -> Option<String> {
    metadata_trace_value(metadata, "authorization").and_then(|value| {
        value
            .strip_prefix("Bearer ")
            .or_else(|| value.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .map(ToOwned::to_owned)
    })
}

fn validate_unverified_identity_kind(context: &EngineTraceContext) -> Result<(), Status> {
    let Some(kind) = context.principal_kind.as_deref() else {
        return Ok(());
    };
    if matches!(kind, "user" | "service" | "system" | "delegated") {
        Ok(())
    } else {
        Err(Status::invalid_argument(format!(
            "unknown principal kind: {kind}"
        )))
    }
}

impl From<EngineCapabilities> for flektor_engine_v1::EngineCapabilities {
    fn from(value: EngineCapabilities) -> Self {
        Self {
            protocol: value.protocol,
            version: value.version,
            features: value.features,
            operators: value.operators,
            operations: value.operations,
            ports: value.ports,
            modules: value.modules,
        }
    }
}

#[cfg(test)]
mod tests;
