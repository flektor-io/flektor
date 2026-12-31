//! Reusable Connect-JSON gateway for the host control and engine services.
//!
//! The gateway is deliberately transport-only: it translates JSON requests to the existing
//! authenticated gRPC services and does not create a second engine or runtime.

use std::error::Error as StdError;
use std::fmt;
use std::future::Future as FutureFuture;
#[cfg(not(target_arch = "wasm32"))]
use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as SyncMutex;
use tokio::time::timeout as TimeTimeout;
use tonic::Response as ClippyTonicResponse;
use tonic::Status;
use tonic::body::Body as GrpcBody;
use tonic::transport::Channel as TransportChannel;
use tonic::transport::Endpoint as TransportEndpoint;
use tonic::transport::Error as TransportError;

use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::State,
    http::{Method, Request, Response as HttpResponse, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
#[cfg(not(target_arch = "wasm32"))]
use hyper::{Request as HyperRequest, body::Incoming};
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
#[cfg(not(target_arch = "wasm32"))]
use hyper_util::service::TowerToHyperService;
use prost::Message;
use serde_json::{Map, Value, json};
#[cfg(not(target_arch = "wasm32"))]
use tokio::net::{TcpListener, TcpStream};
#[cfg(not(target_arch = "wasm32"))]
use tokio::sync::watch;
#[cfg(not(target_arch = "wasm32"))]
use tokio::task::JoinSet;
use tonic::{Request as GrpcRequest, metadata::MetadataValue};
use tower::util::BoxCloneSyncService;
use tower::{Service, ServiceExt};

use crate::contracts::host::{ListenerConnectionBudget, ListenerKind};
use crate::core_runtime::internal::DEFAULT_MAX_REQUEST_BYTES;
use crate::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use crate::engine_core::internal::LimitSet;
use crate::transport_impl::engine_service::{
    NegotiationErrorInfo, ServeError, ServerTransportLimits,
};
#[cfg(feature = "code")]
use crate::transport_impl::flektor_code_v1 as code;
use crate::transport_impl::panic_containment::PanicContainmentLayer;
use crate::transport_impl::probes::{HostProbes, ProbeStatus};
#[cfg(not(target_arch = "wasm32"))]
use crate::transport_impl::transport_io::{DEFAULT_RESPONSE_WRITE_TIMEOUT, ResponseWriteTimeoutIo};
use crate::transport_impl::{
    flektor_control_v1 as control, flektor_engine_v1 as engine,
    flektor_workflow_api_v1 as workflow_api,
};
use flektor_plugin_sdk::ConstantTimeToken;

mod engine_handlers;
use engine_handlers::*;

mod control_handlers;
use control_handlers::*;

mod workflow_handlers;
use workflow_handlers::WorkflowRoute;

pub(crate) mod json_codec;
mod proto_json;
mod visibility_json;

pub const MAX_REQUEST_BYTES: usize = DEFAULT_MAX_REQUEST_BYTES as usize;
pub const CONNECT_JSON_BODY_READ_TIMEOUT: Duration =
    ServerTransportLimits::DEFAULT_BODY_READ_TIMEOUT;
const EMPTY_FEATURE_DECISION_SNAPSHOT: &[u8] = br#"{"schemaVersion":1,"contextFingerprint":"sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","resolvedAt":"1970-01-01T00:00:00Z","decisions":[],"fingerprint":"sha256:524b084ddd237c33b2b5a303e240bc7bba3ec87edda842d3010935c7be5cd94a"}"#;
const REJECTED_BODY_MAX_BYTES: usize = 64 * 1024;
const REJECTED_BODY_TIMEOUT: Duration = Duration::from_secs(1);
const FEATURE_DECISION_CATALOG_DIGEST: &str =
    "sha256:ad689c6b4befef9f813477235c622932bb2455720dad9542d311a66dded98055";

struct GatewayRoute {
    path: &'static str,
    method: GatewayMethod,
    request_type: &'static str,
    response_type: &'static str,
}

/// Boxes the future of one route in a stack frame that ends before the dispatcher polls it.
///
/// The dispatcher has a branch for every method. Without optimization its own frame would keep room
/// for all their futures, about 400 KiB, below every request that an embedded client sends.
#[inline(never)]
fn boxed<F>(build: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(build())
}

macro_rules! define_gateway_routes {
    ($state:ident, $authorization:ident, $value:ident; $( $(#[$attribute:meta])* $method:ident => ($path:literal, $request:ty, $response:ty, $dispatch:expr), )*) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        enum GatewayMethod {
            $( $(#[$attribute])* $method, )*
        }

        static GATEWAY_ROUTES: std::sync::LazyLock<Vec<GatewayRoute>> =
            std::sync::LazyLock::new(|| vec![
            $( $(#[$attribute])* GatewayRoute {
                path: $path,
                method: GatewayMethod::$method,
                request_type: std::any::type_name::<$request>(),
                response_type: std::any::type_name::<$response>(),
            }, )*
        ]);

        async fn dispatch_gateway_method(
            method: Option<GatewayMethod>,
            $state: ConnectJsonState,
            $authorization: Option<String>,
            $value: Value,
        ) -> Result<Value, (StatusCode, String)> {
            match method {
                $( $(#[$attribute])* Some(GatewayMethod::$method) => boxed(|| async move { $dispatch }).await, )*
                None => Err((StatusCode::NOT_FOUND, "unsupported SDK gateway method".into())),
            }
        }
    };
}

define_gateway_routes! {
    state, authorization, value;
    EngineNegotiate => ("/flektor.engine.v1.EngineService/Negotiate", engine::NegotiateRequest, engine::NegotiateResponse, {
                negotiate(&state, authorization.as_deref(), value).await
            }),
    EngineCapabilities => ("/flektor.engine.v1.EngineService/Capabilities", engine::CapabilitiesRequest, engine::EngineCapabilities, {
                capabilities(&state, authorization.as_deref(), value).await
            }),
    EngineHealth => ("/flektor.engine.v1.EngineService/Health", engine::HealthRequest, engine::HealthResponse, health(&state, authorization.as_deref(), value).await),
    GetInfo => ("/flektor.control.v1.ControlService/GetInfo", control::ControlInfoRequest, control::ControlInfoResponse, get_info(&state, authorization.as_deref(), value).await),
    ListExecutions => ("/flektor.control.v1.ControlService/ListExecutions", control::ListExecutionsRequest, control::ListExecutionsResponse, {
                list_executions(&state, authorization.as_deref(), value).await
            }),
    QueryExecutions => ("/flektor.control.v1.ControlService/QueryExecutions", control::QueryExecutionsRequest, control::QueryExecutionsResponse, {
                query_executions(&state, authorization.as_deref(), value).await
            }),
    CountExecutions => ("/flektor.control.v1.ControlService/CountExecutions", control::CountExecutionsRequest, control::CountExecutionsResponse, {
                count_executions(&state, authorization.as_deref(), value).await
            }),
    PreviewBatch => ("/flektor.control.v1.ControlService/PreviewBatch", control::PreviewBatchRequest, control::PreviewBatchResponse, {
                preview_batch(&state, authorization.as_deref(), value).await
            }),
    ApplyBatch => ("/flektor.control.v1.ControlService/ApplyBatch", control::ApplyBatchRequest, control::BatchCommandReceipt, {
                apply_batch(&state, authorization.as_deref(), value).await
            }),
    GetBatch => ("/flektor.control.v1.ControlService/GetBatch", control::GetBatchRequest, control::GetBatchResponse, {
                get_batch(&state, authorization.as_deref(), value).await
            }),
    PauseBatch => ("/flektor.control.v1.ControlService/PauseBatch", control::BatchControlRequest, control::BatchCommandReceipt, {
                pause_batch(&state, authorization.as_deref(), value).await
            }),
    ResumeBatch => ("/flektor.control.v1.ControlService/ResumeBatch", control::BatchControlRequest, control::BatchCommandReceipt, {
                resume_batch(&state, authorization.as_deref(), value).await
            }),
    CancelBatch => ("/flektor.control.v1.ControlService/CancelBatch", control::BatchControlRequest, control::BatchCommandReceipt, {
                cancel_batch(&state, authorization.as_deref(), value).await
            }),
    GetExecution => ("/flektor.control.v1.ControlService/GetExecution", control::GetExecutionRequest, control::ExecutionDetail, {
                get_execution(&state, authorization.as_deref(), value).await
            }),
    GetPendingExecutionStatus => ("/flektor.control.v1.ControlService/GetPendingExecutionStatus", control::GetPendingExecutionStatusRequest, control::PendingExecutionStatus, {
                pending_status(&state, authorization.as_deref(), value).await
            }),
    HoldPendingGate => ("/flektor.control.v1.ControlService/HoldPendingGate", control::HoldPendingGateRequest, control::PendingGateReceipt, {
                hold_pending_gate(&state, authorization.as_deref(), value).await
            }),
    ReleasePendingGate => ("/flektor.control.v1.ControlService/ReleasePendingGate", control::ReleasePendingGateRequest, control::PendingGateReceipt, {
                release_pending_gate(&state, authorization.as_deref(), value).await
            }),
    ListTimeline => ("/flektor.control.v1.ControlService/ListTimeline", control::ListTimelineRequest, control::ListTimelineResponse, {
                list_timeline(&state, authorization.as_deref(), value).await
            }),
    WatchExecution => ("/flektor.control.v1.ControlService/WatchExecution", control::WatchExecutionRequest, control::ExecutionEvent, { Err((
                StatusCode::NOT_FOUND,
                "unsupported SDK gateway method".into(),
            )) }),
    StartExecution => ("/flektor.control.v1.ControlService/StartExecution", control::StartExecutionRequest, control::StartExecutionResponse, {
                start_execution(&state, authorization.as_deref(), value).await
            }),
    TakeExecutionResult => ("/flektor.control.v1.ControlService/TakeExecutionResult", control::TakeExecutionResultRequest, control::TakeExecutionResultResponse, {
                take_execution_result(&state, authorization.as_deref(), value).await
            }),
    GetExecutionTrace => ("/flektor.control.v1.ControlService/GetExecutionTrace", control::GetExecutionTraceRequest, control::GetExecutionTraceResponse, {
                get_execution_trace(&state, authorization.as_deref(), value).await
            }),
    SetCapture => ("/flektor.control.v1.ControlService/SetCapture", control::SetCaptureRequest, control::SetCaptureResponse, {
                set_capture(&state, authorization.as_deref(), value).await
            }),
    ExplainReadiness => ("/flektor.control.v1.ControlService/ExplainReadiness", control::ExplainReadinessRequest, control::ExplainReadinessResponse, {
                explain_readiness(&state, authorization.as_deref(), value).await
            }),
    RegisterGraphWorkflow => ("/flektor.control.v1.ControlService/RegisterGraphWorkflow", control::RegisterGraphWorkflowRequest, control::WorkflowRegistrationResponse, {
                register_graph(&state, authorization.as_deref(), value).await
            }),
    UnregisterWorkflow => ("/flektor.control.v1.ControlService/UnregisterWorkflow", control::UnregisterWorkflowRequest, control::UnregisterWorkflowResponse, {
                unregister_workflow(&state, authorization.as_deref(), value).await
            }),
    PlanMigration => ("/flektor.control.v1.ControlService/PlanMigration", control::PlanMigrationRequest, control::MigrationPlan, {
                plan_migration(&state, authorization.as_deref(), value).await
            }),
    ApplyMigration => ("/flektor.control.v1.ControlService/ApplyMigration", control::ApplyMigrationRequest, control::MigrationReceiptResponse, {
                apply_migration(&state, authorization.as_deref(), value).await
            }),
    GetMigrationReceipt => ("/flektor.control.v1.ControlService/GetMigrationReceipt", control::GetMigrationReceiptRequest, control::MigrationReceiptResponse, {
                get_migration_receipt(&state, authorization.as_deref(), value).await
            }),
    ValidateGraphWorkflow => ("/flektor.control.v1.ControlService/ValidateGraphWorkflow", control::ValidateGraphWorkflowRequest, control::ValidationReportResponse, {
                validate_graph(&state, authorization.as_deref(), value).await
            }),
    StartNodeTest => ("/flektor.control.v1.ControlService/StartNodeTest", control::StartNodeTestRequest, control::StartNodeTestResponse, {
                start_node_test(&state, authorization.as_deref(), value).await
            }),
    SubmitControl => ("/flektor.control.v1.ControlService/SubmitControl", control::SubmitControlRequest, control::CommandReceipt, {
                submit_control(&state, authorization.as_deref(), value).await
            }),
    GetControlReceipt => ("/flektor.control.v1.ControlService/GetControlReceipt", control::GetControlReceiptRequest, control::CommandReceipt, {
                get_control_receipt(&state, authorization.as_deref(), value).await
            }),
    RepinExecution => ("/flektor.control.v1.ControlService/RepinExecution", control::RepinExecutionRequest, control::CommandReceipt, {
                repin_execution(&state, authorization.as_deref(), value).await
            }),
    PublishEvent => ("/flektor.control.v1.ControlService/PublishEvent", control::PublishEventRequest, control::PublishEventResponse, {
                publish_event(&state, authorization.as_deref(), value).await
            }),
    RegisterSourceBinding => ("/flektor.control.v1.ControlService/RegisterSourceBinding", control::RegisterSourceBindingRequest, control::RegisterSourceBindingResponse, {
                register_source_binding(&state, authorization.as_deref(), value).await
            }),
    ExportReplay => ("/flektor.control.v1.ControlService/ExportReplay", control::ExportReplayRequest, control::ExportReplayResponse, {
                export_replay(&state, authorization.as_deref(), value).await
            }),
    PreviewRestart => ("/flektor.control.v1.ControlService/PreviewRestart", control::PreviewRestartRequest, control::PreviewRestartResponse, {
                preview_restart(&state, authorization.as_deref(), value).await
            }),
    RestartAsNew => ("/flektor.control.v1.ControlService/RestartAsNew", control::RestartAsNewRequest, control::RestartReceipt, {
                restart_as_new(&state, authorization.as_deref(), value).await
            }),
    PreviewReset => ("/flektor.control.v1.ControlService/PreviewReset", control::PreviewResetRequest, control::PreviewResetResponse, {
                preview_reset(&state, authorization.as_deref(), value).await
            }),
    ResetToPoint => ("/flektor.control.v1.ControlService/ResetToPoint", control::ResetToPointRequest, control::RestartReceipt, {
                reset_to_point(&state, authorization.as_deref(), value).await
            }),
    EvaluatePolicyBatch => ("/flektor.control.v1.ControlService/EvaluatePolicyBatch", control::EvaluatePolicyBatchRequest, control::EvaluatePolicyBatchResponse, {
                evaluate_policy_batch(&state, authorization.as_deref(), value).await
            }),
    GetEffectiveConfig => ("/flektor.control.v1.ControlService/GetEffectiveConfig", control::GetEffectiveConfigRequest, control::GetEffectiveConfigResponse, {
                get_effective_config(&state, authorization.as_deref(), value).await
            }),
    GetHostStatus => ("/flektor.control.v1.ControlService/GetHostStatus", control::GetHostStatusRequest, control::GetHostStatusResponse, {
                get_host_status(&state, authorization.as_deref(), value).await
            }),
    SendSignal => ("/flektor.control.v1.ControlService/SendSignal", control::SendSignalRequest, control::SignalReceipt, {
                send_signal(&state, authorization.as_deref(), value).await
            }),
    QueryExecution => ("/flektor.control.v1.ControlService/QueryExecution", control::QueryExecutionRequest, control::QueryResponse, {
                query_execution(&state, authorization.as_deref(), value).await
            }),
    SubmitUpdate => ("/flektor.control.v1.ControlService/SubmitUpdate", control::SubmitUpdateRequest, control::UpdateReceipt, {
                submit_update(&state, authorization.as_deref(), value).await
            }),
    GetUpdateResult => ("/flektor.control.v1.ControlService/GetUpdateResult", control::GetUpdateResultRequest, control::UpdateResultResponse, {
                get_update_result(&state, authorization.as_deref(), value).await
            }),
    SettlePromise => ("/flektor.control.v1.ControlService/SettlePromise", control::SettlePromiseRequest, control::SettlePromiseResponse, {
                settle_promise(&state, authorization.as_deref(), value).await
            }),
    ListHumanTasks => ("/flektor.control.v1.ControlService/ListHumanTasks", control::ListHumanTasksRequest, control::ListHumanTasksResponse, {
        list_human_tasks(&state, authorization.as_deref(), value).await
    }),
    GetPromise => ("/flektor.control.v1.ControlService/GetPromise", control::GetPromiseRequest, control::GetPromiseResponse, {
                get_promise(&state, authorization.as_deref(), value).await
            }),
    InvokeArtifact => ("/flektor.control.v1.ControlService/InvokeArtifact", control::ArtifactRequest, control::ArtifactResponse, {
                invoke_artifact(&state, authorization.as_deref(), value).await
            }),
    CreateSchedule => ("/flektor.control.v1.ControlService/CreateSchedule", control::CreateScheduleRequest, control::ScheduleWriteReceipt, {
                create_schedule(&state, authorization.as_deref(), value).await
            }),
    GetSchedule => ("/flektor.control.v1.ControlService/GetSchedule", control::GetScheduleRequest, control::ScheduleRecord, {
                get_schedule(&state, authorization.as_deref(), value).await
            }),
    GetScheduleReceipt => ("/flektor.control.v1.ControlService/GetScheduleReceipt", control::GetScheduleReceiptRequest, control::GetScheduleReceiptResponse, {
                get_schedule_receipt(&state, authorization.as_deref(), value).await
            }),
    ListSchedules => ("/flektor.control.v1.ControlService/ListSchedules", control::ListSchedulesRequest, control::ListSchedulesResponse, {
                list_schedules(&state, authorization.as_deref(), value).await
            }),
    UpdateSchedule => ("/flektor.control.v1.ControlService/UpdateSchedule", control::UpdateScheduleRequest, control::ScheduleWriteReceipt, {
                update_schedule(&state, authorization.as_deref(), value).await
            }),
    PauseSchedule => ("/flektor.control.v1.ControlService/PauseSchedule", control::ChangeScheduleStateRequest, control::ScheduleWriteReceipt, {
                pause_schedule(&state, authorization.as_deref(), value).await
            }),
    ResumeSchedule => ("/flektor.control.v1.ControlService/ResumeSchedule", control::ChangeScheduleStateRequest, control::ScheduleWriteReceipt, {
                resume_schedule(&state, authorization.as_deref(), value).await
            }),
    DeleteSchedule => ("/flektor.control.v1.ControlService/DeleteSchedule", control::ChangeScheduleStateRequest, control::ScheduleWriteReceipt, {
                delete_schedule(&state, authorization.as_deref(), value).await
            }),
    TriggerSchedule => ("/flektor.control.v1.ControlService/TriggerSchedule", control::TriggerScheduleRequest, control::ScheduleOccurrencesReceipt, {
                trigger_schedule(&state, authorization.as_deref(), value).await
            }),
    BackfillSchedule => ("/flektor.control.v1.ControlService/BackfillSchedule", control::BackfillScheduleRequest, control::ScheduleOccurrencesReceipt, {
                backfill_schedule(&state, authorization.as_deref(), value).await
            }),
    QueryArchive => ("/flektor.control.v1.ControlService/QueryArchive", control::QueryArchiveRequest, control::QueryArchiveResponse, {
                query_archive(&state, authorization.as_deref(), value).await
            }),
    GetArchivedExecution => ("/flektor.control.v1.ControlService/GetArchivedExecution", control::GetArchivedExecutionRequest, control::GetArchivedExecutionResponse, {
                get_archived_execution(&state, authorization.as_deref(), value).await
            }),
    RestoreArchive => ("/flektor.control.v1.ControlService/RestoreArchive", control::RestoreArchiveRequest, control::RestoreArchiveResponse, {
                restore_archive(&state, authorization.as_deref(), value).await
            }),
    InvokeArchive => ("/flektor.control.v1.ControlService/InvokeArchive", control::ArchiveOperationRequest, control::ArchiveOperationResponse, {
                invoke_archive(&state, authorization.as_deref(), value).await
            }),
    WorkflowApiNegotiate => ("/flektor.api.v1.WorkflowService/Negotiate", workflow_api::NegotiateRequest, workflow_api::NegotiateResponse, {
                WorkflowRoute::call(&state, authorization.as_deref(), &value, |mut client, request| async move { client.negotiate(request).await }).await
            }),
    WorkflowApiStart => ("/flektor.api.v1.WorkflowService/StartWorkflow", workflow_api::StartWorkflowRequest, workflow_api::StartWorkflowResponse, {
                WorkflowRoute::call(&state, authorization.as_deref(), &value, |mut client, request| async move { client.start_workflow(request).await }).await
            }),
    WorkflowApiStatus => ("/flektor.api.v1.WorkflowService/GetWorkflowStatus", workflow_api::GetWorkflowStatusRequest, workflow_api::GetWorkflowStatusResponse, {
                WorkflowRoute::call(&state, authorization.as_deref(), &value, |mut client, request| async move { client.get_workflow_status(request).await }).await
            }),
    WorkflowApiResult => ("/flektor.api.v1.WorkflowService/TakeWorkflowResult", workflow_api::TakeWorkflowResultRequest, workflow_api::TakeWorkflowResultResponse, {
                WorkflowRoute::call(&state, authorization.as_deref(), &value, |mut client, request| async move { client.take_workflow_result(request).await }).await
            }),
    #[cfg(feature = "code")]
        RegisterCode => ("/flektor.code.v1.CodeService/RegisterWorkflow", code::RegisterWorkflowRequest, control::WorkflowRegistrationResponse, {
                register_code(&state, authorization.as_deref(), value).await
            }),
}

fn gateway_method(path: &str) -> Option<GatewayMethod> {
    GATEWAY_ROUTES
        .iter()
        .find(|route| {
            route.path == path
                && proto_json::method_matches_types(
                    route.path,
                    route.request_type,
                    route.response_type,
                )
        })
        .map(|route| route.method)
}

#[derive(Clone)]
pub struct ConnectJsonOptions {
    pub grpc_endpoint: String,
    pub bearer_token: Option<String>,
    pub max_request_bytes: usize,
    pub probes: Option<Arc<HostProbes>>,
}

type GatewayError = Box<dyn StdError + Send + Sync>;

/// gRPC client service for one gateway call. Boxing gives the socket and the in-process targets one
/// client type; it adds one allocation per call, next to a socket round trip or a direct call. Errors
/// become a `Status` here exactly as the tonic client converts them.
type GatewayChannel = BoxCloneSyncService<Request<GrpcBody>, HttpResponse<GrpcBody>, Status>;

/// Where the gateway sends gRPC calls: the engine listener at the configured endpoint, connected on
/// first use, or the gRPC services of the same process, called without a socket. Axum clones the
/// router state for every request, so the listener target is shared rather than copied.
#[derive(Clone)]
enum GatewayTarget {
    Listener(Arc<ListenerTarget>),
    InProcess(GatewayChannel),
}

struct ListenerTarget {
    endpoint: Result<TransportEndpoint, String>,
    channel: SyncMutex<Option<TransportChannel>>,
}

#[derive(Clone)]
struct ConnectJsonState {
    target: GatewayTarget,
    bearer_token: Option<ConstantTimeToken>,
    body_read_timeout: Duration,
    max_request_bytes: usize,
    probes: Option<Arc<HostProbes>>,
}

/// HTTP server for the Connect JSON gateway with bounded HTTP/1 headers and HTTP/2 streams.
#[cfg(not(target_arch = "wasm32"))]
pub struct ConnectJsonServer {
    listener: TcpListener,
    router: Router,
    transport_limits: ServerTransportLimits,
    connection_budget: ListenerConnectionBudget,
}

#[cfg(not(target_arch = "wasm32"))]
impl ConnectJsonServer {
    /// Validates transport limits and creates a server for an existing Connect JSON router.
    ///
    /// Create the router with [`ConnectJsonOptions::into_router_with_transport_limits`] and the
    /// same limits to apply the body-read timeout as well.
    pub fn new(
        listener: TcpListener,
        router: Router,
        limits: ServerTransportLimits,
    ) -> Result<Self, ServeError> {
        let limits = limits.normalize(&LimitSet::default())?;
        let connection_budget =
            ListenerConnectionBudget::new(ListenerKind::Control, limits.max_control_connections);
        Ok(Self {
            listener,
            router,
            transport_limits: limits,
            connection_budget,
        })
    }

    pub fn new_with_connection_budget(
        listener: TcpListener,
        router: Router,
        limits: ServerTransportLimits,
        connection_budget: ListenerConnectionBudget,
    ) -> Result<Self, ServeError> {
        let limits = limits.normalize(&LimitSet::default())?;
        Ok(Self {
            listener,
            router,
            transport_limits: limits,
            connection_budget,
        })
    }

    /// Serves the router until the shutdown future resolves, then gracefully drains connections.
    pub async fn serve_with_graceful_shutdown<F>(self, graceful_shutdown: F) -> io::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.serve_with_graceful_shutdown_and_drain_timeout(
            graceful_shutdown,
            Duration::from_secs(5),
        )
        .await
    }

    /// Serves until shutdown, then drains active connections up to the provided deadline.
    pub async fn serve_with_graceful_shutdown_and_drain_timeout<F>(
        self,
        graceful_shutdown: F,
        drain_timeout: Duration,
    ) -> io::Result<()>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self {
            listener,
            router,
            transport_limits,
            connection_budget,
        } = self;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut connections = JoinSet::new();
        let mut shutdown = Box::pin(graceful_shutdown);
        let mut connection_task_failed = false;

        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    let Some(permit) = connection_budget.try_acquire() else {
                        drop(stream);
                        continue;
                    };
                    let router = router.clone();
                    let shutdown_rx = shutdown_rx.clone();
                    connections.spawn(async move {
                        let _permit = permit;
                        Self::serve_connection(stream, router, transport_limits, shutdown_rx).await;
                    });
                }
                result = connections.join_next(), if !connections.is_empty() => {
                    connection_task_failed |= result.is_some_and(|result| result.is_err());
                }
                _ = &mut shutdown => break,
            }
        }

        let _ = shutdown_tx.send(true);
        drop(listener);
        let drained = TimeTimeout(drain_timeout, async {
            while let Some(result) = connections.join_next().await {
                connection_task_failed |= result.is_err();
            }
        })
        .await
        .is_ok();
        if !drained {
            connections.abort_all();
            while let Some(result) = connections.join_next().await {
                connection_task_failed |= result.is_err_and(|error| !error.is_cancelled());
            }
        }

        if connection_task_failed {
            return Err(io::Error::other("Connect JSON connection task failed"));
        }
        if !drained {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Connect JSON connection drain exceeded its deadline",
            ));
        }
        Ok(())
    }

    async fn serve_connection(
        stream: TcpStream,
        router: Router,
        transport_limits: ServerTransportLimits,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let service = router.map_request(|request: HyperRequest<Incoming>| request.map(Body::new));
        let hyper_service = TowerToHyperService::new(service);
        let mut builder = AutoServerBuilder::new(TokioExecutor::new());
        builder
            .http1()
            .timer(TokioTimer::new())
            .header_read_timeout(transport_limits.header_read_timeout);
        builder
            .http2()
            .timer(TokioTimer::new())
            .max_concurrent_streams(Some(transport_limits.http2_max_concurrent_streams))
            .keep_alive_interval(Some(transport_limits.http2_keepalive_interval))
            .keep_alive_timeout(transport_limits.http2_keepalive_timeout);
        let stream = ResponseWriteTimeoutIo::new(stream, DEFAULT_RESPONSE_WRITE_TIMEOUT);
        let connection =
            builder.serve_connection_with_upgrades(TokioIo::new(stream), hyper_service);
        tokio::pin!(connection);
        let mut shutting_down = false;

        loop {
            tokio::select! {
                result = connection.as_mut() => {
                    let _ = result;
                    break;
                }
                result = shutdown_rx.changed(), if !shutting_down => {
                    shutting_down = true;
                    if result.is_err() || *shutdown_rx.borrow() {
                        connection.as_mut().graceful_shutdown();
                    }
                }
            }
        }
    }
}

impl fmt::Debug for ConnectJsonOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectJsonOptions")
            .field("grpc_endpoint", &self.grpc_endpoint)
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("max_request_bytes", &self.max_request_bytes)
            .field("probes_enabled", &self.probes.is_some())
            .finish()
    }
}

pub fn router(options: ConnectJsonOptions) -> Router {
    options.into_router()
}

impl ConnectJsonOptions {
    /// Creates the gateway router with the default body-read timeout.
    pub fn into_router(self) -> Router {
        self.build_router(CONNECT_JSON_BODY_READ_TIMEOUT)
    }

    /// Creates the gateway router and applies the configured body-read timeout.
    pub fn into_router_with_transport_limits(
        self,
        limits: ServerTransportLimits,
    ) -> Result<Router, ServeError> {
        let limits = limits.normalize(&LimitSet::default())?;
        Ok(self.build_router(limits.body_read_timeout))
    }

    /// Creates the gateway router over gRPC services in the same process and applies the configured
    /// body-read timeout. Calls reach `grpc` without a socket; `grpc_endpoint` is not used.
    pub fn into_in_process_router_with_transport_limits<S>(
        self,
        limits: ServerTransportLimits,
        grpc: S,
    ) -> Result<Router, ServeError>
    where
        S: Service<Request<GrpcBody>, Response = HttpResponse<GrpcBody>>
            + Clone
            + Send
            + Sync
            + 'static,
        S::Error: Into<GatewayError>,
        S::Future: Send + 'static,
    {
        let limits = limits.normalize(&LimitSet::default())?;
        let target = GatewayTarget::InProcess(BoxCloneSyncService::new(
            grpc.map_err(|error| Status::from_error(error.into())),
        ));
        Ok(self.build_router_for(target, limits.body_read_timeout))
    }

    fn build_router(self, body_read_timeout: Duration) -> Router {
        let target = GatewayTarget::Listener(Arc::new(ListenerTarget {
            endpoint: TransportEndpoint::from_shared(self.grpc_endpoint.clone())
                .map_err(|error| error.to_string()),
            channel: SyncMutex::new(None),
        }));
        self.build_router_for(target, body_read_timeout)
    }

    fn build_router_for(self, target: GatewayTarget, body_read_timeout: Duration) -> Router {
        Router::new()
            .route("/livez", get(livez).head(livez))
            .route("/readyz", get(readyz).head(readyz))
            .fallback(any(handle))
            .with_state(ConnectJsonState {
                target,
                bearer_token: self.bearer_token.map(|token| {
                    ConstantTimeToken::new(token.strip_prefix("Bearer ").unwrap_or(&token))
                }),
                body_read_timeout,
                max_request_bytes: self.max_request_bytes,
                probes: self.probes,
            })
            .layer(PanicContainmentLayer::new())
    }
}

impl ConnectJsonState {
    async fn channel(&self) -> Result<GatewayChannel, (StatusCode, String)> {
        let listener = match &self.target {
            GatewayTarget::InProcess(service) => return Ok(service.clone()),
            GatewayTarget::Listener(listener) => listener,
        };
        let mut channel = listener.channel.lock().await;
        let connected = match channel.as_ref() {
            Some(connected) => connected.clone(),
            None => {
                let endpoint = listener
                    .endpoint
                    .clone()
                    .map_err(|error| (StatusCode::BAD_GATEWAY, error))?;
                let connected = endpoint
                    .connect()
                    .await
                    .map_err(|error| transport_error(&error))?;
                *channel = Some(connected.clone());
                connected
            }
        };
        Ok(BoxCloneSyncService::new(
            connected.map_err(|error| Status::from_error(Box::new(error))),
        ))
    }
}

async fn livez(State(state): State<ConnectJsonState>, method: Method) -> Response {
    let Some(probes) = state.probes.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (status, body) = match probes.live().await {
        ProbeStatus::Shutdown => (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status":"shutdown"}),
        ),
        ProbeStatus::Ok | ProbeStatus::NotReady(_) => (StatusCode::OK, json!({"status":"ok"})),
    };
    let mut response = (status, Json(body)).into_response();
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
}

async fn readyz(State(state): State<ConnectJsonState>, method: Method) -> Response {
    let Some(probes) = state.probes.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let (status, body) = match probes.ready().await {
        ProbeStatus::Ok => (StatusCode::OK, json!({"status":"ok"})),
        ProbeStatus::NotReady(reasons) => (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({
                "status": "not_ready",
                "reasons": reasons.iter().map(|reason| reason.code()).collect::<Vec<_>>(),
            }),
        ),
        ProbeStatus::Shutdown => (
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"status":"not_ready","reasons":["lifecycle_shutdown"]}),
        ),
    };
    let mut response = (status, Json(body)).into_response();
    if method == Method::HEAD {
        *response.body_mut() = Body::empty();
    }
    response
}

async fn handle(State(state): State<ConnectJsonState>, request: Request<Body>) -> Response {
    let path = request.uri().path().to_owned();
    let error_response = |status: StatusCode, message: &str| {
        let message = WorkflowRoute::structured_error(&path, status, message.to_owned());
        error_response(status, &message)
    };
    let connect_json = request
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/connect+json"));
    let authorization = request
        .headers()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    if let Some(expected) = state.bearer_token.as_ref()
        && !authorization
            .as_deref()
            .is_some_and(|authorization| expected.matches_bearer(authorization))
    {
        discard_rejected_body(request.into_body(), state.body_read_timeout).await;
        return error_response(StatusCode::UNAUTHORIZED, "bearer token required");
    }
    let body = match TimeTimeout(
        state.body_read_timeout,
        to_bytes(request.into_body(), state.max_request_bytes),
    )
    .await
    {
        Ok(Ok(body)) => body,
        Ok(Err(error)) => return error_response(StatusCode::BAD_REQUEST, &error.to_string()),
        Err(_) => {
            return error_response(StatusCode::REQUEST_TIMEOUT, "request body read timed out");
        }
    };
    let value = if body.is_empty() {
        Value::Object(Map::new())
    } else {
        match serde_json::from_slice(&body) {
            Ok(value) => value,
            Err(error) => return error_response(StatusCode::BAD_REQUEST, &error.to_string()),
        }
    };
    let value = visibility_json::canonical_search_request(&path, value);
    if let Err((status, message)) = proto_json::validate_request(&path, &value) {
        return error_response(status, &message);
    }

    let result = dispatch_gateway_method(gateway_method(&path), state, authorization, value).await;
    match result {
        Ok(value) => success_response(value, connect_json),
        Err((status, message)) => error_response(status, &message),
    }
}

/// Reads a short rejected body and drops it.
///
/// HTTP/1.1 closes the connection when a response leaves its request body unread. A client that is
/// still sending the body then sees a broken connection in place of the rejection. The limits keep
/// the work for an unauthenticated caller small.
async fn discard_rejected_body(body: Body, read_timeout: Duration) {
    let _ = TimeTimeout(
        read_timeout.min(REJECTED_BODY_TIMEOUT),
        to_bytes(body, REJECTED_BODY_MAX_BYTES),
    )
    .await;
}

fn success_response(value: Value, connect_json: bool) -> Response {
    if !connect_json {
        return (StatusCode::OK, axum::Json(value)).into_response();
    }
    match serde_json::to_vec(&value) {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/connect+json")
            .body(Body::from(body))
            .unwrap_or_else(|error| {
                error_response(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string())
            }),
        Err(error) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    }
}

async fn call_engine<T, R, F, Fut>(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    call: F,
    request: T,
) -> Result<tonic::Response<R>, (StatusCode, String)>
where
    T: Message + Default + Send + 'static,
    R: Send + 'static,
    F: FnOnce(
        engine::engine_service_client::EngineServiceClient<GatewayChannel>,
        GrpcRequest<T>,
    ) -> Fut,
    Fut: FutureFuture<Output = Result<ClippyTonicResponse<R>, Status>>,
{
    let channel = state.channel().await?;
    let client = engine::engine_service_client::EngineServiceClient::new(channel);
    let request = authenticated(request, authorization)?;
    call(client, request)
        .await
        .map_err(|error| grpc_error(&error))
}

async fn call_control<T, R, F, Fut>(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    call: F,
    request: T,
) -> Result<tonic::Response<R>, (StatusCode, String)>
where
    T: Message + Default + Send + 'static,
    R: Send + 'static,
    F: FnOnce(
        control::control_service_client::ControlServiceClient<GatewayChannel>,
        GrpcRequest<T>,
    ) -> Fut,
    Fut: FutureFuture<Output = Result<ClippyTonicResponse<R>, Status>>,
{
    let channel = state.channel().await?;
    let client = control::control_service_client::ControlServiceClient::new(channel);
    let request = authenticated(request, authorization)?;
    call(client, request)
        .await
        .map_err(|error| grpc_error(&error))
}

#[cfg(feature = "code")]
async fn call_code<T, R, F, Fut>(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    call: F,
    request: T,
) -> Result<tonic::Response<R>, (StatusCode, String)>
where
    T: Message + Default + Send + 'static,
    R: Send + 'static,
    F: FnOnce(code::code_service_client::CodeServiceClient<GatewayChannel>, GrpcRequest<T>) -> Fut,
    Fut: FutureFuture<Output = Result<ClippyTonicResponse<R>, Status>>,
{
    let channel = state.channel().await?;
    let client = code::code_service_client::CodeServiceClient::new(channel);
    let request = authenticated(request, authorization)?;
    call(client, request)
        .await
        .map_err(|error| grpc_error(&error))
}

fn authenticated<T>(
    request: T,
    authorization: Option<&str>,
) -> Result<GrpcRequest<T>, (StatusCode, String)> {
    let value = authorization.ok_or((StatusCode::UNAUTHORIZED, "bearer token required".into()))?;
    let mut request = GrpcRequest::new(request);
    let metadata = MetadataValue::try_from(value)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    request.metadata_mut().insert("authorization", metadata);
    Ok(request)
}

fn grpc_error(error: &tonic::Status) -> (StatusCode, String) {
    let status = match error.code() {
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
        tonic::Code::PermissionDenied => StatusCode::FORBIDDEN,
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::AlreadyExists | tonic::Code::Aborted => StatusCode::CONFLICT,
        tonic::Code::FailedPrecondition => StatusCode::PRECONDITION_FAILED,
        tonic::Code::OutOfRange => StatusCode::RANGE_NOT_SATISFIABLE,
        tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
        tonic::Code::Cancelled => StatusCode::REQUEST_TIMEOUT,
        tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
        tonic::Code::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        tonic::Code::Unimplemented => StatusCode::NOT_IMPLEMENTED,
        tonic::Code::Internal | tonic::Code::DataLoss | tonic::Code::Unknown => {
            StatusCode::INTERNAL_SERVER_ERROR
        }
        tonic::Code::Ok => StatusCode::OK,
    };
    let message = NegotiationErrorInfo::from_status(error)
        .and_then(|info| {
            let mut envelope = FlektorError::scoped(
                "sdk",
                "CONTRACT_INCOMPATIBLE",
                ErrorPhase::Dispatch,
                error.message(),
            );
            envelope.details.insert("reason".into(), json!(info.reason));
            envelope
                .details
                .insert("expected".into(), json!(info.expected));
            envelope
                .details
                .insert("received".into(), json!(info.received));
            envelope.sanitize_for_boundary();
            serde_json::to_string(&envelope).ok()
        })
        .or_else(|| {
            error
                .metadata()
                .get_bin("flektor-error-bin")
                .and_then(|value| value.to_bytes().ok())
                .filter(|value| value.len() <= 64 * 1024)
                .and_then(|value| serde_json::from_slice::<FlektorError>(&value).ok())
                .and_then(|mut envelope| {
                    envelope.sanitize_for_boundary();
                    serde_json::to_string(&envelope).ok()
                })
        })
        .unwrap_or_else(|| error.message().to_owned());
    (status, message)
}

fn transport_error(error: &TransportError) -> (StatusCode, String) {
    (StatusCode::BAD_GATEWAY, error.to_string())
}

fn error_response(status: StatusCode, message: &str) -> Response {
    let code = match status {
        StatusCode::BAD_REQUEST => "invalid_argument",
        StatusCode::UNAUTHORIZED => "unauthenticated",
        StatusCode::FORBIDDEN => "permission_denied",
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::NOT_IMPLEMENTED => "unimplemented",
        StatusCode::CONFLICT => "aborted",
        StatusCode::PRECONDITION_FAILED => "failed_precondition",
        StatusCode::RANGE_NOT_SATISFIABLE => "out_of_range",
        StatusCode::TOO_MANY_REQUESTS => "resource_exhausted",
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => "deadline_exceeded",
        StatusCode::SERVICE_UNAVAILABLE => "unavailable",
        _ => "internal",
    };
    let envelope = serde_json::from_str::<FlektorError>(message)
        .ok()
        .map(|mut value| {
            value.sanitize_for_boundary();
            value
        })
        .or_else(|| {
            (status == StatusCode::BAD_REQUEST).then(|| {
                let mut value =
                    FlektorError::new(ErrorCode::InvalidInput, ErrorPhase::Validation, message);
                value.sanitize_for_boundary();
                value
            })
        });
    let display_message = envelope
        .as_ref()
        .map_or(message, |value| value.message.as_str());
    let mut builder = Response::builder();
    if let Some(envelope) = envelope
        .as_ref()
        .and_then(|value| serde_json::to_vec(value).ok())
    {
        builder = builder.header("flektor-error-bin", STANDARD.encode(envelope));
    }
    match serde_json::to_vec(&json!({"code": code, "message": display_message})) {
        Ok(body) => builder
            .status(status)
            .header("content-type", "application/connect+json")
            .body(Body::from(body))
            .unwrap_or_else(|error| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(json!({"error": error.to_string()})),
                )
                    .into_response()
            }),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"error": error.to_string()})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode as HttpStatusCode;
    use futures::stream::pending as StreamPending;
    use std::collections::HashMap;
    use std::collections::HashSet as CollectionsHashSet;
    use std::io::Error as IoError;
    use std::io::ErrorKind as IoErrorKind;
    use std::str::from_utf8 as StrFromUtf8;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot::channel as SyncOneshotChannel;
    use tokio::time::{Instant, timeout};
    use tonic::codegen::Bytes as CodegenBytes;

    #[cfg(flektor_embedded)]
    use std::sync::Arc;
    use std::time::Duration;

    #[cfg(flektor_embedded)]
    use async_trait::async_trait;
    use axum::body::Body;
    use axum::body::to_bytes;
    use axum::http::{Request, StatusCode};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use prost::Message;
    use serde_json::json;
    use tonic::metadata::MetadataValue;
    use tower::ServiceExt;

    use super::{GATEWAY_ROUTES, gateway_method, proto_json};
    #[cfg(flektor_embedded)]
    use crate::contracts::ports::ResourceLifecycle;
    #[cfg(flektor_embedded)]
    use crate::domain::error::CoreError;
    use crate::domain::error::{ErrorPhase, FlektorError};
    #[cfg(flektor_embedded)]
    use crate::host::builder::HostBuilder;
    use crate::transport_impl::connect_json::json_codec::to_camel_json;
    use crate::transport_impl::connect_json::{
        ConnectJsonOptions, ConnectJsonServer, MAX_REQUEST_BYTES, REJECTED_BODY_TIMEOUT,
        authenticated, control, error_response, grpc_error, router,
    };
    use crate::transport_impl::control::ControlError;
    use crate::transport_impl::engine_service::ServerTransportLimits;
    #[cfg(flektor_embedded)]
    use crate::transport_impl::probes::HostProbes;

    #[test]
    fn every_control_service_method_has_exactly_one_gateway_route() {
        let paths = proto_json::control_method_paths();
        let routes = GATEWAY_ROUTES
            .iter()
            .filter(|route| {
                route
                    .path
                    .starts_with("/flektor.control.v1.ControlService/")
            })
            .collect::<Vec<_>>();
        let unique = routes
            .iter()
            .map(|route| route.path)
            .collect::<CollectionsHashSet<_>>();

        assert_eq!(routes.len(), paths.len());
        assert_eq!(unique.len(), routes.len());
        for path in paths {
            assert!(gateway_method(&path).is_some(), "missing route {path}");
        }
        for route in GATEWAY_ROUTES.iter() {
            let (input_type, output_type) =
                proto_json::method_schema(route.path).unwrap_or_else(|| {
                    panic!("route {} has no protobuf method descriptor", route.path)
                });
            assert_eq!(
                proto_json::protobuf_message_name(route.request_type).as_deref(),
                Some(input_type),
                "route {} has a mismatched request type {}",
                route.path,
                route.request_type,
            );
            assert_eq!(
                proto_json::protobuf_message_name(route.response_type).as_deref(),
                Some(output_type),
                "route {} has a mismatched response type {}",
                route.path,
                route.response_type,
            );
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn connect_json_server_reports_open_streams_forced_at_the_deadline() {
        use std::convert::Infallible;
        use std::time::Duration;

        use axum::response::sse::{Event, Sse};
        use axum::routing::get;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};
        use tokio::time::timeout;

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let address = listener.local_addr().expect("listener address");
        let router = axum::Router::new().route(
            "/events",
            get(|| async { Sse::new(StreamPending::<Result<Event, Infallible>>()) }),
        );
        let server = ConnectJsonServer::new(listener, router, ServerTransportLimits::default())
            .expect("construct Connect JSON server");
        let (shutdown_tx, shutdown_rx) = SyncOneshotChannel();
        let server_task = tokio::spawn(server.serve_with_graceful_shutdown_and_drain_timeout(
            async move {
                let _ = shutdown_rx.await;
            },
            Duration::from_millis(25),
        ));
        let mut client = TcpStream::connect(address)
            .await
            .expect("connect to server");
        client
            .write_all(
                b"GET /events HTTP/1.1\r\nHost: localhost\r\nAccept: text/event-stream\r\nConnection: keep-alive\r\n\r\n",
            )
            .await
            .expect("send SSE request");
        let mut response = [0_u8; 128];
        let read = timeout(Duration::from_secs(1), client.read(&mut response))
            .await
            .expect("SSE response deadline")
            .expect("read SSE response");
        assert!(
            StrFromUtf8(&response[..read])
                .expect("HTTP response")
                .starts_with("HTTP/1.1 200")
        );

        shutdown_tx.send(()).expect("request shutdown");
        let result = timeout(Duration::from_secs(1), server_task)
            .await
            .expect("bounded server shutdown")
            .expect("server task join");

        assert_eq!(
            result
                .expect_err("open SSE stream exceeds drain deadline")
                .kind(),
            IoErrorKind::TimedOut
        );
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct TestGoogleRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<TestGoogleAny>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct TestGoogleAny {
        #[prost(string, tag = "1")]
        type_url: String,
        #[prost(bytes = "vec", tag = "2")]
        value: Vec<u8>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct TestGoogleErrorInfo {
        #[prost(string, tag = "1")]
        reason: String,
        #[prost(string, tag = "2")]
        domain: String,
        #[prost(map = "string, string", tag = "3")]
        metadata: HashMap<String, String>,
    }

    #[cfg(flektor_embedded)]
    struct UnavailableProbeResource;

    #[cfg(flektor_embedded)]
    #[async_trait]
    impl ResourceLifecycle for UnavailableProbeResource {
        fn name(&self) -> &str {
            "resource-name-sentinel"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            Err(CoreError::Message {
                message: "resource is unavailable".into(),
            })
        }
    }

    #[tokio::test]
    async fn connect_json_rejects_wrong_bearer_and_accepts_correct_one() {
        // Arrange
        let app = router(ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: Some("sensitive-token".into()),
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        });
        let wrong = Request::builder()
            .uri("/unknown")
            .header("authorization", "Bearer different-token")
            .body(Body::empty())
            .expect("request");
        let correct = Request::builder()
            .uri("/unknown")
            .header("authorization", "Bearer sensitive-token")
            .body(Body::empty())
            .expect("request");

        // Act
        let rejected = app
            .clone()
            .oneshot(wrong)
            .await
            .expect("HTTP response")
            .status();
        let accepted = app.oneshot(correct).await.expect("HTTP response").status();

        // Assert
        assert_eq!(rejected, StatusCode::UNAUTHORIZED);
        assert_eq!(accepted, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn connect_json_rejection_reaches_a_client_that_is_still_sending_its_body() {
        // Arrange
        let app = router(ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: Some("sensitive-token".into()),
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let mut client = TcpStream::connect(address).await.expect("connection");
        let head = "POST /unknown HTTP/1.1\r\nhost: localhost\r\nauthorization: Bearer wrong\r\n\
                    connection: close\r\ncontent-length: 4\r\n\r\n";

        // Act
        client.write_all(head.as_bytes()).await.expect("head");
        let early = timeout(Duration::from_millis(100), client.readable()).await;
        client.write_all(b"{ }\n").await.expect("body");
        let mut response = String::new();
        client
            .read_to_string(&mut response)
            .await
            .expect("complete response");
        server.abort();

        // Assert
        assert!(
            early.is_err(),
            "the server answered before it read the body"
        );
        assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        assert!(response.contains("unauthenticated"));
    }

    #[tokio::test(start_paused = true)]
    async fn connect_json_does_not_wait_for_a_stalled_rejected_body() {
        // Arrange
        let app = router(ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: Some("sensitive-token".into()),
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        });
        let request = Request::builder()
            .uri("/unknown")
            .body(Body::from_stream(
                StreamPending::<Result<Vec<u8>, IoError>>(),
            ))
            .expect("request");
        let started = Instant::now();

        // Act
        let response = app.oneshot(request).await.expect("HTTP response");

        // Assert
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(started.elapsed() <= REJECTED_BODY_TIMEOUT + Duration::from_millis(10));
    }

    #[tokio::test(start_paused = true)]
    async fn connect_json_applies_the_configured_body_read_timeout() {
        // Arrange
        let app = ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: None,
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        }
        .into_router_with_transport_limits(ServerTransportLimits {
            body_read_timeout: Duration::from_secs(2),
            ..ServerTransportLimits::default()
        })
        .expect("router limits");
        let body = Body::from_stream(StreamPending::<Result<Vec<u8>, IoError>>());
        let request = Request::builder()
            .uri("/unknown")
            .body(body)
            .expect("request");

        // Act
        let response = app.oneshot(request).await.expect("HTTP response");

        // Assert
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    }

    #[tokio::test]
    #[cfg(flektor_embedded)]
    async fn livez_and_readyz_respond_with_documented_bodies_and_methods() {
        // Arrange
        let mut host = HostBuilder::in_memory().build().expect("in-memory host");
        let probes = Arc::new(HostProbes::new(host.readiness_handle()));
        let app = router(ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: Some("probe-token-sentinel".into()),
            max_request_bytes: 1,
            probes: Some(probes),
        });
        let live = Request::builder()
            .uri("/livez")
            .body(Body::from("oversized-body"))
            .expect("liveness request");
        let built_ready = Request::builder()
            .uri("/readyz")
            .body(Body::empty())
            .expect("readiness request");

        // Act
        let live = app.clone().oneshot(live).await.expect("liveness response");
        let live_status = live.status();
        let built_ready = app
            .clone()
            .oneshot(built_ready)
            .await
            .expect("readiness response");
        let built_status = built_ready.status();
        let built_body = to_bytes(built_ready.into_body(), 1024)
            .await
            .expect("readiness body");
        host.start().expect("start host");
        let started_ready = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .expect("started readiness request"),
            )
            .await
            .expect("started readiness response");
        let started_status = started_ready.status();
        let started_body = to_bytes(started_ready.into_body(), 1024)
            .await
            .expect("started readiness body");
        let head = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("HEAD")
                    .uri("/readyz")
                    .body(Body::empty())
                    .expect("head request"),
            )
            .await
            .expect("head response");
        let head_status = head.status();
        let head_body = to_bytes(head.into_body(), 1024).await.expect("head body");
        host.quiesce().expect("quiesce host");
        let draining_live = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/livez")
                    .body(Body::empty())
                    .expect("draining liveness request"),
            )
            .await
            .expect("draining liveness response");
        let draining_live_status = draining_live.status();
        let draining_ready = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .expect("draining readiness request"),
            )
            .await
            .expect("draining readiness response");
        let draining_ready_status = draining_ready.status();
        let draining_ready_body = to_bytes(draining_ready.into_body(), 1024)
            .await
            .expect("draining body");
        host.shutdown(Duration::ZERO).await.expect("shutdown host");
        let shutdown_live = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/livez")
                    .body(Body::empty())
                    .expect("shutdown liveness request"),
            )
            .await
            .expect("shutdown liveness response");
        let shutdown_live_status = shutdown_live.status();
        let shutdown_live_body = to_bytes(shutdown_live.into_body(), 1024)
            .await
            .expect("shutdown body");
        let unsupported = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/readyz")
                    .body(Body::from("ignored"))
                    .expect("unsupported method request"),
            )
            .await
            .expect("unsupported method response");

        // Assert
        assert_eq!(live_status, StatusCode::OK);
        assert_eq!(built_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&built_body).expect("built body JSON"),
            json!({"status":"not_ready","reasons":["lifecycle_built"]})
        );
        assert_eq!(started_status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&started_body).expect("started body JSON"),
            json!({"status":"ok"})
        );
        assert_eq!(head_status, StatusCode::OK);
        assert!(head_body.is_empty());
        assert_eq!(draining_live_status, StatusCode::OK);
        assert_eq!(draining_ready_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&draining_ready_body)
                .expect("draining readiness JSON"),
            json!({"status":"not_ready","reasons":["lifecycle_draining"]})
        );
        assert_eq!(shutdown_live_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&shutdown_live_body)
                .expect("shutdown liveness JSON"),
            json!({"status":"shutdown"})
        );
        assert_eq!(unsupported.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[tokio::test]
    #[cfg(flektor_embedded)]
    async fn probe_responses_do_not_contain_tokens_or_resource_names() {
        // Arrange
        let resource = Arc::new(UnavailableProbeResource);
        let mut host = HostBuilder::in_memory()
            .resource(resource)
            .build()
            .expect("host with unavailable resource");
        host.start().expect("start host");
        let app = router(ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:1".into(),
            bearer_token: Some("probe-token-sentinel".into()),
            max_request_bytes: 1,
            probes: Some(Arc::new(HostProbes::new(host.readiness_handle()))),
        });

        // Act
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::from("probe-token-sentinel"))
                    .expect("probe request"),
            )
            .await
            .expect("probe response");
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024)
            .await
            .expect("probe body");
        let body = String::from_utf8(body.to_vec()).expect("UTF-8 probe response");

        // Assert
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("resource_unhealthy"));
        assert!(!body.contains("probe-token-sentinel"));
        assert!(!body.contains("resource-name-sentinel"));
    }

    #[test]
    fn connect_json_options_debug_redacts_bearer_token() {
        // Arrange
        let options = ConnectJsonOptions {
            grpc_endpoint: "http://127.0.0.1:50051".into(),
            bearer_token: Some("sensitive-token".into()),
            max_request_bytes: MAX_REQUEST_BYTES,
            probes: None,
        };

        // Act
        let debug = format!("{options:?}");

        // Assert
        assert!(!debug.contains("sensitive-token"));
    }

    #[test]
    fn authenticated_rejects_missing_bearer() {
        let result = authenticated((), None);

        assert_eq!(
            result.expect_err("missing bearer").0,
            HttpStatusCode::UNAUTHORIZED
        );
    }

    #[test]
    fn authenticated_forwards_bearer_metadata() {
        let request = authenticated((), Some("Bearer token")).expect("authenticated request");

        assert_eq!(
            request.metadata().get("authorization"),
            Some(&MetadataValue::try_from("Bearer token").expect("metadata"))
        );
    }

    #[tokio::test]
    async fn connect_json_preserves_not_found_status_from_control_service() {
        // Arrange
        let status = tonic::Status::not_found("execution was not found");

        // Act
        let (http_status, message) = grpc_error(&status);
        let response = error_response(http_status, &message);
        let body = to_bytes(response.into_body(), 1024)
            .await
            .expect("error body");
        let error: serde_json::Value = serde_json::from_slice(&body).expect("error JSON");

        // Assert
        assert_eq!(http_status, StatusCode::NOT_FOUND);
        assert_eq!(error["code"], "not_found");
        assert_eq!(error["message"], "execution was not found");
    }

    #[tokio::test]
    async fn connect_json_preserves_semantic_error_metadata() {
        let (status, message) =
            grpc_error(&ControlError::capability_unavailable("http.request").into());
        let response = error_response(status, &message);
        let header = response
            .headers()
            .get("flektor-error-bin")
            .expect("semantic metadata");
        let envelope: serde_json::Value =
            serde_json::from_slice(&STANDARD.decode(header.as_bytes()).expect("base64"))
                .expect("envelope");
        assert_eq!(envelope["code"], "CAPABILITY_UNAVAILABLE");
        assert_eq!(envelope["scope"], "engine");
        let body = to_bytes(response.into_body(), 4096).await.expect("body");
        let wire: serde_json::Value = serde_json::from_slice(&body).expect("Connect JSON");
        assert_eq!(wire["code"], "invalid_argument");
        assert_eq!(wire["message"], envelope["message"]);
    }

    #[tokio::test]
    async fn connect_json_error_envelopes_keep_classification_and_redact_values() {
        let mut envelope = FlektorError::scoped(
            "engine",
            "CAPABILITY_UNAVAILABLE",
            ErrorPhase::Dispatch,
            "authorization=boundary-secret",
        );
        envelope.message = "authorization=boundary-secret".into();
        envelope
            .details
            .insert("authorization".into(), json!("Bearer boundary-secret"));
        let encoded = serde_json::to_vec(&envelope).expect("error envelope");
        let mut status = tonic::Status::unavailable("provider unavailable");
        status
            .metadata_mut()
            .insert_bin("flektor-error-bin", MetadataValue::from_bytes(&encoded));

        let (http_status, message) = grpc_error(&status);
        let response = error_response(http_status, &message);
        let header = response
            .headers()
            .get("flektor-error-bin")
            .expect("semantic envelope header");
        let decoded: serde_json::Value =
            serde_json::from_slice(&STANDARD.decode(header.as_bytes()).expect("base64 envelope"))
                .expect("redacted envelope");
        let body = to_bytes(response.into_body(), 4096).await.expect("body");
        let wire: serde_json::Value = serde_json::from_slice(&body).expect("Connect JSON");

        assert_eq!(http_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(decoded["code"], "CAPABILITY_UNAVAILABLE");
        assert_eq!(decoded["category"], "unavailable");
        assert_eq!(wire["code"], "unavailable");
        assert!(!decoded.to_string().contains("boundary-secret"));
        assert!(!wire.to_string().contains("boundary-secret"));
    }

    #[tokio::test]
    async fn connect_json_projects_typed_negotiation_error_for_sdk_connections() {
        // Arrange
        let expected = "sha256:current";
        let received = "sha256:previous";
        let error_info = TestGoogleErrorInfo {
            reason: "CONTRACT_DIGEST_MISMATCH".into(),
            domain: "flektor.io".into(),
            metadata: HashMap::from([
                ("expected".into(), expected.into()),
                ("received".into(), received.into()),
            ]),
        };
        let rpc_status = TestGoogleRpcStatus {
            code: 9,
            message: "worker contract digest does not match the engine".into(),
            details: vec![TestGoogleAny {
                type_url: "type.googleapis.com/google.rpc.ErrorInfo".into(),
                value: error_info.encode_to_vec(),
            }],
        };
        let status = tonic::Status::with_details(
            tonic::Code::FailedPrecondition,
            rpc_status.message.clone(),
            CodegenBytes::from(rpc_status.encode_to_vec()),
        );

        // Act
        let (http_status, message) = grpc_error(&status);
        let response = error_response(http_status, &message);
        let header = response
            .headers()
            .get("flektor-error-bin")
            .expect("typed semantic error header");
        let envelope: serde_json::Value = serde_json::from_slice(
            &STANDARD
                .decode(header.as_bytes())
                .expect("base64 error header"),
        )
        .expect("semantic error envelope");

        // Assert
        assert_eq!(http_status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(envelope["code"], "CONTRACT_INCOMPATIBLE");
        assert_eq!(envelope["details"]["reason"], "CONTRACT_DIGEST_MISMATCH");
        assert_eq!(envelope["details"]["expected"], expected);
        assert_eq!(envelope["details"]["received"], received);
    }

    #[test]
    fn an_invalid_request_explains_itself_in_the_semantic_envelope() {
        // Arrange
        let status = tonic::Status::invalid_argument("control reason is required");

        // Act
        let (http_status, message) = grpc_error(&status);
        let response = error_response(http_status, &message);

        // Assert
        let header = response
            .headers()
            .get("flektor-error-bin")
            .expect("semantic envelope header");
        let envelope: serde_json::Value =
            serde_json::from_slice(&STANDARD.decode(header.as_bytes()).expect("base64"))
                .expect("envelope");
        assert_eq!(envelope["code"], "INVALID_INPUT");
        assert_eq!(envelope["message"], "control reason is required");
    }

    #[tokio::test]
    async fn connect_json_ignores_invalid_semantic_metadata() {
        let mut status = tonic::Status::unavailable("provider unavailable");
        status
            .metadata_mut()
            .insert_bin("flektor-error-bin", MetadataValue::from_bytes(b"invalid"));
        let (code, message) = grpc_error(&status);
        let response = error_response(code, &message);
        assert!(!response.headers().contains_key("flektor-error-bin"));
        let body = to_bytes(response.into_body(), 4096).await.expect("body");
        let wire: serde_json::Value = serde_json::from_slice(&body).expect("Connect JSON");
        assert_eq!(wire["code"], "unavailable");
        assert_eq!(wire["message"], "provider unavailable");
    }

    #[test]
    fn protobuf_json_encodes_control_bytes_fields_as_base64() {
        let timeline = to_camel_json(control::TimelineEntry {
            redacted_details_json: br#"{}"#.to_vec(),
            ..Default::default()
        })
        .expect("timeline JSON");
        let replay = to_camel_json(control::ExportReplayResponse {
            replay_json: br#"[]"#.to_vec(),
            ..Default::default()
        })
        .expect("replay JSON");
        let restart = to_camel_json(control::PreviewRestartResponse {
            preview_json: br#"{}"#.to_vec(),
        })
        .expect("restart JSON");
        let reset = to_camel_json(control::PreviewResetResponse {
            preview_json: br#"{}"#.to_vec(),
        })
        .expect("reset JSON");
        let policy = to_camel_json(control::EvaluatePolicyBatchResponse {
            report_json: br#"{}"#.to_vec(),
        })
        .expect("policy JSON");

        assert_eq!(timeline["redactedDetailsJson"], json!("e30="));
        assert_eq!(replay["replayJson"], json!("W10="));
        assert_eq!(restart["previewJson"], json!("e30="));
        assert_eq!(reset["previewJson"], json!("e30="));
        assert_eq!(policy["reportJson"], json!("e30="));
    }

    #[test]
    fn protobuf_json_encodes_nested_control_bytes_fields_as_base64() {
        let timeline = to_camel_json(control::ListTimelineResponse {
            entries: vec![control::TimelineEntry {
                redacted_details_json: br#"{}"#.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .expect("timeline response JSON");

        assert_eq!(timeline["entries"][0]["redactedDetailsJson"], json!("e30="));
    }

    #[test]
    fn protobuf_json_uses_proto3_integer_enum_and_oneof_shapes() {
        let response_value = control::GetScheduleReceiptResponse {
            receipt: Some(
                control::get_schedule_receipt_response::Receipt::WriteReceipt(
                    control::ScheduleWriteReceipt {
                        schedule_id: "schedule-1".into(),
                        revision: 9,
                        status: 1,
                        duplicate: false,
                        expected_revision: Some(8),
                        principal: None,
                    },
                ),
            ),
        };
        let response = to_camel_json(response_value).expect("schedule receipt JSON");

        assert_eq!(response["writeReceipt"]["revision"], "9");
        assert_eq!(response["writeReceipt"]["expectedRevision"], "8");
        assert_eq!(response["writeReceipt"]["status"], "SCHEDULE_STATUS_ACTIVE");
        assert!(response.get("receipt").is_none());
    }
}
