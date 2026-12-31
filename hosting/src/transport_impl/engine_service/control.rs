use crate::contracts::host::{
    DiagnosticSeverity, HostDiagnosticCode, HostMode, HostReadiness, ReadinessDiagnostic,
};
use crate::core_runtime::internal::{DEFAULT_MAX_CONTROL_PAGE_SIZE, DEFAULT_MAX_REQUEST_BYTES};
use crate::domain::context::ProductScope;
use crate::domain::state::{PendingGate, PendingGateState};
use crate::domain::workflow::WorkflowStatus;
use crate::engine_core::internal::ExecutionRef as CoreExecutionRef;
use crate::engine_core::internal::{
    ControlScope, CoreError, ErrorCode, ErrorPhase, ExecutionControlRequest, FlektorError,
    PendingAdmissionState, PendingExecutionStatus,
};
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::error::Error as StdError;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
};
use tonic::{
    Request, Response as GrpcResponse, Status,
    metadata::{Binary, MetadataMap, MetadataValue},
    transport::Server,
};

use crate::transport_impl::panic_containment::PanicContainmentLayer;
use crate::transport_impl::{ServeError, ServerTransportLimits, validate_listener};

use crate::contracts::ports::PendingGateReceipt;
use crate::transport_impl::flektor_control_v1 as pb;
use flektor_contracts::ports::{DEFAULT_VISIBILITY_QUERY_PAGE_SIZE, VerifiedIdentity};

pub use crate::transport_impl::flektor_control_v1::{
    ApplyMigrationRequest, ArchiveRestoreReceipt, ArchiveScope, ArchivedExecutionSummary,
    BackfillScheduleRequest, BatchItem, BatchSelector, BatchWarning, Cancel, CancelHumanTask,
    ChangeScheduleStateRequest, CommandReceipt, CommandStatus, CompleteHumanTask, ControlAction,
    ControlInfoRequest, ControlInfoResponse, CountExecutionsRequest, CountExecutionsResponse,
    CreateScheduleRequest, Dequeue, EvaluatePolicyBatchRequest, EvaluatePolicyBatchResponse,
    ExecutionDetail, ExecutionEvent, ExecutionRef, ExecutionSummary, ExplainReadinessRequest,
    ExplainReadinessResponse, ExportReplayRequest, ExportReplayResponse,
    GetArchivedExecutionRequest, GetArchivedExecutionResponse, GetControlReceiptRequest,
    GetExecutionRequest, GetMigrationReceiptRequest, GetPendingExecutionStatusRequest,
    GetScheduleRequest, HoldPendingGateRequest, HostCapabilityDescriptor, HostCapabilityState,
    HostDescriptor, HumanPrincipal, ListExecutionsRequest, ListExecutionsResponse,
    ListSchedulesRequest, ListSchedulesResponse, ListTimelineRequest, ListTimelineResponse,
    MigrationReceiptResponse, Pause, PendingExecutionStatus as PendingExecutionStatusMessage,
    PendingGate as PendingGateMessage, PendingGateReceipt as PendingGateReceiptMessage,
    PluginPackageSummary, PolicyAssetRef, PolicyInput, PreviewBatchRequest, PreviewBatchResponse,
    PreviewResetRequest, PreviewResetResponse, PreviewRestartRequest, PreviewRestartResponse,
    PublishEventRequest, PublishEventResponse, QueryArchiveRequest, QueryArchiveResponse,
    QueryExecutionsRequest, QueryExecutionsResponse, RegisterGraphWorkflowRequest, RejectHumanTask,
    ReleasePendingGateRequest, RerunFrom, Reschedule, ResetToPoint, ResetToPointRequest,
    RestartAsNew, RestartAsNewRequest, RestartDeriveSelector, RestartFromPrefix, RestartReceipt,
    RestoreArchiveRequest, RestoreArchiveResponse, Resume, ResumeFromBreakpoint, ResumeSaga,
    RuntimeProfileBinding, RuntimeProfileSelector, ScheduleOccurrencesReceipt, ScheduleRecord,
    ScheduleWriteReceipt, Scope, SetCaptureRequest, SetCaptureResponse, StartExecutionRequest,
    StartExecutionResponse, StartNodeTestRequest, StartNodeTestResponse, SubmitControlRequest,
    Terminal, TimelineEntry, TriggerScheduleRequest, UnregisterWorkflowRequest,
    UnregisterWorkflowResponse, UpdateScheduleRequest, ValidateGraphWorkflowRequest,
    ValidationDiagnostic, ValidationReportResponse, WakeWait, WatchExecutionRequest,
    WorkflowRegistrationResponse, control_action, control_service_client, control_service_server,
    execution_event,
};

pub const CONTROL_PROTOCOL: &str = "flektor.control.v1";
pub const CONTROL_VERSION: &str = "v1";
pub const MAX_CONTROL_PAGE_SIZE: u32 = DEFAULT_MAX_CONTROL_PAGE_SIZE as u32;
pub const MAX_START_EXECUTION_BYTES: usize = DEFAULT_MAX_REQUEST_BYTES as usize;
const HOST_DESCRIPTOR_VERSION: &str = "1.0.0";
const REQUIRED_HOST_CAPABILITIES: [&str; 4] = [
    "durable_storage.v1",
    "execution_coordination.v1",
    "durable_activation.v1",
    "scheduler.v1",
];

#[doc(hidden)]
pub fn host_descriptor(
    readiness: &HostReadiness,
    durable_activation_required: bool,
    durable_activation_configured: bool,
    migration_apply_available: bool,
) -> HostDescriptor {
    let in_memory = readiness.mode == HostMode::InMemory;
    let mut capabilities = vec![
        host_capability(
            "durable_storage.v1",
            if in_memory {
                HostCapabilityState::Unavailable
            } else {
                readiness_state(
                    readiness,
                    &[
                        HostDiagnosticCode::MissingExecutionStore,
                        HostDiagnosticCode::MissingStateStore,
                        HostDiagnosticCode::InsufficientPersistenceCapability,
                        HostDiagnosticCode::UnhealthyResource,
                    ],
                )
            },
            capability_diagnostics(
                readiness,
                &[
                    HostDiagnosticCode::MissingExecutionStore,
                    HostDiagnosticCode::MissingStateStore,
                    HostDiagnosticCode::InsufficientPersistenceCapability,
                    HostDiagnosticCode::UnhealthyResource,
                ],
                in_memory.then_some("in-memory host mode does not provide durable storage"),
            ),
        ),
        host_capability(
            "execution_coordination.v1",
            if in_memory {
                HostCapabilityState::Unavailable
            } else {
                readiness_state(
                    readiness,
                    &[
                        HostDiagnosticCode::MissingEngineMembership,
                        HostDiagnosticCode::MissingExecutionStore,
                        HostDiagnosticCode::UnhealthyResource,
                    ],
                )
            },
            capability_diagnostics(
                readiness,
                &[
                    HostDiagnosticCode::MissingEngineMembership,
                    HostDiagnosticCode::MissingExecutionStore,
                    HostDiagnosticCode::UnhealthyResource,
                ],
                in_memory.then_some("in-memory host mode does not provide durable coordination"),
            ),
        ),
        host_capability(
            "durable_activation.v1",
            if durable_activation_configured {
                readiness_state(readiness, &[HostDiagnosticCode::UnhealthyResource])
            } else {
                HostCapabilityState::Unavailable
            },
            capability_diagnostics(
                readiness,
                &[HostDiagnosticCode::UnhealthyResource],
                (!durable_activation_configured)
                    .then_some("durable activation broker is not configured"),
            ),
        ),
        host_capability(
            "scheduler.v1",
            if in_memory {
                HostCapabilityState::Unavailable
            } else {
                readiness_state(
                    readiness,
                    &[
                        HostDiagnosticCode::MissingJobQueue,
                        HostDiagnosticCode::MissingJobConsumer,
                        HostDiagnosticCode::UnhealthyResource,
                    ],
                )
            },
            capability_diagnostics(
                readiness,
                &[
                    HostDiagnosticCode::MissingJobQueue,
                    HostDiagnosticCode::MissingJobConsumer,
                    HostDiagnosticCode::UnhealthyResource,
                ],
                in_memory.then_some("in-memory host mode does not provide durable scheduling"),
            ),
        ),
        host_capability(
            "execution_migration.v1",
            if migration_apply_available {
                HostCapabilityState::Available
            } else {
                HostCapabilityState::Unavailable
            },
            if migration_apply_available {
                Vec::new()
            } else {
                vec!["durable execution store does not support migration apply".into()]
            },
        ),
        host_capability(
            "backup_recovery.v1",
            HostCapabilityState::Unavailable,
            vec!["backup and recovery policy is host-managed".into()],
        ),
        host_capability(
            "observability.logs.v1",
            HostCapabilityState::Unavailable,
            vec!["structured host log export is not configured".into()],
        ),
        host_capability(
            "observability.metrics.v1",
            HostCapabilityState::Unavailable,
            vec!["host metrics export is not configured".into()],
        ),
        host_capability(
            "observability.tracing.v1",
            HostCapabilityState::Unavailable,
            vec!["host tracing export is not configured".into()],
        ),
    ];
    capabilities.extend(optional_capability_descriptors(readiness));
    let required_capabilities = REQUIRED_HOST_CAPABILITIES
        .iter()
        .filter(|required| **required != "durable_activation.v1" || durable_activation_required)
        .map(|value| (*value).to_string())
        .collect::<Vec<_>>();
    let ready = readiness.ready
        && required_capabilities.iter().all(|required| {
            capabilities.iter().any(|capability| {
                capability.id == *required
                    && capability.state == HostCapabilityState::Available as i32
            })
        });
    let diagnostics = readiness
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.as_str().to_string())
        .take(8)
        .collect();
    HostDescriptor {
        version: HOST_DESCRIPTOR_VERSION.into(),
        capabilities,
        ready,
        required_capabilities,
        diagnostics,
        profile: None,
    }
}

fn host_capability(
    id: &str,
    state: HostCapabilityState,
    diagnostics: Vec<String>,
) -> HostCapabilityDescriptor {
    let diagnostics = diagnostics.into_iter().take(4).collect::<Vec<_>>();
    let evidence = format!(
        "{id}\n{HOST_DESCRIPTOR_VERSION}\n{state:?}\n{}",
        diagnostics.join("\n")
    );
    let digest = Sha256::digest(evidence.as_bytes());
    HostCapabilityDescriptor {
        id: id.into(),
        version: HOST_DESCRIPTOR_VERSION.into(),
        state: state as i32,
        evidence_digest: format!("sha256:{}", hex::encode(digest)),
        diagnostics,
    }
}

fn readiness_state(readiness: &HostReadiness, codes: &[HostDiagnosticCode]) -> HostCapabilityState {
    if readiness.diagnostics.iter().any(|diagnostic| {
        codes.contains(&diagnostic.code) && diagnostic.severity == DiagnosticSeverity::Error
    }) {
        HostCapabilityState::Unavailable
    } else if readiness.diagnostics.iter().any(|diagnostic| {
        codes.contains(&diagnostic.code) && diagnostic.severity == DiagnosticSeverity::Warning
    }) {
        HostCapabilityState::Degraded
    } else {
        HostCapabilityState::Available
    }
}

fn optional_capability_descriptors(readiness: &HostReadiness) -> Vec<HostCapabilityDescriptor> {
    let mut grouped = BTreeMap::<&str, Vec<&ReadinessDiagnostic>>::new();
    for diagnostic in &readiness.diagnostics {
        if diagnostic.component == "capability-provider"
            && diagnostic.code == HostDiagnosticCode::MissingService
        {
            grouped
                .entry(&diagnostic.selector)
                .or_default()
                .push(diagnostic);
        }
    }
    grouped
        .into_iter()
        .map(|(capability, diagnostics)| {
            let state = if diagnostics
                .iter()
                .any(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
            {
                HostCapabilityState::Unavailable
            } else {
                HostCapabilityState::Degraded
            };
            let codes = diagnostics
                .iter()
                .map(|diagnostic| diagnostic.code.as_str().to_owned())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            host_capability(capability, state, codes)
        })
        .collect()
}

fn capability_diagnostics(
    readiness: &HostReadiness,
    codes: &[HostDiagnosticCode],
    fallback: Option<&str>,
) -> Vec<String> {
    let mut diagnostics = readiness
        .diagnostics
        .iter()
        .filter(|diagnostic| codes.contains(&diagnostic.code))
        .map(|diagnostic| diagnostic.code.as_str().to_string())
        .take(4)
        .collect::<Vec<_>>();
    if diagnostics.is_empty()
        && let Some(fallback) = fallback
    {
        diagnostics.push(fallback.into());
    }
    diagnostics
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlErrorCode {
    InvalidArgument,
    Unauthenticated,
    PermissionDenied,
    NotFound,
    Conflict,
    HistoryGap,
    ResourceExhausted,
    Unavailable,
    DeadlineExceeded,
    Internal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlError {
    pub code: ControlErrorCode,
    pub message: String,
    pub envelope: Box<FlektorError>,
}

impl ControlError {
    #[doc(hidden)]
    pub fn from_core(error: &CoreError, phase: ErrorPhase) -> Self {
        let mut envelope = FlektorError::from_core(error, phase);
        envelope.sanitize_for_boundary();
        let code = match error {
            CoreError::ScheduleNotFound => ControlErrorCode::NotFound,
            CoreError::ScheduleRevisionConflict { .. } => ControlErrorCode::Conflict,
            CoreError::ScheduleTriggerConflict => ControlErrorCode::Conflict,
            CoreError::ScheduleBackfillBusy => ControlErrorCode::Unavailable,
            CoreError::SchedulesUnavailable => ControlErrorCode::Unavailable,
            CoreError::MessageTargetNotFound
            | CoreError::MessageUpdateNotFound
            | CoreError::CommandNotFound { .. } => ControlErrorCode::NotFound,
            CoreError::MessageTargetTerminal
            | CoreError::MessageIdempotencyConflict
            | CoreError::WorkflowVersionDisabled { .. }
            | CoreError::WorkflowVersionTagInUse
            | CoreError::WorkflowRegistrationConflict
            | CoreError::AdminRevisionConflict { .. } => ControlErrorCode::Conflict,
            CoreError::MessageInflightLimitExceeded { .. }
            | CoreError::MessagePayloadTooLarge { .. }
            | CoreError::HostExecutionAdmissionFull { .. } => ControlErrorCode::ResourceExhausted,
            CoreError::MessageHandlerUnavailable | CoreError::DurableAuthorityRequired => {
                ControlErrorCode::Unavailable
            }
            CoreError::HistoryNotRetained { .. } => ControlErrorCode::Unavailable,
            CoreError::AuthorizationDenied { .. } => ControlErrorCode::PermissionDenied,
            CoreError::MigrationNotAvailable => ControlErrorCode::Unavailable,
            CoreError::MigrationPlanStale | CoreError::MigrationBlocked => {
                ControlErrorCode::Conflict
            }
            CoreError::MigrationCommandConflict | CoreError::MigrationFenceStale => {
                ControlErrorCode::Conflict
            }
            CoreError::MigrationUnsupported => ControlErrorCode::Unavailable,
            _ => ControlErrorCode::InvalidArgument,
        };
        Self {
            code,
            message: envelope.message.clone(),
            envelope: Box::new(envelope),
        }
    }

    pub fn new(code: ControlErrorCode, message: impl Into<String>) -> Self {
        let message = message.into();
        let mut envelope = FlektorError::new(code.error_code(), code.error_phase(), message);
        envelope.sanitize_for_boundary();
        Self {
            code,
            message: envelope.message.clone(),
            envelope: Box::new(envelope),
        }
    }

    pub fn with_stable_error_code(
        code: ControlErrorCode,
        error_code: ErrorCode,
        message: impl Into<String>,
    ) -> Self {
        let mut error = Self::new(code, message);
        error.envelope = Box::new(FlektorError::new(
            error_code,
            error.code.error_phase(),
            error.message.clone(),
        ));
        error
    }

    pub fn capability_unavailable(capability: &str) -> Self {
        let message = format!("required capability {capability} is unavailable");
        let mut error = Self::new(ControlErrorCode::InvalidArgument, message.clone());
        error.envelope = Box::new(FlektorError::new(
            ErrorCode::CapabilityUnavailable,
            ErrorPhase::Validation,
            message,
        ));
        error
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ControlErrorCode::InvalidArgument, message)
    }
}

impl ControlErrorCode {
    fn error_code(&self) -> ErrorCode {
        match self {
            Self::InvalidArgument => ErrorCode::InvalidInput,
            Self::Unauthenticated | Self::PermissionDenied => ErrorCode::AuthorizationDenied,
            Self::NotFound => ErrorCode::ExecutionNotFound,
            Self::Conflict => ErrorCode::ExecutionConflict,
            Self::HistoryGap => ErrorCode::JournalRangeUnavailable,
            Self::ResourceExhausted => ErrorCode::BatchLimitExceeded,
            Self::Unavailable => ErrorCode::AdapterFailed,
            Self::DeadlineExceeded => ErrorCode::DeadlineExpired,
            Self::Internal => ErrorCode::Internal,
        }
    }

    fn error_phase(&self) -> ErrorPhase {
        match self {
            Self::InvalidArgument => ErrorPhase::Validation,
            Self::Unauthenticated | Self::PermissionDenied => ErrorPhase::Planning,
            Self::NotFound | Self::Conflict | Self::HistoryGap => ErrorPhase::Planning,
            Self::ResourceExhausted => ErrorPhase::Planning,
            Self::Unavailable | Self::Internal => ErrorPhase::Dispatch,
            Self::DeadlineExceeded => ErrorPhase::Dispatch,
        }
    }
}

impl Display for ControlError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.message)
    }
}

impl StdError for ControlError {}

impl From<ControlError> for Status {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: error envelopes are JSON serializable."
    )]
    fn from(error: ControlError) -> Self {
        let grpc_code = match error.code {
            ControlErrorCode::InvalidArgument => tonic::Code::InvalidArgument,
            ControlErrorCode::Unauthenticated => tonic::Code::Unauthenticated,
            ControlErrorCode::PermissionDenied => tonic::Code::PermissionDenied,
            ControlErrorCode::NotFound => tonic::Code::NotFound,
            ControlErrorCode::Conflict => tonic::Code::Aborted,
            ControlErrorCode::HistoryGap => tonic::Code::OutOfRange,
            ControlErrorCode::ResourceExhausted => tonic::Code::ResourceExhausted,
            ControlErrorCode::Unavailable => tonic::Code::Unavailable,
            ControlErrorCode::DeadlineExceeded => tonic::Code::DeadlineExceeded,
            ControlErrorCode::Internal => tonic::Code::Internal,
        };
        let mut envelope = error.envelope;
        envelope.sanitize_for_boundary();
        let envelope =
            serde_json::to_vec(envelope.as_ref()).expect("error envelopes are JSON serializable");
        let mut metadata = MetadataMap::new();
        let metadata_value: MetadataValue<Binary> = MetadataValue::from_bytes(&envelope);
        metadata.insert_bin("flektor-error-bin", metadata_value);
        Status::with_metadata(grpc_code, error.message, metadata)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ControlRequestContext {
    pub authorization: Option<String>,
}

pub type ControlEventStream =
    Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, ControlError>> + Send>>;

pub(super) fn validate_archive_query_request(
    mut request: pb::QueryArchiveRequest,
) -> Result<pb::QueryArchiveRequest, Status> {
    archive_scope_from(request.scope.clone())?;
    if request.page_size == 0 {
        request.page_size = 50;
    }
    if !(1..=100).contains(&request.page_size)
        || request.cursor.len() > 2048
        || request.workflow_id.len() > 256
        || request.archive_id.len() > 256
    {
        return Err(Status::invalid_argument("archive query is invalid"));
    }
    let after = archive_time(&request.archived_after)?;
    let before = archive_time(&request.archived_before)?;
    if after
        .zip(before)
        .is_some_and(|(after, before)| after >= before)
    {
        return Err(Status::invalid_argument("archive query is invalid"));
    }
    if !request.terminal_status.is_empty()
        && match request.terminal_status.parse::<WorkflowStatus>() {
            Ok(status) => !status.is_terminal(),
            Err(_) => true,
        }
    {
        return Err(Status::invalid_argument("archive query is invalid"));
    }
    Ok(request)
}

pub(super) fn validate_archived_execution_request(
    request: pb::GetArchivedExecutionRequest,
) -> Result<pb::GetArchivedExecutionRequest, Status> {
    archive_scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    Ok(request)
}

pub(super) fn validate_restore_archive_request(
    request: pb::RestoreArchiveRequest,
) -> Result<pb::RestoreArchiveRequest, Status> {
    archive_scope_from(request.scope.clone())?;
    execution_from(request.execution.clone())?;
    if request.command_id.trim().is_empty() || request.command_id.len() > 256 {
        return Err(Status::invalid_argument(
            "archive restore command is invalid",
        ));
    }
    Ok(request)
}

fn archive_scope_from(scope: Option<pb::ArchiveScope>) -> Result<ProductScope, Status> {
    let Some(scope) = scope else {
        return Err(Status::invalid_argument("archive scope is required"));
    };
    ProductScope::new(scope.organization_id, scope.project_id, scope.environment)
        .map_err(|_| Status::invalid_argument("archive scope is invalid"))
}

fn archive_time(value: &str) -> Result<Option<chrono::DateTime<chrono::Utc>>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|time| Some(time.to_utc()))
        .map_err(|_| Status::invalid_argument("archive query is invalid"))
}

fn validate_batch_recovery_control(request: &pb::BatchControlRequest) -> Result<(), Status> {
    scope_from(request.scope.clone())?;
    if request.batch_id.trim().is_empty()
        || request.batch_id.len() > 128
        || request.command_id.trim().is_empty()
        || request.command_id.len() > 128
        || request.expected_revision == 0
    {
        return Err(Status::invalid_argument(
            "batch operation control request is invalid",
        ));
    }
    Ok(())
}

#[async_trait]
pub trait ArchiveControlPort: Send + Sync {
    async fn query_archive(
        &self,
        principal: VerifiedIdentity,
        request: pb::QueryArchiveRequest,
    ) -> Result<pb::QueryArchiveResponse, ControlError>;

    async fn get_archived_execution(
        &self,
        principal: VerifiedIdentity,
        request: pb::GetArchivedExecutionRequest,
    ) -> Result<pb::GetArchivedExecutionResponse, ControlError>;

    async fn restore_archive(
        &self,
        principal: VerifiedIdentity,
        request: pb::RestoreArchiveRequest,
    ) -> Result<pb::RestoreArchiveResponse, ControlError>;

    /// Runs one of the archive operations that change or manage the archive of a scope.
    async fn invoke_archive(
        &self,
        _principal: VerifiedIdentity,
        _request: pb::ArchiveOperationRequest,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "ARCHIVE_UNAVAILABLE",
        ))
    }
}

#[async_trait]
pub trait ControlHost: Send + Sync + 'static {
    fn max_request_bytes(&self) -> usize {
        MAX_START_EXECUTION_BYTES
    }

    fn max_control_page_size(&self) -> u32 {
        MAX_CONTROL_PAGE_SIZE
    }

    async fn info(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
    ) -> Result<pb::ControlInfoResponse, ControlError>;

    async fn effective_config(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
    ) -> Result<pb::GetEffectiveConfigResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "effective config is not configured on this control host",
        ))
    }

    async fn host_status(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
    ) -> Result<pb::GetHostStatusResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "host status is not configured on this control host",
        ))
    }

    async fn list_executions(
        &self,
        context: ControlRequestContext,
        request: pb::ListExecutionsRequest,
    ) -> Result<pb::ListExecutionsResponse, ControlError>;

    async fn query_executions(
        &self,
        _context: ControlRequestContext,
        _request: pb::QueryExecutionsRequest,
    ) -> Result<pb::QueryExecutionsResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "VISIBILITY_UNAVAILABLE",
        ))
    }

    async fn count_executions(
        &self,
        _context: ControlRequestContext,
        _request: pb::CountExecutionsRequest,
    ) -> Result<pb::CountExecutionsResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "VISIBILITY_UNAVAILABLE",
        ))
    }

    async fn preview_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::PreviewBatchRequest,
    ) -> Result<pb::PreviewBatchResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch preview is unavailable",
        ))
    }

    async fn apply_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::ApplyBatchRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch operation apply is unavailable",
        ))
    }

    async fn get_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetBatchRequest,
    ) -> Result<pb::GetBatchResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch operation receipt is unavailable",
        ))
    }

    async fn pause_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch operation pause is unavailable",
        ))
    }

    async fn resume_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch operation resume is unavailable",
        ))
    }

    async fn cancel_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::BatchControlRequest,
    ) -> Result<pb::BatchCommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "batch operation cancel is unavailable",
        ))
    }

    async fn query_archive(
        &self,
        _context: ControlRequestContext,
        _request: pb::QueryArchiveRequest,
    ) -> Result<pb::QueryArchiveResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "ARCHIVE_UNAVAILABLE",
        ))
    }

    async fn get_archived_execution(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetArchivedExecutionRequest,
    ) -> Result<pb::GetArchivedExecutionResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "ARCHIVE_UNAVAILABLE",
        ))
    }

    async fn restore_archive(
        &self,
        _context: ControlRequestContext,
        _request: pb::RestoreArchiveRequest,
    ) -> Result<pb::RestoreArchiveResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "ARCHIVE_UNAVAILABLE",
        ))
    }

    async fn invoke_archive(
        &self,
        _context: ControlRequestContext,
        _request: pb::ArchiveOperationRequest,
    ) -> Result<pb::ArchiveOperationResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "ARCHIVE_UNAVAILABLE",
        ))
    }

    async fn get_execution(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExecutionDetail, ControlError>;

    async fn get_pending_execution_status(
        &self,
        _context: ControlRequestContext,
        _scope: ControlScope,
        _execution: CoreExecutionRef,
    ) -> Result<pb::PendingExecutionStatus, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "pending execution status is not configured on this control host",
        ))
    }

    async fn hold_pending_gate(
        &self,
        _context: ControlRequestContext,
        _request: pb::HoldPendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "pending gate control is not configured on this control host",
        ))
    }

    async fn release_pending_gate(
        &self,
        _context: ControlRequestContext,
        _request: pb::ReleasePendingGateRequest,
    ) -> Result<pb::PendingGateReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "pending gate control is not configured on this control host",
        ))
    }

    async fn list_timeline(
        &self,
        context: ControlRequestContext,
        request: pb::ListTimelineRequest,
    ) -> Result<pb::ListTimelineResponse, ControlError>;

    async fn get_execution_trace(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetExecutionTraceRequest,
    ) -> Result<pb::GetExecutionTraceResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "execution trace is not available on this control host",
        ))
    }

    async fn set_capture(
        &self,
        _context: ControlRequestContext,
        _request: pb::SetCaptureRequest,
    ) -> Result<pb::SetCaptureResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "capture control is not available on this control host",
        ))
    }

    async fn explain_readiness(
        &self,
        _context: ControlRequestContext,
        _request: pb::ExplainReadinessRequest,
    ) -> Result<pb::ExplainReadinessResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "readiness explanation is not available on this control host",
        ))
    }

    async fn watch_execution(
        &self,
        context: ControlRequestContext,
        request: pb::WatchExecutionRequest,
    ) -> Result<ControlEventStream, ControlError>;

    async fn start_execution(
        &self,
        _context: ControlRequestContext,
        _request: pb::StartExecutionRequest,
    ) -> Result<pb::StartExecutionResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "remote execution start is not configured on this control host",
        ))
    }

    async fn take_execution_result(
        &self,
        _context: ControlRequestContext,
        _request: pb::TakeExecutionResultRequest,
    ) -> Result<pb::TakeExecutionResultResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "terminal result delivery is not configured on this control host",
        ))
    }

    async fn register_graph_workflow(
        &self,
        _context: ControlRequestContext,
        _request: pb::RegisterGraphWorkflowRequest,
    ) -> Result<pb::WorkflowRegistrationResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "graph workflow registration is not configured on this control host",
        ))
    }

    async fn unregister_workflow(
        &self,
        _context: ControlRequestContext,
        _request: pb::UnregisterWorkflowRequest,
    ) -> Result<pb::UnregisterWorkflowResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "workflow unregister is not configured on this control host",
        ))
    }

    async fn plan_migration(
        &self,
        _context: ControlRequestContext,
        _request: pb::PlanMigrationRequest,
    ) -> Result<pb::MigrationPlan, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "migration planning is not configured on this control host",
        ))
    }

    async fn apply_migration(
        &self,
        _context: ControlRequestContext,
        _request: pb::ApplyMigrationRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "migration apply is not configured on this control host",
        ))
    }

    async fn repin_execution(
        &self,
        _context: ControlRequestContext,
        _request: pb::RepinExecutionRequest,
    ) -> Result<pb::CommandReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "execution re-pin is not configured on this control host",
        ))
    }

    async fn get_migration_receipt(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetMigrationReceiptRequest,
    ) -> Result<pb::MigrationReceiptResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "migration receipt lookup is not configured on this control host",
        ))
    }

    async fn validate_graph_workflow(
        &self,
        _context: ControlRequestContext,
        _request: pb::ValidateGraphWorkflowRequest,
    ) -> Result<pb::ValidationReportResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "graph workflow validation is not configured on this control host",
        ))
    }

    async fn start_node_test(
        &self,
        _context: ControlRequestContext,
        _request: pb::StartNodeTestRequest,
    ) -> Result<pb::StartNodeTestResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "remote node test is not configured on this control host",
        ))
    }

    async fn publish_event(
        &self,
        context: ControlRequestContext,
        request: pb::PublishEventRequest,
    ) -> Result<pb::PublishEventResponse, ControlError>;
    async fn register_source_binding(
        &self,
        context: ControlRequestContext,
        request: pb::RegisterSourceBindingRequest,
    ) -> Result<pb::RegisterSourceBindingResponse, ControlError>;

    async fn send_signal(
        &self,
        _context: ControlRequestContext,
        _request: pb::SendSignalRequest,
    ) -> Result<pb::SignalReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "signals are not configured on this control host",
        ))
    }

    async fn query_execution(
        &self,
        _context: ControlRequestContext,
        _request: pb::QueryExecutionRequest,
    ) -> Result<pb::QueryResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "queries are not configured on this control host",
        ))
    }

    async fn submit_update(
        &self,
        _context: ControlRequestContext,
        _request: pb::SubmitUpdateRequest,
    ) -> Result<pb::UpdateReceipt, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "updates are not configured on this control host",
        ))
    }

    async fn get_update_result(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetUpdateResultRequest,
    ) -> Result<pb::UpdateResultResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "update results are not configured on this control host",
        ))
    }

    async fn settle_promise(
        &self,
        _context: ControlRequestContext,
        _request: pb::SettlePromiseRequest,
    ) -> Result<pb::SettlePromiseResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "promise settlement is not configured on this control host",
        ))
    }

    async fn get_promise(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetPromiseRequest,
    ) -> Result<pb::GetPromiseResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "promise reads are not configured on this control host",
        ))
    }

    async fn invoke_artifact(
        &self,
        _context: ControlRequestContext,
        _request: pb::ArtifactRequest,
    ) -> Result<pb::ArtifactResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "artifact operations are not configured on this control host",
        ))
    }

    async fn list_human_tasks(
        &self,
        _context: ControlRequestContext,
        _request: pb::ListHumanTasksRequest,
    ) -> Result<pb::ListHumanTasksResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "human task reads are not configured on this control host",
        ))
    }

    async fn create_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::CreateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn get_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetScheduleRequest,
    ) -> Result<pb::ScheduleRecord, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn get_schedule_receipt(
        &self,
        _context: ControlRequestContext,
        _request: pb::GetScheduleReceiptRequest,
    ) -> Result<pb::GetScheduleReceiptResponse, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn list_schedules(
        &self,
        _context: ControlRequestContext,
        _request: pb::ListSchedulesRequest,
    ) -> Result<pb::ListSchedulesResponse, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn update_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::UpdateScheduleRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn pause_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn resume_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn delete_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::ChangeScheduleStateRequest,
    ) -> Result<pb::ScheduleWriteReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn trigger_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::TriggerScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn backfill_schedule(
        &self,
        _context: ControlRequestContext,
        _request: pb::BackfillScheduleRequest,
    ) -> Result<pb::ScheduleOccurrencesReceipt, ControlError> {
        Err(ControlError::from_core(
            &CoreError::SchedulesUnavailable,
            ErrorPhase::Dispatch,
        ))
    }

    async fn submit_control(
        &self,
        context: ControlRequestContext,
        request: ExecutionControlRequest,
    ) -> Result<pb::CommandReceipt, ControlError>;

    async fn get_control_receipt(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
        command_id: String,
    ) -> Result<pb::CommandReceipt, ControlError>;

    async fn export_replay(
        &self,
        context: ControlRequestContext,
        scope: ControlScope,
        execution: CoreExecutionRef,
    ) -> Result<pb::ExportReplayResponse, ControlError>;

    async fn preview_restart(
        &self,
        _context: ControlRequestContext,
        _request: pb::PreviewRestartRequest,
    ) -> Result<pb::PreviewRestartResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "restart preview is not configured on this control host",
        ))
    }

    async fn restart_as_new(
        &self,
        context: ControlRequestContext,
        request: pb::RestartAsNewRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        let source_execution = request
            .execution
            .clone()
            .ok_or_else(|| ControlError::invalid("execution is required"))?;
        let command_id = request.command_id.clone();
        let control = restart_as_new_control_request(&request)
            .map_err(|error| ControlError::invalid(error.message().to_string()))?;
        let receipt = self.submit_control(context, control).await?;
        restart_receipt_from_command(source_execution, &command_id, &receipt)
    }

    async fn preview_reset(
        &self,
        context: ControlRequestContext,
        request: pb::PreviewResetRequest,
    ) -> Result<pb::PreviewResetResponse, ControlError> {
        let response = self
            .preview_restart(
                context,
                pb::PreviewRestartRequest {
                    scope: request.scope,
                    execution: request.execution,
                    up_to_sequence: request.up_to_sequence,
                    target_definition_json: Vec::new(),
                    target_version: String::new(),
                },
            )
            .await?;
        Ok(pb::PreviewResetResponse {
            preview_json: response.preview_json,
        })
    }

    async fn reset_to_point(
        &self,
        context: ControlRequestContext,
        request: pb::ResetToPointRequest,
    ) -> Result<pb::RestartReceipt, ControlError> {
        let source_execution = request
            .execution
            .clone()
            .ok_or_else(|| ControlError::invalid("execution is required"))?;
        let command_id = request.command_id.clone();
        let control = reset_to_point_control_request(&request)
            .map_err(|error| ControlError::invalid(error.message().to_string()))?;
        let receipt = self.submit_control(context, control).await?;
        restart_receipt_from_command(source_execution, &command_id, &receipt)
    }

    async fn evaluate_policy_batch(
        &self,
        _context: ControlRequestContext,
        _request: pb::EvaluatePolicyBatchRequest,
    ) -> Result<pb::EvaluatePolicyBatchResponse, ControlError> {
        Err(ControlError::new(
            ControlErrorCode::Unavailable,
            "policy batch evaluation is not configured on this control host",
        ))
    }
}

fn pending_gate_message(gate: &PendingGate, organization: &str) -> PendingGateMessage {
    PendingGateMessage {
        gate_id: gate.gate_id.clone(),
        execution: Some(core_ref(&gate.execution)),
        scope: Some(pb::Scope {
            organization: organization.to_owned(),
            project: gate.scope.namespace.clone(),
            environment: gate.scope.environment.clone(),
        }),
        state: match gate.state {
            PendingGateState::Held => "held",
            PendingGateState::Released => "released",
        }
        .into(),
        reason: gate.reason.clone(),
        revision: gate.revision,
        created_at: gate.created_at.to_rfc3339(),
        released_at: gate
            .released_at
            .map_or_else(String::new, |released_at| released_at.to_rfc3339()),
    }
}

fn core_ref(reference: &CoreExecutionRef) -> pb::ExecutionRef {
    pb::ExecutionRef {
        execution_id: reference.execution_id.to_string(),
        run_id: reference.run_id.to_string(),
    }
}

#[doc(hidden)]
pub fn pending_gate_receipt_message(
    receipt: &PendingGateReceipt,
    organization: &str,
) -> PendingGateReceiptMessage {
    PendingGateReceiptMessage {
        gate: Some(pending_gate_message(&receipt.gate, organization)),
        duplicate: receipt.duplicate,
    }
}

#[doc(hidden)]
pub fn pending_status_message(
    status: &PendingExecutionStatus,
    organization: &str,
) -> PendingExecutionStatusMessage {
    PendingExecutionStatusMessage {
        execution: Some(core_ref(&status.execution)),
        revision: status.revision,
        gate: status
            .gate
            .as_ref()
            .map(|gate| pending_gate_message(gate, organization)),
        admission: match status.admission {
            PendingAdmissionState::Held => "held",
            PendingAdmissionState::Pending => "pending",
            PendingAdmissionState::Running => "running",
            PendingAdmissionState::Terminal => "terminal",
        }
        .into(),
        blocked_reason: status.blocked_reason.clone().unwrap_or_default(),
        queue: status.queue.clone().unwrap_or_default(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ControlDiscovery {
    pub protocol: String,
    pub version: String,
    pub rest_endpoint: String,
    pub grpc_endpoint: String,
    pub authentication: String,
    pub transports: Vec<String>,
}

impl ControlDiscovery {
    pub fn new(rest_endpoint: impl Into<String>, grpc_endpoint: impl Into<String>) -> Self {
        Self {
            protocol: CONTROL_PROTOCOL.into(),
            version: CONTROL_VERSION.into(),
            rest_endpoint: rest_endpoint.into(),
            grpc_endpoint: grpc_endpoint.into(),
            authentication: "bearer".into(),
            transports: vec!["rest+sse".into(), "grpc".into()],
        }
    }
}

pub struct ControlGrpcService {
    host: Arc<dyn ControlHost>,
}

impl ControlGrpcService {
    pub fn new(host: Arc<dyn ControlHost>) -> Self {
        Self { host }
    }
}

pub async fn serve_control(
    address: SocketAddr,
    host: Arc<dyn ControlHost>,
) -> Result<(), ServeError> {
    validate_listener(address, false)?;
    let limits = ServerTransportLimits::default();
    Server::builder()
        .layer(PanicContainmentLayer::new())
        .concurrency_limit_per_connection(limits.concurrency_per_connection)
        .max_concurrent_streams(Some(limits.http2_max_concurrent_streams))
        .http2_keepalive_interval(Some(limits.http2_keepalive_interval))
        .http2_keepalive_timeout(Some(limits.http2_keepalive_timeout))
        .add_service(
            pb::control_service_server::ControlServiceServer::new(ControlGrpcService::new(host))
                .max_decoding_message_size(limits.max_message_bytes)
                .max_encoding_message_size(limits.max_message_bytes),
        )
        .serve(address)
        .await
        .map_err(ServeError::Transport)
}

#[tonic::async_trait]
impl pb::control_service_server::ControlService for ControlGrpcService {
    type WatchExecutionStream =
        Pin<Box<dyn Stream<Item = Result<pb::ExecutionEvent, Status>> + Send>>;

    async fn get_info(
        &self,
        request: Request<pb::ControlInfoRequest>,
    ) -> Result<GrpcResponse<pb::ControlInfoResponse>, Status> {
        let context = grpc_context(&request);
        let scope = scope_from(request.into_inner().scope)?;
        Ok(GrpcResponse::new(
            self.host.info(context, scope).await.map_err(Status::from)?,
        ))
    }

    async fn get_effective_config(
        &self,
        request: Request<pb::GetEffectiveConfigRequest>,
    ) -> Result<GrpcResponse<pb::GetEffectiveConfigResponse>, Status> {
        let context = grpc_context(&request);
        let scope = scope_from(request.into_inner().scope)?;
        Ok(GrpcResponse::new(
            self.host
                .effective_config(context, scope)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_host_status(
        &self,
        request: Request<pb::GetHostStatusRequest>,
    ) -> Result<GrpcResponse<pb::GetHostStatusResponse>, Status> {
        let context = grpc_context(&request);
        let scope = scope_from(request.into_inner().scope)?;
        Ok(GrpcResponse::new(
            self.host
                .host_status(context, scope)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn list_executions(
        &self,
        request: Request<pb::ListExecutionsRequest>,
    ) -> Result<GrpcResponse<pb::ListExecutionsResponse>, Status> {
        let context = grpc_context(&request);
        let request =
            validate_list_request(request.into_inner(), self.host.max_control_page_size())?;
        Ok(GrpcResponse::new(
            self.host
                .list_executions(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn query_executions(
        &self,
        request: Request<pb::QueryExecutionsRequest>,
    ) -> Result<GrpcResponse<pb::QueryExecutionsResponse>, Status> {
        let context = grpc_context(&request);
        let mut request = request.into_inner();
        if request.page_size == 0 {
            request.page_size = DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;
        }
        if !(1..=200).contains(&request.page_size) || request.cursor.len() > 2048 {
            return Err(Status::invalid_argument(
                "execution visibility query is invalid",
            ));
        }
        Ok(GrpcResponse::new(
            self.host
                .query_executions(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn count_executions(
        &self,
        request: Request<pb::CountExecutionsRequest>,
    ) -> Result<GrpcResponse<pb::CountExecutionsResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .count_executions(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn preview_batch(
        &self,
        request: Request<pb::PreviewBatchRequest>,
    ) -> Result<GrpcResponse<pb::PreviewBatchResponse>, Status> {
        let context = grpc_context(&request);
        let mut request = request.into_inner();
        if request.page_size == 0 {
            request.page_size = DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;
        }
        if !(1..=200).contains(&request.page_size)
            || request.cursor.len() > 2048
            || request
                .command_id
                .as_ref()
                .is_some_and(|command_id| command_id.trim().is_empty() || command_id.len() > 128)
        {
            return Err(Status::invalid_argument("batch preview request is invalid"));
        }
        Ok(GrpcResponse::new(
            self.host
                .preview_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn apply_batch(
        &self,
        request: Request<pb::ApplyBatchRequest>,
    ) -> Result<GrpcResponse<pb::BatchCommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        scope_from(request.scope.clone())?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > 128
            || request.preview_id.trim().is_empty()
            || request.preview_id.len() > 128
            || request.preview_digest.len() != 71
        {
            return Err(Status::invalid_argument(
                "batch operation apply request is invalid",
            ));
        }
        Ok(GrpcResponse::new(
            self.host
                .apply_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_batch(
        &self,
        request: Request<pb::GetBatchRequest>,
    ) -> Result<GrpcResponse<pb::GetBatchResponse>, Status> {
        let context = grpc_context(&request);
        let mut request = request.into_inner();
        scope_from(request.scope.clone())?;
        if request.page_size == 0 {
            request.page_size = DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;
        }
        if (request.batch_id.trim().is_empty() && request.command_id.trim().is_empty())
            || request.batch_id.len() > 128
            || request.command_id.len() > 128
            || !(1..=200).contains(&request.page_size)
            || request.cursor.len() > 2048
        {
            return Err(Status::invalid_argument(
                "batch operation query request is invalid",
            ));
        }
        Ok(GrpcResponse::new(
            self.host
                .get_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn pause_batch(
        &self,
        request: Request<pb::BatchControlRequest>,
    ) -> Result<GrpcResponse<pb::BatchCommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        validate_batch_recovery_control(&request)?;
        Ok(GrpcResponse::new(
            self.host
                .pause_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn resume_batch(
        &self,
        request: Request<pb::BatchControlRequest>,
    ) -> Result<GrpcResponse<pb::BatchCommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        validate_batch_recovery_control(&request)?;
        Ok(GrpcResponse::new(
            self.host
                .resume_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn cancel_batch(
        &self,
        request: Request<pb::BatchControlRequest>,
    ) -> Result<GrpcResponse<pb::BatchCommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        validate_batch_recovery_control(&request)?;
        Ok(GrpcResponse::new(
            self.host
                .cancel_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn query_archive(
        &self,
        request: Request<pb::QueryArchiveRequest>,
    ) -> Result<GrpcResponse<pb::QueryArchiveResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_archive_query_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .query_archive(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_archived_execution(
        &self,
        request: Request<pb::GetArchivedExecutionRequest>,
    ) -> Result<GrpcResponse<pb::GetArchivedExecutionResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_archived_execution_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .get_archived_execution(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn restore_archive(
        &self,
        request: Request<pb::RestoreArchiveRequest>,
    ) -> Result<GrpcResponse<pb::RestoreArchiveResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_restore_archive_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .restore_archive(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn invoke_archive(
        &self,
        request: Request<pb::ArchiveOperationRequest>,
    ) -> Result<GrpcResponse<pb::ArchiveOperationResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .invoke_archive(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_execution(
        &self,
        request: Request<pb::GetExecutionRequest>,
    ) -> Result<GrpcResponse<pb::ExecutionDetail>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        Ok(GrpcResponse::new(
            self.host
                .get_execution(context, scope, execution)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_pending_execution_status(
        &self,
        request: Request<pb::GetPendingExecutionStatusRequest>,
    ) -> Result<GrpcResponse<pb::PendingExecutionStatus>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        Ok(GrpcResponse::new(
            self.host
                .get_pending_execution_status(context, scope, execution)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn hold_pending_gate(
        &self,
        request: Request<pb::HoldPendingGateRequest>,
    ) -> Result<GrpcResponse<pb::PendingGateReceipt>, Status> {
        let context = grpc_context(&request);
        let request = validate_hold_pending_gate_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .hold_pending_gate(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn release_pending_gate(
        &self,
        request: Request<pb::ReleasePendingGateRequest>,
    ) -> Result<GrpcResponse<pb::PendingGateReceipt>, Status> {
        let context = grpc_context(&request);
        let request = validate_release_pending_gate_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .release_pending_gate(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn list_timeline(
        &self,
        request: Request<pb::ListTimelineRequest>,
    ) -> Result<GrpcResponse<pb::ListTimelineResponse>, Status> {
        let context = grpc_context(&request);
        let request =
            validate_timeline_request(request.into_inner(), self.host.max_control_page_size())?;
        Ok(GrpcResponse::new(
            self.host
                .list_timeline(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_execution_trace(
        &self,
        request: Request<pb::GetExecutionTraceRequest>,
    ) -> Result<GrpcResponse<pb::GetExecutionTraceResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .get_execution_trace(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn set_capture(
        &self,
        request: Request<pb::SetCaptureRequest>,
    ) -> Result<GrpcResponse<pb::SetCaptureResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .set_capture(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn explain_readiness(
        &self,
        request: Request<pb::ExplainReadinessRequest>,
    ) -> Result<GrpcResponse<pb::ExplainReadinessResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .explain_readiness(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn watch_execution(
        &self,
        request: Request<pb::WatchExecutionRequest>,
    ) -> Result<GrpcResponse<Self::WatchExecutionStream>, Status> {
        let context = grpc_context(&request);
        let request = validate_watch_request(request.into_inner())?;
        let stream = self
            .host
            .watch_execution(context, request)
            .await
            .map_err(Status::from)?;
        Ok(GrpcResponse::new(Box::pin(
            stream.map(|item| item.map_err(Status::from)),
        )))
    }

    async fn start_execution(
        &self,
        request: Request<pb::StartExecutionRequest>,
    ) -> Result<GrpcResponse<pb::StartExecutionResponse>, Status> {
        let context = grpc_context(&request);
        let request =
            validate_start_execution_request(request.into_inner(), self.host.max_request_bytes())?;
        Ok(GrpcResponse::new(
            self.host
                .start_execution(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn take_execution_result(
        &self,
        request: Request<pb::TakeExecutionResultRequest>,
    ) -> Result<GrpcResponse<pb::TakeExecutionResultResponse>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        scope_from(request.scope.clone())?;
        execution_from(request.execution.clone())?;
        Ok(GrpcResponse::new(
            self.host
                .take_execution_result(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn start_node_test(
        &self,
        request: Request<pb::StartNodeTestRequest>,
    ) -> Result<GrpcResponse<pb::StartNodeTestResponse>, Status> {
        let context = grpc_context(&request);
        let request =
            validate_start_node_test_request(request.into_inner(), self.host.max_request_bytes())?;
        Ok(GrpcResponse::new(
            self.host
                .start_node_test(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn register_graph_workflow(
        &self,
        request: Request<pb::RegisterGraphWorkflowRequest>,
    ) -> Result<GrpcResponse<pb::WorkflowRegistrationResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_register_graph_workflow_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .register_graph_workflow(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn unregister_workflow(
        &self,
        request: Request<pb::UnregisterWorkflowRequest>,
    ) -> Result<GrpcResponse<pb::UnregisterWorkflowResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_unregister_workflow_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .unregister_workflow(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn plan_migration(
        &self,
        request: Request<pb::PlanMigrationRequest>,
    ) -> Result<GrpcResponse<pb::MigrationPlan>, Status> {
        let context = grpc_context(&request);
        let request = validate_plan_migration_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .plan_migration(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn apply_migration(
        &self,
        request: Request<pb::ApplyMigrationRequest>,
    ) -> Result<GrpcResponse<pb::MigrationReceiptResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_apply_migration_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .apply_migration(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_migration_receipt(
        &self,
        request: Request<pb::GetMigrationReceiptRequest>,
    ) -> Result<GrpcResponse<pb::MigrationReceiptResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_get_migration_receipt_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .get_migration_receipt(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn validate_graph_workflow(
        &self,
        request: Request<pb::ValidateGraphWorkflowRequest>,
    ) -> Result<GrpcResponse<pb::ValidationReportResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_validate_graph_workflow_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .validate_graph_workflow(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn publish_event(
        &self,
        request: Request<pb::PublishEventRequest>,
    ) -> Result<GrpcResponse<pb::PublishEventResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_publish_event_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .publish_event(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn register_source_binding(
        &self,
        request: Request<pb::RegisterSourceBindingRequest>,
    ) -> Result<GrpcResponse<pb::RegisterSourceBindingResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .register_source_binding(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn send_signal(
        &self,
        request: Request<pb::SendSignalRequest>,
    ) -> Result<GrpcResponse<pb::SignalReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .send_signal(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn query_execution(
        &self,
        request: Request<pb::QueryExecutionRequest>,
    ) -> Result<GrpcResponse<pb::QueryResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .query_execution(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn submit_update(
        &self,
        request: Request<pb::SubmitUpdateRequest>,
    ) -> Result<GrpcResponse<pb::UpdateReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .submit_update(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_update_result(
        &self,
        request: Request<pb::GetUpdateResultRequest>,
    ) -> Result<GrpcResponse<pb::UpdateResultResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .get_update_result(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn settle_promise(
        &self,
        request: Request<pb::SettlePromiseRequest>,
    ) -> Result<GrpcResponse<pb::SettlePromiseResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .settle_promise(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_promise(
        &self,
        request: Request<pb::GetPromiseRequest>,
    ) -> Result<GrpcResponse<pb::GetPromiseResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .get_promise(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn invoke_artifact(
        &self,
        request: Request<pb::ArtifactRequest>,
    ) -> Result<GrpcResponse<pb::ArtifactResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .invoke_artifact(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn list_human_tasks(
        &self,
        request: Request<pb::ListHumanTasksRequest>,
    ) -> Result<GrpcResponse<pb::ListHumanTasksResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .list_human_tasks(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn create_schedule(
        &self,
        request: Request<pb::CreateScheduleRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleWriteReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .create_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_schedule(
        &self,
        request: Request<pb::GetScheduleRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleRecord>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .get_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_schedule_receipt(
        &self,
        request: Request<pb::GetScheduleReceiptRequest>,
    ) -> Result<GrpcResponse<pb::GetScheduleReceiptResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .get_schedule_receipt(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn list_schedules(
        &self,
        request: Request<pb::ListSchedulesRequest>,
    ) -> Result<GrpcResponse<pb::ListSchedulesResponse>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .list_schedules(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn update_schedule(
        &self,
        request: Request<pb::UpdateScheduleRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleWriteReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .update_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn pause_schedule(
        &self,
        request: Request<pb::ChangeScheduleStateRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleWriteReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .pause_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn resume_schedule(
        &self,
        request: Request<pb::ChangeScheduleStateRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleWriteReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .resume_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn delete_schedule(
        &self,
        request: Request<pb::ChangeScheduleStateRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleWriteReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .delete_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn trigger_schedule(
        &self,
        request: Request<pb::TriggerScheduleRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleOccurrencesReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .trigger_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn backfill_schedule(
        &self,
        request: Request<pb::BackfillScheduleRequest>,
    ) -> Result<GrpcResponse<pb::ScheduleOccurrencesReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .backfill_schedule(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn submit_control(
        &self,
        request: Request<pb::SubmitControlRequest>,
    ) -> Result<GrpcResponse<pb::CommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = control_request_from(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .submit_control(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn repin_execution(
        &self,
        request: Request<pb::RepinExecutionRequest>,
    ) -> Result<GrpcResponse<pb::CommandReceipt>, Status> {
        let context = grpc_context(&request);
        Ok(GrpcResponse::new(
            self.host
                .repin_execution(context, request.into_inner())
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn get_control_receipt(
        &self,
        request: Request<pb::GetControlReceiptRequest>,
    ) -> Result<GrpcResponse<pb::CommandReceipt>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        if request.command_id.trim().is_empty() {
            return Err(Status::invalid_argument("command_id is required"));
        }
        Ok(GrpcResponse::new(
            self.host
                .get_control_receipt(context, scope, execution, request.command_id)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn export_replay(
        &self,
        request: Request<pb::ExportReplayRequest>,
    ) -> Result<GrpcResponse<pb::ExportReplayResponse>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();
        let scope = scope_from(request.scope)?;
        let execution = execution_from(request.execution)?;
        Ok(GrpcResponse::new(
            self.host
                .export_replay(context, scope, execution)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn preview_restart(
        &self,
        request: Request<pb::PreviewRestartRequest>,
    ) -> Result<GrpcResponse<pb::PreviewRestartResponse>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();

        scope_from(request.scope.clone())?;
        execution_from(request.execution.clone())?;
        Ok(GrpcResponse::new(
            self.host
                .preview_restart(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn restart_as_new(
        &self,
        request: Request<pb::RestartAsNewRequest>,
    ) -> Result<GrpcResponse<pb::RestartReceipt>, Status> {
        let context = grpc_context(&request);
        let request = validate_restart_as_new_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .restart_as_new(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn preview_reset(
        &self,
        request: Request<pb::PreviewResetRequest>,
    ) -> Result<GrpcResponse<pb::PreviewResetResponse>, Status> {
        let context = grpc_context(&request);
        let request = validate_preview_reset_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .preview_reset(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn reset_to_point(
        &self,
        request: Request<pb::ResetToPointRequest>,
    ) -> Result<GrpcResponse<pb::RestartReceipt>, Status> {
        let context = grpc_context(&request);
        let request = validate_reset_to_point_request(request.into_inner())?;
        Ok(GrpcResponse::new(
            self.host
                .reset_to_point(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }

    async fn evaluate_policy_batch(
        &self,
        request: Request<pb::EvaluatePolicyBatchRequest>,
    ) -> Result<GrpcResponse<pb::EvaluatePolicyBatchResponse>, Status> {
        let context = grpc_context(&request);
        let request = request.into_inner();

        scope_from(request.scope.clone())?;
        Ok(GrpcResponse::new(
            self.host
                .evaluate_policy_batch(context, request)
                .await
                .map_err(Status::from)?,
        ))
    }
}

mod validation;
pub(super) use validation::grpc_context;
use validation::*;

#[cfg(test)]
use rest::{RestError, sse_after_cursor};

mod rest;
pub use rest::control_router;

#[cfg(test)]
mod tests {
    use super::{ErrorCode, HostCapabilityState, RestError, host_descriptor};
    use crate::contracts::host::{DiagnosticSeverity, ReadinessDiagnostic};
    use crate::contracts::host::{HostDiagnosticCode, HostLifecycleState, HostMode, HostReadiness};
    use crate::domain::state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot};
    use crate::domain::workflow::ObserveFilter;
    use crate::engine_core::internal::{
        BreakpointResumeMode, CoreError, ErrorPhase, FlektorError, RemoteControlAction,
        WorkflowDocument,
    };
    use crate::transport_impl::control::{
        ControlDiscovery, ControlError, ControlErrorCode, MAX_CONTROL_PAGE_SIZE,
        MAX_START_EXECUTION_BYTES, control_request_from, execution_from, human_principal,
        human_task_input, pb, preview_token, restart_receipt_from_command, restart_selector,
        scope_from, split_observe_values, sse_after_cursor, target_definition, target_version,
        validate_archive_query_request, validate_hold_pending_gate_request, validate_list_request,
        validate_optional_digest, validate_optional_source_ref, validate_page_size,
        validate_pending_gate_identity, validate_publish_event_request,
        validate_registration_document, validate_registration_identity,
        validate_release_pending_gate_request, validate_start_execution_request,
        validate_start_node_test_request, validate_timeline_request,
        validate_validate_graph_workflow_request, validate_watch_request,
    };
    use axum::http::HeaderMap;
    use prost::Message;
    use std::collections::BTreeMap;
    use tonic::Status;

    const CONTROL_PROTO: &str =
        include_str!("../../../proto/transport/proto/flektor_control_v1.proto");

    #[test]
    fn message_core_errors_map_to_stable_transport_classes() {
        // Arrange
        let cases = [
            (
                CoreError::MessageTargetNotFound,
                ControlErrorCode::NotFound,
                ErrorCode::MessageTargetNotFound,
            ),
            (
                CoreError::MessageTargetTerminal,
                ControlErrorCode::Conflict,
                ErrorCode::MessageTargetTerminal,
            ),
            (
                CoreError::MessagePayloadTooLarge { max_bytes: 1 },
                ControlErrorCode::ResourceExhausted,
                ErrorCode::MessagePayloadTooLarge,
            ),
            (
                CoreError::MessageInflightLimitExceeded { limit: 1 },
                ControlErrorCode::ResourceExhausted,
                ErrorCode::MessageInflightLimitExceeded,
            ),
            (
                CoreError::MessageIdempotencyConflict,
                ControlErrorCode::Conflict,
                ErrorCode::MessageIdempotencyConflict,
            ),
            (
                CoreError::MessageUpdateNotFound,
                ControlErrorCode::NotFound,
                ErrorCode::MessageUpdateNotFound,
            ),
            (
                CoreError::CommandNotFound {
                    identifier: "workflow version".into(),
                },
                ControlErrorCode::NotFound,
                ErrorCode::CommandNotFound,
            ),
            (
                CoreError::MessageHandlerUnavailable,
                ControlErrorCode::Unavailable,
                ErrorCode::MessageHandlerUnavailable,
            ),
            (
                CoreError::DurableAuthorityRequired,
                ControlErrorCode::Unavailable,
                ErrorCode::DurableAuthorityRequired,
            ),
        ];

        // Act
        let errors = cases
            .iter()
            .map(|(error, _, _)| ControlError::from_core(error, ErrorPhase::Dispatch));

        // Assert
        for ((_, expected_class, expected_code), actual) in cases.iter().zip(errors) {
            assert_eq!(&actual.code, expected_class);
            assert_eq!(&actual.envelope.code, expected_code);
        }
    }

    #[test]
    fn archive_query_defaults_page_size_and_rejects_live_statuses() {
        // Arrange
        let request = pb::QueryArchiveRequest {
            scope: Some(pb::ArchiveScope {
                organization_id: "org".into(),
                project_id: "project".into(),
                environment: "production".into(),
            }),
            ..pb::QueryArchiveRequest::default()
        };

        // Act
        let normalized = validate_archive_query_request(request.clone()).expect("valid query");
        let invalid = validate_archive_query_request(pb::QueryArchiveRequest {
            terminal_status: "running".into(),
            ..request
        });

        // Assert
        assert_eq!(normalized.page_size, 50);
        assert_eq!(
            invalid.expect_err("live statuses are rejected").code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn archive_rpc_additions_preserve_the_n_minus_one_query_executions_wire_fixture() {
        // Arrange
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../resources/contract-fixtures/control-service-n-1-query-executions.json"
        ))
        .expect("decode N-1 protocol fixture");
        let wire = hex::decode(
            fixture["requestWireHex"]
                .as_str()
                .expect("fixture wire bytes"),
        )
        .expect("decode N-1 wire bytes");

        // Act
        let request = pb::QueryExecutionsRequest::decode(wire.as_slice())
            .expect("decode N-1 query with current protocol");

        // Assert
        assert_eq!(fixture["sourceCommit"], "b6b27ec0");
        assert_eq!(
            fixture["method"],
            "flektor.control.v1.ControlService.QueryExecutions"
        );
        let scope = request.scope.expect("N-1 scope");
        assert_eq!(scope.organization, "ns");
        assert_eq!(scope.project, "dev");
        assert!(scope.environment.is_empty());
        assert_eq!(request.page_size, 10);
    }

    #[test]
    fn control_proto_declares_the_four_workflow_message_operations() {
        // Arrange
        let operations = [
            "rpc SendSignal(SendSignalRequest) returns (SignalReceipt);",
            "rpc QueryExecution(QueryExecutionRequest) returns (QueryResponse);",
            "rpc SubmitUpdate(SubmitUpdateRequest) returns (UpdateReceipt);",
            "rpc GetUpdateResult(GetUpdateResultRequest) returns (UpdateResultResponse);",
        ];

        // Act
        let declared = operations.map(|operation| CONTROL_PROTO.contains(operation));

        // Assert
        assert!(declared.into_iter().all(|is_declared| is_declared));
    }

    fn readiness(
        ready: bool,
        mode: HostMode,
        diagnostics: Vec<ReadinessDiagnostic>,
    ) -> HostReadiness {
        HostReadiness {
            ready,
            lifecycle: HostLifecycleState::Started,
            mode,
            diagnostics,
            resources: Vec::new(),
            listener_connections: BTreeMap::new(),
        }
    }

    #[test]
    fn host_descriptor_reports_required_capabilities_and_stable_evidence() {
        let input = readiness(true, HostMode::Production, Vec::new());

        let first = host_descriptor(&input, true, true, true);
        let second = host_descriptor(&input, true, true, true);

        assert!(first.ready);
        assert_eq!(first.version, "1.0.0");
        assert_eq!(first.required_capabilities.len(), 4);
        assert!(
            first
                .capabilities
                .iter()
                .filter(|capability| {
                    first.required_capabilities.contains(&capability.id)
                        && capability.state == HostCapabilityState::Available as i32
                })
                .count()
                == 4
        );
        assert_eq!(first.capabilities, second.capabilities);
        assert!(
            first
                .capabilities
                .iter()
                .all(|capability| { capability.evidence_digest.starts_with("sha256:") })
        );
    }

    #[test]
    fn host_descriptor_advertises_execution_migration_from_store_support() {
        // Arrange
        let readiness = readiness(true, HostMode::Production, Vec::new());

        // Act
        let available = host_descriptor(&readiness, false, false, true);
        let unavailable = host_descriptor(&readiness, false, false, false);
        let available_state = available
            .capabilities
            .iter()
            .find(|capability| capability.id == "execution_migration.v1")
            .map(|capability| capability.state);
        let unavailable_state = unavailable
            .capabilities
            .iter()
            .find(|capability| capability.id == "execution_migration.v1")
            .map(|capability| capability.state);

        // Assert
        assert_eq!(available_state, Some(HostCapabilityState::Available as i32));
        assert_eq!(
            unavailable_state,
            Some(HostCapabilityState::Unavailable as i32)
        );
    }

    #[test]
    fn host_descriptor_distinguishes_degraded_and_unavailable_states() {
        let degraded = readiness(
            true,
            HostMode::Production,
            vec![ReadinessDiagnostic::warning(
                HostDiagnosticCode::UnhealthyResource,
                "storage",
                "sqlite",
                "storage is slow",
                "restore storage health",
            )],
        );
        let unavailable = readiness(
            false,
            HostMode::InMemory,
            vec![ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingExecutionStore,
                "storage",
                "execution",
                "store is missing",
                "configure durable storage",
            )],
        );

        let degraded_descriptor = host_descriptor(&degraded, true, true, true);
        let unavailable_descriptor = host_descriptor(&unavailable, true, false, false);

        let degraded_storage = degraded_descriptor
            .capabilities
            .iter()
            .find(|capability| capability.id == "durable_storage.v1")
            .expect("durable storage capability");
        let unavailable_storage = unavailable_descriptor
            .capabilities
            .iter()
            .find(|capability| capability.id == "durable_storage.v1")
            .expect("durable storage capability");
        let unavailable_activation = unavailable_descriptor
            .capabilities
            .iter()
            .find(|capability| capability.id == "durable_activation.v1")
            .expect("durable activation capability");

        assert_eq!(degraded_storage.state, HostCapabilityState::Degraded as i32);
        assert_eq!(
            unavailable_storage.state,
            HostCapabilityState::Unavailable as i32
        );
        assert_eq!(
            unavailable_activation.state,
            HostCapabilityState::Unavailable as i32
        );
        assert!(!unavailable_descriptor.ready);
        assert_eq!(
            degraded.diagnostics[0].severity,
            DiagnosticSeverity::Warning
        );
    }

    #[test]
    fn optional_capability_provider_is_reported_as_degraded() {
        let capability = "flektor.http.graphql.v1";
        let input = readiness(
            true,
            HostMode::Production,
            vec![ReadinessDiagnostic::warning(
                HostDiagnosticCode::MissingService,
                "capability-provider",
                capability,
                "optional provider is not bound",
                "bind the provider to enable GraphQL operations",
            )],
        );

        let descriptor = host_descriptor(&input, true, true, true);
        let provider = descriptor
            .capabilities
            .iter()
            .find(|capability_descriptor| capability_descriptor.id == capability)
            .expect("optional provider capability");

        assert!(descriptor.ready);
        assert_eq!(provider.state, HostCapabilityState::Degraded as i32);
        assert_eq!(provider.diagnostics, vec!["missing_service"]);
    }

    #[test]
    fn stateless_host_does_not_require_durable_worker_activation() {
        // Arrange
        let input = readiness(true, HostMode::InMemory, Vec::new());

        // Act
        let descriptor = host_descriptor(&input, false, false, false);

        // Assert
        assert!(
            !descriptor
                .required_capabilities
                .contains(&"durable_activation.v1".into())
        );
    }

    fn publish_event_request(payload_json: &[u8]) -> pb::PublishEventRequest {
        pb::PublishEventRequest {
            scope: Some(pb::Scope {
                organization: "acme-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            event_id: "event-1".into(),
            event_name: "orders.created".into(),
            correlation_key: "order-1".into(),
            payload_json: payload_json.to_vec(),
            occurred_at: String::new(),
        }
    }

    #[test]
    fn control_request_rejects_missing_scope_reason_and_rerun_node() {
        // Arrange
        let request = pb::SubmitControlRequest {
            scope: Some(pb::Scope {
                organization: "acme-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: "e".into(),
                run_id: "r".into(),
            }),
            command_id: "command".into(),
            expected_revision: 1,
            reason: "because".into(),
            action: Some(pb::ControlAction {
                action: Some(pb::control_action::Action::RerunFrom(pb::RerunFrom {
                    node: String::new(),
                })),
            }),
        };

        // Act
        let result = control_request_from(request);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn control_request_decodes_breakpoint_resume_modes_and_validates_execution_identity() {
        let request = |execution_id: &str, mode: &str| pb::SubmitControlRequest {
            scope: Some(pb::Scope {
                organization: "acme-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: "e".into(),
                run_id: "r".into(),
            }),
            command_id: "command".into(),
            expected_revision: 1,
            reason: "because".into(),
            action: Some(pb::ControlAction {
                action: Some(pb::control_action::Action::ResumeFromBreakpoint(
                    pb::ResumeFromBreakpoint {
                        execution_id: execution_id.into(),
                        node_id: "charge".into(),
                        mode: mode.into(),
                    },
                )),
            }),
        };

        let node = control_request_from(request("e", "")).expect("node mode");
        let prefix = control_request_from(request("e", "prefix")).expect("prefix mode");
        let mismatch = control_request_from(request("other", "node"));
        let invalid = control_request_from(request("e", "invalid"));

        assert!(matches!(
            node.action,
            RemoteControlAction::ResumeFromBreakpoint {
                mode: BreakpointResumeMode::Node,
                ..
            }
        ));
        assert!(matches!(
            prefix.action,
            RemoteControlAction::ResumeFromBreakpoint {
                mode: BreakpointResumeMode::Prefix,
                ..
            }
        ));
        assert!(mismatch.is_err());
        assert!(invalid.is_err());
    }

    #[test]
    fn control_request_decodes_restart_as_new_and_reset_to_point() {
        let request = |action| pb::SubmitControlRequest {
            scope: Some(pb::Scope {
                organization: "acme-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: "e".into(),
                run_id: "r".into(),
            }),
            command_id: "command".into(),
            expected_revision: 1,
            reason: "because".into(),
            action: Some(pb::ControlAction {
                action: Some(action),
            }),
        };

        let restart = control_request_from(request(pb::control_action::Action::RestartAsNew(
            pb::RestartAsNew {
                derive: Some(pb::RestartDeriveSelector {
                    state_keys: vec!["customer".into()],
                    invocation_outputs: vec!["charge".into()],
                    promise_views: Vec::new(),
                }),
                target_definition_json: Vec::new(),
                target_version: String::new(),
            },
        )))
        .expect("restart as new");
        let reset = control_request_from(request(pb::control_action::Action::ResetToPoint(
            pb::ResetToPoint {
                up_to_sequence: 3,
                preview_digest: "sha256:preview".into(),
                preview_expires_at: "2999-01-01T00:00:00Z".into(),
            },
        )))
        .expect("reset to point");

        assert!(matches!(
            restart.action,
            RemoteControlAction::RestartAsNew { ref derive, .. }
                if derive.state_keys == vec!["customer".to_string()]
                    && derive.invocation_outputs == vec!["charge".to_string()]
        ));
        assert!(matches!(
            reset.action,
            RemoteControlAction::ResetToPoint {
                up_to_sequence: 3,
                ..
            }
        ));
    }

    #[test]
    fn control_request_never_carries_wake_payload_into_audit_projection() {
        // Arrange
        let request = pb::SubmitControlRequest {
            scope: Some(pb::Scope {
                organization: "acme-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: "e".into(),
                run_id: "r".into(),
            }),
            command_id: "command".into(),
            expected_revision: 1,
            reason: "because".into(),
            action: Some(pb::ControlAction {
                action: Some(pb::control_action::Action::WakeWait(pb::WakeWait {
                    node: "wait".into(),
                    payload_json: br#"{"secret":"value"}"#.to_vec(),
                })),
            }),
        };

        // Act
        let request = control_request_from(request).expect("valid request");
        let audit_payload = request.action.redacted_audit_payload().to_string();

        // Assert
        assert!(!audit_payload.contains("value"));
    }

    #[test]
    fn sse_cursor_prefers_last_event_id_when_present() {
        // Arrange
        let mut headers = HeaderMap::new();
        headers.insert("last-event-id", "42".parse().unwrap());

        // Act
        let first_cursor = sse_after_cursor(&headers);
        headers.insert("last-event-id", "bad".parse().unwrap());
        let invalid_cursor = sse_after_cursor(&headers);

        // Assert
        assert_eq!(first_cursor.unwrap(), Some(42));
        assert!(invalid_cursor.is_err());
    }

    #[test]
    fn observe_filter_matches_node_and_kind() {
        // Arrange
        let all = ObserveFilter::try_new(Vec::new(), Vec::new()).expect("filter");
        let exact = ObserveFilter::try_new(vec!["echo".into()], vec!["node_finished".into()])
            .expect("filter");
        let finished = "node_finished".parse().unwrap();
        let started = "node_started".parse().unwrap();

        // Act
        let all_allows = all.allows(Some("echo"), finished);
        let exact_allows = exact.allows(Some("echo"), finished);
        let wrong_node = exact.allows(Some("prepare"), finished);
        let wrong_kind = exact.allows(Some("echo"), started);
        let split = split_observe_values(vec!["echo,verify".into(), " finish ".into()]);
        let unknown_filter = ObserveFilter::try_new(Vec::new(), vec!["unknown".into()]);

        // Assert
        assert!(all_allows);
        assert!(exact_allows);
        assert!(!wrong_node);
        assert!(!wrong_kind);
        assert_eq!(split, vec!["echo", "verify", "finish"]);
        assert!(unknown_filter.is_err());
    }

    #[test]
    fn publish_event_requires_a_json_object_payload() {
        let valid = validate_publish_event_request(publish_event_request(br#"{}"#));
        let invalid = validate_publish_event_request(publish_event_request(br#"[1]"#));

        assert!(valid.is_ok());
        assert!(invalid.is_err());
    }

    #[test]
    fn control_validation_helpers_cover_identity_pages_and_payload_boundaries() {
        // Arrange
        let scope = pb::Scope {
            organization: "test-org".into(),
            project: "acme".into(),
            environment: "prod".into(),
        };
        let execution = pb::ExecutionRef {
            execution_id: "execution".into(),
            run_id: "run".into(),
        };
        let mut page_size = 0;
        let mut too_large_page = MAX_CONTROL_PAGE_SIZE + 1;
        let mut node_ids = vec!["one,two".into(), " three ".into()];
        let mut event_kinds = vec!["node_finished".into()];
        let hold = pb::HoldPendingGateRequest {
            scope: Some(scope.clone()),
            execution: Some(execution.clone()),
            gate_id: "gate".into(),
            reason: "manual hold".into(),
            expected_revision: 4,
            idempotency_key: "key".into(),
        };
        let release = pb::ReleasePendingGateRequest {
            scope: Some(scope.clone()),
            execution: Some(execution.clone()),
            gate_id: "gate".into(),
            expected_revision: 4,
            idempotency_key: "key".into(),
        };
        let start = pb::StartExecutionRequest {
            scope: Some(scope.clone()),
            request_id: "request".into(),
            workflow_json: br#"{}"#.to_vec(),
            input_json: br#"{}"#.to_vec(),
            feature_decision_snapshot_json: serde_json::to_vec(&FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            ..Default::default()
        };
        let start_by_tag = pb::StartExecutionRequest {
            scope: Some(scope.clone()),
            request_id: "request-tag".into(),
            registered_workflow_id: "orders".into(),
            registered_workflow_version_tag: "stable".into(),
            input_json: br#"{}"#.to_vec(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            ..Default::default()
        };
        let start_by_latest = pb::StartExecutionRequest {
            scope: Some(scope.clone()),
            request_id: "request-latest".into(),
            registered_workflow_id: "orders".into(),
            input_json: br#"{}"#.to_vec(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            ..Default::default()
        };
        let start_with_conflicting_selectors = pb::StartExecutionRequest {
            scope: Some(scope.clone()),
            request_id: "request-both".into(),
            registered_workflow_id: "orders".into(),
            registered_workflow_version: "1.0.0".into(),
            registered_workflow_version_tag: "stable".into(),
            input_json: br#"{}"#.to_vec(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            ..Default::default()
        };
        let node_test = pb::StartNodeTestRequest {
            scope: Some(scope.clone()),
            request_id: "request".into(),
            draft_id: "draft".into(),
            node_id: "node".into(),
            event_json: br#"{}"#.to_vec(),
            context_json: br#"{}"#.to_vec(),
            variables_json: br#"{}"#.to_vec(),
            upstream_outputs_json: br#"{}"#.to_vec(),
            timeout_ms: 1000,
            ..Default::default()
        };

        // Act
        let valid_scope = scope_from(Some(scope.clone()));
        let missing_scope = scope_from(None);
        let valid_execution = execution_from(Some(execution.clone()));
        let invalid_execution = execution_from(Some(pb::ExecutionRef::default()));
        let list = validate_list_request(
            pb::ListExecutionsRequest {
                scope: Some(scope.clone()),
                page_size: 0,
                ..Default::default()
            },
            MAX_CONTROL_PAGE_SIZE,
        );
        let timeline = validate_timeline_request(
            pb::ListTimelineRequest {
                scope: Some(scope.clone()),
                execution: Some(execution.clone()),
                node_ids: node_ids.clone(),
                event_kinds: event_kinds.clone(),
                ..Default::default()
            },
            MAX_CONTROL_PAGE_SIZE,
        );
        let watch = validate_watch_request(pb::WatchExecutionRequest {
            scope: Some(scope.clone()),
            execution: Some(execution),
            node_ids: Vec::new(),
            event_kinds: Vec::new(),
            ..Default::default()
        });
        let hold_result = validate_hold_pending_gate_request(hold);
        let release_result = validate_release_pending_gate_request(release);
        let start_result = validate_start_execution_request(start, MAX_START_EXECUTION_BYTES);
        let start_by_tag_result =
            validate_start_execution_request(start_by_tag, MAX_START_EXECUTION_BYTES);
        let start_by_latest_result =
            validate_start_execution_request(start_by_latest, MAX_START_EXECUTION_BYTES);
        let conflicting_start_result = validate_start_execution_request(
            start_with_conflicting_selectors,
            MAX_START_EXECUTION_BYTES,
        );
        let mut start_without_snapshot = pb::StartExecutionRequest {
            scope: Some(scope.clone()),
            request_id: "request".into(),
            workflow_json: br#"{}"#.to_vec(),
            input_json: br#"{}"#.to_vec(),
            feature_decision_catalog_digest: FEATURE_DECISION_CATALOG_DIGEST.into(),
            ..Default::default()
        };
        start_without_snapshot
            .feature_decision_snapshot_json
            .clear();
        let start_default_result =
            validate_start_execution_request(start_without_snapshot, MAX_START_EXECUTION_BYTES);
        let node_result = validate_start_node_test_request(node_test, MAX_START_EXECUTION_BYTES);
        let validation_result =
            validate_validate_graph_workflow_request(pb::ValidateGraphWorkflowRequest {
                scope: Some(scope),
                request_id: "request".into(),
                document_json: br#"{}"#.to_vec(),
            });
        let page_result = validate_page_size(&mut page_size, MAX_CONTROL_PAGE_SIZE);
        let too_large_result = validate_page_size(&mut too_large_page, MAX_CONTROL_PAGE_SIZE);
        let identity = validate_pending_gate_identity("gate", "key");
        let bad_identity = validate_pending_gate_identity("gate\n", "key");
        let input = human_task_input(br#"{"approved":true}"#);
        let empty_input = human_task_input(&[]);
        let scalar_input = human_task_input(br#"true"#);
        let principal = human_principal(Some(pb::HumanPrincipal {
            subject_digest: "sha256:subject".into(),
            label: "operator".into(),
            audience: "engine".into(),
        }));
        let empty_principal = human_principal(Some(pb::HumanPrincipal::default()));
        node_ids.clear();
        event_kinds.clear();

        // Assert
        assert!(valid_scope.is_ok());
        assert_eq!(
            missing_scope.expect_err("scope required").code(),
            tonic::Code::InvalidArgument
        );
        assert!(valid_execution.is_ok());
        assert_eq!(
            invalid_execution.expect_err("execution required").code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(list.expect("list").page_size, 50);
        assert!(timeline.is_ok());
        assert!(watch.is_ok());
        assert!(hold_result.is_ok());
        assert!(release_result.is_ok());
        assert!(start_result.is_ok());
        assert!(start_by_tag_result.is_ok());
        assert!(start_by_latest_result.is_ok());
        assert!(conflicting_start_result.is_err());
        let defaulted_snapshot = start_default_result
            .expect("default feature decision snapshot")
            .feature_decision_snapshot_json;
        assert_eq!(
            serde_json::from_slice::<FeatureDecisionSnapshot>(&defaulted_snapshot)
                .expect("default snapshot"),
            FeatureDecisionSnapshot::empty()
        );
        assert!(node_result.is_ok());
        assert!(validation_result.is_ok());
        assert_eq!(page_size, 50);
        assert!(page_result.is_ok());
        assert!(
            matches!(too_large_result, Err(error) if error.code() == tonic::Code::InvalidArgument)
        );
        assert!(identity.is_ok());
        assert!(bad_identity.is_err());
        assert_eq!(input.expect("object")["approved"], true);
        assert!(empty_input.expect("empty object").is_empty());
        assert!(scalar_input.is_err());
        assert_eq!(
            principal.expect("principal").label.as_deref(),
            Some("operator")
        );
        assert!(empty_principal.is_none());
    }

    #[test]
    fn control_serialization_helpers_reject_invalid_references_and_map_receipts() {
        // Arrange
        let document = serde_json::to_vec(&WorkflowDocument::default()).expect("document");
        let applied = pb::CommandReceipt {
            status: pb::CommandStatus::Applied as i32,
            execution: Some(pb::ExecutionRef {
                execution_id: "new".into(),
                run_id: "run".into(),
            }),
            ..Default::default()
        };
        let source = pb::ExecutionRef {
            execution_id: "old".into(),
            run_id: "run".into(),
        };

        // Act
        let decoded = target_definition(&document);
        let empty = target_definition(&[]);
        let invalid_document = target_definition(br#"not-json"#);
        let valid_version = target_version("1.2.3");
        let invalid_version = target_version("version");
        let absent_preview = preview_token("", "");
        let partial_preview = preview_token("digest", "");
        let valid_preview = preview_token("digest", "2999-01-01T00:00:00Z");
        let invalid_preview = preview_token("digest", "not-a-date");
        let selector = restart_selector(Some(pb::RestartDeriveSelector {
            state_keys: vec!["customer".into()],
            invocation_outputs: vec!["charge".into()],
            promise_views: vec!["approval".into()],
        }));
        let receipt = restart_receipt_from_command(source.clone(), "command", &applied);
        let missing_receipt =
            restart_receipt_from_command(source, "command", &pb::CommandReceipt::default());
        let discovery = ControlDiscovery::new("http://rest", "http://grpc");
        let error = ControlError::new(ControlErrorCode::Conflict, "conflict");
        let status: Status = error.into();
        let rest_error = RestError::from(status.clone());
        let semantic_bytes = status
            .metadata()
            .get_bin("flektor-error-bin")
            .expect("semantic envelope metadata")
            .to_bytes()
            .expect("binary metadata bytes");
        let semantic_envelope: FlektorError =
            serde_json::from_slice(&semantic_bytes).expect("semantic error envelope");

        // Assert
        assert!(decoded.expect("document").is_some());
        assert!(empty.expect("empty definition").is_none());
        assert!(invalid_document.is_err());
        assert_eq!(
            valid_version
                .expect("version result")
                .expect("version")
                .to_string(),
            "1.2.3"
        );
        assert!(invalid_version.is_err());
        assert!(absent_preview.expect("no preview").is_none());
        assert!(partial_preview.is_err());
        assert_eq!(
            valid_preview.expect("preview").expect("token").digest,
            "digest"
        );
        assert!(invalid_preview.is_err());
        assert_eq!(selector.state_keys, vec!["customer"]);
        assert_eq!(receipt.expect("receipt").outcome, "created");
        assert!(missing_receipt.is_err());
        assert_eq!(discovery.authentication, "bearer");
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert_eq!(rest_error.0.code, ControlErrorCode::Conflict);
        assert_eq!(semantic_envelope.scope, "engine");
        assert_eq!(semantic_envelope.code_str(), "EXECUTION_CONFLICT");
        assert_eq!(semantic_envelope.category, "conflict");
        assert_eq!(*rest_error.0.envelope, semantic_envelope);
    }

    #[test]
    fn control_action_decoder_covers_human_queue_and_restart_variants() {
        // Arrange
        let request = |action| pb::SubmitControlRequest {
            scope: Some(pb::Scope {
                organization: "test-org".into(),
                project: "acme".into(),
                environment: "prod".into(),
            }),
            execution: Some(pb::ExecutionRef {
                execution_id: "e".into(),
                run_id: "r".into(),
            }),
            command_id: "command".into(),
            expected_revision: 1,
            reason: "because".into(),
            action: Some(pb::ControlAction {
                action: Some(action),
            }),
        };
        let actions = vec![
            pb::control_action::Action::Pause(pb::Pause {}),
            pb::control_action::Action::Resume(pb::Resume {}),
            pb::control_action::Action::Cancel(pb::Cancel {}),
            pb::control_action::Action::Terminate(pb::Terminate {}),
            pb::control_action::Action::ResumeSaga(pb::ResumeSaga {}),
            pb::control_action::Action::CompleteHumanTask(pb::CompleteHumanTask {
                task_id: "task".into(),
                input_json: br#"{"approved":true}"#.to_vec(),
                principal: Some(pb::HumanPrincipal {
                    subject_digest: "sha256:subject".into(),
                    ..Default::default()
                }),
                form_fingerprint: "form".into(),
            }),
            pb::control_action::Action::RejectHumanTask(pb::RejectHumanTask {
                task_id: "task".into(),
                input_json: Vec::new(),
                reason: "rejected".into(),
                principal: None,
            }),
            pb::control_action::Action::CancelHumanTask(pb::CancelHumanTask {
                task_id: "task".into(),
                reason: "cancelled".into(),
            }),
            pb::control_action::Action::RestartFromPrefix(pb::RestartFromPrefix {
                up_to_sequence: 3,
                preview_digest: "digest".into(),
                preview_expires_at: "2999-01-01T00:00:00Z".into(),
                ..Default::default()
            }),
            pb::control_action::Action::Reschedule(pb::Reschedule {
                item_id: "item".into(),
                expected_revision: 1,
                run_at: "2999-01-01T00:00:00Z".into(),
                reason: "retry".into(),
                actor: "operator".into(),
                idempotency_key: "key".into(),
            }),
            pb::control_action::Action::Dequeue(pb::Dequeue {
                item_id: "item".into(),
                expected_revision: 1,
                reason: "drop".into(),
                actor: "operator".into(),
                idempotency_key: "key".into(),
            }),
        ];

        // Act
        let decoded = actions
            .into_iter()
            .map(|action| control_request_from(request(action)))
            .collect::<Result<Vec<_>, _>>();
        let invalid_action = control_request_from(request(pb::control_action::Action::WakeWait(
            pb::WakeWait {
                node: "wait".into(),
                payload_json: br#"true"#.to_vec(),
            },
        )));
        let invalid_reference = validate_optional_source_ref(br#"true"#);
        let valid_reference = validate_optional_source_ref(
            br#"{"referenceType":"git","sourceRef":"workflow:orders@1.0.0"}"#,
        );
        let invalid_digest = validate_optional_digest(&"x".repeat(129));
        let valid_identity = validate_registration_identity("request", "key", "workflow", "1.0.0");
        let invalid_identity = validate_registration_identity("", "key", "workflow", "1.0.0");
        let valid_document = validate_registration_document(br#"{}"#);
        let invalid_document = validate_registration_document(br#"not-json"#);
        let mut headers = HeaderMap::new();
        headers.insert("last-event-id", "".parse().expect("header"));
        let empty_cursor = sse_after_cursor(&headers);

        // Assert
        assert!(decoded.is_ok());
        assert!(invalid_action.is_err());
        assert!(invalid_reference.is_err());
        assert!(valid_reference.is_ok());
        assert!(invalid_digest.is_err());
        assert!(valid_identity.is_ok());
        assert!(invalid_identity.is_err());
        assert!(valid_document.is_ok());
        assert!(invalid_document.is_err());
        assert_eq!(empty_cursor.expect("empty cursor"), None);
    }
}
