//! Connect-JSON request handlers for the control service.

#[cfg(feature = "code")]
use crate::transport_impl::connect_json::call_code;
#[cfg(feature = "code")]
use crate::transport_impl::connect_json::code;
use crate::transport_impl::connect_json::control;
use crate::transport_impl::connect_json::json_codec::{
    decode_json_bytes, string, string_or, strings, to_camel_json,
};
use crate::transport_impl::connect_json::proto_json::{
    decode_request, decode_request_with_defaults, decode_request_with_empty_message_fields,
};
use crate::transport_impl::connect_json::{
    ClippyTonicResponse, ConnectJsonState, EMPTY_FEATURE_DECISION_SNAPSHOT,
    FEATURE_DECISION_CATALOG_DIGEST, GatewayChannel, GrpcRequest, Status, call_control,
};
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use prost::Message;
use serde::Serialize;
use serde_json::{Value, json};
use std::future::Future;
use std::marker::PhantomData;

type ControlClient = control::control_service_client::ControlServiceClient<GatewayChannel>;
type ControlDecoder<Request> = fn(&Value) -> Result<Request, (StatusCode, String)>;

struct ControlRoute<Request, Response> {
    decode: ControlDecoder<Request>,
    response: PhantomData<fn() -> Response>,
}

impl<Request, Response> ControlRoute<Request, Response> {
    const fn new(decode: ControlDecoder<Request>) -> Self {
        Self {
            decode,
            response: PhantomData,
        }
    }

    async fn handle<Call, CallFuture>(
        &self,
        state: &ConnectJsonState,
        authorization: Option<&str>,
        value: Value,
        call: Call,
    ) -> Result<Value, (StatusCode, String)>
    where
        Request: Message + Default + Send + 'static,
        Response: Serialize + Send + 'static,
        Call: FnOnce(ControlClient, GrpcRequest<Request>) -> CallFuture,
        CallFuture: Future<Output = Result<ClippyTonicResponse<Response>, Status>>,
    {
        let request = (self.decode)(&value)?;
        let response = call_control(state, authorization, call, request)
            .await?
            .into_inner();
        to_camel_json(response)
    }
}

macro_rules! define_control_routes {
    ($( $name:ident => ($request:ty, $response:ty, $decode:expr, $rpc:ident); )*) => {
        $(
            pub(super) async fn $name(
                state: &ConnectJsonState,
                authorization: Option<&str>,
                value: Value,
            ) -> Result<Value, (StatusCode, String)> {
                ControlRoute::<$request, $response>::new($decode)
                    .handle(state, authorization, value, |mut client, request| async move {
                        client.$rpc(request).await
                    })
                    .await
            }
        )*
    };
}

define_control_routes! {
    get_info => (control::ControlInfoRequest, control::ControlInfoResponse, decode_request::<control::ControlInfoRequest>, get_info);
    get_effective_config => (control::GetEffectiveConfigRequest, control::GetEffectiveConfigResponse, decode_request::<control::GetEffectiveConfigRequest>, get_effective_config);
    get_host_status => (control::GetHostStatusRequest, control::GetHostStatusResponse, decode_request::<control::GetHostStatusRequest>, get_host_status);
    unregister_workflow => (control::UnregisterWorkflowRequest, control::UnregisterWorkflowResponse, decode_request::<control::UnregisterWorkflowRequest>, unregister_workflow);
    plan_migration => (control::PlanMigrationRequest, control::MigrationPlan, |value| decode_request_with_empty_message_fields::<control::PlanMigrationRequest>(value, &["execution"]), plan_migration);
    apply_migration => (control::ApplyMigrationRequest, control::MigrationReceiptResponse, |value| decode_request_with_empty_message_fields::<control::ApplyMigrationRequest>(value, &["execution"]), apply_migration);
    get_migration_receipt => (control::GetMigrationReceiptRequest, control::MigrationReceiptResponse, decode_request::<control::GetMigrationReceiptRequest>, get_migration_receipt);
    list_executions => (control::ListExecutionsRequest, control::ListExecutionsResponse, decode_request::<control::ListExecutionsRequest>, list_executions);
    apply_batch => (control::ApplyBatchRequest, control::BatchCommandReceipt, decode_request::<control::ApplyBatchRequest>, apply_batch);
    get_batch => (control::GetBatchRequest, control::GetBatchResponse, decode_request::<control::GetBatchRequest>, get_batch);
    pending_status => (control::GetPendingExecutionStatusRequest, control::PendingExecutionStatus, |value| decode_request_with_empty_message_fields::<control::GetPendingExecutionStatusRequest>(value, &["execution"]), get_pending_execution_status);
    hold_pending_gate => (control::HoldPendingGateRequest, control::PendingGateReceipt, |value| decode_request_with_empty_message_fields::<control::HoldPendingGateRequest>(value, &["execution"]), hold_pending_gate);
    release_pending_gate => (control::ReleasePendingGateRequest, control::PendingGateReceipt, |value| decode_request_with_empty_message_fields::<control::ReleasePendingGateRequest>(value, &["execution"]), release_pending_gate);
    list_timeline => (control::ListTimelineRequest, control::ListTimelineResponse, |value| decode_request_with_empty_message_fields::<control::ListTimelineRequest>(value, &["execution"]), list_timeline);
    get_execution_trace => (control::GetExecutionTraceRequest, control::GetExecutionTraceResponse, |value| decode_request_with_empty_message_fields::<control::GetExecutionTraceRequest>(value, &["execution"]), get_execution_trace);
    set_capture => (control::SetCaptureRequest, control::SetCaptureResponse, |value| decode_request_with_defaults::<control::SetCaptureRequest>(value, &["execution"], &[("commandId", "sdk-set-capture")]), set_capture);
    start_node_test => (control::StartNodeTestRequest, control::StartNodeTestResponse, |value| decode_request_with_defaults::<control::StartNodeTestRequest>(value, &[], &[("requestId", "sdk-gateway-node-test")]), start_node_test);
    get_control_receipt => (control::GetControlReceiptRequest, control::CommandReceipt, |value| decode_request_with_empty_message_fields::<control::GetControlReceiptRequest>(value, &["execution"]), get_control_receipt);
    repin_execution => (control::RepinExecutionRequest, control::CommandReceipt, |value| decode_request_with_empty_message_fields::<control::RepinExecutionRequest>(value, &["execution"]), repin_execution);
    list_schedules => (control::ListSchedulesRequest, control::ListSchedulesResponse, decode_request::<control::ListSchedulesRequest>, list_schedules);
    create_schedule => (control::CreateScheduleRequest, control::ScheduleWriteReceipt, decode_request::<control::CreateScheduleRequest>, create_schedule);
    update_schedule => (control::UpdateScheduleRequest, control::ScheduleWriteReceipt, decode_request::<control::UpdateScheduleRequest>, update_schedule);
    get_schedule => (control::GetScheduleRequest, control::ScheduleRecord, decode_request::<control::GetScheduleRequest>, get_schedule);
    get_schedule_receipt => (control::GetScheduleReceiptRequest, control::GetScheduleReceiptResponse, decode_request::<control::GetScheduleReceiptRequest>, get_schedule_receipt);
    backfill_schedule => (control::BackfillScheduleRequest, control::ScheduleOccurrencesReceipt, decode_request::<control::BackfillScheduleRequest>, backfill_schedule);
    publish_event => (control::PublishEventRequest, control::PublishEventResponse, decode_request::<control::PublishEventRequest>, publish_event);
    send_signal => (control::SendSignalRequest, control::SignalReceipt, |value| decode_request_with_defaults::<control::SendSignalRequest>(value, &["execution"], &[("contentType", "application/json")]), send_signal);
    get_promise => (control::GetPromiseRequest, control::GetPromiseResponse, |value| decode_request_with_empty_message_fields::<control::GetPromiseRequest>(value, &["execution"]), get_promise);
    query_execution => (control::QueryExecutionRequest, control::QueryResponse, |value| decode_request_with_defaults::<control::QueryExecutionRequest>(value, &["execution"], &[("contentType", "application/json")]), query_execution);
    submit_update => (control::SubmitUpdateRequest, control::UpdateReceipt, |value| decode_request_with_defaults::<control::SubmitUpdateRequest>(value, &["execution"], &[("contentType", "application/json")]), submit_update);
    get_update_result => (control::GetUpdateResultRequest, control::UpdateResultResponse, |value| decode_request_with_empty_message_fields::<control::GetUpdateResultRequest>(value, &["execution"]), get_update_result);
    export_replay => (control::ExportReplayRequest, control::ExportReplayResponse, |value| decode_request_with_empty_message_fields::<control::ExportReplayRequest>(value, &["execution"]), export_replay);
    preview_restart => (control::PreviewRestartRequest, control::PreviewRestartResponse, |value| decode_request_with_empty_message_fields::<control::PreviewRestartRequest>(value, &["execution"]), preview_restart);
    restart_as_new => (control::RestartAsNewRequest, control::RestartReceipt, |value| decode_request_with_defaults::<control::RestartAsNewRequest>(value, &["execution"], &[("commandId", "sdk-gateway-restart")]), restart_as_new);
    preview_reset => (control::PreviewResetRequest, control::PreviewResetResponse, |value| decode_request_with_empty_message_fields::<control::PreviewResetRequest>(value, &["execution"]), preview_reset);
    reset_to_point => (control::ResetToPointRequest, control::RestartReceipt, |value| decode_request_with_defaults::<control::ResetToPointRequest>(value, &["execution"], &[("commandId", "sdk-gateway-reset")]), reset_to_point);
}

pub(super) async fn register_graph(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request_with_defaults::<control::RegisterGraphWorkflowRequest>(
        &value,
        &[],
        &[
            ("requestId", "sdk-gateway-register"),
            ("idempotencyKey", "sdk-gateway-register"),
            ("workflowVersion", "1.0.0"),
        ],
    )?;
    let mut document =
        serde_json::from_slice::<Value>(&request.document_json).unwrap_or_else(|_| json!({}));
    if let Some(document) = document.as_object_mut()
        && !document.contains_key("apiVersion")
        && let Some(version) = document.remove("version")
    {
        document.insert("apiVersion".into(), version);
    }
    if request.workflow_id.is_empty() {
        request.workflow_id = document
            .pointer("/workflow/id")
            .and_then(Value::as_str)
            .unwrap_or("sdk-playground")
            .to_owned();
    }
    request.document_json = serde_json::to_vec(&document)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.register_graph_workflow(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn validate_graph(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request_with_defaults::<control::ValidateGraphWorkflowRequest>(
        &value,
        &[],
        &[("requestId", "sdk-gateway-validate")],
    )?;
    let document =
        serde_json::from_slice::<Value>(&request.document_json).unwrap_or_else(|_| json!({}));
    request.document_json = serde_json::to_vec(&document)
        .map_err(|error| (StatusCode::BAD_REQUEST, error.to_string()))?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.validate_graph_workflow(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

#[cfg(feature = "code")]
pub(super) async fn register_code(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<code::RegisterWorkflowRequest>(
        &value,
        &[],
        &[
            ("requestId", "sdk-gateway-register-code"),
            ("idempotencyKey", "sdk-gateway-register-code"),
            ("workflowVersion", "1.0.0"),
        ],
    )?;
    let response = call_code(
        state,
        authorization,
        |mut client, request| async move { client.register_workflow(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn start_execution(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = start_execution_request(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.start_execution(request).await },
        request,
    )
    .await?
    .into_inner();
    let execution = response
        .execution
        .map(|reference| json!({"executionId": reference.execution_id, "runId": reference.run_id}));
    Ok(json!({
        "execution": execution,
        "executionId": execution.as_ref().and_then(|item| item.get("executionId")),
        "runId": execution.as_ref().and_then(|item| item.get("runId")),
        "status": response.status,
        "submittedAt": response.submitted_at,
    }))
}

fn start_execution_request(
    value: &Value,
) -> Result<control::StartExecutionRequest, (StatusCode, String)> {
    let mut request = decode_request_with_defaults::<control::StartExecutionRequest>(
        value,
        &[],
        &[("requestId", "sdk-gateway-start")],
    )?;
    let input = serde_json::from_slice::<Value>(&request.input_json)
        .ok()
        .unwrap_or(Value::Null);
    request.input_json = serde_json::to_vec(&input).unwrap_or_else(|_| b"null".to_vec());
    if request.registered_workflow_version.is_empty()
        && request.registered_workflow_version_tag.is_empty()
    {
        "1.0.0".clone_into(&mut request.registered_workflow_version);
    }
    if request.feature_decision_snapshot_json.is_empty() {
        request
            .feature_decision_snapshot_json
            .extend_from_slice(EMPTY_FEATURE_DECISION_SNAPSHOT);
    }
    if request.feature_decision_catalog_digest.is_empty() {
        FEATURE_DECISION_CATALOG_DIGEST.clone_into(&mut request.feature_decision_catalog_digest);
    }
    Ok(request)
}

pub(super) async fn take_execution_result(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::TakeExecutionResultRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.take_execution_result(request).await },
        request,
    )
    .await?
    .into_inner();
    let result = serde_json::from_slice::<Value>(&response.result_json).ok();
    let error_envelope = serde_json::from_slice::<Value>(&response.error_envelope_json).ok();
    Ok(json!({
        "status": response.status,
        "resultJson": STANDARD.encode(&response.result_json),
        "result": result,
        "errorMessage": response.error_message,
        "errorEnvelopeJson": STANDARD.encode(&response.error_envelope_json),
        "errorEnvelope": error_envelope,
        "traceJson": response.trace_json,
    }))
}

pub(super) async fn get_execution(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::GetExecutionRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_execution(request).await },
        request,
    )
    .await?
    .into_inner();
    let summary = response.summary.clone();
    let summary_json = to_camel_json(summary.clone())?;
    let output = response
        .output_json
        .as_deref()
        .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok());
    let view = serde_json::from_slice::<Value>(&response.redacted_view_json).ok();
    let result = view
        .as_ref()
        .and_then(|item| item.get("result").or_else(|| item.get("output")))
        .cloned()
        .or_else(|| output.clone())
        .or_else(|| summary.as_ref().map(|item| json!({"status": item.status})))
        .unwrap_or(Value::Null);
    Ok(json!({
        "result": result,
        "redactedViewJson": STANDARD.encode(response.redacted_view_json.as_slice()),
        "outputJson": response.output_json.as_deref().map(|bytes| STANDARD.encode(bytes)),
        "summary": summary_json,
    }))
}

pub(super) async fn query_executions(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = visibility_query_request(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.query_executions(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn count_executions(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request::<control::CountExecutionsRequest>(&value)?;
    request.filter = visibility_filter(value.get("filter").unwrap_or(&Value::Null))?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.count_executions(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn preview_batch(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request::<control::PreviewBatchRequest>(&value)?;
    if request.command_id.as_deref() == Some("") {
        request.command_id = None;
    }
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.preview_batch(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn control_batch(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
    operation: &'static str,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::BatchControlRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        move |mut client, request| async move {
            match operation {
                "pause" => client.pause_batch(request).await,
                "resume" => client.resume_batch(request).await,
                _ => client.cancel_batch(request).await,
            }
        },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn query_archive(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request::<control::QueryArchiveRequest>(&value)?;
    let archive_scope = request
        .scope
        .as_ref()
        .ok_or((StatusCode::BAD_REQUEST, "archive scope is invalid".into()))?;
    if archive_scope.organization_id.trim().is_empty()
        || archive_scope.project_id.trim().is_empty()
        || archive_scope.environment.trim().is_empty()
    {
        return Err((StatusCode::BAD_REQUEST, "archive scope is invalid".into()));
    }
    if value.get("pageSize").is_none() {
        request.page_size = 50;
    }
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.query_archive(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_archived_execution(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request_with_empty_message_fields::<
        control::GetArchivedExecutionRequest,
    >(&value, &["execution"])?;
    request.scope = Some(archive_scope(&value["scope"])?);
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_archived_execution(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn restore_archive(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request_with_empty_message_fields::<control::RestoreArchiveRequest>(
        &value,
        &["execution"],
    )?;
    request.scope = Some(archive_scope(&value["scope"])?);
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.restore_archive(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

fn archive_scope(value: &Value) -> Result<control::ArchiveScope, (StatusCode, String)> {
    let scope = control::ArchiveScope {
        organization_id: string(value, "organization_id", "organizationId"),
        project_id: string(value, "project_id", "projectId"),
        environment: string(value, "environment", "environment"),
    };
    if scope.organization_id.trim().is_empty()
        || scope.project_id.trim().is_empty()
        || scope.environment.trim().is_empty()
    {
        return Err((StatusCode::BAD_REQUEST, "archive scope is invalid".into()));
    }
    Ok(scope)
}

fn visibility_query_request(
    value: &Value,
) -> Result<control::QueryExecutionsRequest, (StatusCode, String)> {
    let mut request = decode_request::<control::QueryExecutionsRequest>(value)?;
    request.filter = visibility_filter(value.get("filter").unwrap_or(&Value::Null))?;
    if value.get("pageSize").is_none() {
        request.page_size = 50;
    }
    if value.get("order").is_some() {
        let order = request.order.get_or_insert(control::ExecutionOrder {
            key: 1,
            direction: 2,
        });
        if order.key == 0 {
            order.key = 1;
        }
        if order.direction == 0 {
            order.direction = 2;
        }
    }
    if !(1..=200).contains(&request.page_size) || request.cursor.len() > 2048 {
        return Err((
            StatusCode::BAD_REQUEST,
            "execution visibility query is invalid".into(),
        ));
    }
    Ok(request)
}

fn visibility_filter(
    value: &Value,
) -> Result<Option<control::ExecutionFilter>, (StatusCode, String)> {
    if !value.is_object() {
        return Ok(None);
    }
    let started_at = visibility_time_range(value, "started_at", "startedAt");
    let updated_at = visibility_time_range(value, "updated_at", "updatedAt");
    let finished_at = visibility_time_range(value, "finished_at", "finishedAt");
    let parent = value.get("parent").map(|parent| control::ExecutionRef {
        execution_id: string_or(parent, &["execution_id", "executionId"], ""),
        run_id: string_or(parent, &["run_id", "runId"], ""),
    });
    let attributes = value
        .get("attributes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(visibility_attribute)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(control::ExecutionFilter {
        workflow_ids: strings(value, "workflow_ids"),
        workflow_versions: strings(value, "workflow_versions"),
        workflow_digests: strings(value, "workflow_digests"),
        statuses: strings(value, "statuses"),
        started_at,
        updated_at,
        finished_at,
        parent,
        error_classes: strings(value, "error_classes"),
        error_codes: strings(value, "error_codes"),
        attributes,
        pinned_workflow_versions: strings(value, "pinned_workflow_versions"),
        pinned_build_ids: strings(value, "pinned_build_ids"),
    }))
}

fn visibility_time_range(
    value: &Value,
    snake_name: &str,
    camel_name: &str,
) -> Option<control::TimeRange> {
    let range = value.get(snake_name).or_else(|| value.get(camel_name))?;
    Some(control::TimeRange {
        from: string_or(range, &["from"], ""),
        to: string_or(range, &["to"], ""),
    })
}

fn visibility_attribute(value: &Value) -> Result<control::AttributeTerm, (StatusCode, String)> {
    use control::attribute_term::Value as AttributeValue;
    let name = string(value, "name", "name");
    let operator = match string_or(value, &["operator"], "equal").as_str() {
        "equal" | "eq" | "ATTRIBUTE_OPERATOR_EQUAL" => 1,
        "lessThan" | "less_than" | "lt" | "ATTRIBUTE_OPERATOR_LESS_THAN" => 2,
        "lessThanOrEqual"
        | "less_than_or_equal"
        | "lte"
        | "ATTRIBUTE_OPERATOR_LESS_THAN_OR_EQUAL" => 3,
        "greaterThan" | "greater_than" | "gt" | "ATTRIBUTE_OPERATOR_GREATER_THAN" => 4,
        "greaterThanOrEqual"
        | "greater_than_or_equal"
        | "gte"
        | "ATTRIBUTE_OPERATOR_GREATER_THAN_OR_EQUAL" => 5,
        _ => 0,
    };
    let values = value.get("value").unwrap_or(value);
    let found = [
        "keyword",
        "integer",
        "boolean",
        "datetime",
        "date_time",
        "dateTime",
    ]
    .into_iter()
    .find_map(|field| values.get(field).map(|value| (field, value)));
    let attribute_value = match found {
        Some(("keyword", value)) => value
            .as_str()
            .map(|value| AttributeValue::Keyword(value.into())),
        Some(("integer", value)) => value
            .as_i64()
            .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
            .map(AttributeValue::Integer),
        Some(("boolean", value)) => value.as_bool().map(AttributeValue::Boolean),
        Some(("datetime" | "date_time" | "dateTime", value)) => value
            .as_str()
            .map(|value| AttributeValue::Datetime(value.into())),
        _ => None,
    }
    .ok_or_else(|| {
        (
            StatusCode::BAD_REQUEST,
            "execution visibility filter is invalid".into(),
        )
    })?;
    Ok(control::AttributeTerm {
        name,
        operator,
        value: Some(attribute_value),
    })
}

pub(super) async fn explain_readiness(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::ExplainReadinessRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.explain_readiness(request).await },
        request,
    )
    .await?
    .into_inner();
    let readiness = response
        .readiness_json
        .parse::<Value>()
        .map_err(|_| (StatusCode::BAD_GATEWAY, "invalid readiness response".into()))?;
    Ok(readiness)
}

pub(super) async fn submit_control(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = submit_control_request(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.submit_control(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

fn submit_control_request(
    value: &Value,
) -> Result<control::SubmitControlRequest, (StatusCode, String)> {
    decode_request_with_defaults(
        value,
        &["execution"],
        &[("commandId", "sdk-gateway-control")],
    )
}

pub(super) async fn change_schedule_state(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
    action: &'static str,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::ChangeScheduleStateRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        move |mut client, request| async move {
            match action {
                "pause" => client.pause_schedule(request).await,
                "resume" => client.resume_schedule(request).await,
                "delete" => client.delete_schedule(request).await,
                _ => unreachable!(),
            }
        },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn trigger_schedule(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let mut request = decode_request::<control::TriggerScheduleRequest>(&value)?;
    request.expected_revision.get_or_insert(0);
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.trigger_schedule(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn settle_promise(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = settle_promise_request(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.settle_promise(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

fn settle_promise_request(
    value: &Value,
) -> Result<control::SettlePromiseRequest, (StatusCode, String)> {
    let mut normalized = value.clone();
    let object = normalized
        .as_object_mut()
        .ok_or((StatusCode::BAD_REQUEST, "request must be an object".into()))?;
    let has_outcome = ["valueJson", "error"]
        .iter()
        .any(|field| object.get(*field).is_some_and(|value| !value.is_null()));
    if !has_outcome {
        object.insert("valueJson".into(), Value::String(String::new()));
    }
    decode_request::<control::SettlePromiseRequest>(&normalized)
}

pub(super) async fn evaluate_policy_batch(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = evaluate_policy_batch_request(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.evaluate_policy_batch(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

fn evaluate_policy_batch_request(
    value: &Value,
) -> Result<control::EvaluatePolicyBatchRequest, (StatusCode, String)> {
    let mut request = decode_request::<control::EvaluatePolicyBatchRequest>(value)?;
    if let Some(raw_inputs) = value.get("inputs").and_then(Value::as_array) {
        for (input, raw_input) in request.inputs.iter_mut().zip(raw_inputs) {
            input.values_json = raw_input
                .get("valuesJson")
                .and_then(decode_json_bytes)
                .and_then(|value| serde_json::to_vec(&value).ok())
                .unwrap_or_default();
        }
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::{
        evaluate_policy_batch_request, settle_promise_request, start_execution_request,
        submit_control_request, visibility_attribute,
    };
    use crate::transport_impl::connect_json::control::attribute_term::Value;
    use crate::transport_impl::connect_json::control::control_action::Action;
    use crate::transport_impl::connect_json::control::settle_promise_request::Outcome as SettlePromiseOutcome;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::json;

    #[test]
    fn start_execution_maps_opt_in_output_capture_and_preserves_default() {
        // Arrange
        let requested = json!({
            "scope": {"organization": "acme", "project": "test", "environment": "local"},
            "includeNodeOutputs": true
        });
        let default = json!({
            "scope": {"organization": "acme", "project": "test", "environment": "local"}
        });

        // Act
        let requested = start_execution_request(&requested).expect("requested start request");
        let default = start_execution_request(&default).expect("default start request");

        // Assert
        assert!(requested.include_node_outputs);
        assert!(!default.include_node_outputs);
    }

    #[test]
    fn start_execution_decodes_json_inputs_and_preserves_scope_and_idempotency() {
        // Arrange
        let workflow_json = STANDARD.encode(br#"{"workflow":{"id":"orders"}}"#);
        let input_json = STANDARD.encode(br#"{"customer":"Ada"}"#);
        let value = json!({
            "scope": {"organization": "acme", "project": "orders", "environment": "prod"},
            "requestId": "request-1",
            "workflowJson": workflow_json,
            "inputJson": input_json,
            "registeredWorkflowId": "orders",
            "registeredWorkflowVersion": "2.0.0",
            "idempotencyKey": "start-1",
            "executionId": "execution-1",
            "runId": "run-1",
            "collectResult": true,
            "includeNodeOutputs": true
        });

        // Act
        let request = start_execution_request(&value).expect("start request");

        // Assert
        assert_eq!(request.scope.unwrap().project, "orders");
        assert_eq!(request.request_id, "request-1");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.workflow_json)
                .expect("workflow JSON"),
            json!({"workflow": {"id": "orders"}})
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.input_json).expect("input JSON"),
            json!({"customer": "Ada"})
        );
        assert_eq!(request.registered_workflow_id, "orders");
        assert_eq!(request.registered_workflow_version, "2.0.0");
        assert!(request.registered_workflow_version_tag.is_empty());
        assert_eq!(request.idempotency_key, "start-1");
        assert_eq!(request.execution_id, "execution-1");
        assert_eq!(request.run_id, "run-1");
        assert!(request.collect_result);
        assert!(request.include_node_outputs);
    }

    #[test]
    fn start_execution_maps_a_workflow_version_tag_without_inventing_a_version() {
        // Arrange
        let input_json = STANDARD.encode(br#"{"order":42}"#);
        let value = json!({
            "scope": {"organization": "acme", "project": "billing", "environment": "staging"},
            "registeredWorkflowId": "normalize",
            "registeredWorkflowVersionTag": "stable",
            "inputJson": input_json
        });

        // Act
        let request = start_execution_request(&value).expect("start request");

        // Assert
        assert_eq!(request.registered_workflow_id, "normalize");
        assert!(request.registered_workflow_version.is_empty());
        assert_eq!(request.registered_workflow_version_tag, "stable");
    }

    #[test]
    fn start_execution_preserves_the_profile_selector() {
        // Arrange
        let value = json!({
            "scope": {"organization": "acme", "project": "orders", "environment": "prod"},
            "registeredWorkflowId": "orders",
            "profile": {"profileId": "payments", "version": "4", "namespace": "commerce"}
        });

        // Act
        let request = start_execution_request(&value).expect("start request");

        // Assert
        let profile = request.profile.expect("runtime profile");
        assert_eq!(profile.profile_id, "payments");
        assert_eq!(profile.version, 4);
        assert_eq!(profile.namespace, "commerce");
    }

    #[test]
    fn submit_control_decodes_canonical_proto3_oneof_and_bytes() {
        let payload = STANDARD.encode(br#"{"ok":true}"#);
        let request = submit_control_request(&json!({
            "scope": {"organization": "acme", "project": "test", "environment": "local"},
            "execution": {"executionId": "execution-1", "runId": "run-2"},
            "commandId": "command-1",
            "expectedRevision": "9007199254740993",
            "action": {"wakeWait": {"node": "timer", "payloadJson": payload}}
        }))
        .expect("canonical control request");

        assert_eq!(
            request.execution.expect("execution").execution_id,
            "execution-1"
        );
        assert_eq!(request.expected_revision, 9_007_199_254_740_993);
        assert!(matches!(
            request.action.and_then(|action| action.action),
            Some(Action::WakeWait(action))
                if action.node == "timer" && action.payload_json == br#"{"ok":true}"#
        ));
    }

    #[test]
    fn submit_control_keeps_gateway_defaults_and_leaves_action_validation_to_host() {
        let request = submit_control_request(&json!({
            "scope": {"organization": "acme", "project": "test", "environment": "local"},
            "execution": null,
            "commandId": ""
        }))
        .expect("protobuf request with gateway defaults");

        assert_eq!(request.command_id, "sdk-gateway-control");
        assert!(request.execution.is_some());
        assert!(request.action.is_none());
    }

    #[test]
    fn evaluate_policy_batch_decodes_generated_messages_and_normalizes_json_bytes() {
        let values_json = STANDARD.encode(br#"{"tier":"gold","limit":5}"#);
        let request = evaluate_policy_batch_request(&json!({
            "scope": {"organization": "acme", "project": "test", "environment": "local"},
            "baseline": {"id": "base", "version": "9007199254740993", "digest": "sha256:base"},
            "candidate": {"id": "next", "version": "7", "digest": "sha256:next"},
            "inputs": [{"reference": "account", "valuesJson": values_json}],
            "compareKeys": ["tier", "limit"]
        }))
        .expect("canonical policy batch request");

        assert_eq!(
            request.baseline.expect("baseline").version,
            9_007_199_254_740_993
        );
        assert_eq!(request.candidate.expect("candidate").version, 7);
        assert_eq!(request.inputs[0].reference, "account");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.inputs[0].values_json)
                .expect("JSON input bytes"),
            json!({"limit": 5, "tier": "gold"})
        );
        assert_eq!(request.compare_keys, ["tier", "limit"]);
    }

    #[test]
    fn visibility_filter_accepts_canonical_signed_64_bit_json_strings() {
        let filter = visibility_attribute(&json!({
            "name": "attempt",
            "operator": "ATTRIBUTE_OPERATOR_EQUAL",
            "integer": "-9223372036854775808"
        }))
        .expect("valid integer attribute");

        assert!(matches!(filter.value, Some(Value::Integer(i64::MIN))));
    }

    #[test]
    fn settle_promise_decodes_generated_oneof_and_preserves_empty_value_default() {
        let scope = json!({"organization": "acme", "project": "test", "environment": "local"});
        let value = settle_promise_request(&json!({"scope": scope, "token": "token"}))
            .expect("default outcome request");
        assert!(matches!(
            value.outcome,
            Some(SettlePromiseOutcome::ValueJson(bytes))
                if bytes.is_empty()
        ));

        let error = settle_promise_request(&json!({
            "scope": scope,
            "token": "token",
            "error": {"code": "DECLINED", "message": "declined"}
        }))
        .expect("error outcome request");
        assert!(matches!(
            error.outcome,
            Some(SettlePromiseOutcome::Error(error))
                if error.code == "DECLINED" && error.message == "declined"
        ));
    }
}
