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
    ConnectJsonState, EMPTY_FEATURE_DECISION_SNAPSHOT, FEATURE_DECISION_CATALOG_DIGEST,
    call_control,
};
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};

pub(super) async fn get_info(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::ControlInfoRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_info(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_effective_config(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::GetEffectiveConfigRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_effective_config(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_host_status(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::GetHostStatusRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_host_status(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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

pub(super) async fn unregister_workflow(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::UnregisterWorkflowRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.unregister_workflow(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn plan_migration(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::PlanMigrationRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.plan_migration(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn apply_migration(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::ApplyMigrationRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.apply_migration(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_migration_receipt(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::GetMigrationReceiptRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_migration_receipt(request).await },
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
        request.registered_workflow_version = "1.0.0".to_owned();
    }
    if request.feature_decision_snapshot_json.is_empty() {
        request
            .feature_decision_snapshot_json
            .extend_from_slice(EMPTY_FEATURE_DECISION_SNAPSHOT);
    }
    if request.feature_decision_catalog_digest.is_empty() {
        request.feature_decision_catalog_digest = FEATURE_DECISION_CATALOG_DIGEST.to_owned();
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

pub(super) async fn list_executions(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::ListExecutionsRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.list_executions(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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

pub(super) async fn apply_batch(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::ApplyBatchRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.apply_batch(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_batch(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::GetBatchRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_batch(request).await },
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

pub(super) async fn pending_status(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<
        control::GetPendingExecutionStatusRequest,
    >(&value, &["execution"])?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_pending_execution_status(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn hold_pending_gate(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::HoldPendingGateRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.hold_pending_gate(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn release_pending_gate(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::ReleasePendingGateRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.release_pending_gate(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn list_timeline(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::ListTimelineRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.list_timeline(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_execution_trace(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::GetExecutionTraceRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_execution_trace(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn set_capture(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::SetCaptureRequest>(
        &value,
        &["execution"],
        &[("commandId", "sdk-set-capture")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.set_capture(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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

pub(super) async fn start_node_test(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::StartNodeTestRequest>(
        &value,
        &[],
        &[("requestId", "sdk-gateway-node-test")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.start_node_test(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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

pub(super) async fn get_control_receipt(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::GetControlReceiptRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_control_receipt(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn repin_execution(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::RepinExecutionRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.repin_execution(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn list_schedules(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.list_schedules(request).await },
        decode_request::<control::ListSchedulesRequest>(&value)?,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn create_schedule(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.create_schedule(request).await },
        decode_request::<control::CreateScheduleRequest>(&value)?,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn update_schedule(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.update_schedule(request).await },
        decode_request::<control::UpdateScheduleRequest>(&value)?,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_schedule(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_schedule(request).await },
        decode_request::<control::GetScheduleRequest>(&value)?,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_schedule_receipt(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_schedule_receipt(request).await },
        decode_request::<control::GetScheduleReceiptRequest>(&value)?,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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

pub(super) async fn backfill_schedule(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.backfill_schedule(request).await },
        decode_request::<control::BackfillScheduleRequest>(&value)?,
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

pub(super) async fn publish_event(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request::<control::PublishEventRequest>(&value)?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.publish_event(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn send_signal(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::SendSignalRequest>(
        &value,
        &["execution"],
        &[("contentType", "application/json")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.send_signal(request).await },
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

pub(super) async fn get_promise(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::GetPromiseRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_promise(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn query_execution(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::QueryExecutionRequest>(
        &value,
        &["execution"],
        &[("contentType", "application/json")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.query_execution(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn submit_update(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::SubmitUpdateRequest>(
        &value,
        &["execution"],
        &[("contentType", "application/json")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.submit_update(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn get_update_result(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::GetUpdateResultRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.get_update_result(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn export_replay(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::ExportReplayRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.export_replay(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn preview_restart(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::PreviewRestartRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.preview_restart(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn restart_as_new(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::RestartAsNewRequest>(
        &value,
        &["execution"],
        &[("commandId", "sdk-gateway-restart")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.restart_as_new(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn preview_reset(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_empty_message_fields::<control::PreviewResetRequest>(
        &value,
        &["execution"],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.preview_reset(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
}

pub(super) async fn reset_to_point(
    state: &ConnectJsonState,
    authorization: Option<&str>,
    value: Value,
) -> Result<Value, (StatusCode, String)> {
    let request = decode_request_with_defaults::<control::ResetToPointRequest>(
        &value,
        &["execution"],
        &[("commandId", "sdk-gateway-reset")],
    )?;
    let response = call_control(
        state,
        authorization,
        |mut client, request| async move { client.reset_to_point(request).await },
        request,
    )
    .await?
    .into_inner();
    to_camel_json(response)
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
        let value = settle_promise_request(&json!({"scope": scope.clone(), "token": "token"}))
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
