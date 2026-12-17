//! HTTP/JSON control routes over the shared control contract.

use super::{
    validate_archive_query_request, validate_archived_execution_request,
    validate_restore_archive_request,
};
use crate::engine_core::internal::ControlScope;
use crate::engine_core::internal::FlektorError;
use crate::transport_impl::connect_json::json_codec::to_camel_json;
use crate::transport_impl::control::validation::{
    control_request_from, execution_from, scope_from, split_observe_values, validate_list_request,
    validate_publish_event_request, validate_start_execution_request,
    validate_start_node_test_request, validate_timeline_request,
};
use crate::transport_impl::engine_service::control::{
    ControlDiscovery, ControlError, ControlErrorCode, ControlHost, ControlRequestContext,
    CoreExecutionRef,
};
use crate::transport_impl::flektor_control_v1 as pb;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use flektor_contracts::ports::DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;
use futures::{Stream, StreamExt};
use serde::Deserialize;
use std::convert::Infallible;
use std::sync::Arc;
use tonic::Status;

#[derive(Clone)]
struct ControlHttpState {
    host: Arc<dyn ControlHost>,
    discovery: ControlDiscovery,
}

pub fn control_router(host: Arc<dyn ControlHost>, discovery: ControlDiscovery) -> Router {
    let state = ControlHttpState { host, discovery };
    Router::new()
        .route("/.well-known/flektor/control/v1", get(rest_discovery))
        .route("/control/v1/info", post(rest_info))
        .route("/control/v1/executions/query", post(rest_list_executions))
        .route(
            "/control/v1/executions/visibility-query",
            post(rest_query_executions),
        )
        .route("/control/v1/executions/count", post(rest_count_executions))
        .route("/control/v1/archive/query", post(rest_query_archive))
        .route(
            "/control/v1/archive/execution/get",
            post(rest_get_archived_execution),
        )
        .route("/control/v1/archive/restore", post(rest_restore_archive))
        .route("/control/v1/execution/get", post(rest_get_execution))
        .route("/control/v1/timeline/query", post(rest_list_timeline))
        .route("/control/v1/execution/start", post(rest_start_execution))
        .route(
            "/control/v1/execution/node-test",
            post(rest_start_node_test),
        )
        .route("/control/v1/event/publish", post(rest_publish_event))
        .route("/control/v1/signal/send", post(rest_send_signal))
        .route("/control/v1/promise/settle", post(rest_settle_promise))
        .route("/control/v1/promise/get", post(rest_get_promise))
        .route("/control/v1/query/execute", post(rest_query_execution))
        .route("/control/v1/update/submit", post(rest_submit_update))
        .route("/control/v1/update/result", post(rest_get_update_result))
        .route("/control/v1/control/submit", post(rest_submit_control))
        .route("/control/v1/control/receipt", post(rest_get_receipt))
        .route("/control/v1/execution/repin", post(rest_repin_execution))
        .route("/control/v1/replay/export", post(rest_export_replay))
        .route("/control/v1/restart/preview", post(rest_preview_restart))
        .route("/control/v1/watch/{execution_id}/{run_id}", get(rest_watch))
        .with_state(state)
}

async fn rest_discovery(State(state): State<ControlHttpState>) -> Json<ControlDiscovery> {
    Json(state.discovery)
}

async fn rest_info(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::ControlInfoRequest>,
) -> Result<Json<pb::ControlInfoResponse>, RestError> {
    let scope = scope_from(request.scope).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .info(rest_context(&headers), scope)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_list_executions(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::ListExecutionsRequest>,
) -> Result<Json<pb::ListExecutionsResponse>, RestError> {
    let request = validate_list_request(request, state.host.max_control_page_size())
        .map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .list_executions(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_query_executions(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(mut request): Json<pb::QueryExecutionsRequest>,
) -> Result<Json<pb::QueryExecutionsResponse>, RestError> {
    normalize_visibility_query_request(&mut request)?;
    Ok(Json(
        state
            .host
            .query_executions(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

fn normalize_visibility_query_request(
    request: &mut pb::QueryExecutionsRequest,
) -> Result<(), RestError> {
    if request.page_size == 0 {
        request.page_size = DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;
    }
    if !(1..=200).contains(&request.page_size) || request.cursor.len() > 2048 {
        return Err(RestError::from(ControlError::invalid(
            "execution visibility query is invalid",
        )));
    }
    Ok(())
}

async fn rest_count_executions(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::CountExecutionsRequest>,
) -> Result<Json<pb::CountExecutionsResponse>, RestError> {
    Ok(Json(
        state
            .host
            .count_executions(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_query_archive(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::QueryArchiveRequest>,
) -> Result<Json<pb::QueryArchiveResponse>, RestError> {
    let request = validate_archive_query_request(request).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .query_archive(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_get_archived_execution(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::GetArchivedExecutionRequest>,
) -> Result<Json<pb::GetArchivedExecutionResponse>, RestError> {
    let request = validate_archived_execution_request(request).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .get_archived_execution(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_restore_archive(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::RestoreArchiveRequest>,
) -> Result<Json<pb::RestoreArchiveResponse>, RestError> {
    let request = validate_restore_archive_request(request).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .restore_archive(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_get_execution(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::GetExecutionRequest>,
) -> Result<Json<pb::ExecutionDetail>, RestError> {
    let scope = scope_from(request.scope).map_err(RestError::from)?;
    let execution = execution_from(request.execution).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .get_execution(rest_context(&headers), scope, execution)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_list_timeline(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::ListTimelineRequest>,
) -> Result<Json<pb::ListTimelineResponse>, RestError> {
    let request = validate_timeline_request(request, state.host.max_control_page_size())
        .map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .list_timeline(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_start_execution(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::StartExecutionRequest>,
) -> Result<Json<pb::StartExecutionResponse>, RestError> {
    let request = validate_start_execution_request(request, state.host.max_request_bytes())
        .map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .start_execution(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_start_node_test(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::StartNodeTestRequest>,
) -> Result<Json<pb::StartNodeTestResponse>, RestError> {
    let request = validate_start_node_test_request(request, state.host.max_request_bytes())
        .map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .start_node_test(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_publish_event(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::PublishEventRequest>,
) -> Result<Json<pb::PublishEventResponse>, RestError> {
    let request = validate_publish_event_request(request).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .publish_event(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_send_signal(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::SendSignalRequest>,
) -> Result<Json<pb::SignalReceipt>, RestError> {
    Ok(Json(
        state
            .host
            .send_signal(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_settle_promise(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::SettlePromiseRequest>,
) -> Result<Json<pb::SettlePromiseResponse>, RestError> {
    Ok(Json(
        state
            .host
            .settle_promise(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_get_promise(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::GetPromiseRequest>,
) -> Result<Json<pb::GetPromiseResponse>, RestError> {
    Ok(Json(
        state
            .host
            .get_promise(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_query_execution(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::QueryExecutionRequest>,
) -> Result<Json<pb::QueryResponse>, RestError> {
    Ok(Json(
        state
            .host
            .query_execution(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_submit_update(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::SubmitUpdateRequest>,
) -> Result<Json<pb::UpdateReceipt>, RestError> {
    Ok(Json(
        state
            .host
            .submit_update(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_get_update_result(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::GetUpdateResultRequest>,
) -> Result<Json<pb::UpdateResultResponse>, RestError> {
    Ok(Json(
        state
            .host
            .get_update_result(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_submit_control(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::SubmitControlRequest>,
) -> Result<Json<pb::CommandReceipt>, RestError> {
    let request = control_request_from(request).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .submit_control(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_get_receipt(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::GetControlReceiptRequest>,
) -> Result<Json<pb::CommandReceipt>, RestError> {
    let scope = scope_from(request.scope).map_err(RestError::from)?;
    let execution = execution_from(request.execution).map_err(RestError::from)?;
    if request.command_id.trim().is_empty() {
        return Err(RestError::invalid("command_id is required"));
    }
    Ok(Json(
        state
            .host
            .get_control_receipt(rest_context(&headers), scope, execution, request.command_id)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_repin_execution(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::RepinExecutionRequest>,
) -> Result<Json<pb::CommandReceipt>, RestError> {
    Ok(Json(
        state
            .host
            .repin_execution(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_export_replay(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::ExportReplayRequest>,
) -> Result<Json<pb::ExportReplayResponse>, RestError> {
    let scope = scope_from(request.scope).map_err(RestError::from)?;
    let execution = execution_from(request.execution).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .export_replay(rest_context(&headers), scope, execution)
            .await
            .map_err(RestError::from)?,
    ))
}

async fn rest_preview_restart(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Json(request): Json<pb::PreviewRestartRequest>,
) -> Result<Json<pb::PreviewRestartResponse>, RestError> {
    scope_from(request.scope.clone()).map_err(RestError::from)?;
    execution_from(request.execution.clone()).map_err(RestError::from)?;
    Ok(Json(
        state
            .host
            .preview_restart(rest_context(&headers), request)
            .await
            .map_err(RestError::from)?,
    ))
}

#[derive(Deserialize)]
struct WatchQuery {
    organization: String,
    project: String,
    environment: String,
    #[serde(default)]
    after_cursor: u64,
    #[serde(default)]
    node_ids: Vec<String>,
    #[serde(default)]
    event_kinds: Vec<String>,
}

async fn rest_watch(
    State(state): State<ControlHttpState>,
    headers: HeaderMap,
    Path((execution_id, run_id)): Path<(String, String)>,
    Query(query): Query<WatchQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, RestError> {
    let scope = ControlScope {
        organization: query.organization,
        namespace: query.project,
        environment: query.environment,
    };
    scope
        .validate()
        .map_err(|error| RestError::invalid(error.to_string()))?;
    let execution = CoreExecutionRef::new(execution_id, run_id)
        .map_err(|error| RestError::invalid(error.to_string()))?;
    let after_cursor = sse_after_cursor(&headers)?.unwrap_or(query.after_cursor);
    let stream = state
        .host
        .watch_execution(
            rest_context(&headers),
            pb::WatchExecutionRequest {
                scope: Some(pb::Scope {
                    organization: scope.organization,
                    project: scope.namespace,
                    environment: scope.environment,
                }),
                execution: Some(pb::ExecutionRef {
                    execution_id: execution.execution_id.to_string(),
                    run_id: execution.run_id.to_string(),
                }),
                after_cursor,
                node_ids: split_observe_values(query.node_ids),
                event_kinds: split_observe_values(query.event_kinds),
            },
        )
        .await
        .map_err(RestError::from)?;
    let stream = stream.map(|item| {
        let event = match item {
            Ok(item) => {
                let cursor = item.cursor;
                to_camel_json(item)
                    .ok()
                    .and_then(|value| {
                        Event::default()
                            .id(cursor.to_string())
                            .event("execution")
                            .json_data(value)
                            .ok()
                    })
                    .unwrap_or_else(|| Event::default().event("error").data("cannot encode event"))
            }
            Err(error) => Event::default().event("error").data(error.message),
        };
        Ok::<_, Infallible>(event)
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

pub(super) fn sse_after_cursor(headers: &HeaderMap) -> Result<Option<u64>, RestError> {
    let Some(value) = headers.get("last-event-id") else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| RestError::invalid("Last-Event-ID must be ASCII"))?
        .trim();
    if value.is_empty() {
        return Ok(None);
    }
    value
        .parse()
        .map(Some)
        .map_err(|_| RestError::invalid("Last-Event-ID must be an unsigned cursor"))
}

fn rest_context(headers: &HeaderMap) -> ControlRequestContext {
    ControlRequestContext {
        authorization: headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(ToOwned::to_owned),
    }
}

#[derive(Debug)]
pub(super) struct RestError(pub(super) ControlError);

impl RestError {
    fn invalid(message: impl Into<String>) -> Self {
        Self(ControlError::invalid(message))
    }
}

impl From<Status> for RestError {
    fn from(status: Status) -> Self {
        let code = match status.code() {
            tonic::Code::InvalidArgument => ControlErrorCode::InvalidArgument,
            tonic::Code::Unauthenticated => ControlErrorCode::Unauthenticated,
            tonic::Code::PermissionDenied => ControlErrorCode::PermissionDenied,
            tonic::Code::NotFound => ControlErrorCode::NotFound,
            tonic::Code::Aborted => ControlErrorCode::Conflict,
            tonic::Code::OutOfRange => ControlErrorCode::HistoryGap,
            tonic::Code::ResourceExhausted => ControlErrorCode::ResourceExhausted,
            tonic::Code::Unavailable => ControlErrorCode::Unavailable,
            tonic::Code::DeadlineExceeded => ControlErrorCode::DeadlineExceeded,
            _ => ControlErrorCode::Internal,
        };
        let mut error = ControlError::new(code, status.message());
        if let Some(envelope) = status
            .metadata()
            .get_bin("flektor-error-bin")
            .and_then(|value| value.to_bytes().ok())
            .and_then(|bytes| serde_json::from_slice::<FlektorError>(&bytes).ok())
        {
            error.message = envelope.message.clone();
            error.envelope = Box::new(envelope);
        }
        Self(error)
    }
}

impl From<ControlError> for RestError {
    fn from(error: ControlError) -> Self {
        Self(error)
    }
}

impl IntoResponse for RestError {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: error envelopes are JSON serializable."
    )]
    fn into_response(self) -> Response {
        let transport_code = format!("{:?}", self.0.code);
        let status = match self.0.code {
            ControlErrorCode::InvalidArgument => StatusCode::BAD_REQUEST,
            ControlErrorCode::Unauthenticated => StatusCode::UNAUTHORIZED,
            ControlErrorCode::PermissionDenied => StatusCode::FORBIDDEN,
            ControlErrorCode::NotFound => StatusCode::NOT_FOUND,
            ControlErrorCode::Conflict => StatusCode::CONFLICT,
            ControlErrorCode::HistoryGap => StatusCode::GONE,
            ControlErrorCode::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            ControlErrorCode::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            ControlErrorCode::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            ControlErrorCode::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let mut envelope = self.0.envelope;
        envelope.sanitize_for_boundary();
        let mut body = serde_json::to_value(envelope.as_ref())
            .expect("error envelopes are JSON serializable")
            .as_object()
            .cloned()
            .expect("error envelopes serialize as JSON objects");
        body.insert("transportCode".into(), serde_json::json!(transport_code));
        body.insert("transportStatus".into(), serde_json::json!(status.as_u16()));
        (status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::{ControlError, ControlErrorCode, RestError, normalize_visibility_query_request};
    use crate::transport_impl::flektor_control_v1 as pb;
    use axum::body::to_bytes;
    use axum::http::StatusCode as HttpStatusCode;
    use axum::response::IntoResponse;
    use flektor_contracts::ports::DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;

    #[test]
    fn visibility_query_defaults_zero_page_size() {
        // Arrange
        let mut request = pb::QueryExecutionsRequest::default();

        // Act
        normalize_visibility_query_request(&mut request).expect("default page size is valid");

        // Assert
        assert_eq!(request.page_size, DEFAULT_VISIBILITY_QUERY_PAGE_SIZE);
    }

    #[tokio::test]
    async fn rest_error_keeps_semantics_separate_from_http_status_and_redacts_message() {
        // Arrange
        let error = ControlError::new(
            ControlErrorCode::Conflict,
            "authorization=Bearer private-token",
        );

        // Act
        let response = RestError(error).into_response();
        let status = response.status();
        let body = to_bytes(response.into_body(), 16 * 1024)
            .await
            .expect("JSON error body");
        let envelope: serde_json::Value =
            serde_json::from_slice(&body).expect("semantic error JSON");

        // Assert
        assert_eq!(status, HttpStatusCode::CONFLICT);
        assert_eq!(envelope["scope"], "engine");
        assert_eq!(envelope["code"], "EXECUTION_CONFLICT");
        assert_eq!(envelope["category"], "conflict");
        assert_eq!(envelope["transportCode"], "Conflict");
        assert_eq!(envelope["transportStatus"], 409);
        assert!(
            !body
                .windows(b"private-token".len())
                .any(|window| window == b"private-token")
        );
    }
}
