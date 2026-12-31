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
use std::future::Future;
use std::marker::PhantomData;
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
        .route(
            "/control/v1/source-binding/register",
            post(rest_register_source_binding),
        )
        .route("/control/v1/signal/send", post(rest_send_signal))
        .route("/control/v1/promise/settle", post(rest_settle_promise))
        .route("/control/v1/promise/get", post(rest_get_promise))
        .route("/control/v1/human-task/list", post(rest_list_human_tasks))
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

struct RestControlRoute<Request, Response> {
    types: PhantomData<fn(Request) -> Response>,
}

impl<Request, Response> RestControlRoute<Request, Response> {
    const fn new() -> Self {
        Self { types: PhantomData }
    }

    async fn handle<Call, CallFuture>(
        &self,
        state: ControlHttpState,
        headers: HeaderMap,
        request: Request,
        call: Call,
    ) -> Result<Json<Response>, RestError>
    where
        Request: Send + 'static,
        Response: serde::Serialize + Send + 'static,
        Call: FnOnce(Arc<dyn ControlHost>, ControlRequestContext, Request) -> CallFuture,
        CallFuture: Future<Output = Result<Response, RestError>> + Send,
    {
        let response = call(state.host, rest_context(&headers), request).await?;
        Ok(Json(response))
    }
}

macro_rules! define_rest_control_routes {
    ($( $handler:ident => ($request:ty, $response:ty, $call:expr); )*) => {
        $(
            async fn $handler(
                State(state): State<ControlHttpState>,
                headers: HeaderMap,
                Json(request): Json<$request>,
            ) -> Result<Json<$response>, RestError> {
                RestControlRoute::<$request, $response>::new()
                    .handle(state, headers, request, $call)
                    .await
            }
        )*
    };
}

define_rest_control_routes! {
    rest_info => (pb::ControlInfoRequest, pb::ControlInfoResponse, |host, context, request| async move {
        let scope = scope_from(request.scope).map_err(RestError::from)?;
        host.info(context, scope).await.map_err(RestError::from)
    });
    rest_list_executions => (pb::ListExecutionsRequest, pb::ListExecutionsResponse, |host, context, request| async move {
        let request = validate_list_request(request, host.max_control_page_size()).map_err(RestError::from)?;
        host.list_executions(context, request).await.map_err(RestError::from)
    });
    rest_query_executions => (pb::QueryExecutionsRequest, pb::QueryExecutionsResponse, |host, context, mut request| async move {
        normalize_visibility_query_request(&mut request)?;
        host.query_executions(context, request).await.map_err(RestError::from)
    });
    rest_count_executions => (pb::CountExecutionsRequest, pb::CountExecutionsResponse, |host, context, request| async move {
        host.count_executions(context, request).await.map_err(RestError::from)
    });
    rest_query_archive => (pb::QueryArchiveRequest, pb::QueryArchiveResponse, |host, context, request| async move {
        let request = validate_archive_query_request(request).map_err(RestError::from)?;
        host.query_archive(context, request).await.map_err(RestError::from)
    });
    rest_get_archived_execution => (pb::GetArchivedExecutionRequest, pb::GetArchivedExecutionResponse, |host, context, request| async move {
        let request = validate_archived_execution_request(request).map_err(RestError::from)?;
        host.get_archived_execution(context, request).await.map_err(RestError::from)
    });
    rest_restore_archive => (pb::RestoreArchiveRequest, pb::RestoreArchiveResponse, |host, context, request| async move {
        let request = validate_restore_archive_request(request).map_err(RestError::from)?;
        host.restore_archive(context, request).await.map_err(RestError::from)
    });
    rest_get_execution => (pb::GetExecutionRequest, pb::ExecutionDetail, |host, context, request| async move {
        let scope = scope_from(request.scope).map_err(RestError::from)?;
        let execution = execution_from(request.execution).map_err(RestError::from)?;
        host.get_execution(context, scope, execution).await.map_err(RestError::from)
    });
    rest_list_timeline => (pb::ListTimelineRequest, pb::ListTimelineResponse, |host, context, request| async move {
        let request = validate_timeline_request(request, host.max_control_page_size()).map_err(RestError::from)?;
        host.list_timeline(context, request).await.map_err(RestError::from)
    });
    rest_start_execution => (pb::StartExecutionRequest, pb::StartExecutionResponse, |host, context, request| async move {
        let request = validate_start_execution_request(request, host.max_request_bytes()).map_err(RestError::from)?;
        host.start_execution(context, request).await.map_err(RestError::from)
    });
    rest_start_node_test => (pb::StartNodeTestRequest, pb::StartNodeTestResponse, |host, context, request| async move {
        let request = validate_start_node_test_request(request, host.max_request_bytes()).map_err(RestError::from)?;
        host.start_node_test(context, request).await.map_err(RestError::from)
    });
    rest_publish_event => (pb::PublishEventRequest, pb::PublishEventResponse, |host, context, request| async move {
        let request = validate_publish_event_request(request).map_err(RestError::from)?;
        host.publish_event(context, request).await.map_err(RestError::from)
    });
    rest_register_source_binding => (pb::RegisterSourceBindingRequest, pb::RegisterSourceBindingResponse, |host, context, request| async move {
        host.register_source_binding(context, request).await.map_err(RestError::from)
    });
    rest_submit_control => (pb::SubmitControlRequest, pb::CommandReceipt, |host, context, request| async move {
        let request = control_request_from(request).map_err(RestError::from)?;
        host.submit_control(context, request).await.map_err(RestError::from)
    });
    rest_get_receipt => (pb::GetControlReceiptRequest, pb::CommandReceipt, |host, context, request| async move {
        let scope = scope_from(request.scope).map_err(RestError::from)?;
        let execution = execution_from(request.execution).map_err(RestError::from)?;
        if request.command_id.trim().is_empty() {
            return Err(RestError::invalid("command_id is required"));
        }
        host.get_control_receipt(context, scope, execution, request.command_id).await.map_err(RestError::from)
    });
    rest_export_replay => (pb::ExportReplayRequest, pb::ExportReplayResponse, |host, context, request| async move {
        let scope = scope_from(request.scope).map_err(RestError::from)?;
        let execution = execution_from(request.execution).map_err(RestError::from)?;
        host.export_replay(context, scope, execution).await.map_err(RestError::from)
    });
    rest_preview_restart => (pb::PreviewRestartRequest, pb::PreviewRestartResponse, |host, context, request| async move {
        scope_from(request.scope.clone()).map_err(RestError::from)?;
        execution_from(request.execution.clone()).map_err(RestError::from)?;
        host.preview_restart(context, request).await.map_err(RestError::from)
    });
    rest_send_signal => (pb::SendSignalRequest, pb::SignalReceipt, |host, context, request| async move {
        host.send_signal(context, request).await.map_err(RestError::from)
    });
    rest_settle_promise => (pb::SettlePromiseRequest, pb::SettlePromiseResponse, |host, context, request| async move {
        host.settle_promise(context, request).await.map_err(RestError::from)
    });
    rest_list_human_tasks => (pb::ListHumanTasksRequest, pb::ListHumanTasksResponse, |host, context, request| async move {
        host.list_human_tasks(context, request).await.map_err(RestError::from)
    });
    rest_get_promise => (pb::GetPromiseRequest, pb::GetPromiseResponse, |host, context, request| async move {
        host.get_promise(context, request).await.map_err(RestError::from)
    });
    rest_query_execution => (pb::QueryExecutionRequest, pb::QueryResponse, |host, context, request| async move {
        host.query_execution(context, request).await.map_err(RestError::from)
    });
    rest_submit_update => (pb::SubmitUpdateRequest, pb::UpdateReceipt, |host, context, request| async move {
        host.submit_update(context, request).await.map_err(RestError::from)
    });
    rest_get_update_result => (pb::GetUpdateResultRequest, pb::UpdateResultResponse, |host, context, request| async move {
        host.get_update_result(context, request).await.map_err(RestError::from)
    });
    rest_repin_execution => (pb::RepinExecutionRequest, pb::CommandReceipt, |host, context, request| async move {
        host.repin_execution(context, request).await.map_err(RestError::from)
    });
}

async fn rest_discovery(State(state): State<ControlHttpState>) -> Json<ControlDiscovery> {
    Json(state.discovery)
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
            Err(error) => Event::default().event("error").data(sse_error_data(error)),
        };
        Ok::<_, Infallible>(event)
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

/// Sends the whole error envelope, so a client keeps the stable code of a failed stream.
fn sse_error_data(error: ControlError) -> String {
    let mut envelope = error.envelope;
    envelope.sanitize_for_boundary();
    serde_json::to_string(&envelope).unwrap_or(error.message)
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
            error.message.clone_from(&envelope.message);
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
    use super::{
        ControlError, ControlErrorCode, RestError, normalize_visibility_query_request,
        sse_error_data,
    };
    use crate::engine_core::internal::{CoreError, ErrorPhase, FlektorError};
    use crate::transport_impl::flektor_control_v1 as pb;
    use axum::body::to_bytes;
    use axum::http::StatusCode as HttpStatusCode;
    use axum::response::IntoResponse;
    use flektor_contracts::ports::DEFAULT_VISIBILITY_QUERY_PAGE_SIZE;

    #[test]
    fn a_failed_event_stream_keeps_the_stable_error_code() {
        // Arrange
        let error = ControlError::from_core(
            &CoreError::HistoryNotRetained {
                operation: "ListTimeline".into(),
            },
            ErrorPhase::Dispatch,
        );

        // Act
        let data = sse_error_data(error);

        // Assert
        let envelope: FlektorError = serde_json::from_str(&data).expect("error envelope");
        assert_eq!(envelope.code_str(), "HISTORY_NOT_RETAINED");
        assert!(!data.contains('\n'));
    }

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
