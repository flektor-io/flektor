//! Connect-JSON handlers for the public workflow API.

use std::future::Future;

use axum::http::StatusCode;
use prost::Message;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::json_codec::to_camel_json;
use super::proto_json::decode_request;
use super::{
    ClippyTonicResponse, ConnectJsonState, GatewayChannel, GrpcRequest, Status, authenticated,
    grpc_error,
};
use crate::domain::error::{ErrorCode, ErrorPhase, FlektorError};
use crate::transport_impl::flektor_workflow_api_v1::workflow_service_client::WorkflowServiceClient;

type Rejection = (StatusCode, String);

/// Path prefix of the routes whose every error carries the structured envelope.
const WORKFLOW_API_PATH: &str = "/flektor.api.v1.WorkflowService/";

/// One unary route of the public workflow API.
pub(super) struct WorkflowRoute;

impl WorkflowRoute {
    pub(super) async fn call<T, R, F, Fut>(
        state: &ConnectJsonState,
        authorization: Option<&str>,
        value: &Value,
        call: F,
    ) -> Result<Value, Rejection>
    where
        T: Message + DeserializeOwned + Default + 'static,
        R: Serialize,
        F: FnOnce(WorkflowServiceClient<GatewayChannel>, GrpcRequest<T>) -> Fut,
        Fut: Future<Output = Result<ClippyTonicResponse<R>, Status>>,
    {
        let request = authenticated(decode_request::<T>(value)?, authorization)?;
        let client = WorkflowServiceClient::new(state.channel().await?);
        let response = call(client, request)
            .await
            .map_err(|error| grpc_error(&error))?;
        to_camel_json(response.into_inner())
    }

    /// Gives an error that the gateway raised itself the envelope that the Host would have sent.
    pub(super) fn structured_error(path: &str, status: StatusCode, message: String) -> String {
        if !path.starts_with(WORKFLOW_API_PATH)
            || serde_json::from_str::<FlektorError>(&message).is_ok()
        {
            return message;
        }
        let (code, phase) = match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                (ErrorCode::AuthorizationDenied, ErrorPhase::Planning)
            }
            StatusCode::BAD_REQUEST => (ErrorCode::InvalidInput, ErrorPhase::Validation),
            StatusCode::NOT_FOUND | StatusCode::NOT_IMPLEMENTED => {
                (ErrorCode::CapabilityUnavailable, ErrorPhase::Planning)
            }
            StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => {
                (ErrorCode::DeadlineExpired, ErrorPhase::Dispatch)
            }
            StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE => {
                (ErrorCode::AdapterFailed, ErrorPhase::Dispatch)
            }
            _ => (ErrorCode::Internal, ErrorPhase::Dispatch),
        };
        let mut envelope = FlektorError::new(code, phase, message.clone());
        envelope.sanitize_for_boundary();
        serde_json::to_string(&envelope).unwrap_or(message)
    }
}
