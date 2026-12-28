//! Code's optional registration transport.
//!
//! This service is mounted beside the common ControlService. Its request and route belong to the
//! Code extension; the response reuses the common registration receipt.

use std::sync::Arc;

use crate::domain::workflow::RemoteReference;
use crate::engine_core::internal::ControlScope;
use crate::protocol_impl::control::ControlRequestContext;
use crate::protocol_impl::embedded_host::EmbeddedControlHost;
use crate::protocol_impl::flektor_code_v1 as pb;
use crate::protocol_impl::flektor_control_v1::WorkflowRegistrationResponse;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct CodeGrpcService {
    host: Arc<EmbeddedControlHost>,
}

impl CodeGrpcService {
    pub fn new(host: Arc<EmbeddedControlHost>) -> Self {
        Self { host }
    }
}

#[tonic::async_trait]
impl pb::code_service_server::CodeService for CodeGrpcService {
    async fn register_workflow(
        &self,
        request: Request<pb::RegisterWorkflowRequest>,
    ) -> Result<Response<WorkflowRegistrationResponse>, Status> {
        let context = ControlRequestContext {
            authorization: request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(ToOwned::to_owned),
        };
        let request = validate(request.into_inner())?;
        self.host
            .register_code_workflow_enabled(context, request)
            .await
            .map(Response::new)
            .map_err(Status::from)
    }
}

fn validate(request: pb::RegisterWorkflowRequest) -> Result<pb::RegisterWorkflowRequest, Status> {
    let scope = request
        .scope
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("scope is required"))?;
    let scope = ControlScope {
        organization: scope.organization.clone(),
        namespace: scope.project.clone(),
        environment: scope.environment.clone(),
    };
    scope
        .validate()
        .map_err(|error| Status::invalid_argument(error.to_string()))?;

    for (name, value, limit) in [
        ("request_id", request.request_id.as_str(), 256),
        ("idempotency_key", request.idempotency_key.as_str(), 256),
        ("workflow_id", request.workflow_id.as_str(), 256),
        ("workflow_version", request.workflow_version.as_str(), 128),
        ("worker_id", request.worker_id.as_str(), 256),
    ] {
        if value.trim().is_empty() || value.len() > limit || value.contains(char::is_control) {
            return Err(Status::invalid_argument(format!(
                "{name} must be non-empty, at most {limit} bytes, and contain no control characters"
            )));
        }
    }
    if request.manifest_json.len() > 16 * 1024 * 1024 {
        return Err(Status::resource_exhausted(
            "manifest_json exceeds the 16 MiB limit",
        ));
    }
    if request.artifact_json.len() > 16 * 1024 * 1024 {
        return Err(Status::resource_exhausted(
            "artifact_json exceeds the 16 MiB limit",
        ));
    }
    if request.source_ref_json.len() > 16 * 1024 * 1024 {
        return Err(Status::resource_exhausted(
            "source_ref_json exceeds the 16 MiB limit",
        ));
    }
    if !request.source_ref_json.is_empty() {
        let reference: RemoteReference =
            serde_json::from_slice(&request.source_ref_json).map_err(|error| {
                Status::invalid_argument(format!("source_ref_json is invalid: {error}"))
            })?;
        reference.validate().map_err(|error| {
            Status::invalid_argument(format!("source_ref_json is invalid: {error}"))
        })?;
    }
    if !request.digest.is_empty()
        && (request.digest.len() != 71
            || !request.digest.starts_with("sha256:")
            || !request.digest[7..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err(Status::invalid_argument("digest must be a sha256 digest"));
    }
    Ok(request)
}
