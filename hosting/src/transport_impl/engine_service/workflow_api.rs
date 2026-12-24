//! gRPC adapter of the public workflow API.
//!
//! The Host owns every rule of the contract. This adapter only reads the caller's credential and
//! converts errors, so the HTTP/JSON mapping, which calls this service, gives the same answers.

use std::sync::Arc;

use async_trait::async_trait;
use tonic::{Request, Response, Status};

use super::control::{ControlError, ControlRequestContext, grpc_context};
use super::flektor_workflow_api_v1 as pb;

/// Version of `flektor.api.v1.WorkflowService` that this Host serves.
pub const WORKFLOW_API_VERSION: u32 = 1;

/// Host side of `flektor.api.v1.WorkflowService`.
#[async_trait]
pub trait WorkflowApiHost: Send + Sync + 'static {
    async fn negotiate(
        &self,
        context: ControlRequestContext,
        request: pb::NegotiateRequest,
    ) -> Result<pb::NegotiateResponse, ControlError>;

    async fn start_workflow(
        &self,
        context: ControlRequestContext,
        request: pb::StartWorkflowRequest,
    ) -> Result<pb::StartWorkflowResponse, ControlError>;

    async fn get_workflow_status(
        &self,
        context: ControlRequestContext,
        request: pb::GetWorkflowStatusRequest,
    ) -> Result<pb::GetWorkflowStatusResponse, ControlError>;

    async fn take_workflow_result(
        &self,
        context: ControlRequestContext,
        request: pb::TakeWorkflowResultRequest,
    ) -> Result<pb::TakeWorkflowResultResponse, ControlError>;
}

pub struct WorkflowApiGrpcService {
    host: Arc<dyn WorkflowApiHost>,
}

impl WorkflowApiGrpcService {
    pub fn new(host: Arc<dyn WorkflowApiHost>) -> Self {
        Self { host }
    }
}

#[tonic::async_trait]
impl pb::workflow_service_server::WorkflowService for WorkflowApiGrpcService {
    async fn negotiate(
        &self,
        request: Request<pb::NegotiateRequest>,
    ) -> Result<Response<pb::NegotiateResponse>, Status> {
        let context = grpc_context(&request);
        let response = self.host.negotiate(context, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    async fn start_workflow(
        &self,
        request: Request<pb::StartWorkflowRequest>,
    ) -> Result<Response<pb::StartWorkflowResponse>, Status> {
        let context = grpc_context(&request);
        let response = self
            .host
            .start_workflow(context, request.into_inner())
            .await?;
        Ok(Response::new(response))
    }

    async fn get_workflow_status(
        &self,
        request: Request<pb::GetWorkflowStatusRequest>,
    ) -> Result<Response<pb::GetWorkflowStatusResponse>, Status> {
        let context = grpc_context(&request);
        let response = self
            .host
            .get_workflow_status(context, request.into_inner())
            .await?;
        Ok(Response::new(response))
    }

    async fn take_workflow_result(
        &self,
        request: Request<pb::TakeWorkflowResultRequest>,
    ) -> Result<Response<pb::TakeWorkflowResultResponse>, Status> {
        let context = grpc_context(&request);
        let response = self
            .host
            .take_workflow_result(context, request.into_inner())
            .await?;
        Ok(Response::new(response))
    }
}
