//! Remote deployment registry adapter carried over the port bridge.

use crate::adapters::remote::wire::{from_value, invoke};
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    DeploymentBuildPage, DeploymentBuildPageRequest, DeploymentMutationIdentity,
    DeploymentRegistryPort,
};
use crate::domain::context::{NodeContext, ProductScope};
use crate::domain::deployment::{
    DeploymentBuild, DeploymentId, RolloutDecision, RolloutPolicyRecord, SetBuildStateRequest,
    SetRolloutPolicyRequest,
};
use crate::domain::error::CoreError;
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde_json::json;
use std::sync::Arc;

pub struct RemoteDeploymentRegistryPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteDeploymentRegistryPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }

    async fn call<T: DeserializeOwned>(
        &self,
        context: &NodeContext,
        operation: &str,
        args: serde_json::Value,
    ) -> Result<T, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "deploymentRegistry",
            operation,
            args,
        )
        .await?;
        from_value(value)
    }
}

#[async_trait]
impl DeploymentRegistryPort for RemoteDeploymentRegistryPort {
    async fn register_worker_build(
        &self,
        context: &NodeContext,
        build: DeploymentBuild,
        worker_id: &str,
        session_id: &str,
        identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        self.call(
            context,
            "registerWorkerBuild",
            json!([build, worker_id, session_id, identity]),
        )
        .await
    }

    async fn list_builds(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        self.call(context, "listBuilds", json!([scope, limit]))
            .await
    }

    async fn list_builds_page(
        &self,
        context: &NodeContext,
        request: &DeploymentBuildPageRequest,
    ) -> Result<DeploymentBuildPage, CoreError> {
        self.call(context, "listBuildsPage", json!([request])).await
    }

    async fn list_all_builds(
        &self,
        context: &NodeContext,
        organization_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        self.call(context, "listAllBuilds", json!([organization_id, limit]))
            .await
    }

    async fn get_builds(
        &self,
        context: &NodeContext,
        deployment: &DeploymentId,
    ) -> Result<Vec<DeploymentBuild>, CoreError> {
        self.call(context, "getBuilds", json!([deployment])).await
    }

    async fn get_rollout_policy(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
    ) -> Result<Option<RolloutPolicyRecord>, CoreError> {
        self.call(context, "getRolloutPolicy", json!([scope, workflow_id]))
            .await
    }

    async fn set_rollout_policy(
        &self,
        context: &NodeContext,
        request: &SetRolloutPolicyRequest,
        identity: &DeploymentMutationIdentity,
    ) -> Result<RolloutPolicyRecord, CoreError> {
        self.call(context, "setRolloutPolicy", json!([request, identity]))
            .await
    }

    async fn set_build_state(
        &self,
        context: &NodeContext,
        request: &SetBuildStateRequest,
        identity: &DeploymentMutationIdentity,
    ) -> Result<DeploymentBuild, CoreError> {
        self.call(context, "setBuildState", json!([request, identity]))
            .await
    }

    async fn select_build(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        workflow_id: &str,
        key: &str,
    ) -> Result<Option<RolloutDecision>, CoreError> {
        self.call(context, "selectBuild", json!([scope, workflow_id, key]))
            .await
    }
}
