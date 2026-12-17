use crate::domain::context::{
    EntityAccess, EntityRef, ExecutionRef, InvocationTarget, NodeContext, ProductScope,
};
use crate::domain::entity::{EntityRegistration, EntityRegistrationDecision, EntityRegistryError};
use crate::domain::error::CoreError;
use crate::domain::state::FencingToken;
use crate::domain::utils::JsonMap;
use crate::domain::utils::Version;
use crate::domain::workflow::VersionSelector;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::entity::{
    EntityCommit, EntityLock, EntityLockRenewal, EntityLockRequest, EntityMutation, EntityState,
};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Request to invoke an entity handler against a particular entity revision.
pub struct EntityInvocationRequest {
    /// Durable entity identity to invoke.
    pub entity: EntityRef,
    /// Handler name selected for this invocation.
    pub handler: String,
    /// Access mode granted to the handler.
    pub access: EntityAccess,
    /// JSON input supplied to the handler.
    pub input: Value,
    /// Workflow execution that initiated the invocation.
    pub execution: ExecutionRef,
    /// Stable identity of this handler invocation.
    pub invocation_id: String,
    /// Entity revision expected by the invocation.
    pub revision: i64,
    /// Entity state visible to the handler at this revision.
    pub state: JsonMap,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Updated entity state and optional handler output.
pub struct EntityInvocationResult {
    /// State to persist after the handler completes.
    pub state: JsonMap,
    #[serde(default)]
    /// Optional JSON result returned to the workflow.
    pub output: Option<Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EntityInvocationReceipt {
    pub status: String,
    pub revision: i64,
    #[serde(default)]
    pub output: Option<Value>,
    #[serde(default)]
    pub command_id: Option<String>,
}

#[async_trait]
/// Executes a registered handler within a node execution context.
pub trait EntityHandlerPort: Send + Sync {
    /// Invokes the handler using the supplied entity state and input.
    async fn invoke(
        &self,
        ctx: &NodeContext,
        request: EntityInvocationRequest,
    ) -> Result<EntityInvocationResult, CoreError>;
}

#[async_trait]
pub trait EntityInvocationPort: Send + Sync {
    async fn invoke(
        &self,
        ctx: &NodeContext,
        target: &InvocationTarget,
        input: Value,
        execution: ExecutionRef,
        invocation_id: String,
    ) -> Result<EntityInvocationReceipt, CoreError>;
}

#[async_trait]
pub trait EntityDefinitionRegistryPort: Send + Sync {
    async fn register(
        &self,
        registration: EntityRegistration,
    ) -> Result<EntityRegistrationDecision, EntityRegistryError>;

    async fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: &Version,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError>;

    async fn lookup_selector(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        match selector {
            VersionSelector::Version(version) => self.lookup(scope, definition_id, &version).await,
            selector => Err(EntityRegistryError::Persistence(format!(
                "entity selector is not supported by this port: {selector:?}"
            ))),
        }
    }
}

#[async_trait]
pub trait EntityStorePort: Send + Sync {
    async fn load(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<EntityState>, CoreError>;

    async fn acquire(
        &self,
        ctx: &NodeContext,
        request: EntityLockRequest,
    ) -> Result<Option<EntityLock>, CoreError>;

    async fn renew(
        &self,
        ctx: &NodeContext,
        request: EntityLockRenewal,
    ) -> Result<Option<EntityLock>, CoreError>;

    async fn release(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
        token: &FencingToken,
    ) -> Result<(), CoreError>;

    async fn commit(
        &self,
        ctx: &NodeContext,
        mutation: EntityMutation,
    ) -> Result<EntityCommit, CoreError>;

    async fn read(
        &self,
        ctx: &NodeContext,
        entity: &EntityRef,
    ) -> Result<Option<(JsonMap, i64)>, CoreError>;
}
