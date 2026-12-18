use crate::domain::context::{
    NodeContext, ProfileSelector, RuntimeProfileBinding, RuntimeProfileRef,
};
use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;
use async_trait::async_trait;

use crate::configuration::ResolvedSecret;
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileResolution {
    pub selector: ProfileSelector,

    pub tenant: String,

    pub namespace: String,

    pub workflow_id: String,
}

#[async_trait]
pub trait RuntimeProfilePort: Send + Sync {
    async fn resolve(
        &self,
        context: &NodeContext,
        request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError>;

    async fn config(
        &self,
        context: &NodeContext,
        effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError>;

    async fn open_secrets(
        &self,
        context: &NodeContext,
        binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError>;
}
