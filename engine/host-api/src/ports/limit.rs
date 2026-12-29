use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
#[async_trait]
pub trait LimitPort: Send + Sync {
    type Request: Send;
    type Outcome: Send;

    async fn acquire(
        &self,
        context: &NodeContext,
        request: Self::Request,
    ) -> Result<Self::Outcome, CoreError>;

    async fn release(&self, context: &NodeContext, permit_id: &str) -> Result<(), CoreError>;

    async fn sweep_expired(&self, context: &NodeContext) -> Result<usize, CoreError>;
}
