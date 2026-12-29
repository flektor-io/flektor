use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use std::time::Duration;

use crate::queue::{EnqueueReceipt, ItemTransition, LeasedItem, QueueItem, VQueueId, VQueueStats};
#[async_trait]
pub trait VQueuePort: Send + Sync {
    async fn enqueue(
        &self,
        context: &NodeContext,
        item: QueueItem,
    ) -> Result<EnqueueReceipt, CoreError>;

    async fn next(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
        holder: &str,
        lease: Duration,
    ) -> Result<Option<LeasedItem>, CoreError>;

    async fn transition(
        &self,
        context: &NodeContext,
        item_id: &str,
        transition: ItemTransition,
    ) -> Result<(), CoreError>;

    async fn stats(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
    ) -> Result<VQueueStats, CoreError>;

    async fn active_queues(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<VQueueId>, CoreError>;

    async fn set_paused(
        &self,
        context: &NodeContext,
        queue: &VQueueId,
        paused: bool,
    ) -> Result<(), CoreError>;
}
