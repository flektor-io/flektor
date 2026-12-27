use std::sync::Arc;

use crate::contracts::ports::{JobConsumer, JobQueue};

/// Queue ports installed together by a host.
///
/// A queue producer and consumer can share one implementation, or use separate
/// adapters when the deployment stores and consumes jobs through different systems.
pub struct QueueBundle {
    /// Port used to enqueue durable jobs.
    pub job_queue: Arc<dyn JobQueue>,
    /// Port used by workers to receive durable jobs.
    pub job_consumer: Arc<dyn JobConsumer>,
}

impl QueueBundle {
    /// Creates a queue bundle from its producer and consumer ports.
    pub fn new(job_queue: Arc<dyn JobQueue>, job_consumer: Arc<dyn JobConsumer>) -> Self {
        Self {
            job_queue,
            job_consumer,
        }
    }
}
