use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::domain::{context::NodeContext, error::CoreError, state::Job};
use flektor_contracts::ports::{JobConsumer, JobControl, JobDelivery, JobQueue};
use uuid::Uuid;

use crate::storage_postgres_implementation::{
    MAX_POSTGRES_JOB_OUTBOX_BATCH, MAX_POSTGRES_JOB_OUTBOX_LEASE, PostgresJobOutbox,
    PostgresStorage,
};

#[derive(Clone)]
pub struct PostgresJobQueue {
    outbox: PostgresJobOutbox,
    owner: String,
}

impl PostgresJobQueue {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self {
            outbox: PostgresJobOutbox::new(storage),
            owner: format!("postgres-host-{}", Uuid::new_v4().simple()),
        }
    }
}

#[async_trait]
impl JobQueue for PostgresJobQueue {
    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.outbox.enqueue(context, job, Duration::ZERO).await?;
        Ok(())
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.outbox.enqueue(context, job, delay).await?;
        Ok(())
    }
}

#[async_trait]
impl JobConsumer for PostgresJobQueue {
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        if limit > MAX_POSTGRES_JOB_OUTBOX_BATCH {
            return Err(CoreError::InvalidCommand {
                reason: "job consumer batch limit is invalid".into(),
            });
        }
        let leases = self
            .outbox
            .lease_pending(&self.owner, MAX_POSTGRES_JOB_OUTBOX_LEASE, limit)
            .await?;
        Ok(leases
            .into_iter()
            .map(|lease| JobDelivery {
                job: lease.job.clone(),
                control: Arc::new(PostgresJobControl {
                    outbox: self.outbox.clone(),
                    job_id: lease.job_id,
                    lease_token: lease.lease_token,
                }),
            })
            .collect())
    }
}

struct PostgresJobControl {
    outbox: PostgresJobOutbox,
    job_id: String,
    lease_token: String,
}

#[async_trait]
impl JobControl for PostgresJobControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        self.outbox
            .acknowledge_leased(&self.job_id, &self.lease_token)
            .await
    }

    async fn retry(
        &self,
        context: &NodeContext,
        error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.outbox
            .enqueue_retry_leased(context, &self.job_id, &self.lease_token, error, delay)
            .await
            .map(|_| ())
    }
}
