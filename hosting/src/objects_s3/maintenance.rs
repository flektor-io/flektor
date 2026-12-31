//! The background work of the S3 adapters.
//!
//! Pending blob uploads and abandoned multipart uploads survive a restart in PostgreSQL. This
//! resource runs the relays that finish or abort them, and reports the Host not ready while the
//! object store or a relay fails.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ResourceLifecycle;
use tokio::runtime::Handle;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};

use super::{BlobUploadRelay, S3ArtifactCleanupRelay, S3Client};

/// Runs the relays of the S3 adapters on a fixed period.
pub struct S3MaintenanceResource {
    work: Arc<Work>,
    period: Duration,
    task: Mutex<Option<JoinHandle<()>>>,
}

struct Work {
    client: S3Client,
    uploads: Option<BlobUploadRelay>,
    cleanup: Option<S3ArtifactCleanupRelay>,
    healthy: AtomicBool,
}

impl Work {
    /// Reads one key to prove that the bucket accepts the credentials, then runs the relays.
    async fn run_once(&self) -> Result<(), CoreError> {
        let context = NodeContext::new();
        self.client.list_objects_v2(&context, None, 1).await?;
        if let Some(uploads) = &self.uploads {
            uploads.run_once(&context).await?;
        }
        if let Some(cleanup) = &self.cleanup {
            cleanup.run_once(&context).await?;
        }
        Ok(())
    }
}

impl S3MaintenanceResource {
    const PERIOD: Duration = Duration::from_secs(30);

    /// Creates the resource of a client and the relays of its selected components.
    pub fn new(
        client: S3Client,
        uploads: Option<BlobUploadRelay>,
        cleanup: Option<S3ArtifactCleanupRelay>,
    ) -> Self {
        Self {
            work: Arc::new(Work {
                client,
                uploads,
                cleanup,
                healthy: AtomicBool::new(true),
            }),
            period: Self::PERIOD,
            task: Mutex::new(None),
        }
    }

    /// Fails when the object store cannot be reached, so that a Host does not start without it.
    pub async fn verify(&self) -> Result<(), CoreError> {
        self.work
            .client
            .list_objects_v2(&NodeContext::new(), None, 1)
            .await
            .map(|_| ())
    }

    fn stop(&self) {
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }
}

#[async_trait]
impl ResourceLifecycle for S3MaintenanceResource {
    fn start(&self) -> Result<(), CoreError> {
        let runtime = Handle::try_current().map_err(|_| CoreError::CapabilityUnavailable {
            capability: "S3 maintenance runtime".into(),
        })?;
        let work = Arc::clone(&self.work);
        let period = self.period;
        let task = runtime.spawn(async move {
            let mut ticks = interval(period);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                ticks.tick().await;
                let healthy = work.run_once().await.is_ok();
                work.healthy.store(healthy, Ordering::Release);
            }
        });
        self.stop();
        *self.task.lock().unwrap_or_else(PoisonError::into_inner) = Some(task);
        Ok(())
    }

    fn name(&self) -> &str {
        "s3-object-storage"
    }

    fn quiesce(&self) {
        self.stop();
    }

    async fn health(&self) -> Result<(), CoreError> {
        if self.work.healthy.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(CoreError::Blob {
            reason: "S3 object storage maintenance failed".into(),
        })
    }
}

impl Drop for S3MaintenanceResource {
    fn drop(&mut self) {
        self.stop();
    }
}
