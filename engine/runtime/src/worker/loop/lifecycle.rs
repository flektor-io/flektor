use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout_at as TimeTimeoutAt;

use crate::contracts::ports::ResourceLifecycle;
use crate::domain::error::CoreError;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShutdownOutcome {
    pub drained: usize,
    pub aborted: usize,
    pub claims_released: usize,
    pub outbox_published: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WorkerLifecycle {
    Starting = 0,
    Running = 1,
    Draining = 2,
    Stopped = 3,
    Failed = 4,
}

impl WorkerLifecycle {
    pub(super) fn from_raw(raw: u8) -> Self {
        match raw {
            1 => Self::Running,
            2 => Self::Draining,
            3 => Self::Stopped,
            4 => Self::Failed,
            _ => Self::Starting,
        }
    }
}

#[derive(Clone)]
pub struct WorkerHandle {
    pub(super) admission: CancellationToken,
    pub(super) work: CancellationToken,
    pub(super) in_flight: Arc<AtomicUsize>,
    pub(super) drain_notify: Arc<Notify>,
    pub(super) resources: Arc<Vec<Arc<dyn ResourceLifecycle>>>,
    pub(super) resources_quiesced: Arc<AtomicBool>,
    pub(super) resources_shutdown: Arc<AtomicBool>,
    pub(super) lifecycle: Arc<AtomicUsize>,
}

impl WorkerHandle {
    pub fn quiesce(&self) {
        self.lifecycle
            .store(WorkerLifecycle::Draining as usize, Ordering::Release);
        self.admission.cancel();
        if !self.resources_quiesced.swap(true, Ordering::AcqRel) {
            for resource in self.resources.iter() {
                resource.quiesce();
            }
        }
    }

    pub async fn drain(&self, deadline: Duration) -> bool {
        self.drain_until(TimeInstant::now() + deadline).await
    }

    pub async fn drain_until(&self, deadline: TimeInstant) -> bool {
        let wait_for_work = async {
            loop {
                if self.in_flight.load(Ordering::Acquire) == 0 {
                    return;
                }
                self.drain_notify.notified().await;
            }
        };
        TimeTimeoutAt(deadline, wait_for_work).await.is_ok()
    }

    pub fn cancel(&self) {
        self.work.cancel();
    }

    pub async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        if self.resources_shutdown.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        for resource in self.resources.iter() {
            resource.shutdown(deadline).await?;
        }
        self.lifecycle
            .store(WorkerLifecycle::Stopped as usize, Ordering::Release);
        Ok(())
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Relaxed)
    }

    pub fn lifecycle(&self) -> WorkerLifecycle {
        WorkerLifecycle::from_raw(self.lifecycle.load(Ordering::Acquire) as u8)
    }

    pub fn ready(&self) -> bool {
        self.lifecycle() == WorkerLifecycle::Running
    }
}
