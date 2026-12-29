use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep as TimeSleep;

use futures::channel::oneshot;
use futures::future::{AbortHandle, Abortable, BoxFuture, Either, select};
use thiserror::Error;

use crate::contracts::platform::{ExecutionPlatform, MonotonicInstant, TaskHandle};

pub(crate) static DEFAULT_PLATFORM: TokioPlatform = TokioPlatform;

pub(crate) fn default_platform() -> Arc<dyn ExecutionPlatform> {
    Arc::new(TokioPlatform)
}

/// The native execution platform backed by Tokio.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioPlatform;

impl ExecutionPlatform for TokioPlatform {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> TaskHandle {
        let (abort, registration) = AbortHandle::new_pair();
        let (completion, receiver) = oneshot::channel();
        tokio::spawn(async move {
            let _ = Abortable::new(task, registration).await;
            let _ = completion.send(());
        });
        TaskHandle::new(abort, receiver)
    }

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(TimeSleep(duration))
    }

    fn monotonic_now(&self) -> MonotonicInstant {
        MonotonicInstant::now()
    }
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[error("deadline elapsed")]
pub(crate) struct PlatformTimeoutError;

pub(crate) async fn timeout<F, T>(
    platform: &dyn ExecutionPlatform,
    duration: Duration,
    future: F,
) -> Result<T, PlatformTimeoutError>
where
    F: Future<Output = T>,
{
    let sleep = platform.sleep(duration);
    futures::pin_mut!(future, sleep);
    match select(future, sleep).await {
        Either::Left((value, _)) => Ok(value),
        Either::Right(((), _)) => Err(PlatformTimeoutError),
    }
}

#[cfg(test)]
mod tests {
    use futures::channel::oneshot::channel as ChannelOneshotChannel;
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::advance as TimeAdvance;

    use futures::FutureExt;

    use super::{ExecutionPlatform, PlatformTimeoutError, TokioPlatform, timeout};

    #[tokio::test(start_paused = true)]
    async fn tokio_platform_sleep_respects_paused_time() {
        // Arrange
        let platform = TokioPlatform;
        let completed = Arc::new(AtomicBool::new(false));
        let task_completed = Arc::clone(&completed);

        // Act
        let task = tokio::spawn(async move {
            platform.sleep(Duration::from_secs(1)).await;
            task_completed.store(true, Ordering::Release);
        });
        TaskYieldNow().await;
        let pending_before_advance = !completed.load(Ordering::Acquire);
        TimeAdvance(Duration::from_secs(1)).await;
        task.await.expect("sleep task completes");

        // Assert
        assert!(pending_before_advance);
        assert!(completed.load(Ordering::Acquire));
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_returns_elapsed_when_task_exceeds_deadline() {
        // Arrange
        let platform = TokioPlatform;

        // Act
        let result = timeout(&platform, Duration::from_secs(1), pending::<()>()).await;

        // Assert
        assert_eq!(result, Err(PlatformTimeoutError));
    }

    #[tokio::test]
    async fn aborted_task_handle_does_not_run_remaining_work() {
        // Arrange
        let platform = TokioPlatform;
        let remaining_work_ran = Arc::new(AtomicBool::new(false));
        let task_remaining_work_ran = Arc::clone(&remaining_work_ran);
        let (started, has_started) = ChannelOneshotChannel();
        let handle = platform.spawn(
            async move {
                let _ = started.send(());
                pending::<()>().await;
                task_remaining_work_ran.store(true, Ordering::Release);
            }
            .boxed(),
        );
        has_started.await.expect("task started");

        // Act
        handle.abort();
        handle.wait().await;

        // Assert
        assert!(!remaining_work_ran.load(Ordering::Acquire));
    }
}
