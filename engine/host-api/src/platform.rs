use std::time::Duration;
#[cfg(not(target_arch = "wasm32"))]
use std::time::Instant as TimeInstant;

use futures::channel::oneshot;
use futures::future::{AbortHandle, BoxFuture};

#[cfg(target_arch = "wasm32")]
pub type MonotonicInstant = web_time::Instant;
#[cfg(not(target_arch = "wasm32"))]
pub type MonotonicInstant = TimeInstant;

/// Runs asynchronous runtime work using the active platform's scheduler and clock.
pub trait ExecutionPlatform: Send + Sync {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> TaskHandle;

    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;

    fn monotonic_now(&self) -> MonotonicInstant;
}

/// A spawned platform task that can be canceled and awaited. Dropping the handle detaches the task.
#[must_use]
pub struct TaskHandle {
    abort: AbortHandle,
    completion: oneshot::Receiver<()>,
}

impl TaskHandle {
    /// Builds a handle from a cancellation signal and completion receiver.
    #[doc(hidden)]
    pub fn new(abort: AbortHandle, completion: oneshot::Receiver<()>) -> Self {
        Self { abort, completion }
    }

    pub fn abort(&self) {
        self.abort.abort();
    }

    pub async fn wait(self) {
        let _ = self.completion.await;
    }
}
