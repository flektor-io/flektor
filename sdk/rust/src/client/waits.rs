//! Ownership of the terminal-result waits started by a [`Worker`](super::Worker).
//!
//! Every execution or node-test result wait runs as a Tokio task registered in the Worker's
//! [`WaitRegistry`] only while it is active. The task carries a [`WaitGuard`] whose drop retires
//! the registration exactly once, whether the wait delivers, fails, is cancelled by
//! [`WaitRegistry::shutdown`], or is aborted because its [`AbortOnDrop`] owner went away. Handles
//! keep the task in a [`TerminalResultTask`] slot shared by their clones: consuming the result,
//! closing the handle, or dropping its last clone empties the slot and releases the response.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinError, JoinHandle};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use super::FlektorError;

pub(super) type TerminalOutcome = Result<Value, FlektorError>;

/// Active result waits owned by one Worker.
///
/// An entry exists from the moment a wait is spawned until its task finishes or is dropped. Its
/// abort handle is recorded once the task is spawned and is used only when cancellation does not
/// drain the registry before the shutdown deadline.
pub(super) struct WaitRegistry {
    next: AtomicU64,
    active: Mutex<BTreeMap<u64, Option<AbortHandle>>>,
    idle: Notify,
    root: CancellationToken,
}

impl WaitRegistry {
    #[must_use]
    pub(super) fn new() -> Self {
        Self {
            next: AtomicU64::new(0),
            active: Mutex::new(BTreeMap::new()),
            idle: Notify::new(),
            root: CancellationToken::new(),
        }
    }

    /// Spawns `wait` as a registered task that resolves to the closing error once the registry
    /// shuts down.
    pub(super) fn spawn<F>(self: &Arc<Self>, wait: F) -> AbortOnDrop<TerminalOutcome>
    where
        F: Future<Output = TerminalOutcome> + Send + 'static,
    {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.lock().insert(id, None);
        let guard = WaitGuard {
            id,
            registry: Arc::clone(self),
        };
        let task = tokio::spawn(guard.run(wait));
        if let Some(entry) = self.lock().get_mut(&id) {
            *entry = Some(task.abort_handle());
        }
        AbortOnDrop(task)
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn active_count(&self) -> usize {
        self.lock().len()
    }

    /// Cancels every active wait and waits for the registry to drain, aborting the waits still
    /// running at `deadline`. Calling it again returns once the registry is empty.
    pub(super) async fn shutdown(&self, deadline: Duration) {
        self.root.cancel();
        if timeout(deadline, self.drained()).await.is_err() {
            self.lock().values().flatten().for_each(AbortHandle::abort);
            self.drained().await;
        }
    }

    pub(super) async fn drained(&self) {
        loop {
            let mut notified = pin!(self.idle.notified());
            notified.as_mut().enable();
            if self.lock().is_empty() {
                return;
            }
            notified.await;
        }
    }

    fn retire(&self, id: u64) {
        let mut active = self.lock();
        let retired = active.remove(&id);
        debug_assert!(retired.is_some(), "a wait is retired exactly once");
        if active.is_empty() {
            self.idle.notify_waiters();
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<u64, Option<AbortHandle>>> {
        self.active.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Registration of one active wait, retired when the task future that owns it is dropped.
struct WaitGuard {
    id: u64,
    registry: Arc<WaitRegistry>,
}

impl WaitGuard {
    async fn run<F>(self, wait: F) -> TerminalOutcome
    where
        F: Future<Output = TerminalOutcome>,
    {
        tokio::select! {
            biased;
            () = self.registry.root.cancelled() => Err(FlektorError::worker_closed()),
            outcome = wait => outcome,
        }
    }
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.registry.retire(self.id);
    }
}

/// Spawned task that is aborted when its owner is dropped, so cancelling the future awaiting it
/// also cancels the task and its transport.
#[must_use]
pub(super) struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> AbortOnDrop<T> {
    /// Aborts the task and waits until its future has been dropped.
    pub(super) async fn cancel(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(context)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Kind of terminal result a handle consumes, naming its errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ResultKind {
    Execution,
    NodeTest,
}

impl ResultKind {
    fn missing(self) -> FlektorError {
        FlektorError::MissingResponse(match self {
            Self::Execution => "unconsumed execution result",
            Self::NodeTest => "unconsumed node-test result",
        })
    }

    fn delivery_failed(self, error: &JoinError) -> FlektorError {
        if error.is_cancelled() {
            return FlektorError::worker_closed();
        }
        FlektorError::Host(match self {
            Self::Execution => format!("result delivery task failed: {error}"),
            Self::NodeTest => format!("node-test result delivery task failed: {error}"),
        })
    }
}

/// Single local delivery of a terminal result, shared by the clones of one handle.
///
/// The slot is emptied by the first consumer or by [`TerminalResultTask::close`]; when the last
/// clone drops an unconsumed slot, the wait task is aborted.
#[derive(Clone)]
pub(super) struct TerminalResultTask(Arc<Mutex<Option<AbortOnDrop<TerminalOutcome>>>>);

impl TerminalResultTask {
    #[must_use]
    pub(super) fn new(task: AbortOnDrop<TerminalOutcome>) -> Self {
        Self(Arc::new(Mutex::new(Some(task))))
    }

    /// Takes the delivery and awaits it; a second call reports a missing response.
    pub(super) async fn consume(&self, kind: ResultKind) -> TerminalOutcome {
        let task = self.take().ok_or_else(|| kind.missing())?;
        task.await.map_err(|error| kind.delivery_failed(&error))?
    }

    /// Discards an unconsumed delivery and waits until its task has released the transport.
    pub(super) async fn close(&self) {
        if let Some(task) = self.take() {
            task.cancel().await;
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(super) fn is_empty(&self) -> bool {
        self.lock().is_none()
    }

    fn take(&self) -> Option<AbortOnDrop<TerminalOutcome>> {
        self.lock().take()
    }

    fn lock(&self) -> MutexGuard<'_, Option<AbortOnDrop<TerminalOutcome>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;

    use serde_json::json;
    use tokio::time::timeout;

    use super::{FlektorError, ResultKind, TerminalResultTask, WaitRegistry};

    const BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn wait_registry_removes_each_entry_exactly_once_on_success_failure_and_drop() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        let succeeded = registry.spawn(async { Ok(json!({"status": "succeeded"})) });
        let failed = registry.spawn(async { Err(FlektorError::MissingResponse("result")) });
        let abandoned = registry.spawn(pending());
        let registered = registry.active_count();

        // Act
        let success = succeeded.await.expect("successful wait joins");
        let failure = failed.await.expect("failed wait joins");
        drop(abandoned);
        timeout(BOUND, registry.drained())
            .await
            .expect("abandoned wait is retired");

        // Assert
        assert_eq!(registered, 3);
        assert_eq!(success.expect("success outcome")["status"], "succeeded");
        assert!(matches!(
            failure,
            Err(FlektorError::MissingResponse("result"))
        ));
        assert_eq!(registry.active_count(), 0);
    }

    #[tokio::test]
    async fn wait_registry_shutdown_resolves_active_waits_with_the_closing_error() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        let first = registry.spawn(pending());
        let second = registry.spawn(pending());

        // Act
        registry.shutdown(BOUND).await;

        // Assert
        assert_eq!(registry.active_count(), 0);
        for wait in [first, second] {
            let outcome = wait.await.expect("cancelled wait joins");
            assert_eq!(
                outcome.expect_err("closing error").to_string(),
                FlektorError::worker_closed().to_string()
            );
        }
    }

    #[tokio::test]
    async fn wait_registry_shutdown_is_idempotent() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        let _wait = registry.spawn(pending());
        registry.shutdown(BOUND).await;

        // Act
        registry.shutdown(BOUND).await;

        // Assert
        assert_eq!(registry.active_count(), 0);
    }

    #[tokio::test]
    async fn wait_registry_spawned_after_shutdown_resolves_immediately_as_closed() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        registry.shutdown(BOUND).await;

        // Act
        let outcome = registry.spawn(pending()).await.expect("late wait joins");

        // Assert
        assert!(outcome.is_err());
        assert_eq!(registry.active_count(), 0);
    }

    #[tokio::test]
    async fn terminal_result_task_close_aborts_the_wait_and_empties_the_slot() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        let slot = TerminalResultTask::new(registry.spawn(pending()));

        // Act
        slot.close().await;
        slot.close().await;

        // Assert
        assert!(slot.is_empty());
        assert_eq!(registry.active_count(), 0);
    }

    #[tokio::test]
    async fn terminal_result_task_is_consumed_once() {
        // Arrange
        let registry = Arc::new(WaitRegistry::new());
        let slot = TerminalResultTask::new(registry.spawn(async { Ok(json!(1)) }));
        let first = slot.consume(ResultKind::Execution).await;

        // Act
        let second = slot.consume(ResultKind::Execution).await;

        // Assert
        assert_eq!(first.expect("first delivery"), json!(1));
        assert!(matches!(
            second,
            Err(FlektorError::MissingResponse("unconsumed execution result"))
        ));
        assert!(slot.is_empty());
    }
}
