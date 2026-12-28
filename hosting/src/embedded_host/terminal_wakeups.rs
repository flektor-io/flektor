//! Waiters for executions that another process may finish.
//!
//! A shared store sends hints when an execution ends. A waiter registers before it reads the
//! execution, so a hint that arrives during the read is kept. While hints do not arrive, every
//! waiter returns to the short polling interval.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use tokio::sync::Notify;
use tokio::time::timeout as TimeTimeout;

use crate::contracts::ports::{TerminalWakeId, TerminalWakeup};

type Waiters = HashMap<TerminalWakeId, Vec<(u64, Arc<Notify>)>>;

#[derive(Default)]
pub(super) struct TerminalWakeups {
    waiters: StdMutex<Waiters>,
    next_waiter: AtomicU64,
    connected: AtomicBool,
    listening: AtomicBool,
}

impl TerminalWakeups {
    pub(super) fn register(self: &Arc<Self>, id: TerminalWakeId) -> TerminalWaiter {
        let waiter = TerminalWaiter {
            wakeups: Arc::clone(self),
            id,
            token: self.next_waiter.fetch_add(1, Ordering::Relaxed),
            notify: Arc::new(Notify::new()),
        };
        self.waiters()
            .entry(waiter.id.clone())
            .or_default()
            .push((waiter.token, Arc::clone(&waiter.notify)));
        waiter
    }

    /// Returns whether the caller must run [`TerminalWakeups::forward`] because no task does.
    pub(super) fn claim_listener(&self) -> bool {
        !self.listening.swap(true, Ordering::AcqRel)
    }

    /// Wakes waiters for the hints of `hints` until the stream ends.
    pub(super) async fn forward(self: Arc<Self>, mut hints: BoxStream<'static, TerminalWakeup>) {
        while let Some(hint) = hints.next().await {
            match hint {
                TerminalWakeup::Connected => self.set_connected(true),
                TerminalWakeup::Disconnected => self.set_connected(false),
                TerminalWakeup::Terminal(id) => {
                    if let Some(waiters) = self.waiters().get(&id) {
                        for (_, notify) in waiters {
                            notify.notify_one();
                        }
                    }
                }
            }
        }
        self.set_connected(false);
        self.listening.store(false, Ordering::Release);
    }

    /// Changes the delivery state and wakes everyone: after a gap they must read again, and after
    /// a loss they must poll.
    fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Release);
        for (_, notify) in self.waiters().values().flatten() {
            notify.notify_one();
        }
    }

    fn waiters(&self) -> MutexGuard<'_, Waiters> {
        self.waiters.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One registration. Dropping it removes the waiter.
pub(super) struct TerminalWaiter {
    wakeups: Arc<TerminalWakeups>,
    id: TerminalWakeId,
    token: u64,
    notify: Arc<Notify>,
}

impl TerminalWaiter {
    /// Waits for a hint. Without one it returns after `fallback` while hints arrive, and after
    /// `polling` while they do not.
    pub(super) async fn wait(&self, polling: Duration, fallback: Duration) {
        let limit = if self.wakeups.connected.load(Ordering::Acquire) {
            fallback
        } else {
            polling
        };
        let _ = TimeTimeout(limit, self.notify.notified()).await;
    }
}

impl Drop for TerminalWaiter {
    fn drop(&mut self) {
        let mut waiters = self.wakeups.waiters();
        if let Some(registered) = waiters.get_mut(&self.id) {
            registered.retain(|(token, _)| *token != self.token);
            if registered.is_empty() {
                waiters.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use futures::StreamExt;
    use futures::stream::iter;
    use tokio::time::Instant as TimeInstant;

    use crate::contracts::ports::{TerminalWakeId, TerminalWakeup};
    use crate::domain::context::ExecutionRef;
    use crate::protocol_impl::embedded_host::terminal_wakeups::TerminalWakeups;

    const POLLING: Duration = Duration::from_millis(10);
    const FALLBACK: Duration = Duration::from_secs(1);

    fn wake_id(execution: &str) -> TerminalWakeId {
        TerminalWakeId::for_execution(&ExecutionRef::new(execution, "run-0").expect("execution"))
    }

    async fn deliver(wakeups: &Arc<TerminalWakeups>, hints: Vec<TerminalWakeup>) {
        Arc::clone(wakeups).forward(iter(hints).boxed()).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_hint_sent_before_the_wait_ends_it_at_once_and_skips_other_executions() {
        // Arrange
        let wakeups = Arc::new(TerminalWakeups::default());
        let first = wakeups.register(wake_id("ended"));
        let second = wakeups.register(wake_id("ended"));
        let other = wakeups.register(wake_id("running"));
        wakeups.set_connected(true);
        for waiter in [&first, &second, &other] {
            waiter.wait(POLLING, FALLBACK).await;
        }
        for (_, notify) in &wakeups.waiters()[&wake_id("ended")] {
            notify.notify_one();
        }
        let started = TimeInstant::now();

        // Act
        first.wait(POLLING, FALLBACK).await;
        second.wait(POLLING, FALLBACK).await;
        let ended = started.elapsed();
        other.wait(POLLING, FALLBACK).await;
        let running = started.elapsed();

        // Assert
        assert_eq!(ended, Duration::ZERO);
        assert!(running >= FALLBACK);
    }

    #[tokio::test(start_paused = true)]
    async fn waiters_poll_while_hints_do_not_arrive() {
        // Arrange
        let wakeups = Arc::new(TerminalWakeups::default());
        let waiter = wakeups.register(wake_id("execution"));
        let started = TimeInstant::now();

        // Act
        waiter.wait(POLLING, FALLBACK).await;
        let before_connection = started.elapsed();
        deliver(
            &wakeups,
            vec![TerminalWakeup::Connected, TerminalWakeup::Disconnected],
        )
        .await;
        let lost = TimeInstant::now();
        waiter.wait(POLLING, FALLBACK).await;
        let recheck = lost.elapsed();
        waiter.wait(POLLING, FALLBACK).await;
        let after_loss = lost.elapsed();

        // Assert
        assert!(before_connection >= POLLING && before_connection < FALLBACK);
        assert_eq!(recheck, Duration::ZERO);
        assert!(after_loss >= POLLING && after_loss < FALLBACK);
    }

    #[tokio::test]
    async fn dropped_waiters_leave_no_registration_and_a_finished_listener_can_be_replaced() {
        // Arrange
        let wakeups = Arc::new(TerminalWakeups::default());
        let first = wakeups.register(wake_id("execution"));
        let second = wakeups.register(wake_id("execution"));
        let claimed = wakeups.claim_listener();
        let claimed_twice = wakeups.claim_listener();

        // Act
        drop(first);
        let remaining = wakeups.waiters()[&wake_id("execution")].len();
        drop(second);
        deliver(&wakeups, vec![TerminalWakeup::Terminal(wake_id("absent"))]).await;
        let claimed_after_end = wakeups.claim_listener();

        // Assert
        assert_eq!(remaining, 1);
        assert!(wakeups.waiters().is_empty());
        assert!(claimed);
        assert!(!claimed_twice);
        assert!(claimed_after_end);
    }
}
