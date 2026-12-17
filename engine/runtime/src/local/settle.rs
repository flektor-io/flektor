//! Cooperative waiting for tests, without sleeping on the wall clock.
//!
//! [`Settle`] repeatedly probes for an awaited state and yields to the runtime between probes, so
//! the tasks that produce the state make progress deterministically on a current-thread runtime
//! and without a fixed delay on a multi-thread one. It never bounds the wait itself: wrap the call
//! in `tokio::time::timeout` (or `tokio::time::timeout` under paused time) so a state that never
//! arrives fails the test instead of hanging it.

use std::future::Future;

use tokio::task::yield_now;

/// Drives probes of a test's observable state until they succeed.
pub struct Settle;

impl Settle {
    /// Probes until it returns `Some`, yielding between probes.
    pub async fn until<T, F, Fut>(mut probe: F) -> T
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Option<T>>,
    {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            yield_now().await;
        }
    }

    /// Probes until it returns `true`, yielding between probes.
    pub async fn until_true<F, Fut>(mut probe: F)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        Self::until(|| {
            let observed = probe();
            async move { observed.await.then_some(()) }
        })
        .await;
    }

    /// Yields to the runtime `turns` times so already-runnable tasks make progress.
    pub async fn turns(turns: usize) {
        for _ in 0..turns {
            yield_now().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::advance as TimeAdvance;

    use tokio::sync::Notify;
    use tokio::time::timeout;

    use super::Settle;

    const BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn settle_until_returns_the_value_a_background_task_produces() {
        // Arrange
        let counter = Arc::new(AtomicUsize::new(0));
        let producer = Arc::clone(&counter);
        let task = tokio::spawn(async move {
            for _ in 0..3 {
                producer.fetch_add(1, Ordering::SeqCst);
                TaskYieldNow().await;
            }
        });

        // Act
        let observed = timeout(
            BOUND,
            Settle::until(|| {
                let counter = Arc::clone(&counter);
                async move { (counter.load(Ordering::SeqCst) == 3).then_some("settled") }
            }),
        )
        .await;

        // Assert
        assert_eq!(observed.expect("state settles"), "settled");
        task.await.expect("producer finishes");
    }

    #[tokio::test]
    async fn settle_until_true_waits_for_a_notified_flag() {
        // Arrange
        let flag = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(Notify::new());
        let (writer_flag, writer_notify) = (Arc::clone(&flag), Arc::clone(&notify));
        tokio::spawn(async move {
            writer_notify.notified().await;
            writer_flag.store(1, Ordering::SeqCst);
        });
        notify.notify_one();

        // Act
        let settled = timeout(
            BOUND,
            Settle::until_true(|| {
                let flag = Arc::clone(&flag);
                async move { flag.load(Ordering::SeqCst) == 1 }
            }),
        )
        .await;

        // Assert
        assert!(settled.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn settle_until_never_returns_for_an_unreachable_state_so_callers_bound_it() {
        // Arrange
        let never = Settle::until(|| async { None::<()> });
        let clock = tokio::spawn(async {
            Settle::turns(2).await;
            TimeAdvance(Duration::from_millis(10)).await;
        });

        // Act
        let outcome = timeout(Duration::from_millis(10), never).await;

        // Assert
        assert!(outcome.is_err());
        clock.await.expect("clock advancement");
    }

    #[tokio::test]
    async fn settle_turns_lets_a_spawned_task_run() {
        // Arrange
        let ran = Arc::new(AtomicUsize::new(0));
        let flag = Arc::clone(&ran);
        tokio::spawn(async move {
            flag.store(1, Ordering::SeqCst);
        });

        // Act
        Settle::turns(2).await;

        // Assert
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }
}
