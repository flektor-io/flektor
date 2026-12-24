use std::time::Duration;

use futures::stream::{BoxStream, StreamExt, unfold};
use sqlx::postgres::{PgListener, PgPoolOptions};
use tokio::time::{sleep as TimeSleep, timeout as TimeTimeout};
use uuid::Uuid;

use crate::storage_postgres_implementation::{PostgresStorage, PostgresStorageError};
use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::ports::{TerminalWakeId, TerminalWakeup};

const TERMINAL_CHANNEL: &str = "flektor_execution_terminal";
const LISTENER_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const LISTENER_RETRY_INITIAL: Duration = Duration::from_millis(250);
const LISTENER_RETRY_MAX: Duration = Duration::from_secs(30);

impl PostgresStorage {
    /// Tells the other processes that `execution` ended.
    ///
    /// Call it after the terminal commit. Inside that transaction, `NOTIFY` would hold a
    /// database-wide lock until the commit reaches the disk, and executions would end one at a
    /// time. A hint that is lost here is covered by the periodic check of every waiter.
    pub(crate) async fn announce_terminal(&self, execution: &ExecutionRef) {
        if self
            .notify_terminal_channel(TerminalWakeId::for_execution(execution).as_str())
            .await
            .is_err()
        {
            tracing::debug!("terminal wake-up could not be sent; waiters use their periodic check");
        }
    }

    async fn notify_terminal_channel(&self, payload: &str) -> Result<(), PostgresStorageError> {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(TERMINAL_CHANNEL)
            .bind(payload)
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(PostgresStorageError::from_sqlx)
    }
}

/// Receives terminal wake-ups on one connection that does not count against the storage pool.
pub(crate) struct TerminalWakeListener {
    storage: PostgresStorage,
    connection: Option<PgListener>,
    retry_delay: Duration,
}

impl TerminalWakeListener {
    pub(crate) fn stream(storage: PostgresStorage) -> BoxStream<'static, TerminalWakeup> {
        let listener = Self {
            storage,
            connection: None,
            retry_delay: LISTENER_RETRY_INITIAL,
        };
        unfold(listener, |mut listener| async move {
            let wakeup = listener.next().await?;
            Some((wakeup, listener))
        })
        .boxed()
    }

    /// Returns the next wake-up, or `None` once the storage pool is closed.
    async fn next(&mut self) -> Option<TerminalWakeup> {
        loop {
            let Some(connection) = self.connection.as_mut() else {
                if self.storage.pool.is_closed() {
                    return None;
                }
                if let Ok(connection) = self.connect().await {
                    self.connection = Some(connection);
                    self.retry_delay = LISTENER_RETRY_INITIAL;
                    return Some(TerminalWakeup::Connected);
                }
                TimeSleep(self.retry_delay).await;
                self.retry_delay = self.retry_delay.saturating_mul(2).min(LISTENER_RETRY_MAX);
                continue;
            };
            match connection.try_recv().await {
                Ok(Some(notification)) => {
                    if let Some(id) = TerminalWakeId::parse(notification.payload()) {
                        return Some(TerminalWakeup::Terminal(id));
                    }
                }
                Ok(None) | Err(_) => {
                    self.connection = None;
                    return Some(TerminalWakeup::Disconnected);
                }
            }
        }
    }

    /// Opens the listening connection and proves that hints from the storage pool reach it. A
    /// proxy that pools by transaction accepts `LISTEN` but never delivers, so its waiters must
    /// keep the short polling interval.
    async fn connect(&self) -> Result<PgListener, PostgresStorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .acquire_timeout(LISTENER_PROBE_TIMEOUT)
            .connect_lazy_with((*self.storage.pool.connect_options()).clone());
        let mut listener = PgListener::connect_with(&pool)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        listener.eager_reconnect(false);
        listener
            .listen(TERMINAL_CHANNEL)
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let probe = format!("probe:{}", Uuid::new_v4());
        self.storage.notify_terminal_channel(&probe).await?;
        TimeTimeout(LISTENER_PROBE_TIMEOUT, async {
            loop {
                match listener.try_recv().await {
                    Ok(Some(notification)) if notification.payload() == probe => return Ok(()),
                    Ok(Some(_)) => {}
                    Ok(None) => return Err(PostgresStorageError::Connection),
                    Err(error) => return Err(PostgresStorageError::from_sqlx(error)),
                }
            }
        })
        .await
        .map_err(|_| PostgresStorageError::Timeout)??;
        Ok(listener)
    }
}
