//! Bounded removal of rows that no reader needs once they are processed.
//!
//! The sweep is a separate, opt-in operation: it never runs inside a commit, acknowledgement, or
//! index-apply transaction, so fencing, lease ordering, and idempotent acknowledgement are unchanged.
//! It removes only rows that are processed *and* older than a configured age:
//!
//! - acknowledged `flektor_flow_control_releases` rows;
//! - indexed `flektor_visibility_index_updates` rows at or below their scope's `indexed_through`;
//! - terminal `flektor_durable_activations` rows, through `purge_terminal`.
//!
//! It skips the tables of a module that the database does not have.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{DurableActivationPort, ResourceLifecycle};
use flektor_contracts::telemetry::Metrics;
use tokio::runtime::Handle as RuntimeHandle;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval, timeout};

use super::activation::PostgresDurableActivationStore;
use super::error::PostgresStorageError;
use super::migrations::PostgresMigrator;
use super::modules::PostgresModule;
use super::storage::PostgresStorage;

/// Smallest accepted row age.
///
/// A flow-control release is claimed under a 30 second lease and its provider call is bounded by the
/// flow-control call timeout; the age adds a margin on top, so no caller can still hold a release that
/// the sweep removes.
pub const MIN_PROCESSED_ROW_AGE: Duration = Duration::from_secs(300);

/// Largest rows removed per table by one sweep.
pub const MAX_PROCESSED_ROW_SWEEP_BATCH: usize = 1_000;

/// Smallest accepted period between two sweeps of [`PostgresProcessedRowSweepResource`].
pub const MIN_PROCESSED_ROW_SWEEP_PERIOD: Duration = Duration::from_secs(1);

/// Rows removed by one sweep, per table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessedRowSweepReport {
    /// Acknowledged flow-control release rows removed.
    pub flow_control_releases: u64,
    /// Indexed visibility update rows removed.
    pub visibility_updates: u64,
    /// Terminal durable activation rows removed.
    pub durable_activations: u64,
}

/// Removes processed rows older than a configured age, one bounded batch per table.
#[derive(Clone)]
pub struct PostgresProcessedRowSweeper {
    storage: PostgresStorage,
    batch_size: usize,
    min_age: Duration,
}

impl PostgresProcessedRowSweeper {
    /// Creates a sweeper after validating the batch size and the age.
    ///
    /// # Errors
    ///
    /// Returns [`PostgresStorageError::InvalidOption`] when `batch_size` is zero or above
    /// [`MAX_PROCESSED_ROW_SWEEP_BATCH`], or `min_age` is below [`MIN_PROCESSED_ROW_AGE`].
    pub fn new(
        storage: PostgresStorage,
        batch_size: usize,
        min_age: Duration,
    ) -> Result<Self, PostgresStorageError> {
        if !(1..=MAX_PROCESSED_ROW_SWEEP_BATCH).contains(&batch_size) {
            return Err(PostgresStorageError::InvalidOption {
                name: "processed_row_sweep_batch",
            });
        }
        if min_age < MIN_PROCESSED_ROW_AGE {
            return Err(PostgresStorageError::InvalidOption {
                name: "processed_row_sweep_min_age",
            });
        }
        Ok(Self {
            storage,
            batch_size,
            min_age,
        })
    }

    /// Runs one bounded sweep at `now`.
    ///
    /// Each table is deleted by its own statement, so a sweep can remove rows and still fail.
    ///
    /// # Errors
    ///
    /// Returns a storage error when a delete fails. Rows removed before the failure stay removed.
    pub async fn sweep(
        &self,
        now: DateTime<Utc>,
    ) -> Result<ProcessedRowSweepReport, PostgresStorageError> {
        self.sweep_crediting(now, None).await
    }

    /// Sweeps and credits `counters` as soon as PostgreSQL acknowledges each table, so a later
    /// failure does not lose the rows already removed.
    async fn sweep_crediting(
        &self,
        now: DateTime<Utc>,
        counters: Option<&SweepCounters>,
    ) -> Result<ProcessedRowSweepReport, PostgresStorageError> {
        let credit = |table, rows| {
            if let Some(counters) = counters {
                counters.credit(table, rows);
            }
        };
        let age = ChronoDuration::from_std(self.min_age).map_err(|_| {
            PostgresStorageError::InvalidOption {
                name: "processed_row_sweep_min_age",
            }
        })?;
        let cutoff = now - age;
        let limit =
            i64::try_from(self.batch_size).map_err(|_| PostgresStorageError::InvalidOption {
                name: "processed_row_sweep_batch",
            })?;
        let flow_control_releases = sqlx::query(
            "DELETE FROM flektor_flow_control_releases
             WHERE (execution_id, run_id, transition_id) IN (
                SELECT execution_id, run_id, transition_id
                FROM flektor_flow_control_releases
                WHERE acknowledged_at IS NOT NULL AND acknowledged_at <= $1
                ORDER BY acknowledged_at, execution_id, run_id, transition_id
                LIMIT $2 FOR UPDATE SKIP LOCKED
             )",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected();
        credit(SweptTable::FlowControlReleases, flow_control_releases);
        let mut connection = self
            .storage
            .pool()
            .acquire()
            .await
            .map_err(PostgresStorageError::from_sqlx)?;
        let installed = PostgresMigrator::installed_on(&mut connection).await?;
        drop(connection);
        let visibility_updates = if installed.contains(PostgresModule::Visibility) {
            self.sweep_visibility_updates(cutoff, limit).await?
        } else {
            0
        };
        credit(SweptTable::VisibilityUpdates, visibility_updates);
        let durable_activations = if installed.contains(PostgresModule::Cluster) {
            PostgresDurableActivationStore::for_installed(self.storage.clone())
                .purge_terminal(age, self.batch_size)
                .await
                .map_err(|_| PostgresStorageError::Operation)?
        } else {
            0
        };
        credit(SweptTable::DurableActivations, durable_activations);
        Ok(ProcessedRowSweepReport {
            flow_control_releases,
            visibility_updates,
            durable_activations,
        })
    }

    async fn sweep_visibility_updates(
        &self,
        cutoff: DateTime<Utc>,
        limit: i64,
    ) -> Result<u64, PostgresStorageError> {
        Ok(sqlx::query(
            "DELETE FROM flektor_visibility_index_updates AS updates
             USING (
                SELECT pending.organization_id, pending.project_id, pending.environment,
                       pending.sequence
                FROM flektor_visibility_index_updates AS pending
                JOIN flektor_visibility_scopes AS scopes
                  ON scopes.organization_id = pending.organization_id
                 AND scopes.project_id = pending.project_id
                 AND scopes.environment = pending.environment
                WHERE pending.indexed_at IS NOT NULL AND pending.indexed_at <= $1
                  AND pending.sequence <= scopes.indexed_through
                  AND pending.lease_expires_at IS NULL
                ORDER BY pending.indexed_at, pending.organization_id, pending.project_id,
                         pending.environment, pending.sequence
                LIMIT $2 FOR UPDATE OF pending SKIP LOCKED
             ) AS doomed
             WHERE updates.organization_id = doomed.organization_id
               AND updates.project_id = doomed.project_id
               AND updates.environment = doomed.environment
               AND updates.sequence = doomed.sequence",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorageError::from_sqlx)?
        .rows_affected())
    }
}

impl PostgresProcessedRowSweeper {
    /// Wraps this sweeper in a Host resource that sweeps every `period` until it is quiesced.
    ///
    /// The resource is the opt-in Host task for processed rows. Register it with
    /// `HostBuilder::resource` to enable it. A Host that does not register it never deletes a row.
    ///
    /// # Errors
    ///
    /// Returns [`PostgresStorageError::InvalidOption`] when `period` is below
    /// [`MIN_PROCESSED_ROW_SWEEP_PERIOD`].
    pub fn resource(
        self,
        period: Duration,
    ) -> Result<PostgresProcessedRowSweepResource, PostgresStorageError> {
        if period < MIN_PROCESSED_ROW_SWEEP_PERIOD {
            return Err(PostgresStorageError::InvalidOption {
                name: "processed_row_sweep_period",
            });
        }
        Ok(PostgresProcessedRowSweepResource {
            sweeper: self,
            period,
            task: Mutex::new(None),
            counters: Arc::new(SweepCounters::default()),
        })
    }

    async fn run(
        self,
        period: Duration,
        counters: Arc<SweepCounters>,
        mut cancellation: watch::Receiver<bool>,
    ) {
        let mut ticks = interval(period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                changed = cancellation.changed() => {
                    let _ = changed;
                    return;
                }
                _ = ticks.tick() => {}
            }
            // A failed sweep removed nothing it must keep; the next tick retries it.
            if self
                .sweep_crediting(Utc::now(), Some(&counters))
                .await
                .is_err()
            {
                counters.failed_sweeps.fetch_add(1, Ordering::Relaxed);
                Metrics::processed_row_sweep_failed();
            }
        }
    }
}

/// Cumulative rows removed per table and failed sweeps since the resource was created.
///
/// `removed` counts each table delete that PostgreSQL acknowledged, including those of a sweep that
/// failed afterwards. A delete whose acknowledgment was lost can have removed rows that are not
/// counted; compare with the tables when a sweep fails.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessedRowSweepTotals {
    /// Rows removed, per table.
    pub removed: ProcessedRowSweepReport,
    /// Sweeps that returned an error. The next tick sweeps again.
    pub failed_sweeps: u64,
}

#[derive(Clone, Copy)]
enum SweptTable {
    FlowControlReleases,
    VisibilityUpdates,
    DurableActivations,
}

#[derive(Default)]
struct SweepCounters {
    flow_control_releases: AtomicU64,
    visibility_updates: AtomicU64,
    durable_activations: AtomicU64,
    failed_sweeps: AtomicU64,
}

impl SweepCounters {
    fn credit(&self, table: SweptTable, rows: u64) {
        let (label, counter) = match table {
            SweptTable::FlowControlReleases => {
                ("flow_control_releases", &self.flow_control_releases)
            }
            SweptTable::VisibilityUpdates => ("visibility_updates", &self.visibility_updates),
            SweptTable::DurableActivations => ("durable_activations", &self.durable_activations),
        };
        Metrics::processed_rows_swept(label, rows);
        counter.fetch_add(rows, Ordering::Relaxed);
    }

    fn totals(&self) -> ProcessedRowSweepTotals {
        ProcessedRowSweepTotals {
            removed: ProcessedRowSweepReport {
                flow_control_releases: self.flow_control_releases.load(Ordering::Relaxed),
                visibility_updates: self.visibility_updates.load(Ordering::Relaxed),
                durable_activations: self.durable_activations.load(Ordering::Relaxed),
            },
            failed_sweeps: self.failed_sweeps.load(Ordering::Relaxed),
        }
    }
}

struct SweepTask {
    cancellation: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

/// Cancellable Host resource that sweeps processed rows periodically.
pub struct PostgresProcessedRowSweepResource {
    sweeper: PostgresProcessedRowSweeper,
    period: Duration,
    task: Mutex<Option<SweepTask>>,
    counters: Arc<SweepCounters>,
}

impl PostgresProcessedRowSweepResource {
    /// Returns the rows removed per table and the failed sweeps since the resource was created.
    pub fn totals(&self) -> ProcessedRowSweepTotals {
        self.counters.totals()
    }
}

#[async_trait]
impl ResourceLifecycle for PostgresProcessedRowSweepResource {
    fn start(&self) -> Result<(), CoreError> {
        let runtime = RuntimeHandle::try_current().map_err(|_| CoreError::Store {
            reason: "processed-row sweep runtime is unavailable".into(),
        })?;
        let mut task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "processed-row sweep state is unavailable".into(),
        })?;
        if task.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "processed-row sweep is already started".into(),
            });
        }
        let (cancellation, receiver) = watch::channel(false);
        let sweeper = self.sweeper.clone();
        let period = self.period;
        let counters = Arc::clone(&self.counters);
        let handle = runtime.spawn(async move { sweeper.run(period, counters, receiver).await });
        *task = Some(SweepTask {
            cancellation,
            handle,
        });
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-processed-row-sweep"
    }

    fn quiesce(&self) {
        if let Ok(task) = self.task.lock()
            && let Some(task) = task.as_ref()
        {
            task.cancellation.send_replace(true);
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        let task = self.task.lock().map_err(|_| CoreError::Store {
            reason: "processed-row sweep state is unavailable".into(),
        })?;
        if task.as_ref().is_some_and(|task| !task.handle.is_finished()) {
            Ok(())
        } else {
            Err(CoreError::Store {
                reason: "processed-row sweep is unavailable".into(),
            })
        }
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let task = self
            .task
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "processed-row sweep state is unavailable".into(),
            })?
            .take();
        let Some(task) = task else {
            return Ok(());
        };
        task.cancellation.send_replace(true);
        join_sweep(task.handle, deadline).await
    }
}

/// Waits for the cancelled sweep task and aborts it when the deadline expires.
async fn join_sweep(mut handle: JoinHandle<()>, deadline: Duration) -> Result<(), CoreError> {
    let reason = match timeout(deadline, &mut handle).await {
        Ok(Ok(())) => return Ok(()),
        // The join error carries the panic message, so it is not forwarded.
        Ok(Err(_)) => "processed-row sweep task failed",
        Err(_) => {
            handle.abort();
            let _ = handle.await;
            "processed-row sweep shutdown timed out"
        }
    };
    Err(CoreError::Store {
        reason: reason.into(),
    })
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;

    use flektor_contracts::domain::error::CoreError;
    use tokio::spawn;

    use super::join_sweep;

    const DEADLINE: Duration = Duration::from_millis(50);

    fn store_reason(result: Result<(), CoreError>) -> String {
        match result {
            Err(CoreError::Store { reason }) => reason,
            other => panic!("expected a store error, got {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn completed_sweep_task_joins_cleanly() {
        assert!(join_sweep(spawn(async {}), DEADLINE).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn failed_sweep_task_is_reported_without_its_panic_message() {
        let handle = spawn(async { panic!("secret-value") });

        let reason = store_reason(join_sweep(handle, DEADLINE).await);

        assert_eq!(reason, "processed-row sweep task failed");
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_sweep_task_is_aborted_and_joined() {
        let owned = Arc::new(());
        let held = Arc::clone(&owned);
        let handle = spawn(async move {
            let _held = held;
            pending::<()>().await;
        });

        let reason = store_reason(join_sweep(handle, DEADLINE).await);

        assert_eq!(reason, "processed-row sweep shutdown timed out");
        assert_eq!(Arc::strong_count(&owned), 1);
    }
}
