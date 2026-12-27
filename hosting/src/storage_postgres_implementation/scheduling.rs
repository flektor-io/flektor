use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{sleep as TimeSleep, timeout as TimeTimeout};
use tokio_util::sync::CancellationToken;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{
    DefinitionHash, InvocationId, NodeContext, ProductScope, TransitionId,
};
use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError as ErrorEnvelope};
use flektor_contracts::domain::node::WakeReason;
use flektor_contracts::domain::state::{
    Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload,
};
use flektor_contracts::domain::utils::Component;
use flektor_contracts::ports::{ResourceLifecycle, ScheduleRequest, SchedulerAdapter, TimerPort};
use serde_json::Value;
use sqlx::{Row, postgres::PgRow, query, types::Json};

use crate::storage_postgres_implementation::query_keys::BindKeys;
use crate::storage_postgres_implementation::{PostgresJobOutbox, PostgresStorage};

pub const MAX_DUE_SCHEDULE_BATCH: usize = 4096;
const SCHEDULE_DISPATCH_BATCH: usize = 256;
const SCHEDULE_POLL_INTERVAL: Duration = Duration::from_secs(1);
const SCHEDULE_CONTENTION_PAUSE: Duration = Duration::from_millis(50);

/// A schedule occurrence claimed by one PostgreSQL-backed dispatcher.
#[derive(Clone, Debug)]
pub struct PostgresScheduleLease {
    pub schedule_id: String,
    pub request: ScheduleRequest,
    pub fencing_token: u64,
    pub lease_expires_at: DateTime<Utc>,
}

/// Persists idempotent one-shot workflow schedules in PostgreSQL.
#[derive(Clone)]
pub struct PostgresScheduler {
    storage: PostgresStorage,
    /// Tells the dispatcher of this process that the next deadline may have changed.
    changed: Arc<Notify>,
}

impl PostgresScheduler {
    /// Creates a scheduler that shares the execution authority's PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self {
            storage,
            changed: Arc::new(Notify::new()),
        }
    }

    /// Returns when the next stored wake is due, or `None` when no wake is stored.
    async fn next_due(&self) -> Result<Option<DateTime<Utc>>, CoreError> {
        sqlx::query_scalar(
            "SELECT min(next_fire_at) FROM flektor_durable_schedules
             WHERE status = 'pending' OR (status = 'leased' AND lease_expires_at <= $1)",
        )
        .bind(Utc::now())
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)
    }

    /// Moves up to `limit` due wakes to the job outbox and returns how many it read.
    ///
    /// One transaction marks each wake as fired and stores its job, so a crash neither loses a wake
    /// nor delivers it twice. Other dispatchers skip the rows that this one holds.
    ///
    /// A step stores its wake before it commits its suspension, and holds its claim until then. The
    /// engine drops a wake for a step that is not suspended yet, so a due wake stays stored while
    /// that claim is live.
    pub async fn dispatch_due(&self, limit: usize) -> Result<usize, CoreError> {
        if limit == 0 || limit > MAX_DUE_SCHEDULE_BATCH {
            return Err(CoreError::InvalidCommand {
                reason: "schedule dispatch bounds are invalid".into(),
            });
        }
        let now = Utc::now();
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT schedules.schedule_id, schedules.request_json,
                    executions.organization_id, executions.project_id, executions.environment,
                    facts.generation, facts.metadata ->> 'namespace' AS job_namespace,
                    facts.metadata ->> 'environment' AS job_environment
             FROM flektor_durable_schedules AS schedules
             JOIN flektor_executions AS executions
               ON executions.execution_id = schedules.execution_id
              AND executions.run_id = schedules.run_id
             CROSS JOIN LATERAL jsonb_to_record(executions.view_json)
                 AS facts(generation BIGINT, metadata JSONB)
             WHERE schedules.next_fire_at <= $1
               AND (schedules.status = 'pending'
                 OR (schedules.status = 'leased' AND schedules.lease_expires_at <= $1))
               AND NOT EXISTS (
                 SELECT 1 FROM flektor_node_claims AS claims
                 WHERE claims.execution_id = schedules.execution_id
                   AND claims.run_id = schedules.run_id
                   AND claims.invocation_id = schedules.invocation_id
                   AND claims.expires_at > $1)
             ORDER BY schedules.next_fire_at, schedules.schedule_id
             LIMIT $2
             FOR UPDATE OF schedules SKIP LOCKED",
        )
        .bind(now)
        .bind(i64::try_from(limit).map_err(|_| CoreError::InvalidCommand {
            reason: "schedule dispatch bounds are invalid".into(),
        })?)
        .fetch_all(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut fired = Vec::with_capacity(rows.len());
        let mut rejected = Vec::new();
        for row in &rows {
            let schedule_id: String = row
                .try_get("schedule_id")
                .map_err(PostgresStorage::core_sqlx)?;
            match DueWake::from_row(row, &schedule_id, now) {
                Ok(wake) => {
                    PostgresJobOutbox::enqueue_on(
                        &mut transaction,
                        &wake.scope,
                        &wake.job,
                        Duration::ZERO,
                        now,
                    )
                    .await?;
                    fired.push(schedule_id);
                }
                Err(error) => {
                    let envelope = ErrorEnvelope::from_core(&error, ErrorPhase::Dispatch);
                    let code = envelope.code_str();
                    tracing::error!(
                        code,
                        "stored wake is invalid and cannot resume its execution"
                    );
                    rejected.push(schedule_id);
                }
            }
        }
        for (status, schedule_ids) in [("fired", &fired), ("cancelled", &rejected)] {
            if schedule_ids.is_empty() {
                continue;
            }
            sqlx::query(
                "UPDATE flektor_durable_schedules
                 SET status = $1, claim_owner = NULL, lease_expires_at = NULL,
                     fired_at = CASE WHEN $1 = 'fired' THEN clock_timestamp() END,
                     cancelled_at = CASE WHEN $1 = 'cancelled' THEN clock_timestamp() END
                 WHERE schedule_id = ANY($2)",
            )
            .bind(status)
            .bind(schedule_ids)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(rows.len())
    }

    fn schedule_id(request: &ScheduleRequest) -> Result<String, CoreError> {
        let fingerprint = Component::fingerprint(&(
            &request.execution,
            &request.invocation_id,
            &request.node_id,
            &request.wake_at,
            &request.payload,
        ))?;
        Ok(format!("schedule-{fingerprint}"))
    }

    fn validate_request(request: &ScheduleRequest) -> Result<(), CoreError> {
        request.execution.validate()?;
        Component::validate(&request.invocation_id, "schedule invocation id")?;
        Component::validate(&request.node_id, "schedule node id")
    }

    /// Claims due occurrences without allowing two live dispatchers to own one schedule.
    pub async fn claim_due(
        &self,
        context: &NodeContext,
        holder: &str,
        lease_for: Duration,
        limit: usize,
    ) -> Result<Vec<PostgresScheduleLease>, CoreError> {
        Component::validate(holder, "schedule lease holder")?;
        if lease_for.is_zero() || limit == 0 || limit > MAX_DUE_SCHEDULE_BATCH {
            return Err(CoreError::InvalidCommand {
                reason: "schedule lease bounds are invalid".into(),
            });
        }
        let lease_for =
            ChronoDuration::from_std(lease_for).map_err(|_| CoreError::InvalidCommand {
                reason: "schedule lease is invalid".into(),
            })?;
        let lease_expires_at = context.now().checked_add_signed(lease_for).ok_or_else(|| {
            CoreError::InvalidCommand {
                reason: "schedule lease is invalid".into(),
            }
        })?;
        let limit = i64::try_from(limit).map_err(|_| CoreError::InvalidCommand {
            reason: "schedule lease bounds are invalid".into(),
        })?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "WITH due AS (
                SELECT schedule_id
                FROM flektor_durable_schedules
                WHERE next_fire_at <= $1
                  AND (status = 'pending'
                    OR (status = 'leased' AND lease_expires_at <= $1))
                ORDER BY next_fire_at, schedule_id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_durable_schedules AS schedules
             SET status = 'leased',
                 claim_owner = $3,
                 claim_token = schedules.claim_token + 1,
                 lease_expires_at = $4
             FROM due
             WHERE schedules.schedule_id = due.schedule_id
             RETURNING schedules.schedule_id, schedules.request_json,
                       schedules.claim_token, schedules.lease_expires_at",
        )
        .bind(context.now())
        .bind(limit)
        .bind(holder)
        .bind(lease_expires_at)
        .fetch_all(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let leases = rows
            .into_iter()
            .map(|row| {
                let request = PostgresStorage::decode(
                    row.try_get::<Json<Value>, _>("request_json")
                        .map_err(PostgresStorage::core_sqlx)?
                        .0,
                )?;
                let fencing_token = row
                    .try_get::<i64, _>("claim_token")
                    .map_err(PostgresStorage::core_sqlx)?
                    .try_into()
                    .map_err(|_| CoreError::InvalidFencing)?;
                Ok(PostgresScheduleLease {
                    schedule_id: row
                        .try_get("schedule_id")
                        .map_err(PostgresStorage::core_sqlx)?,
                    request,
                    fencing_token,
                    lease_expires_at: row
                        .try_get("lease_expires_at")
                        .map_err(PostgresStorage::core_sqlx)?,
                })
            })
            .collect::<Result<Vec<_>, CoreError>>()?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(leases)
    }

    /// Marks a claimed occurrence fired after its wake has been durably handed off.
    pub async fn complete(
        &self,
        schedule_id: &str,
        holder: &str,
        fencing_token: u64,
    ) -> Result<(), CoreError> {
        Component::validate(schedule_id, "schedule id")?;
        Component::validate(holder, "schedule lease holder")?;
        let fencing_token = i64::try_from(fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let updated = sqlx::query(
            "UPDATE flektor_durable_schedules
             SET status = 'fired', fired_at = clock_timestamp(),
                 claim_owner = NULL, lease_expires_at = NULL
             WHERE schedule_id = $1 AND status = 'leased'
               AND claim_owner = $2 AND claim_token = $3",
        )
        .bind(schedule_id)
        .bind(holder)
        .bind(fencing_token)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    /// Releases a claimed occurrence so another dispatcher can retry the handoff.
    pub async fn release(
        &self,
        schedule_id: &str,
        holder: &str,
        fencing_token: u64,
    ) -> Result<(), CoreError> {
        Component::validate(schedule_id, "schedule id")?;
        Component::validate(holder, "schedule lease holder")?;
        let fencing_token = i64::try_from(fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let updated = sqlx::query(
            "UPDATE flektor_durable_schedules
             SET status = 'pending', claim_owner = NULL, lease_expires_at = NULL
             WHERE schedule_id = $1 AND status = 'leased'
               AND claim_owner = $2 AND claim_token = $3",
        )
        .bind(schedule_id)
        .bind(holder)
        .bind(fencing_token)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }
}

#[async_trait]
impl SchedulerAdapter for PostgresScheduler {
    async fn schedule(
        &self,
        context: &NodeContext,
        _resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        Self::validate_request(&request)?;
        let schedule_id = Self::schedule_id(&request)?;
        let request_json = PostgresStorage::encode(&request)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_durable_schedules
                (schedule_id, execution_id, run_id, invocation_id, node_id,
                 request_json, next_fire_at, status, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8)
             ON CONFLICT (schedule_id) DO NOTHING",
        )
        .bind(&schedule_id)
        .bind_execution(&request.execution)
        .bind(&request.invocation_id)
        .bind(&request.node_id)
        .bind(Json(request_json.clone()))
        .bind(request.wake_at)
        .bind(context.now())
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let existing = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT request_json FROM flektor_durable_schedules WHERE schedule_id = $1",
        )
        .bind(&schedule_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if existing.0 != request_json {
            return Err(CoreError::ExecutionConflict);
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        self.changed.notify_one();
        Ok(schedule_id)
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        schedule_id: &str,
    ) -> Result<(), CoreError> {
        Component::validate(schedule_id, "schedule id")?;
        sqlx::query(
            "UPDATE flektor_durable_schedules
             SET status = 'cancelled', cancelled_at = COALESCE(cancelled_at, clock_timestamp()),
                 claim_owner = NULL, lease_expires_at = NULL
             WHERE schedule_id = $1 AND status IN ('pending', 'leased')",
        )
        .bind(schedule_id)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}

/// The job that resumes one execution, with the scope of that execution.
struct DueWake {
    scope: ProductScope,
    job: Job,
}

impl DueWake {
    fn from_row(row: &PgRow, schedule_id: &str, now: DateTime<Utc>) -> Result<Self, CoreError> {
        let text = |column: &str| {
            row.try_get::<Option<String>, _>(column)
                .map(Option::unwrap_or_default)
                .map_err(PostgresStorage::core_sqlx)
        };
        let request: ScheduleRequest = PostgresStorage::decode(
            row.try_get::<Json<Value>, _>("request_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0,
        )?;
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: request.execution,
            invocation_id: InvocationId::new(request.invocation_id)?,
            namespace: text("job_namespace")?,
            environment: text("job_environment")?,
            enqueued_at: Some(now),
            generation: row
                .try_get::<Option<i64>, _>("generation")
                .map_err(PostgresStorage::core_sqlx)?
                .unwrap_or_default(),
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(schedule_id)?,
            node: JobNodeRef::try_from(request.node)?,
            kind: JobKind::Wake {
                reason: WakeReason::Timer,
                payload: WakePayload::from_event(request.payload),
            },
        };
        job.validate()?;
        let scope = ProductScope {
            organization_id: text("organization_id")?,
            project_id: text("project_id")?,
            environment: text("environment")?,
        };
        scope.validate()?;
        Ok(Self { scope, job })
    }
}

/// Resumes executions whose stored delay, retry, or timeout is due.
///
/// Every durable Host needs one next to its [`PostgresScheduler`], which only stores the wakes. Any
/// Host can resume the executions of another one, so a wake survives the process that stored it.
pub struct PostgresScheduleDispatcher {
    scheduler: PostgresScheduler,
    cancellation: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl PostgresScheduleDispatcher {
    /// Creates a dispatcher for the wakes that `scheduler` stores. Use a clone of the scheduler that
    /// the Host installs, so that a new wake ends the current pause.
    #[must_use]
    pub fn new(scheduler: PostgresScheduler) -> Self {
        Self {
            scheduler,
            cancellation: CancellationToken::new(),
            task: Mutex::new(None),
        }
    }

    async fn run(scheduler: PostgresScheduler, cancellation: CancellationToken) {
        loop {
            let pause = match Self::dispatch(&scheduler).await {
                Ok(pause) => pause,
                Err(error) => {
                    let envelope = ErrorEnvelope::from_core(&error, ErrorPhase::Dispatch);
                    let code = envelope.code_str();
                    tracing::warn!(code, "due wakes could not be dispatched; retrying");
                    SCHEDULE_POLL_INTERVAL
                }
            };
            tokio::select! {
                () = cancellation.cancelled() => return,
                () = scheduler.changed.notified() => {}
                () = TimeSleep(pause) => {}
            }
        }
    }

    /// Dispatches the due wakes and returns how long to pause. The pause is bounded because another
    /// process can store an earlier wake.
    async fn dispatch(scheduler: &PostgresScheduler) -> Result<Duration, CoreError> {
        let Some(due) = scheduler.next_due().await? else {
            return Ok(SCHEDULE_POLL_INTERVAL);
        };
        if let Ok(pause) = (due - Utc::now()).to_std()
            && !pause.is_zero()
        {
            return Ok(pause.min(SCHEDULE_POLL_INTERVAL));
        }
        let read = scheduler.dispatch_due(SCHEDULE_DISPATCH_BATCH).await?;
        // Nothing to read means that another dispatcher or a step that still runs holds the wakes.
        Ok(if read == 0 {
            SCHEDULE_CONTENTION_PAUSE
        } else {
            Duration::ZERO
        })
    }

    fn lock(&self) -> MutexGuard<'_, Option<JoinHandle<()>>> {
        self.task.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for PostgresScheduleDispatcher {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

#[async_trait]
impl ResourceLifecycle for PostgresScheduleDispatcher {
    fn start(&self) -> Result<(), CoreError> {
        self.lock().get_or_insert_with(|| {
            tokio::spawn(Self::run(self.scheduler.clone(), self.cancellation.clone()))
        });
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-schedule-dispatcher"
    }

    fn quiesce(&self) {
        self.cancellation.cancel();
    }

    async fn health(&self) -> Result<(), CoreError> {
        if self.lock().as_ref().is_some_and(JoinHandle::is_finished)
            && !self.cancellation.is_cancelled()
        {
            return Err(CoreError::Message {
                message: "PostgreSQL schedule dispatcher stopped unexpectedly".into(),
            });
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        self.cancellation.cancel();
        let task = self.lock().take();
        if let Some(mut task) = task
            && TimeTimeout(deadline, &mut task).await.is_err()
        {
            task.abort();
            return Err(CoreError::Message {
                message: "PostgreSQL schedule dispatcher did not stop before its deadline".into(),
            });
        }
        Ok(())
    }
}

/// Stores a timer deadline before waiting, allowing a replayed invocation to reuse it.
#[derive(Clone)]
pub struct PostgresTimer {
    storage: PostgresStorage,
}

impl PostgresTimer {
    /// Creates a timer that shares the execution authority's PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn timer_id(
        context: &NodeContext,
        resource: Option<&str>,
        duration_ms: u64,
    ) -> Result<String, CoreError> {
        let fingerprint = Component::fingerprint(&(
            &context.execution.execution,
            &context.execution.invocation_id,
            resource,
            duration_ms,
        ))?;
        Ok(format!("timer-{fingerprint}"))
    }

    fn deadline(now: DateTime<Utc>, duration: Duration) -> Result<DateTime<Utc>, CoreError> {
        let duration =
            ChronoDuration::from_std(duration).map_err(|_| CoreError::InvalidCommand {
                reason: "timer duration is invalid".into(),
            })?;
        now.checked_add_signed(duration)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "timer duration is invalid".into(),
            })
    }
}

#[async_trait]
impl TimerPort for PostgresTimer {
    async fn wait(
        &self,
        context: &NodeContext,
        resource: Option<&str>,
        duration: Duration,
    ) -> Result<(), CoreError> {
        context.execution.execution.validate()?;
        if let Some(resource) = resource {
            Component::validate(resource, "timer resource")?;
        }
        let duration_ms =
            u64::try_from(duration.as_millis()).map_err(|_| CoreError::InvalidCommand {
                reason: "timer duration is invalid".into(),
            })?;
        let timer_id = Self::timer_id(context, resource, duration_ms)?;
        let due_at = Self::deadline(context.now(), duration)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_durable_timers
                (timer_id, execution_id, run_id, invocation_id, resource_key,
                 duration_ms, due_at, status, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, 'pending', $8)
             ON CONFLICT (timer_id) DO NOTHING",
        )
        .bind(&timer_id)
        .bind_execution(&context.execution.execution)
        .bind(&context.execution.invocation_id)
        .bind(resource.unwrap_or_default())
        .bind(
            i64::try_from(duration_ms).map_err(|_| CoreError::InvalidCommand {
                reason: "timer duration is invalid".into(),
            })?,
        )
        .bind(due_at)
        .bind(context.now())
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let row =
            sqlx::query("SELECT due_at, status FROM flektor_durable_timers WHERE timer_id = $1")
                .bind(&timer_id)
                .fetch_one(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
        let due_at: DateTime<Utc> = row.try_get("due_at").map_err(PostgresStorage::core_sqlx)?;
        let status: String = row.try_get("status").map_err(PostgresStorage::core_sqlx)?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        if status == "fired" {
            return Ok(());
        }
        let remaining = (due_at - context.now()).to_std().unwrap_or_default();
        tokio::select! {
            () = context.cancellation.cancelled() => {
                Err(CoreError::Message { message: "context canceled".into() })
            },
            () = TimeSleep(remaining) => {
                query(
                    "UPDATE flektor_durable_timers
                     SET status = 'fired', fired_at = clock_timestamp()
                     WHERE timer_id = $1 AND status = 'pending'",
                )
                .bind(&timer_id)
                .execute(self.storage.pool())
                .await
                .map_err(PostgresStorage::core_sqlx)?;
                Ok(())
            }
        }
    }
}
