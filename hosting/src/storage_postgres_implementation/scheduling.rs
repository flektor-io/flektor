use std::time::Duration;
use tokio::time::sleep as TimeSleep;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Component;
use flektor_contracts::ports::{ScheduleRequest, SchedulerAdapter, TimerPort};
use serde_json::Value;
use sqlx::{Row, query, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;

pub const MAX_DUE_SCHEDULE_BATCH: usize = 4096;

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
}

impl PostgresScheduler {
    /// Creates a scheduler that shares the execution authority's PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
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
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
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
        .bind(context.execution.execution.execution_id.as_str())
        .bind(context.execution.execution.run_id.as_str())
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
