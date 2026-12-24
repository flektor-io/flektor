//! PostgreSQL outbox rows used by durable internal job queues.

use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::{ExecutionRef, NodeContext, ProductScope},
    error::{CoreError, StorageFailureKind},
    state::Job,
};
use flektor_contracts::{
    ports::{
        DurableOutboxKind, DurableOutboxObservation, Effects, MAX_JOB_DELIVERY_ATTEMPTS,
        MAX_JOB_DELIVERY_BATCH,
    },
    telemetry::metrics::Metrics,
};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, types::Json};
use uuid::Uuid;

use crate::storage_postgres_implementation::query_keys::BindKeys;
use crate::storage_postgres_implementation::{PostgresModule, PostgresStorage};

pub const MAX_POSTGRES_JOB_OUTBOX_BATCH: usize = MAX_JOB_DELIVERY_BATCH;
pub const MAX_POSTGRES_JOB_OUTBOX_LEASE: Duration = Duration::from_secs(60);
/// The outboxes that need operator recovery: their name, their module, and their open rows.
const DURABLE_OUTBOXES: [(&str, PostgresModule, &str); 5] = [
    (
        "job",
        PostgresModule::Core,
        "flektor_internal_job_outbox WHERE acknowledged_at IS NULL",
    ),
    (
        "entity_command",
        PostgresModule::Entities,
        "flektor_entity_command_outbox",
    ),
    (
        "blob_upload",
        PostgresModule::Artifacts,
        "flektor_blob_upload_outbox",
    ),
    (
        "promise_wake",
        PostgresModule::Promises,
        "flektor_promise_wake_outbox WHERE delivered_at IS NULL",
    ),
    (
        "flow_control_release",
        PostgresModule::Core,
        "flektor_flow_control_releases WHERE acknowledged_at IS NULL",
    ),
];
const MAX_TRANSITION_JOB_ROWS: usize = 128;
const MAX_TRANSITION_JOB_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct PostgresJobOutbox {
    storage: PostgresStorage,
}

#[derive(Clone, Debug)]
pub struct LeasedPostgresJob {
    pub job_id: String,
    pub job: Job,
    pub scope: ProductScope,
    pub lease_owner: String,
    pub lease_token: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PostgresJobOutboxStats {
    pub pending: u64,
    pub quarantined: u64,
    pub bytes: u64,
    pub unpublished: u64,
    pub unpublished_bytes: u64,
    pub oldest_age_seconds: Option<u64>,
    pub unpublished_oldest_age_seconds: Option<u64>,
}

/// Jobs of one transition that a single statement stores.
#[derive(Default)]
struct TransitionJobBatch {
    job_ids: Vec<String>,
    item_indexes: Vec<i32>,
    payloads: Vec<String>,
    payload_bytes: usize,
}

impl TransitionJobBatch {
    fn is_full_for(&self, payload: &str) -> bool {
        !self.payloads.is_empty()
            && (self.payloads.len() == MAX_TRANSITION_JOB_ROWS
                || self.payload_bytes.saturating_add(payload.len()) > MAX_TRANSITION_JOB_BYTES)
    }

    fn push(&mut self, job_id: String, item_index: i32, payload: String) {
        self.payload_bytes = self.payload_bytes.saturating_add(payload.len());
        self.job_ids.push(job_id);
        self.item_indexes.push(item_index);
        self.payloads.push(payload);
    }

    fn clear(&mut self) {
        self.job_ids.clear();
        self.item_indexes.clear();
        self.payloads.clear();
        self.payload_bytes = 0;
    }

    /// Stores the jobs with the scope of `execution`, whose row the transition already holds.
    async fn insert_on(
        &self,
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        transition_id: &str,
        created_at: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        if self.payloads.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO flektor_internal_job_outbox
             (job_id, execution_id, run_id, organization_id, project_id, environment,
              transition_id, item_index, job_json, available_at, created_at)
             SELECT items.job_id, executions.execution_id, executions.run_id,
                    executions.organization_id, executions.project_id, executions.environment,
                    $3, items.item_index, items.job_json::jsonb,
                    LEAST($4, clock_timestamp()), $4
             FROM flektor_executions AS executions
             CROSS JOIN unnest($5::text[], $6::integer[], $7::text[])
                 AS items(job_id, item_index, job_json)
             WHERE executions.execution_id = $1 AND executions.run_id = $2
             ON CONFLICT (job_id) DO NOTHING",
        )
        .bind_execution(execution)
        .bind(transition_id)
        .bind(created_at)
        .bind(&self.job_ids)
        .bind(&self.item_indexes)
        .bind(&self.payloads)
        .execute(connection)
        .await
        .map(|_| ())
        .map_err(|_| PostgresJobOutbox::database_error())
    }
}

/// One job outside a transition batch. A job without a delay is available at once: the client clock
/// can be ahead of the server clock that decides which jobs are due.
struct JobOutboxInsert<'a> {
    job_id: &'a str,
    scope: &'a ProductScope,
    execution: &'a ExecutionRef,
    transition_id: &'a str,
    item_index: i32,
    job: &'a Job,
    available_at: DateTime<Utc>,
    created_at: DateTime<Utc>,
}

impl PostgresJobOutbox {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    pub async fn enqueue(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<String, CoreError> {
        let now = context.now();
        let mut transaction = self
            .storage
            .pool
            .begin()
            .await
            .map_err(|_| Self::database_error())?;
        let job_id =
            Self::enqueue_on(&mut transaction, &context.execution.scope, &job, delay, now).await?;
        transaction
            .commit()
            .await
            .map_err(|_| Self::database_error())?;
        Ok(job_id)
    }

    pub(crate) async fn enqueue_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
        job: &Job,
        delay: Duration,
        now: DateTime<Utc>,
    ) -> Result<String, CoreError> {
        job.validate()?;
        scope.validate()?;
        let available_at = Self::available_at(now, delay)?;
        let job_id = Self::direct_job_id(scope, job, None)?;
        Self::insert_on(
            connection,
            JobOutboxInsert {
                job_id: &job_id,
                scope,
                execution: &job.execution,
                transition_id: &job.transition_id,
                item_index: 0,
                job,
                available_at,
                created_at: now,
            },
        )
        .await?;
        Ok(job_id)
    }

    pub async fn enqueue_retry(
        &self,
        context: &NodeContext,
        source_job_id: &str,
        job: Job,
        delay: Duration,
    ) -> Result<String, CoreError> {
        job.validate()?;
        context.execution.scope.validate()?;
        if source_job_id.is_empty() || source_job_id.len() > 128 {
            return Err(CoreError::InvalidCommand {
                reason: "job retry identity is invalid".into(),
            });
        }
        let now = context.now();
        let available_at = Self::available_at(now, delay)?;
        let job_id = Self::direct_job_id(&context.execution.scope, &job, Some(source_job_id))?;
        let mut transaction = self
            .storage
            .pool
            .begin()
            .await
            .map_err(|_| Self::database_error())?;
        Self::insert_on(
            &mut transaction,
            JobOutboxInsert {
                job_id: &job_id,
                scope: &context.execution.scope,
                execution: &job.execution,
                transition_id: &job.transition_id,
                item_index: 0,
                job: &job,
                available_at,
                created_at: now,
            },
        )
        .await?;
        let acknowledged = sqlx::query(
            "UPDATE flektor_internal_job_outbox
             SET acknowledged_at = COALESCE(acknowledged_at, clock_timestamp())
             WHERE job_id = $1",
        )
        .bind(source_job_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| Self::database_error())?
        .rows_affected();
        if acknowledged != 1 {
            return Err(CoreError::Queue {
                reason: "job retry source is unavailable".into(),
            });
        }
        transaction
            .commit()
            .await
            .map_err(|_| Self::database_error())?;
        Ok(job_id)
    }

    pub async fn enqueue_retry_leased(
        &self,
        context: &NodeContext,
        source_job_id: &str,
        lease_token: &str,
        error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        context.execution.scope.validate()?;
        if source_job_id.is_empty()
            || source_job_id.len() > 128
            || lease_token.is_empty()
            || lease_token.len() > 128
        {
            return Err(CoreError::InvalidCommand {
                reason: "job retry identity is invalid".into(),
            });
        }
        let now = context.now();
        let available_at = Self::available_at(now, delay)?;
        let permanent_failure = matches!(
            error,
            CoreError::StorageFailure(StorageFailureKind::Permanent)
        );
        let mut transaction = self
            .storage
            .pool
            .begin()
            .await
            .map_err(|_| Self::database_error())?;
        let row = sqlx::query(
            "UPDATE flektor_internal_job_outbox
             SET available_at = CASE
                     WHEN $4 OR attempts >= $3 THEN available_at
                     WHEN $6 THEN LEAST($5, clock_timestamp()) ELSE $5 END,
                 quarantined_at = CASE
                     WHEN $4 OR attempts >= $3 THEN clock_timestamp() ELSE NULL END,
                 quarantine_reason = CASE
                     WHEN $4 THEN 'permanent_storage_failure'
                     WHEN attempts >= $3 THEN 'attempt_limit'
                     ELSE NULL END,
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
             WHERE job_id = $1 AND lease_token = $2 AND acknowledged_at IS NULL
               AND quarantined_at IS NULL
             RETURNING quarantine_reason",
        )
        .bind(source_job_id)
        .bind(lease_token)
        .bind(i32::try_from(MAX_JOB_DELIVERY_ATTEMPTS).unwrap_or(i32::MAX))
        .bind(permanent_failure)
        .bind(available_at)
        .bind(delay.is_zero())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| Self::database_error())?;
        let Some(row) = row else {
            return Err(CoreError::InvalidFencing);
        };
        let quarantine_reason = row
            .try_get::<Option<String>, _>("quarantine_reason")
            .map_err(|_| Self::database_error())?;
        transaction
            .commit()
            .await
            .map_err(|_| Self::database_error())?;
        if let Some(reason) = quarantine_reason {
            Metrics::job_delivery_quarantined(&reason);
        }
        Ok(())
    }

    pub async fn acknowledge_leased(
        &self,
        job_id: &str,
        lease_token: &str,
    ) -> Result<(), CoreError> {
        let removed = sqlx::query(
            "DELETE FROM flektor_internal_job_outbox
             WHERE job_id = $1 AND lease_token = $2 AND acknowledged_at IS NULL",
        )
        .bind(job_id)
        .bind(lease_token)
        .execute(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?
        .rows_affected();
        if removed != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    pub async fn lease_pending(
        &self,
        owner: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<LeasedPostgresJob>, CoreError> {
        if owner.is_empty()
            || owner.len() > 128
            || lease.is_zero()
            || lease > MAX_POSTGRES_JOB_OUTBOX_LEASE
            || limit > MAX_POSTGRES_JOB_OUTBOX_BATCH
        {
            return Err(CoreError::InvalidCommand {
                reason: "job outbox lease request is invalid".into(),
            });
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scan_limit = limit.saturating_add(64).min(MAX_JOB_DELIVERY_BATCH);
        let scan_limit = i64::try_from(scan_limit).map_err(|_| CoreError::InvalidCommand {
            reason: "job outbox lease request is invalid".into(),
        })?;
        let mut transaction = self
            .storage
            .pool
            .begin()
            .await
            .map_err(|_| Self::database_error())?;
        let rows = sqlx::query(
            "SELECT job_id, job_json, organization_id, project_id, environment, attempts
             FROM flektor_internal_job_outbox
             WHERE published_at IS NULL AND acknowledged_at IS NULL
               AND quarantined_at IS NULL
               AND available_at <= clock_timestamp()
               AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
             ORDER BY available_at, created_at, job_id
             LIMIT $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(scan_limit)
        .fetch_all(&mut *transaction)
        .await
        .map_err(|_| Self::database_error())?;
        let mut jobs = Vec::with_capacity(limit.min(rows.len()));
        let mut lease_updates = Vec::with_capacity(limit.min(rows.len()));
        let mut invalid_payload_count = 0_usize;
        let mut attempt_limit_count = 0_usize;
        for row in rows {
            let job_id: String = row.try_get("job_id").map_err(|_| Self::database_error())?;
            let organization_id: String = row
                .try_get("organization_id")
                .map_err(|_| Self::database_error())?;
            let project_id: String = row
                .try_get("project_id")
                .map_err(|_| Self::database_error())?;
            let environment: String = row
                .try_get("environment")
                .map_err(|_| Self::database_error())?;
            let job = match PostgresStorage::decode_column::<Job>(&row, "job_json") {
                Ok(job) if job.validate().is_ok() => job,
                Ok(_) | Err(CoreError::StorageFailure(StorageFailureKind::Permanent)) => {
                    let quarantined = sqlx::query(
                        "UPDATE flektor_internal_job_outbox
                         SET quarantined_at = clock_timestamp(),
                             quarantine_reason = 'invalid_payload'
                         WHERE job_id = $1 AND quarantined_at IS NULL
                           AND acknowledged_at IS NULL",
                    )
                    .bind(&job_id)
                    .execute(&mut *transaction)
                    .await
                    .map_err(|_| Self::database_error())?
                    .rows_affected();
                    if quarantined == 1 {
                        invalid_payload_count += 1;
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            let attempts: i32 = row
                .try_get("attempts")
                .map_err(|_| Self::database_error())?;
            if u32::try_from(attempts).unwrap_or(u32::MAX) >= MAX_JOB_DELIVERY_ATTEMPTS {
                let quarantined = sqlx::query(
                    "UPDATE flektor_internal_job_outbox
                     SET quarantined_at = clock_timestamp(),
                         quarantine_reason = 'attempt_limit'
                     WHERE job_id = $1 AND quarantined_at IS NULL
                       AND acknowledged_at IS NULL",
                )
                .bind(&job_id)
                .execute(&mut *transaction)
                .await
                .map_err(|_| Self::database_error())?
                .rows_affected();
                if quarantined == 1 {
                    attempt_limit_count += 1;
                }
                continue;
            }
            let lease_token = Uuid::new_v4().to_string();
            lease_updates.push((job_id.clone(), lease_token.clone()));
            jobs.push(LeasedPostgresJob {
                job_id,
                job,
                scope: ProductScope {
                    organization_id,
                    project_id,
                    environment,
                },
                lease_owner: owner.to_owned(),
                lease_token,
            });
            if jobs.len() == limit {
                break;
            }
        }
        if !lease_updates.is_empty() {
            let (job_ids, lease_tokens): (Vec<_>, Vec<_>) = lease_updates
                .iter()
                .map(|(job_id, lease_token)| (job_id.as_str(), lease_token.as_str()))
                .unzip();
            let lease_seconds = lease.as_secs_f64();
            sqlx::query(
                "UPDATE flektor_internal_job_outbox AS outbox
                 SET attempts = outbox.attempts + 1, lease_owner = $2,
                     lease_token = leased.token,
                     lease_expires_at = clock_timestamp() + make_interval(secs => $3)
                 FROM UNNEST($1::text[], $4::text[]) AS leased(job_id, token)
                 WHERE outbox.job_id = leased.job_id
                   AND outbox.quarantined_at IS NULL
                   AND outbox.attempts < $5",
            )
            .bind(&job_ids)
            .bind(owner)
            .bind(lease_seconds)
            .bind(&lease_tokens)
            .bind(i32::try_from(MAX_JOB_DELIVERY_ATTEMPTS).unwrap_or(i32::MAX))
            .execute(&mut *transaction)
            .await
            .map_err(|_| Self::database_error())?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| Self::database_error())?;
        for _ in 0..invalid_payload_count {
            Metrics::job_delivery_quarantined("invalid_payload");
        }
        for _ in 0..attempt_limit_count {
            Metrics::job_delivery_quarantined("attempt_limit");
        }
        Ok(jobs)
    }

    pub async fn confirm_published(
        &self,
        job_id: &str,
        lease_token: &str,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<(), CoreError> {
        let updated = sqlx::query(
            "UPDATE flektor_internal_job_outbox
             SET published_at = clock_timestamp(), published_topic = $3,
                 published_partition = $4, published_offset = $5,
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
             WHERE job_id = $1 AND lease_token = $2 AND published_at IS NULL",
        )
        .bind(job_id)
        .bind(lease_token)
        .bind(topic)
        .bind(partition)
        .bind(offset)
        .execute(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?
        .rows_affected();
        if updated == 1 {
            return Ok(());
        }
        let existing = sqlx::query(
            "SELECT published_topic, published_partition, published_offset
             FROM flektor_internal_job_outbox WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_optional(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?;
        let Some(existing) = existing else {
            return Err(CoreError::Queue {
                reason: "job outbox lease is stale".into(),
            });
        };
        let published_topic: Option<String> = existing
            .try_get("published_topic")
            .map_err(|_| Self::database_error())?;
        let published_partition: Option<i32> = existing
            .try_get("published_partition")
            .map_err(|_| Self::database_error())?;
        let published_offset: Option<i64> = existing
            .try_get("published_offset")
            .map_err(|_| Self::database_error())?;
        if published_topic.as_deref() == Some(topic)
            && published_partition == Some(partition)
            && published_offset == Some(offset)
        {
            return Ok(());
        }
        Err(CoreError::Queue {
            reason: "job outbox lease is stale".into(),
        })
    }

    pub async fn release_lease(&self, job_id: &str, lease_token: &str) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_internal_job_outbox
             SET lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
             WHERE job_id = $1 AND lease_token = $2 AND published_at IS NULL",
        )
        .bind(job_id)
        .bind(lease_token)
        .execute(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?;
        Ok(())
    }

    /// Records semantic acknowledgement; a missing row is an already-drained duplicate delivery.
    pub async fn acknowledge(&self, job_id: &str) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_internal_job_outbox
             SET acknowledged_at = COALESCE(acknowledged_at, clock_timestamp())
             WHERE job_id = $1",
        )
        .bind(job_id)
        .execute(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?;
        Ok(())
    }

    pub async fn delete_acknowledged(&self, job_id: &str) -> Result<(), CoreError> {
        sqlx::query(
            "DELETE FROM flektor_internal_job_outbox
             WHERE job_id = $1 AND acknowledged_at IS NOT NULL",
        )
        .bind(job_id)
        .execute(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?;
        Ok(())
    }

    pub async fn stats(&self) -> Result<PostgresJobOutboxStats, CoreError> {
        let row = sqlx::query(
            "SELECT COUNT(*) FILTER (WHERE quarantined_at IS NULL)::BIGINT AS pending,
                    COUNT(*) FILTER (WHERE quarantined_at IS NOT NULL)::BIGINT AS quarantined,
                    COALESCE(SUM(octet_length(job_json::TEXT))
                        FILTER (WHERE quarantined_at IS NULL), 0)::BIGINT AS bytes,
                    COUNT(*) FILTER (WHERE published_at IS NULL
                        AND quarantined_at IS NULL)::BIGINT AS unpublished,
                    COALESCE(SUM(octet_length(job_json::TEXT))
                        FILTER (WHERE published_at IS NULL
                            AND quarantined_at IS NULL), 0)::BIGINT AS unpublished_bytes,
                    EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at)
                        FILTER (WHERE quarantined_at IS NULL)))::BIGINT
                        AS oldest_age_seconds,
                    EXTRACT(EPOCH FROM (clock_timestamp() - MIN(created_at)
                        FILTER (WHERE published_at IS NULL
                            AND quarantined_at IS NULL)))::BIGINT
                        AS unpublished_oldest_age_seconds
             FROM flektor_internal_job_outbox
             WHERE acknowledged_at IS NULL",
        )
        .fetch_one(&self.storage.pool)
        .await
        .map_err(|_| Self::database_error())?;
        let pending: i64 = row.try_get("pending").map_err(|_| Self::database_error())?;
        let quarantined: i64 = row
            .try_get("quarantined")
            .map_err(|_| Self::database_error())?;
        let bytes: i64 = row.try_get("bytes").map_err(|_| Self::database_error())?;
        let unpublished: i64 = row
            .try_get("unpublished")
            .map_err(|_| Self::database_error())?;
        let unpublished_bytes: i64 = row
            .try_get("unpublished_bytes")
            .map_err(|_| Self::database_error())?;
        let oldest_age_seconds: Option<i64> = row
            .try_get("oldest_age_seconds")
            .map_err(|_| Self::database_error())?;
        let unpublished_oldest_age_seconds: Option<i64> = row
            .try_get("unpublished_oldest_age_seconds")
            .map_err(|_| Self::database_error())?;
        Ok(PostgresJobOutboxStats {
            pending: u64::try_from(pending).unwrap_or_default(),
            quarantined: u64::try_from(quarantined).unwrap_or_default(),
            bytes: u64::try_from(bytes).unwrap_or_default(),
            unpublished: u64::try_from(unpublished).unwrap_or_default(),
            unpublished_bytes: u64::try_from(unpublished_bytes).unwrap_or_default(),
            oldest_age_seconds: oldest_age_seconds.and_then(|age| u64::try_from(age).ok()),
            unpublished_oldest_age_seconds: unpublished_oldest_age_seconds
                .and_then(|age| u64::try_from(age).ok()),
        })
    }

    /// Reads aggregate age and depth for durable outboxes that require operator recovery.
    pub async fn durable_backlog_stats(&self) -> Result<Vec<DurableOutboxObservation>, CoreError> {
        let mut connection = self
            .storage
            .pool
            .acquire()
            .await
            .map_err(|_| Self::database_error())?;
        let installed = self.storage.installed_modules_on(&mut connection).await?;
        let mut query = QueryBuilder::<Postgres>::new("");
        for (index, (kind, _, source)) in DURABLE_OUTBOXES
            .iter()
            .filter(|(_, module, _)| installed.contains(*module))
            .enumerate()
        {
            if index > 0 {
                query.push(" UNION ALL ");
            }
            query
                .push("SELECT ")
                .push_bind(*kind)
                .push(
                    "::text AS kind, COUNT(*)::BIGINT AS pending,
                     GREATEST(0::BIGINT, EXTRACT(EPOCH FROM
                         (clock_timestamp() - MIN(created_at)))::BIGINT) AS oldest_age_seconds
                     FROM ",
                )
                .push(*source);
        }
        let rows = query
            .push(" ORDER BY kind")
            .build()
            .fetch_all(&mut *connection)
            .await
            .map_err(|_| Self::database_error())?;

        let observations: Vec<DurableOutboxObservation> = rows
            .into_iter()
            .map(|row| {
                let raw_kind: String = row.try_get("kind").map_err(|_| Self::database_error())?;
                let kind = DurableOutboxKind::parse(&raw_kind).ok_or_else(Self::database_error)?;
                let pending = row
                    .try_get::<i64, _>("pending")
                    .map_err(|_| Self::database_error())?;
                let oldest_age_seconds = row
                    .try_get::<Option<i64>, _>("oldest_age_seconds")
                    .map_err(|_| Self::database_error())?;
                Ok(DurableOutboxObservation {
                    kind,
                    pending: u64::try_from(pending).map_err(|_| Self::database_error())?,
                    oldest_age_seconds: oldest_age_seconds
                        .map(u64::try_from)
                        .transpose()
                        .map_err(|_| Self::database_error())?,
                })
            })
            .collect::<Result<_, CoreError>>()?;
        Metrics::store_outbox_pending_observed(
            observations.iter().map(|item| item.pending as usize).sum(),
        );
        Ok(observations)
    }

    pub(crate) async fn append_transition_jobs_on(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        transition_id: &str,
        created_at: DateTime<Utc>,
        effects: &Effects,
    ) -> Result<(), CoreError> {
        if effects.jobs.is_empty() && effects.outbox.is_empty() {
            return Ok(());
        }
        let converted = effects
            .outbox
            .iter()
            .map(|message| message.clone().into_job())
            .collect::<Result<Vec<_>, _>>()?;
        let mut batch = TransitionJobBatch::default();
        for (index, job) in effects.jobs.iter().chain(&converted).enumerate() {
            let item_index = i32::try_from(index).map_err(|_| CoreError::ExecutionConflict)?;
            let identity = serde_json::to_vec(&(
                "transition-v1",
                &execution.execution_id,
                &execution.run_id,
                transition_id,
                item_index,
            ))
            .map_err(|_| Self::serialization_error())?;
            let payload = serde_json::to_string(job).map_err(|_| Self::serialization_error())?;
            if batch.is_full_for(&payload) {
                batch
                    .insert_on(connection, execution, transition_id, created_at)
                    .await?;
                batch.clear();
            }
            batch.push(Self::hashed_job_id(&identity), item_index, payload);
        }
        batch
            .insert_on(connection, execution, transition_id, created_at)
            .await
    }

    async fn insert_on(
        connection: &mut PgConnection,
        row: JobOutboxInsert<'_>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_internal_job_outbox
             (job_id, execution_id, run_id, organization_id, project_id, environment,
              transition_id, item_index, job_json, available_at, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9,
                     CASE WHEN $12 THEN LEAST($10, clock_timestamp()) ELSE $10 END, $11)
             ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(row.job_id)
        .bind_execution(row.execution)
        .bind_scope(row.scope)
        .bind(row.transition_id)
        .bind(row.item_index)
        .bind(Json(row.job))
        .bind(row.available_at)
        .bind(row.created_at)
        .bind(row.available_at <= row.created_at)
        .execute(&mut *connection)
        .await
        .map_err(|error| match error {
            sqlx::Error::Encode(_) => PostgresStorage::serialization_error(),
            _ => Self::database_error(),
        })?;
        Ok(())
    }

    fn direct_job_id(
        scope: &ProductScope,
        job: &Job,
        retry_source: Option<&str>,
    ) -> Result<String, CoreError> {
        let identity = serde_json::to_vec(&(
            "direct-v1",
            scope,
            &job.execution,
            &job.invocation_id,
            &job.transition_id,
            job.generation,
            retry_source,
            job,
        ))
        .map_err(|_| Self::serialization_error())?;
        Ok(Self::hashed_job_id(&identity))
    }

    fn hashed_job_id(identity: &[u8]) -> String {
        format!("job:v1:{}", hex::encode(Sha256::digest(identity)))
    }

    fn available_at(now: DateTime<Utc>, delay: Duration) -> Result<DateTime<Utc>, CoreError> {
        let delay = ChronoDuration::from_std(delay).map_err(|_| CoreError::InvalidCommand {
            reason: "job delay is invalid".into(),
        })?;
        now.checked_add_signed(delay)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "job delay is invalid".into(),
            })
    }

    fn serialization_error() -> CoreError {
        CoreError::Store {
            reason: "PostgreSQL job serialization failed".into(),
        }
    }

    fn database_error() -> CoreError {
        CoreError::Store {
            reason: "PostgreSQL job outbox operation failed".into(),
        }
    }
}
