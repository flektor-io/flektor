use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Component;
use flektor_contracts::durable_types::DEFAULT_MAX_SCHEDULE_BACKFILL;
use flektor_contracts::ports::{
    DurableScheduleDispatchPort, MAX_SCHEDULE_ID_BYTES, MAX_SCHEDULE_PAGE_SIZE,
    ScheduleDispatchLease, ScheduleMutation, ScheduleOccurrenceCommandKind,
    ScheduleOccurrenceCommandReceipt, ScheduleOccurrenceCommandRequest,
    ScheduleOccurrenceDisposition, ScheduleOccurrenceOutcome, ScheduleOccurrenceResult,
    ScheduleOccurrenceSkipReason, SchedulePage, SchedulePageRequest, ScheduleRecord,
    ScheduleStatus, ScheduleStorePort, ScheduleTarget, ScheduleWriteReceipt, ScheduleWriteRequest,
    SuccessfulScheduleExecution,
};
use serde_json::Value;
use sqlx::postgres::PgRow as PostgresPgRow;
use sqlx::{Row, types::Json};
use std::sync::Arc;
use std::time::Duration;

use crate::storage_postgres_implementation::PostgresStorage;

const MAX_SCHEDULE_COMMAND_ID_BYTES: usize = 128;
const MAX_SCHEDULE_DISPATCH_BATCH: usize = 128;
const MAX_SCHEDULE_DISPATCH_LEASE: Duration = Duration::from_secs(60);

/// Stores Host-managed recurring schedules without sharing the one-shot timer table.
#[derive(Clone)]
pub struct PostgresScheduleControlStore {
    storage: PostgresStorage,
}

impl PostgresScheduleControlStore {
    /// Creates a schedule control store backed by the Host PostgreSQL pool.
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn validate_schedule_id(schedule_id: &str) -> Result<(), CoreError> {
        if schedule_id.trim().is_empty() || schedule_id.len() > MAX_SCHEDULE_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "schedule identifier is invalid".into(),
            });
        }
        Component::validate(schedule_id, "schedule identifier")
    }

    fn validate_request(request: &ScheduleWriteRequest) -> Result<(), CoreError> {
        request.scope.validate()?;
        Self::validate_schedule_id(&request.schedule_id)?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > MAX_SCHEDULE_COMMAND_ID_BYTES
            || request.fingerprint.trim().is_empty()
            || request.fingerprint.len() > 128
            || request.principal.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule command is invalid".into(),
            });
        }
        Component::validate(&request.command_id, "schedule command id")
    }

    fn validate_occurrence_command_request(
        request: &ScheduleOccurrenceCommandRequest,
    ) -> Result<(), CoreError> {
        request.scope.validate()?;
        Self::validate_schedule_id(&request.schedule_id)?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > MAX_SCHEDULE_COMMAND_ID_BYTES
            || request.fingerprint.trim().is_empty()
            || request.fingerprint.len() > 128
            || request.principal.trim().is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule occurrence command is invalid".into(),
            });
        }
        Component::validate(&request.command_id, "schedule command id")?;
        if request.occurrence_times.len() > DEFAULT_MAX_SCHEDULE_BACKFILL as usize {
            return Err(CoreError::ScheduleBackfillTooLarge);
        }
        if request
            .occurrence_times
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule occurrence times are invalid".into(),
            });
        }
        match &request.kind {
            ScheduleOccurrenceCommandKind::Trigger { trigger_id } => {
                if trigger_id.trim().is_empty()
                    || trigger_id.len() > MAX_SCHEDULE_COMMAND_ID_BYTES
                    || request.occurrence_times.len() != 1
                {
                    return Err(CoreError::InvalidCommand {
                        reason: "schedule trigger is invalid".into(),
                    });
                }
                Component::validate(trigger_id, "schedule trigger id")?;
            }
            ScheduleOccurrenceCommandKind::Backfill => {}
        }
        if request
            .expected_revision
            .is_none_or(|revision| revision == 0)
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule revision is invalid".into(),
            });
        }
        Ok(())
    }

    fn lock_identity(
        scope: &ProductScope,
        kind: &str,
        identity: &str,
    ) -> Result<String, CoreError> {
        serde_json::to_string(&(
            &scope.organization_id,
            &scope.project_id,
            &scope.environment,
            kind,
            identity,
        ))
        .map_err(|_| CoreError::Store {
            reason: "schedule lock identity is invalid".into(),
        })
    }

    fn record_from_row(row: PostgresPgRow) -> Result<ScheduleRecord, CoreError> {
        let scope = ProductScope::new(
            row.try_get::<String, _>("organization_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("project_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("environment")
                .map_err(PostgresStorage::core_sqlx)?,
        )?;
        let revision = row
            .try_get::<i64, _>("revision")
            .map_err(PostgresStorage::core_sqlx)?
            .try_into()
            .map_err(|_| CoreError::Store {
                reason: "schedule revision is invalid".into(),
            })?;
        let status = match row
            .try_get::<String, _>("status")
            .map_err(PostgresStorage::core_sqlx)?
            .as_str()
        {
            "active" => ScheduleStatus::Active,
            "paused" => ScheduleStatus::Paused,
            "deleted" => ScheduleStatus::Deleted,
            _ => {
                return Err(CoreError::Store {
                    reason: "schedule status is invalid".into(),
                });
            }
        };
        Ok(ScheduleRecord {
            scope,
            schedule_id: row
                .try_get("schedule_id")
                .map_err(PostgresStorage::core_sqlx)?,
            workflow_id: row
                .try_get("workflow_id")
                .map_err(PostgresStorage::core_sqlx)?,
            target: Self::target_from_row(
                row.try_get("target_kind")
                    .map_err(PostgresStorage::core_sqlx)?,
                row.try_get("target_value")
                    .map_err(PostgresStorage::core_sqlx)?,
            )?,
            spec: row
                .try_get::<Json<Value>, _>("spec_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0,
            revision,
            status,
            next_run_at: row
                .try_get("next_run_at")
                .map_err(PostgresStorage::core_sqlx)?,
            last_occurrence_at: row
                .try_get("last_occurrence_at")
                .map_err(PostgresStorage::core_sqlx)?,
            created_at: row
                .try_get("created_at")
                .map_err(PostgresStorage::core_sqlx)?,
            updated_at: row
                .try_get("updated_at")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }

    fn status_name(status: ScheduleStatus) -> &'static str {
        match status {
            ScheduleStatus::Active => "active",
            ScheduleStatus::Paused => "paused",
            ScheduleStatus::Deleted => "deleted",
        }
    }

    fn target_kind(target: &ScheduleTarget) -> &'static str {
        match target {
            ScheduleTarget::Version { .. } => "version",
            ScheduleTarget::VersionTag { .. } => "version_tag",
        }
    }

    fn target_from_row(kind: String, value: String) -> Result<ScheduleTarget, CoreError> {
        match kind.as_str() {
            "version" => Ok(ScheduleTarget::Version { version: value }),
            "version_tag" => Ok(ScheduleTarget::VersionTag { version_tag: value }),
            _ => Err(CoreError::Store {
                reason: "schedule target is invalid".into(),
            }),
        }
    }

    fn target_value(target: &ScheduleTarget) -> &str {
        target.selector_value()
    }

    fn next_record(
        request: &ScheduleWriteRequest,
        current: Option<ScheduleRecord>,
        now: DateTime<Utc>,
    ) -> Result<ScheduleRecord, CoreError> {
        let revision = current.as_ref().map_or(0, |record| record.revision);
        if revision != request.expected_revision {
            return Err(CoreError::ScheduleRevisionConflict {
                expected: request.expected_revision,
                actual: revision,
            });
        }
        match (&request.mutation, current) {
            (
                ScheduleMutation::Create {
                    workflow_id,
                    target,
                    spec,
                    next_run_at,
                },
                None,
            ) => Ok(ScheduleRecord {
                scope: request.scope.clone(),
                schedule_id: request.schedule_id.clone(),
                workflow_id: workflow_id.clone(),
                target: target.clone(),
                spec: spec.clone(),
                revision: 1,
                status: ScheduleStatus::Active,
                next_run_at: Some(*next_run_at),
                last_occurrence_at: None,
                created_at: now,
                updated_at: now,
            }),
            (ScheduleMutation::Create { .. }, Some(_)) => {
                Err(CoreError::ScheduleRevisionConflict {
                    expected: 0,
                    actual: revision,
                })
            }
            (_, None) => Err(CoreError::ScheduleNotFound),
            (mutation, Some(mut record)) => {
                if record.status == ScheduleStatus::Deleted {
                    return Err(CoreError::ScheduleNotFound);
                }
                record.revision =
                    record
                        .revision
                        .checked_add(1)
                        .ok_or_else(|| CoreError::InvalidCommand {
                            reason: "schedule revision overflow".into(),
                        })?;
                record.updated_at = now;
                match mutation {
                    ScheduleMutation::Update {
                        workflow_id,
                        target,
                        spec,
                        next_run_at,
                    } => {
                        record.workflow_id.clone_from(workflow_id);
                        record.target.clone_from(target);
                        record.spec.clone_from(spec);
                        record.next_run_at =
                            (record.status == ScheduleStatus::Active).then_some(*next_run_at);
                    }
                    ScheduleMutation::Pause => {
                        record.status = ScheduleStatus::Paused;
                    }
                    ScheduleMutation::Resume { next_run_at, .. } => {
                        record.status = ScheduleStatus::Active;
                        record.next_run_at = Some(*next_run_at);
                    }
                    ScheduleMutation::Delete => {
                        record.status = ScheduleStatus::Deleted;
                        record.next_run_at = None;
                    }
                    ScheduleMutation::Create { .. } => {
                        return Err(CoreError::InvalidCommand {
                            reason: "schedule create mutation is invalid".into(),
                        });
                    }
                }
                Ok(record)
            }
        }
    }

    async fn store_record(
        transaction: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        record: &ScheduleRecord,
        deleted: bool,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_workflow_schedules
                (organization_id, project_id, environment, schedule_id, workflow_id,
                 target_kind, target_value, spec_json, revision, status, next_run_at,
                 last_occurrence_at, created_at, updated_at, deleted_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14,
                     CASE WHEN $15 THEN $14 ELSE NULL END)
             ON CONFLICT (organization_id, project_id, environment, schedule_id)
             DO UPDATE SET workflow_id = EXCLUDED.workflow_id,
                 target_kind = EXCLUDED.target_kind,
                 target_value = EXCLUDED.target_value,
                 spec_json = EXCLUDED.spec_json,
                 revision = EXCLUDED.revision,
                 status = EXCLUDED.status,
                 next_run_at = EXCLUDED.next_run_at,
                 updated_at = EXCLUDED.updated_at,
                 deleted_at = EXCLUDED.deleted_at",
        )
        .bind(&record.scope.organization_id)
        .bind(&record.scope.project_id)
        .bind(&record.scope.environment)
        .bind(&record.schedule_id)
        .bind(&record.workflow_id)
        .bind(Self::target_kind(&record.target))
        .bind(Self::target_value(&record.target))
        .bind(Json(record.spec.clone()))
        .bind(
            i64::try_from(record.revision).map_err(|_| CoreError::InvalidCommand {
                reason: "schedule revision exceeds storage bounds".into(),
            })?,
        )
        .bind(Self::status_name(record.status))
        .bind(record.next_run_at)
        .bind(record.last_occurrence_at)
        .bind(record.created_at)
        .bind(record.updated_at)
        .bind(deleted)
        .execute(&mut **transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ScheduleStorePort for PostgresScheduleControlStore {
    fn dispatch_port(&self) -> Option<Arc<dyn DurableScheduleDispatchPort>> {
        Some(Arc::new(self.clone()))
    }

    async fn apply_schedule_write(
        &self,
        request: ScheduleWriteRequest,
        now: DateTime<Utc>,
    ) -> Result<ScheduleWriteReceipt, CoreError> {
        Self::validate_request(&request)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        for identity in [
            Self::lock_identity(&request.scope, "command", &request.command_id)?,
            Self::lock_identity(&request.scope, "schedule", &request.schedule_id)?,
        ] {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(identity)
                .execute(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
        }
        let receipt_row = sqlx::query(
            "SELECT fingerprint, receipt_json
             FROM flektor_workflow_schedule_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4
             FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if let Some(row) = receipt_row {
            let fingerprint = row
                .try_get::<String, _>("fingerprint")
                .map_err(PostgresStorage::core_sqlx)?;
            if fingerprint != request.fingerprint {
                return Err(CoreError::AdminCommandConflict);
            }
            let mut receipt: ScheduleWriteReceipt = PostgresStorage::decode(
                row.try_get::<Json<Value>, _>("receipt_json")
                    .map_err(PostgresStorage::core_sqlx)?
                    .0,
            )?;
            receipt.duplicate = true;
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(receipt);
        }

        let current_row = sqlx::query(
            "SELECT organization_id, project_id, environment, schedule_id, workflow_id,
                    target_kind, target_value, spec_json, revision, status, next_run_at,
                    last_occurrence_at, created_at, updated_at
             FROM flektor_workflow_schedules
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4
             FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.schedule_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let current = current_row.map(Self::record_from_row).transpose()?;
        let record = Self::next_record(&request, current, now)?;
        Self::store_record(
            &mut transaction,
            &record,
            record.status == ScheduleStatus::Deleted,
        )
        .await?;
        if let ScheduleMutation::Resume {
            missed_occurrences, ..
        } = &request.mutation
        {
            for occurrence_at in missed_occurrences {
                sqlx::query(
                    "INSERT INTO flektor_workflow_schedule_occurrences
                        (organization_id, project_id, environment, schedule_id, occurrence_at,
                         status, workflow_id, target_kind, target_value, schedule_revision, spec_json,
                         explicit_backfill, source_command_id, created_at, updated_at)
                     VALUES ($1, $2, $3, $4, $5, 'reserved', $6, $7, $8, $9, $10,
                             TRUE, $11, $12, $12)
                     ON CONFLICT (organization_id, project_id, environment, schedule_id, occurrence_at)
                     DO NOTHING",
                )
                .bind(&record.scope.organization_id)
                .bind(&record.scope.project_id)
                .bind(&record.scope.environment)
                .bind(&record.schedule_id)
                .bind(occurrence_at)
                .bind(&record.workflow_id)
                .bind(Self::target_kind(&record.target))
                .bind(Self::target_value(&record.target))
                .bind(i64::try_from(record.revision).map_err(|_| {
                    CoreError::InvalidCommand { reason: "schedule revision exceeds storage bounds".into() }
                })?)
                .bind(Json(record.spec.clone()))
                .bind(&request.command_id)
                .bind(now)
                .execute(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            }
        }
        let receipt = ScheduleWriteReceipt {
            schedule_id: record.schedule_id.clone(),
            revision: record.revision,
            status: record.status,
            duplicate: false,
            expected_revision: Some(request.expected_revision),
            principal: Some(request.principal.clone()),
        };
        sqlx::query(
            "INSERT INTO flektor_workflow_schedule_receipts
                (organization_id, project_id, environment, command_id, schedule_id,
                 fingerprint, receipt_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .bind(&request.schedule_id)
        .bind(&request.fingerprint)
        .bind(Json(PostgresStorage::encode(&receipt)?))
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(receipt)
    }

    async fn apply_schedule_occurrence_command(
        &self,
        request: ScheduleOccurrenceCommandRequest,
        now: DateTime<Utc>,
        max_concurrent_backfills_per_scope: u32,
    ) -> Result<ScheduleOccurrenceCommandReceipt, CoreError> {
        Self::validate_occurrence_command_request(&request)?;
        let is_backfill = matches!(request.kind, ScheduleOccurrenceCommandKind::Backfill);
        if is_backfill && max_concurrent_backfills_per_scope == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "schedule backfill concurrency limit is invalid".into(),
            });
        }
        let operation_id = match &request.kind {
            ScheduleOccurrenceCommandKind::Trigger { trigger_id } => Some(trigger_id.as_str()),
            ScheduleOccurrenceCommandKind::Backfill => None,
        };
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        if is_backfill {
            let capacity_identity = Self::lock_identity(&request.scope, "backfill-capacity", "")?;
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(capacity_identity)
                .execute(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
        }
        let mut lock_ids = vec![
            Self::lock_identity(&request.scope, "command", &request.command_id)?,
            Self::lock_identity(&request.scope, "schedule", &request.schedule_id)?,
        ];
        if let Some(trigger_id) = operation_id {
            lock_ids.push(Self::lock_identity(&request.scope, "trigger", trigger_id)?);
        }
        for identity in lock_ids {
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(identity)
                .execute(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
        }
        let existing_command = sqlx::query(
            "SELECT fingerprint, command_kind
             FROM flektor_workflow_schedule_occurrence_commands
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4
             FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if let Some(row) = existing_command {
            let fingerprint: String = row
                .try_get("fingerprint")
                .map_err(PostgresStorage::core_sqlx)?;
            if fingerprint != request.fingerprint {
                return Err(
                    if matches!(request.kind, ScheduleOccurrenceCommandKind::Trigger { .. }) {
                        CoreError::ScheduleTriggerConflict
                    } else {
                        CoreError::AdminCommandConflict
                    },
                );
            }
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            let mut receipt = self
                .schedule_occurrence_command_receipt(&request.scope, &request.command_id)
                .await?
                .ok_or_else(|| CoreError::Store {
                    reason: "schedule command receipt is missing".into(),
                })?;
            receipt.duplicate = true;
            return Ok(receipt);
        }
        if let Some(trigger_id) = operation_id {
            let existing_trigger = sqlx::query(
                "SELECT command_id, fingerprint
                 FROM flektor_workflow_schedule_occurrence_commands
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND schedule_id = $4 AND command_kind = 'trigger' AND operation_id = $5
                 FOR UPDATE",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(&request.schedule_id)
            .bind(trigger_id)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            if let Some(row) = existing_trigger {
                let fingerprint: String = row
                    .try_get("fingerprint")
                    .map_err(PostgresStorage::core_sqlx)?;
                if fingerprint != request.fingerprint {
                    return Err(CoreError::ScheduleTriggerConflict);
                }
                let command_id: String = row
                    .try_get("command_id")
                    .map_err(PostgresStorage::core_sqlx)?;
                transaction
                    .commit()
                    .await
                    .map_err(PostgresStorage::core_sqlx)?;
                let mut receipt = self
                    .schedule_occurrence_command_receipt(&request.scope, &command_id)
                    .await?
                    .ok_or_else(|| CoreError::Store {
                        reason: "schedule command receipt is missing".into(),
                    })?;
                receipt.duplicate = true;
                return Ok(receipt);
            }
        }
        if is_backfill {
            let in_flight: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                 FROM flektor_workflow_schedule_occurrence_commands AS commands
                 WHERE commands.organization_id = $1 AND commands.project_id = $2
                   AND commands.environment = $3 AND commands.command_kind = 'backfill'
                   AND EXISTS (
                     SELECT 1
                     FROM flektor_workflow_schedule_occurrence_command_items AS items
                     JOIN flektor_workflow_schedule_occurrences AS occurrences
                       ON occurrences.organization_id = items.organization_id
                      AND occurrences.project_id = items.project_id
                      AND occurrences.environment = items.environment
                      AND occurrences.schedule_id = items.schedule_id
                      AND occurrences.occurrence_at = items.occurrence_at
                     WHERE items.organization_id = commands.organization_id
                       AND items.project_id = commands.project_id
                       AND items.environment = commands.environment
                       AND items.command_id = commands.command_id
                       AND occurrences.status IN ('reserved', 'buffered')
                   )",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .fetch_one(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            if in_flight >= i64::from(max_concurrent_backfills_per_scope) {
                return Err(CoreError::ScheduleBackfillBusy);
            }
        }
        let schedule_row = sqlx::query(
            "SELECT organization_id, project_id, environment, schedule_id, workflow_id,
                    target_kind, target_value, spec_json, revision, status, next_run_at,
                    last_occurrence_at, created_at, updated_at
             FROM flektor_workflow_schedules
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4
             FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.schedule_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or(CoreError::ScheduleNotFound)?;
        let schedule = Self::record_from_row(schedule_row)?;
        if schedule.status == ScheduleStatus::Deleted {
            return Err(CoreError::ScheduleNotFound);
        }
        if let Some(expected_revision) = request.expected_revision
            && expected_revision != schedule.revision
        {
            return Err(CoreError::ScheduleRevisionConflict {
                expected: expected_revision,
                actual: schedule.revision,
            });
        }
        let expected_revision = request
            .expected_revision
            .map(|revision| {
                i64::try_from(revision).map_err(|_| CoreError::InvalidCommand {
                    reason: "schedule revision is invalid".into(),
                })
            })
            .transpose()?;
        sqlx::query(
            "INSERT INTO flektor_workflow_schedule_occurrence_commands
                (organization_id, project_id, environment, command_id, schedule_id,
                 command_kind, operation_id, expected_revision, principal, fingerprint, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .bind(&request.schedule_id)
        .bind(if is_backfill { "backfill" } else { "trigger" })
        .bind(operation_id)
        .bind(expected_revision)
        .bind(&request.principal)
        .bind(&request.fingerprint)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        for occurrence_at in &request.occurrence_times {
            let inserted = sqlx::query(
                "INSERT INTO flektor_workflow_schedule_occurrences
                    (organization_id, project_id, environment, schedule_id, occurrence_at,
                     status, workflow_id, target_kind, target_value, schedule_revision, spec_json,
                     explicit_backfill, manual_trigger_id, source_command_id,
                     created_at, updated_at)
                 VALUES ($1, $2, $3, $4, $5, 'reserved', $6, $7, $8, $9, $10,
                         $11, $12, $13, $14, $14)
                 ON CONFLICT (organization_id, project_id, environment, schedule_id, occurrence_at)
                 DO NOTHING
                 RETURNING occurrence_at",
            )
            .bind(&schedule.scope.organization_id)
            .bind(&schedule.scope.project_id)
            .bind(&schedule.scope.environment)
            .bind(&schedule.schedule_id)
            .bind(occurrence_at)
            .bind(&schedule.workflow_id)
            .bind(Self::target_kind(&schedule.target))
            .bind(Self::target_value(&schedule.target))
            .bind(
                i64::try_from(schedule.revision).map_err(|_| CoreError::InvalidCommand {
                    reason: "schedule revision exceeds storage bounds".into(),
                })?,
            )
            .bind(Json(schedule.spec.clone()))
            .bind(is_backfill)
            .bind(operation_id)
            .bind(&request.command_id)
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            sqlx::query(
                "INSERT INTO flektor_workflow_schedule_occurrence_command_items
                    (organization_id, project_id, environment, command_id, schedule_id,
                     occurrence_at, was_duplicate)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&schedule.scope.organization_id)
            .bind(&schedule.scope.project_id)
            .bind(&schedule.scope.environment)
            .bind(&request.command_id)
            .bind(&schedule.schedule_id)
            .bind(occurrence_at)
            .bind(inserted.is_none())
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        self.schedule_occurrence_command_receipt(&request.scope, &request.command_id)
            .await?
            .ok_or_else(|| CoreError::Store {
                reason: "schedule command receipt is missing".into(),
            })
    }

    async fn schedule_occurrence_command_receipt(
        &self,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<Option<ScheduleOccurrenceCommandReceipt>, CoreError> {
        scope.validate()?;
        if command_id.trim().is_empty() || command_id.len() > MAX_SCHEDULE_COMMAND_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "schedule command id is invalid".into(),
            });
        }
        let command = sqlx::query(
            "SELECT command_id, schedule_id, expected_revision, principal
             FROM flektor_workflow_schedule_occurrence_commands
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(command) = command else {
            return Ok(None);
        };
        let stored_command_id: String = command
            .try_get("command_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let schedule_id: String = command
            .try_get("schedule_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let expected_revision: Option<i64> = command
            .try_get("expected_revision")
            .map_err(PostgresStorage::core_sqlx)?;
        let principal: String = command
            .try_get("principal")
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT items.occurrence_at, items.was_duplicate, occurrences.status,
                    occurrences.skip_reason, occurrences.execution_id, occurrences.run_id,
                    occurrences.resolved_version
             FROM flektor_workflow_schedule_occurrence_command_items AS items
             JOIN flektor_workflow_schedule_occurrences AS occurrences
               ON occurrences.organization_id = items.organization_id
              AND occurrences.project_id = items.project_id
              AND occurrences.environment = items.environment
              AND occurrences.schedule_id = items.schedule_id
              AND occurrences.occurrence_at = items.occurrence_at
             WHERE items.organization_id = $1 AND items.project_id = $2
               AND items.environment = $3 AND items.command_id = $4
             ORDER BY items.occurrence_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&stored_command_id)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut occurrences = Vec::with_capacity(rows.len());
        for row in rows {
            let occurrence_at = row
                .try_get("occurrence_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let was_duplicate: bool = row
                .try_get("was_duplicate")
                .map_err(PostgresStorage::core_sqlx)?;
            let status: String = row.try_get("status").map_err(PostgresStorage::core_sqlx)?;
            let skip_reason: Option<String> = row
                .try_get("skip_reason")
                .map_err(PostgresStorage::core_sqlx)?;
            let execution_id: Option<String> = row
                .try_get("execution_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let run_id: Option<String> =
                row.try_get("run_id").map_err(PostgresStorage::core_sqlx)?;
            let resolved_version: Option<String> = row
                .try_get("resolved_version")
                .map_err(PostgresStorage::core_sqlx)?;
            let execution = execution_id
                .zip(run_id)
                .map(|(execution_id, run_id)| ExecutionRef::new(execution_id, run_id))
                .transpose()?;
            let reason = skip_reason
                .as_deref()
                .map(serde_json::from_str::<ScheduleOccurrenceSkipReason>)
                .transpose()
                .map_err(|_| CoreError::Store {
                    reason: "schedule skip reason is invalid".into(),
                })?;
            let outcome = if was_duplicate {
                ScheduleOccurrenceOutcome::Duplicate
            } else {
                match status.as_str() {
                    "reserved" => ScheduleOccurrenceOutcome::Pending,
                    "buffered" => ScheduleOccurrenceOutcome::Buffered,
                    "started" => ScheduleOccurrenceOutcome::Created,
                    "skipped" => ScheduleOccurrenceOutcome::Skipped {
                        reason: reason.ok_or_else(|| CoreError::Store {
                            reason: "schedule skip reason is missing".into(),
                        })?,
                    },
                    _ => {
                        return Err(CoreError::Store {
                            reason: "schedule occurrence status is invalid".into(),
                        });
                    }
                }
            };
            occurrences.push(ScheduleOccurrenceResult {
                occurrence_at,
                outcome,
                execution,
                resolved_version,
            });
        }
        Ok(Some(ScheduleOccurrenceCommandReceipt {
            schedule_id,
            command_id: stored_command_id,
            occurrences,
            duplicate: false,
            expected_revision: expected_revision
                .map(u64::try_from)
                .transpose()
                .map_err(|_| CoreError::Store {
                    reason: "schedule revision is invalid".into(),
                })?,
            principal: (!principal.is_empty()).then_some(principal),
        }))
    }

    async fn schedule_write_command_receipt(
        &self,
        scope: &ProductScope,
        command_id: &str,
    ) -> Result<Option<ScheduleWriteReceipt>, CoreError> {
        scope.validate()?;
        if command_id.trim().is_empty() || command_id.len() > MAX_SCHEDULE_COMMAND_ID_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "schedule command id is invalid".into(),
            });
        }
        let row = sqlx::query(
            "SELECT receipt_json FROM flektor_workflow_schedule_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let receipt = row
                .try_get::<Json<Value>, _>("receipt_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            PostgresStorage::decode(receipt)
        })
        .transpose()
    }

    async fn get_schedule(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Option<ScheduleRecord>, CoreError> {
        scope.validate()?;
        Self::validate_schedule_id(schedule_id)?;
        let row = sqlx::query(
            "SELECT organization_id, project_id, environment, schedule_id, workflow_id,
                    target_kind, target_value, spec_json, revision, status, next_run_at,
                    last_occurrence_at, created_at, updated_at
             FROM flektor_workflow_schedules
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(Self::record_from_row).transpose()
    }

    async fn list_schedules(
        &self,
        request: SchedulePageRequest,
    ) -> Result<SchedulePage, CoreError> {
        request.scope.validate()?;
        if request.page_size == 0 || request.page_size > MAX_SCHEDULE_PAGE_SIZE {
            return Err(CoreError::InvalidCommand {
                reason: "schedule page size is invalid".into(),
            });
        }
        if let Some(cursor) = &request.cursor {
            Self::validate_schedule_id(cursor)?;
        }
        let page_limit = i64::from(request.page_size) + 1;
        let status = request.status.map(Self::status_name);
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, schedule_id, workflow_id,
                    target_kind, target_value, spec_json, revision, status, next_run_at,
                    last_occurrence_at, created_at, updated_at
             FROM flektor_workflow_schedules
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND ($4::TEXT IS NULL OR schedule_id > $4)
               AND ($5::TEXT IS NULL OR status = $5)
             ORDER BY schedule_id
             LIMIT $6",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.cursor.as_deref())
        .bind(status)
        .bind(page_limit)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let has_more = rows.len() > request.page_size as usize;
        let schedules = rows
            .into_iter()
            .take(request.page_size as usize)
            .map(Self::record_from_row)
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = has_more
            .then(|| schedules.last().map(|record| record.schedule_id.clone()))
            .flatten();
        Ok(SchedulePage {
            schedules,
            next_cursor,
        })
    }

    async fn count_organization_schedules(
        &self,
        organization_id: &str,
    ) -> Result<usize, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_workflow_schedules WHERE organization_id = $1",
        )
        .bind(organization_id)
        .fetch_one(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        usize::try_from(count).map_err(|_| CoreError::ExecutionConflict)
    }

    async fn remove_organization_schedules(
        &self,
        organization_id: &str,
    ) -> Result<usize, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "SELECT schedule_id FROM flektor_workflow_schedules
             WHERE organization_id = $1 ORDER BY project_id, environment, schedule_id
             FOR UPDATE",
        )
        .bind(organization_id)
        .fetch_all(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let has_active_dispatch: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_schedules
                 WHERE organization_id = $1 AND lease_expires_at > clock_timestamp()
             )",
        )
        .bind(organization_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if has_active_dispatch {
            return Err(CoreError::ExecutionConflict);
        }
        sqlx::query(
            "DELETE FROM flektor_workflow_schedule_occurrence_command_items
             WHERE organization_id = $1",
        )
        .bind(organization_id)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "DELETE FROM flektor_workflow_schedule_occurrence_commands
             WHERE organization_id = $1",
        )
        .bind(organization_id)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query("DELETE FROM flektor_workflow_schedule_occurrences WHERE organization_id = $1")
            .bind(organization_id)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query("DELETE FROM flektor_workflow_schedule_receipts WHERE organization_id = $1")
            .bind(organization_id)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let removed =
            sqlx::query("DELETE FROM flektor_workflow_schedules WHERE organization_id = $1")
                .bind(organization_id)
                .execute(&mut *transaction)
                .await
                .map_err(PostgresStorage::core_sqlx)?
                .rows_affected();
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        usize::try_from(removed).map_err(|_| CoreError::ExecutionConflict)
    }
}

#[async_trait::async_trait]
impl DurableScheduleDispatchPort for PostgresScheduleControlStore {
    async fn claim_schedule_occurrence(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
        occurrence_at: DateTime<Utc>,
        now: DateTime<Utc>,
        holder: &str,
        lease_for: Duration,
    ) -> Result<Option<ScheduleDispatchLease>, CoreError> {
        scope.validate()?;
        Self::validate_schedule_id(schedule_id)?;
        Component::validate(holder, "schedule dispatcher")?;
        if lease_for.is_zero() || lease_for > MAX_SCHEDULE_DISPATCH_LEASE {
            return Err(CoreError::InvalidCommand {
                reason: "schedule dispatcher bounds are invalid".into(),
            });
        }
        let lease_delta =
            ChronoDuration::from_std(lease_for).map_err(|_| CoreError::InvalidCommand {
                reason: "schedule lease is invalid".into(),
            })?;
        let lease_expires_at =
            now.checked_add_signed(lease_delta)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "schedule lease is invalid".into(),
                })?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let schedule_row = sqlx::query(
            "SELECT organization_id, project_id, environment, schedule_id, workflow_id,
                    target_kind, target_value, spec_json, revision, status, next_run_at,
                    last_occurrence_at, created_at, updated_at, claim_owner, claim_token,
                    lease_expires_at
             FROM flektor_workflow_schedules
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(schedule_row) = schedule_row else {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let claim_owner: Option<String> = schedule_row
            .try_get("claim_owner")
            .map_err(PostgresStorage::core_sqlx)?;
        let claim_expiry: Option<DateTime<Utc>> = schedule_row
            .try_get("lease_expires_at")
            .map_err(PostgresStorage::core_sqlx)?;
        let previous_token: i64 = schedule_row
            .try_get("claim_token")
            .map_err(PostgresStorage::core_sqlx)?;
        let mut schedule = Self::record_from_row(schedule_row)?;
        if schedule.status == ScheduleStatus::Deleted {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        if claim_owner.is_some() && claim_expiry.is_some_and(|expiry| expiry > now) {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        let occurrence_row = sqlx::query(
            "SELECT status, schedule_revision, workflow_id, target_kind, target_value, spec_json,
                    resolved_version,
                    explicit_backfill, manual_trigger_id, claim_token, admission_deferred
             FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND status IN ('reserved', 'buffered')
               AND (lease_expires_at IS NULL OR lease_expires_at <= $6)
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .bind(occurrence_at)
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let Some(occurrence_row) = occurrence_row else {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        };
        let explicit_backfill: bool = occurrence_row
            .try_get("explicit_backfill")
            .map_err(PostgresStorage::core_sqlx)?;
        let manual_trigger_id: Option<String> = occurrence_row
            .try_get("manual_trigger_id")
            .map_err(PostgresStorage::core_sqlx)?;
        let admission_deferred: bool = occurrence_row
            .try_get("admission_deferred")
            .map_err(PostgresStorage::core_sqlx)?;
        let resolved_version: Option<String> = occurrence_row
            .try_get("resolved_version")
            .map_err(PostgresStorage::core_sqlx)?;
        if schedule.status != ScheduleStatus::Active
            && !explicit_backfill
            && manual_trigger_id.is_none()
        {
            transaction
                .commit()
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            return Ok(None);
        }
        let buffered_occurrence_at = sqlx::query_scalar(
            "SELECT occurrence_at
             FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND status = 'buffered'
             ORDER BY occurrence_at LIMIT 1",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let fencing_token = previous_token
            .checked_add(1)
            .and_then(|token| u64::try_from(token).ok())
            .ok_or(CoreError::InvalidFencing)?;
        let stored_token = i64::try_from(fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let schedule_updated = sqlx::query(
            "UPDATE flektor_workflow_schedules
             SET claim_owner = $5, claim_token = $6, lease_expires_at = $7
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND (claim_owner IS NULL OR lease_expires_at <= $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .bind(holder)
        .bind(stored_token)
        .bind(lease_expires_at)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if schedule_updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        let occurrence_updated = sqlx::query(
            "UPDATE flektor_workflow_schedule_occurrences
             SET claim_owner = $6, claim_token = $7, lease_expires_at = $8, updated_at = $9
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND status IN ('reserved', 'buffered')
               AND (lease_expires_at IS NULL OR lease_expires_at <= $9)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .bind(occurrence_at)
        .bind(holder)
        .bind(stored_token)
        .bind(lease_expires_at)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if occurrence_updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        schedule.workflow_id = occurrence_row
            .try_get("workflow_id")
            .map_err(PostgresStorage::core_sqlx)?;
        schedule.target = Self::target_from_row(
            occurrence_row
                .try_get("target_kind")
                .map_err(PostgresStorage::core_sqlx)?,
            occurrence_row
                .try_get("target_value")
                .map_err(PostgresStorage::core_sqlx)?,
        )?;
        schedule.revision = occurrence_row
            .try_get::<i64, _>("schedule_revision")
            .map_err(PostgresStorage::core_sqlx)?
            .try_into()
            .map_err(|_| CoreError::Store {
                reason: "schedule revision is invalid".into(),
            })?;
        schedule.spec = occurrence_row
            .try_get::<Json<Value>, _>("spec_json")
            .map_err(PostgresStorage::core_sqlx)?
            .0;
        let buffered = occurrence_row
            .try_get::<String, _>("status")
            .map_err(PostgresStorage::core_sqlx)?
            == "buffered";
        let lease = ScheduleDispatchLease {
            schedule,
            occurrence_at,
            lease_owner: holder.to_owned(),
            fencing_token,
            lease_expires_at,
            buffered,
            admission_deferred,
            buffered_occurrence_at,
            explicit_backfill,
            manual_trigger_id: manual_trigger_id.clone(),
            advance_schedule: !explicit_backfill && manual_trigger_id.is_none(),
            resolved_version,
        };
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(Some(lease))
    }

    async fn claim_due_schedule_occurrences(
        &self,
        now: DateTime<Utc>,
        holder: &str,
        lease_for: Duration,
        limit: usize,
    ) -> Result<Vec<ScheduleDispatchLease>, CoreError> {
        Component::validate(holder, "schedule dispatcher")?;
        if lease_for.is_zero()
            || lease_for > MAX_SCHEDULE_DISPATCH_LEASE
            || limit == 0
            || limit > MAX_SCHEDULE_DISPATCH_BATCH
        {
            return Err(CoreError::InvalidCommand {
                reason: "schedule dispatcher bounds are invalid".into(),
            });
        }
        let lease_delta =
            ChronoDuration::from_std(lease_for).map_err(|_| CoreError::InvalidCommand {
                reason: "schedule lease is invalid".into(),
            })?;
        let lease_expires_at =
            now.checked_add_signed(lease_delta)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "schedule lease is invalid".into(),
                })?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let mut leases = Vec::with_capacity(limit.min(16));
        while leases.len() < limit {
            let row = sqlx::query(
                "SELECT schedules.organization_id, schedules.project_id, schedules.environment,
                        schedules.schedule_id, schedules.workflow_id, schedules.target_kind,
                        schedules.target_value,
                        schedules.spec_json, schedules.revision, schedules.status,
                        schedules.next_run_at, schedules.last_occurrence_at,
                        schedules.created_at, schedules.updated_at, schedules.claim_token,
                        COALESCE(occurrences.occurrence_at, schedules.next_run_at) AS occurrence_at,
                        COALESCE(occurrences.explicit_backfill, FALSE) AS explicit_backfill,
                        COALESCE(occurrences.admission_deferred, FALSE) AS admission_deferred,
                        occurrences.manual_trigger_id,
                        (SELECT buffered.occurrence_at
                         FROM flektor_workflow_schedule_occurrences AS buffered
                         WHERE buffered.organization_id = schedules.organization_id
                           AND buffered.project_id = schedules.project_id
                           AND buffered.environment = schedules.environment
                           AND buffered.schedule_id = schedules.schedule_id
                           AND buffered.status = 'buffered'
                         ORDER BY buffered.occurrence_at
                         LIMIT 1) AS buffered_occurrence_at
                 FROM flektor_workflow_schedules AS schedules
                 LEFT JOIN flektor_workflow_schedule_occurrences AS occurrences
                   ON occurrences.organization_id = schedules.organization_id
                  AND occurrences.project_id = schedules.project_id
                  AND occurrences.environment = schedules.environment
                  AND occurrences.schedule_id = schedules.schedule_id
                  AND (occurrences.occurrence_at = schedules.next_run_at
                       OR occurrences.status IN ('reserved', 'buffered'))
                 WHERE (schedules.status = 'active'
                        OR (occurrences.status IN ('reserved', 'buffered')
                            AND (occurrences.explicit_backfill
                                 OR occurrences.manual_trigger_id IS NOT NULL)))
                   AND (schedules.claim_owner IS NULL OR schedules.lease_expires_at <= $1)
                   AND (
                     (occurrences.status = 'reserved'
                      AND (occurrences.lease_expires_at IS NULL
                           OR occurrences.lease_expires_at <= $1))
                     OR (occurrences.status = 'buffered'
                      AND (occurrences.lease_expires_at IS NULL OR occurrences.lease_expires_at <= $1)
                      AND NOT EXISTS (
                          SELECT 1
                          FROM flektor_workflow_schedule_occurrences AS running_occurrences
                          JOIN flektor_executions AS executions
                            ON executions.execution_id = running_occurrences.execution_id
                           AND executions.run_id = running_occurrences.run_id
                          WHERE running_occurrences.organization_id = schedules.organization_id
                            AND running_occurrences.project_id = schedules.project_id
                            AND running_occurrences.environment = schedules.environment
                            AND running_occurrences.schedule_id = schedules.schedule_id
                            AND running_occurrences.status = 'started'
                            AND executions.status NOT IN
                                ('succeeded', 'compensated', 'failed', 'cancelled')
                      ))
                     OR (schedules.status = 'active' AND schedules.next_run_at <= $1
                         AND (occurrences.status IS NULL
                              OR (occurrences.status = 'reserved'
                                  AND (occurrences.lease_expires_at IS NULL
                                       OR occurrences.lease_expires_at <= $1))))
                   )
                 ORDER BY COALESCE(occurrences.occurrence_at, schedules.next_run_at),
                          schedules.organization_id, schedules.project_id,
                          schedules.environment, schedules.schedule_id
                 LIMIT 1
                 FOR UPDATE OF schedules SKIP LOCKED",
            )
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            let Some(row) = row else {
                break;
            };
            let occurrence_at = row
                .try_get::<DateTime<Utc>, _>("occurrence_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let buffered_occurrence_at = row
                .try_get::<Option<DateTime<Utc>>, _>("buffered_occurrence_at")
                .map_err(PostgresStorage::core_sqlx)?;
            let explicit_backfill: bool = row
                .try_get("explicit_backfill")
                .map_err(PostgresStorage::core_sqlx)?;
            let admission_deferred: bool = row
                .try_get("admission_deferred")
                .map_err(PostgresStorage::core_sqlx)?;
            let manual_trigger_id: Option<String> = row
                .try_get("manual_trigger_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let previous_token = row
                .try_get::<i64, _>("claim_token")
                .map_err(PostgresStorage::core_sqlx)?;
            let mut schedule = Self::record_from_row(row)?;
            let fencing_token = previous_token
                .checked_add(1)
                .and_then(|token| u64::try_from(token).ok())
                .ok_or(CoreError::InvalidFencing)?;
            let stored_token =
                i64::try_from(fencing_token).map_err(|_| CoreError::InvalidFencing)?;
            let updated = sqlx::query(
                "UPDATE flektor_workflow_schedules
                 SET claim_owner = $5, claim_token = $6, lease_expires_at = $7
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND schedule_id = $4
                   AND (claim_owner IS NULL OR lease_expires_at <= $8)",
            )
            .bind(&schedule.scope.organization_id)
            .bind(&schedule.scope.project_id)
            .bind(&schedule.scope.environment)
            .bind(&schedule.schedule_id)
            .bind(holder)
            .bind(stored_token)
            .bind(lease_expires_at)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?
            .rows_affected();
            if updated != 1 {
                return Err(CoreError::InvalidFencing);
            }
            let occurrence_row = sqlx::query(
                "INSERT INTO flektor_workflow_schedule_occurrences
                    (organization_id, project_id, environment, schedule_id, occurrence_at,
                     status, workflow_id, target_kind, target_value, schedule_revision, spec_json,
                     claim_owner, claim_token, lease_expires_at, created_at, updated_at)
                 VALUES ($1, $2, $3, $4, $5, 'reserved', $6, $7, $8, $9, $10, $11, $12, $13, $14, $14)
                 ON CONFLICT (organization_id, project_id, environment, schedule_id, occurrence_at)
                 DO UPDATE SET claim_owner = EXCLUDED.claim_owner,
                     claim_token = EXCLUDED.claim_token,
                     lease_expires_at = EXCLUDED.lease_expires_at,
                     updated_at = EXCLUDED.updated_at
                 WHERE flektor_workflow_schedule_occurrences.status IN ('reserved', 'buffered')
                   AND (flektor_workflow_schedule_occurrences.lease_expires_at IS NULL
                        OR flektor_workflow_schedule_occurrences.lease_expires_at <= $13)
                 RETURNING status, workflow_id, target_kind, target_value, schedule_revision,
                           spec_json, resolved_version",
            )
            .bind(&schedule.scope.organization_id)
            .bind(&schedule.scope.project_id)
            .bind(&schedule.scope.environment)
            .bind(&schedule.schedule_id)
            .bind(occurrence_at)
            .bind(&schedule.workflow_id)
            .bind(Self::target_kind(&schedule.target))
            .bind(Self::target_value(&schedule.target))
            .bind(i64::try_from(schedule.revision).map_err(|_| {
                CoreError::InvalidCommand { reason: "schedule revision exceeds storage bounds".into() }
            })?)
            .bind(Json(schedule.spec.clone()))
            .bind(holder)
            .bind(stored_token)
            .bind(lease_expires_at)
            .bind(now)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?
            .ok_or(CoreError::InvalidFencing)?;
            let snapshot_status: String = occurrence_row
                .try_get("status")
                .map_err(PostgresStorage::core_sqlx)?;
            let resolved_version: Option<String> = occurrence_row
                .try_get("resolved_version")
                .map_err(PostgresStorage::core_sqlx)?;
            schedule.workflow_id = occurrence_row
                .try_get("workflow_id")
                .map_err(PostgresStorage::core_sqlx)?;
            schedule.target = Self::target_from_row(
                occurrence_row
                    .try_get("target_kind")
                    .map_err(PostgresStorage::core_sqlx)?,
                occurrence_row
                    .try_get("target_value")
                    .map_err(PostgresStorage::core_sqlx)?,
            )?;
            schedule.revision = occurrence_row
                .try_get::<i64, _>("schedule_revision")
                .map_err(PostgresStorage::core_sqlx)?
                .try_into()
                .map_err(|_| CoreError::Store {
                    reason: "schedule revision is invalid".into(),
                })?;
            schedule.spec = occurrence_row
                .try_get::<Json<Value>, _>("spec_json")
                .map_err(PostgresStorage::core_sqlx)?
                .0;
            leases.push(ScheduleDispatchLease {
                schedule,
                occurrence_at,
                lease_owner: holder.to_owned(),
                fencing_token,
                lease_expires_at,
                buffered: snapshot_status == "buffered",
                admission_deferred,
                buffered_occurrence_at,
                explicit_backfill,
                advance_schedule: !explicit_backfill && manual_trigger_id.is_none(),
                manual_trigger_id,
                resolved_version,
            });
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(leases)
    }

    async fn running_schedule_executions(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Vec<ExecutionRef>, CoreError> {
        scope.validate()?;
        Self::validate_schedule_id(schedule_id)?;
        let rows = sqlx::query(
            "SELECT occurrences.execution_id, occurrences.run_id
             FROM flektor_workflow_schedule_occurrences AS occurrences
             JOIN flektor_executions AS executions
               ON executions.execution_id = occurrences.execution_id
              AND executions.run_id = occurrences.run_id
             WHERE occurrences.organization_id = $1 AND occurrences.project_id = $2
               AND occurrences.environment = $3 AND occurrences.schedule_id = $4
               AND occurrences.status = 'started'
               AND executions.status NOT IN ('succeeded', 'compensated', 'failed', 'cancelled')
             ORDER BY occurrences.occurrence_at
             LIMIT 4096",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let execution_id: String = row
                    .try_get("execution_id")
                    .map_err(PostgresStorage::core_sqlx)?;
                let run_id: String = row.try_get("run_id").map_err(PostgresStorage::core_sqlx)?;
                ExecutionRef::new(execution_id, run_id)
            })
            .collect()
    }

    async fn latest_succeeded_schedule_execution(
        &self,
        scope: &ProductScope,
        schedule_id: &str,
    ) -> Result<Option<SuccessfulScheduleExecution>, CoreError> {
        scope.validate()?;
        Self::validate_schedule_id(schedule_id)?;
        let row = sqlx::query(
            "SELECT occurrences.execution_id, occurrences.run_id, executions.finished_at
             FROM flektor_workflow_schedule_occurrences AS occurrences
             JOIN flektor_executions AS executions
               ON executions.execution_id = occurrences.execution_id
              AND executions.run_id = occurrences.run_id
             WHERE occurrences.organization_id = $1 AND occurrences.project_id = $2
               AND occurrences.environment = $3 AND occurrences.schedule_id = $4
               AND occurrences.status = 'started' AND executions.status = 'succeeded'
               AND executions.finished_at IS NOT NULL
             ORDER BY executions.finished_at DESC, occurrences.occurrence_at DESC
             LIMIT 1",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(schedule_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let execution_id: String = row
                .try_get("execution_id")
                .map_err(PostgresStorage::core_sqlx)?;
            let run_id: String = row.try_get("run_id").map_err(PostgresStorage::core_sqlx)?;
            let finished_at: DateTime<Utc> = row
                .try_get("finished_at")
                .map_err(PostgresStorage::core_sqlx)?;
            Ok(SuccessfulScheduleExecution {
                execution: ExecutionRef::new(execution_id, run_id)?,
                finished_at,
            })
        })
        .transpose()
    }

    async fn record_schedule_occurrence_resolution(
        &self,
        lease: &ScheduleDispatchLease,
        resolved_version: &str,
        now: DateTime<Utc>,
    ) -> Result<String, CoreError> {
        lease.schedule.scope.validate()?;
        Self::validate_schedule_id(&lease.schedule.schedule_id)?;
        if resolved_version.trim().is_empty() || resolved_version.len() > 128 {
            return Err(CoreError::InvalidCommand {
                reason: "resolved schedule version is invalid".into(),
            });
        }
        let token = i64::try_from(lease.fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        sqlx::query_scalar(
            "UPDATE flektor_workflow_schedule_occurrences
             SET resolved_version = COALESCE(resolved_version, $7), updated_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND claim_owner = $6 AND claim_token = $9
               AND lease_expires_at > $8 AND status IN ('reserved', 'buffered')
             RETURNING resolved_version",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(lease.occurrence_at)
        .bind(&lease.lease_owner)
        .bind(resolved_version)
        .bind(now)
        .bind(token)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or(CoreError::InvalidFencing)
    }

    async fn settle_schedule_occurrence(
        &self,
        lease: &ScheduleDispatchLease,
        now: DateTime<Utc>,
        next_run_at: Option<DateTime<Utc>>,
        disposition: ScheduleOccurrenceDisposition,
    ) -> Result<(), CoreError> {
        lease.schedule.scope.validate()?;
        Self::validate_schedule_id(&lease.schedule.schedule_id)?;
        let (status, skip_reason, execution, resolved_version) = match disposition {
            ScheduleOccurrenceDisposition::Started {
                execution,
                resolved_version,
            } => {
                execution.validate()?;
                ("started", None, Some(execution), Some(resolved_version))
            }
            ScheduleOccurrenceDisposition::Skipped {
                reason,
                resolved_version,
            } => (
                "skipped",
                Some(
                    serde_json::to_string(&reason).map_err(|_| CoreError::Store {
                        reason: "schedule skip reason is invalid".into(),
                    })?,
                ),
                None,
                resolved_version,
            ),
            ScheduleOccurrenceDisposition::Buffered => ("buffered", None, None, None),
        };
        let token = i64::try_from(lease.fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let updated = sqlx::query(
            "UPDATE flektor_workflow_schedule_occurrences
             SET status = $7, skip_reason = $8, execution_id = $9, run_id = $10,
                 resolved_version = COALESCE(resolved_version, $11),
                 claim_owner = NULL, lease_expires_at = NULL,
                 updated_at = $12
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND claim_owner = $6 AND claim_token = $13
               AND lease_expires_at > $12 AND status IN ('reserved', 'buffered')",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(lease.occurrence_at)
        .bind(&lease.lease_owner)
        .bind(status)
        .bind(skip_reason)
        .bind(execution.as_ref().map(|value| value.execution_id.as_str()))
        .bind(execution.as_ref().map(|value| value.run_id.as_str()))
        .bind(resolved_version)
        .bind(now)
        .bind(token)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        let schedule_updated = sqlx::query(
            "UPDATE flektor_workflow_schedules
                 SET next_run_at = CASE
                     WHEN $12 AND status = 'active' AND revision = $8 THEN $5
                     ELSE next_run_at
                 END,
                 last_occurrence_at = CASE
                     WHEN $9 THEN GREATEST(COALESCE(last_occurrence_at, $6), $6)
                     ELSE last_occurrence_at
                 END,
                 claim_owner = NULL, lease_expires_at = NULL, updated_at = $7
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND claim_owner = $10 AND claim_token = $11",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(next_run_at)
        .bind(lease.occurrence_at)
        .bind(now)
        .bind(
            i64::try_from(lease.schedule.revision).map_err(|_| CoreError::InvalidCommand {
                reason: "schedule revision exceeds storage bounds".into(),
            })?,
        )
        .bind(status != "buffered" && lease.advance_schedule)
        .bind(&lease.lease_owner)
        .bind(token)
        .bind(!lease.buffered && lease.advance_schedule)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if schedule_updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)
    }

    async fn defer_schedule_occurrence_for_admission(
        &self,
        lease: &ScheduleDispatchLease,
        now: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        lease.schedule.scope.validate()?;
        Self::validate_schedule_id(&lease.schedule.schedule_id)?;
        let token = i64::try_from(lease.fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let admission_deferred = sqlx::query_scalar::<_, bool>(
            "SELECT admission_deferred
             FROM flektor_workflow_schedule_occurrences
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND claim_owner = $6 AND claim_token = $7
               AND lease_expires_at > $8 AND status IN ('reserved', 'buffered')
             FOR UPDATE",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(lease.occurrence_at)
        .bind(&lease.lease_owner)
        .bind(token)
        .bind(now)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or(CoreError::InvalidFencing)?;
        let occurrence_updated = sqlx::query(
            "UPDATE flektor_workflow_schedule_occurrences
             SET admission_deferred = TRUE, claim_owner = NULL, lease_expires_at = NULL,
                 updated_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND claim_owner = $6 AND claim_token = $7
               AND lease_expires_at > $8 AND status IN ('reserved', 'buffered')",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(lease.occurrence_at)
        .bind(&lease.lease_owner)
        .bind(token)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        let schedule_released = sqlx::query(
            "UPDATE flektor_workflow_schedules
             SET claim_owner = NULL, lease_expires_at = NULL
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND claim_owner = $5 AND claim_token = $6",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(&lease.lease_owner)
        .bind(token)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if occurrence_updated != 1 || schedule_released != 1 {
            return Err(CoreError::InvalidFencing);
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(!admission_deferred)
    }

    async fn release_schedule_occurrence(
        &self,
        lease: &ScheduleDispatchLease,
    ) -> Result<(), CoreError> {
        lease.schedule.scope.validate()?;
        Self::validate_schedule_id(&lease.schedule.schedule_id)?;
        let token = i64::try_from(lease.fencing_token).map_err(|_| CoreError::InvalidFencing)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let released = sqlx::query(
            "UPDATE flektor_workflow_schedule_occurrences
             SET claim_owner = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND occurrence_at = $5
               AND status IN ('reserved', 'buffered')
               AND claim_owner = $6 AND claim_token = $7",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(lease.occurrence_at)
        .bind(&lease.lease_owner)
        .bind(token)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        let schedule_released = sqlx::query(
            "UPDATE flektor_workflow_schedules
             SET claim_owner = NULL, lease_expires_at = NULL
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND schedule_id = $4 AND claim_owner = $5 AND claim_token = $6",
        )
        .bind(&lease.schedule.scope.organization_id)
        .bind(&lease.schedule.scope.project_id)
        .bind(&lease.schedule.scope.environment)
        .bind(&lease.schedule.schedule_id)
        .bind(&lease.lease_owner)
        .bind(token)
        .execute(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if released != 1 || schedule_released != 1 {
            return Err(CoreError::InvalidFencing);
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)
    }
}
