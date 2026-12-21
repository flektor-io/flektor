use sqlx::postgres::PgRow as PostgresPgRow;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{
    context::ExecutionRef, state::ScopeRetentionPolicy, workflow::WorkflowStatus,
};
use flektor_contracts::ports::{
    ARCHIVE_MANIFEST_VERSION, ArchiveManifest, ArchiveStorePort, ArtifactRef, ProductScope,
};
pub use flektor_contracts::ports::{
    ArchiveBlockReason, ArchiveClaim, ArchiveClaimRequest, ArchiveHoldReceipt, ArchiveHoldRequest,
    ArchiveLease, ArchivePolicyWrite, ArchivePurgeReceipt, ArchivePurgeRequest, ArchiveQuery,
    ArchiveQueryCursor, ArchiveQueryPage, ArchiveReadLeaseRequest, ArchiveRestoreReceipt,
    ArchiveRestoreRequest, ArchiveStoreError, ArchivedExecution, ArchivedExecutionSummary,
    PurgeBlocker, ScopeRetentionPolicyReceipt, ScopeRetentionPolicyState,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, QueryBuilder, Row, types::Json};

use crate::storage_postgres_implementation::{PostgresStorage, PostgresStorageError};

pub type PostgresArchiveError = ArchiveStoreError;

const MAX_ARCHIVE_LEASE: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub struct PostgresArchiveStore {
    storage: PostgresStorage,
}

impl PostgresArchiveStore {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    pub async fn scope_policy(
        &self,
        scope: &ProductScope,
    ) -> Result<Option<ScopeRetentionPolicyState>, PostgresArchiveError> {
        scope
            .validate()
            .map_err(|_| PostgresArchiveError::InvalidRequest)?;
        let row = sqlx::query(
            "SELECT revision, policy_json FROM flektor_scope_retention_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        row.map(|row| {
            let revision = row
                .try_get::<i64, _>("revision")
                .map_err(|_| PostgresArchiveError::Storage)?;
            let policy = row
                .try_get::<Json<Value>, _>("policy_json")
                .map_err(|_| PostgresArchiveError::Storage)?
                .0;
            let policy: ScopeRetentionPolicy =
                serde_json::from_value(policy).map_err(|_| PostgresArchiveError::Storage)?;
            let revision = u64::try_from(revision).map_err(|_| PostgresArchiveError::Storage)?;
            Ok(ScopeRetentionPolicyState { revision, policy })
        })
        .transpose()
    }

    pub async fn write_scope_policy(
        &self,
        request: ArchivePolicyWrite,
        now: DateTime<Utc>,
    ) -> Result<ScopeRetentionPolicyReceipt, PostgresArchiveError> {
        let policy = request.policy.normalize()?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > 256
            || request
                .expected_revision
                .is_some_and(|revision| revision > i64::MAX as u64)
        {
            return Err(PostgresArchiveError::InvalidRequest);
        }
        let fingerprint = Self::policy_fingerprint(&policy, request.expected_revision)?;
        let scope = policy.scope.clone();
        let policy_json =
            serde_json::to_value(&policy).map_err(|_| PostgresArchiveError::Storage)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        let existing_receipt = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_scope_retention_policy_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if let Some(row) = existing_receipt {
            let stored_fingerprint: String = row
                .try_get("fingerprint")
                .map_err(|_| PostgresArchiveError::Storage)?;
            if stored_fingerprint != fingerprint {
                return Err(PostgresArchiveError::RevisionConflict);
            }
            let receipt: ScopeRetentionPolicyReceipt = serde_json::from_value(
                row.try_get::<Json<Value>, _>("receipt_json")
                    .map_err(|_| PostgresArchiveError::Storage)?
                    .0,
            )
            .map_err(|_| PostgresArchiveError::Storage)?;
            transaction
                .commit()
                .await
                .map_err(|_| PostgresArchiveError::Storage)?;
            return Ok(receipt);
        }

        let current_revision = sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM flektor_scope_retention_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        let current_revision = current_revision
            .map(u64::try_from)
            .transpose()
            .map_err(|_| PostgresArchiveError::Storage)?;
        if current_revision != request.expected_revision {
            return Err(PostgresArchiveError::RevisionConflict);
        }
        let revision = current_revision
            .unwrap_or_default()
            .checked_add(1)
            .filter(|revision| *revision <= i64::MAX as u64)
            .ok_or(PostgresArchiveError::InvalidRequest)?;
        match current_revision {
            Some(current) => {
                let updated = sqlx::query(
                    "UPDATE flektor_scope_retention_policies
                     SET revision = $4, policy_json = $5, updated_at = $6
                     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                       AND revision = $7",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(i64::try_from(revision).map_err(|_| PostgresArchiveError::InvalidRequest)?)
                .bind(Json(policy_json))
                .bind(now)
                .bind(i64::try_from(current).map_err(|_| PostgresArchiveError::InvalidRequest)?)
                .execute(&mut *transaction)
                .await
                .map_err(|_| PostgresArchiveError::Storage)?;
                if updated.rows_affected() != 1 {
                    return Err(PostgresArchiveError::RevisionConflict);
                }
            }
            None => {
                sqlx::query(
                    "INSERT INTO flektor_scope_retention_policies
                     (organization_id, project_id, environment, revision, policy_json, updated_at)
                     VALUES ($1, $2, $3, $4, $5, $6)",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(i64::try_from(revision).map_err(|_| PostgresArchiveError::InvalidRequest)?)
                .bind(Json(policy_json))
                .bind(now)
                .execute(&mut *transaction)
                .await
                .map_err(|error| match error {
                    sqlx::Error::Database(database)
                        if database.code().as_deref() == Some("23505") =>
                    {
                        PostgresArchiveError::RevisionConflict
                    }
                    _ => PostgresArchiveError::Storage,
                })?;
            }
        }
        let receipt = ScopeRetentionPolicyReceipt {
            command_id: request.command_id.clone(),
            fingerprint: fingerprint.clone(),
            revision,
            policy,
        };
        let receipt_json =
            serde_json::to_value(&receipt).map_err(|_| PostgresArchiveError::Storage)?;
        sqlx::query(
            "INSERT INTO flektor_scope_retention_policy_receipts
             (organization_id, project_id, environment, command_id, fingerprint, revision,
              receipt_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&request.command_id)
        .bind(&fingerprint)
        .bind(i64::try_from(revision).map_err(|_| PostgresArchiveError::InvalidRequest)?)
        .bind(Json(receipt_json))
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(receipt)
    }

    pub async fn claim_archive(
        &self,
        request: ArchiveClaimRequest<'_>,
    ) -> Result<ArchiveClaim, PostgresArchiveError> {
        let ArchiveClaimRequest {
            scope,
            execution,
            owner_id,
            lease_duration,
            max_concurrent_per_scope,
            max_exports_per_minute,
            expected_policy_revision,
            now,
        } = request;
        scope
            .validate()
            .map_err(|_| PostgresArchiveError::InvalidRequest)?;
        execution
            .validate()
            .map_err(|_| PostgresArchiveError::InvalidRequest)?;
        if owner_id.trim().is_empty()
            || lease_duration.is_zero()
            || lease_duration > MAX_ARCHIVE_LEASE
            || max_concurrent_per_scope == 0
            || max_exports_per_minute == 0
        {
            return Err(PostgresArchiveError::InvalidRequest);
        }
        let lease_expiry = now
            .checked_add_signed(
                ChronoDuration::from_std(lease_duration)
                    .map_err(|_| PostgresArchiveError::InvalidRequest)?,
            )
            .ok_or(PostgresArchiveError::InvalidRequest)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        let current_policy_revision = sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM flektor_scope_retention_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 FOR SHARE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| PostgresArchiveError::Storage)?
        .unwrap_or_default();
        if current_policy_revision != expected_policy_revision {
            return Err(PostgresArchiveError::StalePolicy);
        }
        let execution_row = sqlx::query(
            "SELECT status, revision FROM flektor_executions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?
        .ok_or(PostgresArchiveError::Blocked(
            ArchiveBlockReason::ExecutionNotFound,
        ))?;
        let status: String = execution_row
            .try_get("status")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let revision: i64 = execution_row
            .try_get("revision")
            .map_err(|_| PostgresArchiveError::Storage)?;
        if !matches!(
            status.parse::<WorkflowStatus>(),
            Ok(WorkflowStatus::Succeeded
                | WorkflowStatus::Compensated
                | WorkflowStatus::Failed
                | WorkflowStatus::Cancelled)
        ) {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::ExecutionNotTerminal,
            ));
        }
        Self::check_obligations(&mut transaction, scope, execution, now).await?;
        let (first_sequence, last_sequence) =
            Self::journal_range(&mut transaction, execution).await?;
        let archive_id = Self::archive_id(scope, execution, revision, current_policy_revision)?;
        let existing = sqlx::query(
            "SELECT state, archive_id, fence, lease_owner, lease_expires_at, revision,
                    policy_revision, created_at, manifest_digest, manifest_json,
                    manifest_artifact_json, read_point, archived_at
             FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if let Some(row) = existing {
            let state: String = row
                .try_get("state")
                .map_err(|_| PostgresArchiveError::Storage)?;
            if matches!(state.as_str(), "archived" | "purged") {
                let archived = Self::decode_archive_row(&row)?;
                transaction
                    .commit()
                    .await
                    .map_err(|_| PostgresArchiveError::Storage)?;
                return Ok(ArchiveClaim::Archived(Box::new(archived)));
            }
            let lease_owner: Option<String> = row
                .try_get("lease_owner")
                .map_err(|_| PostgresArchiveError::Storage)?;
            let lease_expires_at: Option<DateTime<Utc>> = row
                .try_get("lease_expires_at")
                .map_err(|_| PostgresArchiveError::Storage)?;
            if lease_expires_at.is_some_and(|expires| expires > now)
                && lease_owner.as_deref() != Some(owner_id)
            {
                return Err(PostgresArchiveError::LeaseBusy);
            }
            let fence = row
                .try_get::<i64, _>("fence")
                .map_err(|_| PostgresArchiveError::Storage)?
                .checked_add(1)
                .ok_or(PostgresArchiveError::InvalidRequest)?;
            let created_at = row
                .try_get("created_at")
                .map_err(|_| PostgresArchiveError::Storage)?;
            sqlx::query(
                "UPDATE flektor_archives SET archive_id = $6, revision = $7,
                    policy_revision = $8, fence = $9, lease_owner = $10,
                    lease_expires_at = $11, updated_at = $12
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(&archive_id)
            .bind(revision)
            .bind(
                i64::try_from(current_policy_revision)
                    .map_err(|_| PostgresArchiveError::InvalidRequest)?,
            )
            .bind(fence)
            .bind(owner_id)
            .bind(lease_expiry)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
            transaction
                .commit()
                .await
                .map_err(|_| PostgresArchiveError::Storage)?;
            return Ok(ArchiveClaim::Lease(ArchiveLease {
                scope: scope.clone(),
                execution: execution.clone(),
                archive_id,
                owner_id: owner_id.to_owned(),
                fence: u64::try_from(fence).map_err(|_| PostgresArchiveError::InvalidRequest)?,
                revision,
                policy_revision: current_policy_revision,
                first_sequence,
                last_sequence,
                created_at,
            }));
        }
        let concurrent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND state = 'exporting' AND lease_expires_at > $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(now)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        let recent: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND updated_at >= $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(now - ChronoDuration::minutes(1))
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if concurrent >= i64::from(max_concurrent_per_scope)
            || recent >= i64::from(max_exports_per_minute)
        {
            return Err(PostgresArchiveError::QuotaExceeded);
        }
        sqlx::query(
            "INSERT INTO flektor_archives
             (organization_id, project_id, environment, execution_id, run_id, archive_id,
              state, revision, policy_revision, fence, lease_owner, lease_expires_at,
              updated_at, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, 'exporting', $7, $8, 1, $9, $10, $11, $11)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&archive_id)
        .bind(revision)
        .bind(
            i64::try_from(current_policy_revision)
                .map_err(|_| PostgresArchiveError::InvalidRequest)?,
        )
        .bind(owner_id)
        .bind(lease_expiry)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|error| match error {
            sqlx::Error::Database(database) if database.code().as_deref() == Some("23505") => {
                PostgresArchiveError::LeaseBusy
            }
            _ => PostgresArchiveError::Storage,
        })?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(ArchiveClaim::Lease(ArchiveLease {
            scope: scope.clone(),
            execution: execution.clone(),
            archive_id,
            owner_id: owner_id.to_owned(),
            fence: 1,
            revision,
            policy_revision: current_policy_revision,
            first_sequence,
            last_sequence,
            created_at: now,
        }))
    }

    pub async fn record_archive(
        &self,
        lease: &ArchiveLease,
        manifest: ArchiveManifest,
        manifest_artifact: ArtifactRef,
        archive_keep: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<ArchivedExecution, PostgresArchiveError> {
        manifest
            .validate()
            .map_err(|_| PostgresArchiveError::InvalidRequest)?;
        manifest_artifact
            .validate()
            .map_err(|_| PostgresArchiveError::InvalidRequest)?;
        if manifest.archive_id != lease.archive_id
            || manifest.scope != lease.scope
            || manifest.execution != lease.execution
            || manifest.journal_start != lease.first_sequence
            || manifest.journal_end != lease.last_sequence
            || manifest_artifact.byte_size == 0
        {
            return Err(PostgresArchiveError::InvalidRequest);
        }
        let expiry = archive_keep
            .map(|keep| {
                ChronoDuration::from_std(keep)
                    .map_err(|_| PostgresArchiveError::InvalidRequest)
                    .and_then(|duration| {
                        manifest
                            .created_at
                            .checked_add_signed(duration)
                            .ok_or(PostgresArchiveError::InvalidRequest)
                    })
            })
            .transpose()?;
        let manifest_json =
            serde_json::to_value(&manifest).map_err(|_| PostgresArchiveError::Storage)?;
        let artifact_json =
            serde_json::to_value(&manifest_artifact).map_err(|_| PostgresArchiveError::Storage)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        let current_policy_revision = sqlx::query_scalar::<_, i64>(
            "SELECT revision FROM flektor_scope_retention_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 FOR SHARE",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| PostgresArchiveError::Storage)?
        .unwrap_or_default();
        if current_policy_revision != lease.policy_revision {
            return Err(PostgresArchiveError::StalePolicy);
        }
        let revision: Option<i64> = sqlx::query_scalar(
            "SELECT revision FROM flektor_executions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(lease.execution.execution_id.as_str())
        .bind(lease.execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if revision != Some(lease.revision) {
            return Err(PostgresArchiveError::StaleLease);
        }
        Self::check_obligations(&mut transaction, &lease.scope, &lease.execution, now).await?;
        let updated = sqlx::query(
            "UPDATE flektor_archives SET state = 'archived', lease_owner = NULL,
                lease_expires_at = NULL, manifest_digest = $7, manifest_json = $8,
                manifest_artifact_json = $9, read_point = $10,
                archive_keep_expires_at = $11, archived_at = $12,
                last_verified_at = $12, updated_at = $12
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state = 'exporting'
               AND fence = $6 AND lease_owner = $13 AND lease_expires_at > $12
               AND policy_revision = $14",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(lease.execution.execution_id.as_str())
        .bind(lease.execution.run_id.as_str())
        .bind(i64::try_from(lease.fence).map_err(|_| PostgresArchiveError::StaleLease)?)
        .bind(&manifest.checksum)
        .bind(Json(manifest_json))
        .bind(Json(artifact_json))
        .bind(i64::try_from(lease.last_sequence).map_err(|_| PostgresArchiveError::InvalidRequest)?)
        .bind(expiry)
        .bind(now)
        .bind(&lease.owner_id)
        .bind(i64::try_from(lease.policy_revision).map_err(|_| PostgresArchiveError::StaleLease)?)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if updated.rows_affected() != 1 {
            return Err(PostgresArchiveError::StaleLease);
        }
        sqlx::query(
            "UPDATE flektor_execution_index SET archived_at = $6
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(lease.execution.execution_id.as_str())
        .bind(lease.execution.run_id.as_str())
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(ArchivedExecution {
            archive_id: lease.archive_id.clone(),
            manifest_digest: manifest.checksum.clone(),
            manifest,
            manifest_artifact,
            read_point: lease.last_sequence,
            archived_at: now,
        })
    }

    pub async fn release_archive_lease(
        &self,
        lease: &ArchiveLease,
        now: DateTime<Utc>,
    ) -> Result<(), PostgresArchiveError> {
        sqlx::query(
            "UPDATE flektor_archives SET lease_owner = NULL, lease_expires_at = NULL,
                updated_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state = 'exporting'
               AND fence = $6 AND lease_owner = $7",
        )
        .bind(&lease.scope.organization_id)
        .bind(&lease.scope.project_id)
        .bind(&lease.scope.environment)
        .bind(lease.execution.execution_id.as_str())
        .bind(lease.execution.run_id.as_str())
        .bind(i64::try_from(lease.fence).map_err(|_| PostgresArchiveError::StaleLease)?)
        .bind(&lease.owner_id)
        .bind(now)
        .execute(self.storage.pool())
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(())
    }

    async fn check_obligations(
        connection: &mut sqlx::PgConnection,
        scope: &ProductScope,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<(), PostgresArchiveError> {
        let pending_outbox: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_outbox {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::PendingOutbox,
            ));
        }
        let pending_receipt: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_scoped_control_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND receipt IS NULL)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_receipt {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::PendingControlReceipt,
            ));
        }
        let pending_activation: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_durable_activations
             WHERE state NOT IN ('completed', 'failed', 'cancelled', 'semantic_committed')
               AND (record_json #>> '{intent,correlationId}' IS NULL
                    OR record_json #>> '{intent,correlationId}' = ''
                    OR record_json #>> '{intent,correlationId}' = $1))",
        )
        .bind(execution.execution_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_activation {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::PendingActivation,
            ));
        }
        let pending_release: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_flow_control_releases
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_release {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::PendingFlowControlRelease,
            ));
        }
        let active_claim: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND expires_at > $3)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(now)
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if active_claim {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::ActiveNodeClaim,
            ));
        }
        Ok(())
    }

    async fn purge_blockers_on(
        connection: &mut sqlx::PgConnection,
        scope: &ProductScope,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<Vec<PurgeBlocker>, PostgresArchiveError> {
        let mut blockers = Vec::with_capacity(7);
        let pending_outbox: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_outbox {
            blockers.push(PurgeBlocker::OutboxUnconfirmed);
        }
        let pending_activation: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_durable_activations
             WHERE state NOT IN ('completed', 'failed', 'cancelled', 'semantic_committed')
               AND (record_json #>> '{intent,correlationId}' IS NULL
                    OR record_json #>> '{intent,correlationId}' = ''
                    OR record_json #>> '{intent,correlationId}' = $1))",
        )
        .bind(execution.execution_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_activation {
            blockers.push(PurgeBlocker::ActivationRequired);
        }
        let pending_receipt: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_scoped_control_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND receipt IS NULL)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if pending_receipt {
            blockers.push(PurgeBlocker::ReceiptRequired);
        }
        let live_reference: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_execution_index
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND parent_execution_id = $4 AND parent_run_id = $5)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if live_reference {
            blockers.push(PurgeBlocker::LiveReference);
        }
        let replay_pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_flow_control_releases
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL)
             OR EXISTS (SELECT 1 FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND expires_at > $3)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(now)
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if replay_pending {
            blockers.push(PurgeBlocker::ReplayPending);
        }
        let read_in_progress: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_archive_read_leases
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND expires_at > $6)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(now)
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if read_in_progress {
            blockers.push(PurgeBlocker::ReadInProgress);
        }
        let held: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_retention_holds
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND (execution_id IS NULL OR (execution_id = $4 AND run_id = $5)))",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        if held {
            blockers.push(PurgeBlocker::Hold);
        }
        blockers.sort_unstable();
        blockers.dedup();
        Ok(blockers)
    }

    async fn journal_range(
        connection: &mut sqlx::PgConnection,
        execution: &ExecutionRef,
    ) -> Result<(u64, u64), PostgresArchiveError> {
        let row = sqlx::query(
            "SELECT COUNT(*)::BIGINT AS event_count, MIN(sequence) AS first_sequence,
                    MAX(sequence) AS last_sequence
             FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| PostgresArchiveError::Storage)?;
        let event_count: i64 = row
            .try_get("event_count")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let first: Option<i64> = row
            .try_get("first_sequence")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let last: Option<i64> = row
            .try_get("last_sequence")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let (Some(first), Some(last)) = (first, last) else {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::IncompleteJournal,
            ));
        };
        if first != 0 || last.checked_add(1) != Some(event_count) {
            return Err(PostgresArchiveError::Blocked(
                ArchiveBlockReason::IncompleteJournal,
            ));
        }
        Ok((
            u64::try_from(first).map_err(|_| PostgresArchiveError::Storage)?,
            u64::try_from(last).map_err(|_| PostgresArchiveError::Storage)?,
        ))
    }

    fn decode_archive_row(row: &PostgresPgRow) -> Result<ArchivedExecution, PostgresArchiveError> {
        let archive_id = row
            .try_get("archive_id")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let manifest_digest = row
            .try_get("manifest_digest")
            .map_err(|_| PostgresArchiveError::Storage)?;
        let manifest: ArchiveManifest = serde_json::from_value(
            row.try_get::<Json<Value>, _>("manifest_json")
                .map_err(|_| PostgresArchiveError::Storage)?
                .0,
        )
        .map_err(|_| PostgresArchiveError::Storage)?;
        let manifest_artifact: ArtifactRef = serde_json::from_value(
            row.try_get::<Json<Value>, _>("manifest_artifact_json")
                .map_err(|_| PostgresArchiveError::Storage)?
                .0,
        )
        .map_err(|_| PostgresArchiveError::Storage)?;
        let read_point = u64::try_from(
            row.try_get::<i64, _>("read_point")
                .map_err(|_| PostgresArchiveError::Storage)?,
        )
        .map_err(|_| PostgresArchiveError::Storage)?;
        let archived_at = row
            .try_get::<Option<DateTime<Utc>>, _>("archived_at")
            .map_err(|_| PostgresArchiveError::Storage)?
            .ok_or(PostgresArchiveError::Storage)?;
        Ok(ArchivedExecution {
            archive_id,
            manifest_digest,
            manifest,
            manifest_artifact,
            read_point,
            archived_at,
        })
    }

    fn archive_id(
        scope: &ProductScope,
        execution: &ExecutionRef,
        revision: i64,
        policy_revision: u64,
    ) -> Result<String, PostgresArchiveError> {
        let bytes = serde_json::to_vec(&json!({
            "formatVersion": ARCHIVE_MANIFEST_VERSION,
            "scope": scope,
            "execution": execution,
            "revision": revision,
            "policyRevision": policy_revision,
        }))
        .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(format!("arc_{}", hex::encode(Sha256::digest(bytes))))
    }

    fn policy_fingerprint(
        policy: &ScopeRetentionPolicy,
        expected_revision: Option<u64>,
    ) -> Result<String, PostgresArchiveError> {
        let bytes = serde_json::to_vec(&(policy, expected_revision))
            .map_err(|_| PostgresArchiveError::Storage)?;
        Ok(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
    }
}

impl From<PostgresStorageError> for PostgresArchiveError {
    fn from(_error: PostgresStorageError) -> Self {
        Self::Storage
    }
}

#[async_trait::async_trait]
impl ArchiveStorePort for PostgresArchiveStore {
    async fn scope_policy(
        &self,
        scope: &ProductScope,
    ) -> Result<Option<ScopeRetentionPolicyState>, ArchiveStoreError> {
        PostgresArchiveStore::scope_policy(self, scope).await
    }

    async fn write_scope_policy(
        &self,
        request: ArchivePolicyWrite,
        now: DateTime<Utc>,
    ) -> Result<ScopeRetentionPolicyReceipt, ArchiveStoreError> {
        PostgresArchiveStore::write_scope_policy(self, request, now).await
    }

    async fn claim_archive(
        &self,
        request: ArchiveClaimRequest<'_>,
    ) -> Result<ArchiveClaim, ArchiveStoreError> {
        PostgresArchiveStore::claim_archive(self, request).await
    }

    async fn record_archive(
        &self,
        lease: &ArchiveLease,
        manifest: ArchiveManifest,
        manifest_artifact: ArtifactRef,
        archive_keep: Option<Duration>,
        now: DateTime<Utc>,
    ) -> Result<ArchivedExecution, ArchiveStoreError> {
        PostgresArchiveStore::record_archive(
            self,
            lease,
            manifest,
            manifest_artifact,
            archive_keep,
            now,
        )
        .await
    }

    async fn release_archive_lease(
        &self,
        lease: &ArchiveLease,
        now: DateTime<Utc>,
    ) -> Result<(), ArchiveStoreError> {
        PostgresArchiveStore::release_archive_lease(self, lease, now).await
    }

    async fn archived_execution(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
    ) -> Result<Option<ArchivedExecution>, ArchiveStoreError> {
        scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        let row = sqlx::query(
            "SELECT archive_id, manifest_digest, manifest_json, manifest_artifact_json,
                    read_point, state, archived_at
             FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state IN ('archived', 'purged')",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        row.map(|row| Self::decode_archive_row(&row)).transpose()
    }

    async fn query_archives(
        &self,
        scope: &ProductScope,
        query: ArchiveQuery,
    ) -> Result<ArchiveQueryPage, ArchiveStoreError> {
        scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        query.validate()?;
        let mut builder = QueryBuilder::<Postgres>::new(
            "SELECT archive_id, execution_id, run_id, manifest_digest, archived_at,
                    purged_at, restored_at, manifest_json->>'definitionId' AS workflow_id,
                    manifest_json->>'terminalStatus' AS terminal_status
             FROM flektor_archives
             WHERE state IN ('archived', 'purged') AND archived_at IS NOT NULL
               AND organization_id = ",
        );
        builder
            .push_bind(&scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND environment = ")
            .push_bind(&scope.environment);
        if let Some(workflow_id) = query.workflow_id.as_deref() {
            builder
                .push(" AND manifest_json->>'definitionId' = ")
                .push_bind(workflow_id);
        }
        if let Some(archived_after) = query.archived_after {
            builder
                .push(" AND archived_at >= ")
                .push_bind(archived_after);
        }
        if let Some(archived_before) = query.archived_before {
            builder
                .push(" AND archived_at < ")
                .push_bind(archived_before);
        }
        if let Some(status) = query.terminal_status {
            let status = serde_json::to_value(status)
                .ok()
                .and_then(|value| value.as_str().map(str::to_owned))
                .ok_or(ArchiveStoreError::InvalidRequest)?;
            builder
                .push(" AND manifest_json->>'terminalStatus' = ")
                .push_bind(status);
        }
        if let Some(archive_id) = query.archive_id.as_deref() {
            builder.push(" AND archive_id = ").push_bind(archive_id);
        }
        if let Some(after) = query.after.as_ref() {
            builder
                .push(" AND (archived_at < ")
                .push_bind(after.archived_at)
                .push(" OR (archived_at = ")
                .push_bind(after.archived_at)
                .push(" AND archive_id < ")
                .push_bind(&after.archive_id)
                .push("))");
        }
        builder
            .push(" ORDER BY archived_at DESC, archive_id DESC LIMIT ")
            .push_bind(i64::from(query.page_size) + 1);
        let mut rows = builder
            .build()
            .fetch_all(self.storage.pool())
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let has_more = rows.len() > usize::from(query.page_size);
        if has_more {
            rows.pop();
        }
        let executions = rows
            .into_iter()
            .map(|row| {
                let terminal_status: String = row
                    .try_get("terminal_status")
                    .map_err(|_| ArchiveStoreError::Storage)?;
                Ok(ArchivedExecutionSummary {
                    archive_id: row
                        .try_get("archive_id")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                    execution: ExecutionRef::new(
                        row.try_get::<String, _>("execution_id")
                            .map_err(|_| ArchiveStoreError::Storage)?,
                        row.try_get::<String, _>("run_id")
                            .map_err(|_| ArchiveStoreError::Storage)?,
                    )
                    .map_err(|_| ArchiveStoreError::Storage)?,
                    workflow_id: row
                        .try_get("workflow_id")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                    terminal_status: serde_json::from_value(serde_json::Value::String(
                        terminal_status,
                    ))
                    .map_err(|_| ArchiveStoreError::Storage)?,
                    archived_at: row
                        .try_get("archived_at")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                    purged_at: row
                        .try_get("purged_at")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                    restored_at: row
                        .try_get("restored_at")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                    manifest_digest: row
                        .try_get("manifest_digest")
                        .map_err(|_| ArchiveStoreError::Storage)?,
                })
            })
            .collect::<Result<Vec<_>, ArchiveStoreError>>()?;
        let next = if has_more {
            executions.last().map(|entry| ArchiveQueryCursor {
                archived_at: entry.archived_at,
                archive_id: entry.archive_id.clone(),
            })
        } else {
            None
        };
        Ok(ArchiveQueryPage { executions, next })
    }

    async fn acquire_archive_read_lease(
        &self,
        request: ArchiveReadLeaseRequest,
    ) -> Result<(), ArchiveStoreError> {
        request
            .scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        request
            .execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        if request.reader_id.trim().is_empty()
            || request.reader_id.len() > 128
            || request.expires_at <= request.now
            || request.expires_at - request.now > ChronoDuration::seconds(180)
        {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let state = sqlx::query_scalar::<_, String>(
            "SELECT state FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?
        .ok_or(ArchiveStoreError::NotFound)?;
        if !matches!(state.as_str(), "archived" | "purged") {
            return Err(ArchiveStoreError::NotFound);
        }
        sqlx::query(
            "INSERT INTO flektor_archive_read_leases (
                organization_id, project_id, environment, execution_id, run_id,
                reader_id, expires_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (organization_id, project_id, environment, execution_id, run_id, reader_id)
             DO UPDATE SET expires_at = EXCLUDED.expires_at",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.reader_id)
        .bind(request.expires_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| ArchiveStoreError::Storage)
    }

    async fn release_archive_read_lease(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        reader_id: &str,
    ) -> Result<(), ArchiveStoreError> {
        scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        if reader_id.trim().is_empty() || reader_id.len() > 128 {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        sqlx::query(
            "DELETE FROM flektor_archive_read_leases
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND reader_id = $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(reader_id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        Ok(())
    }

    async fn mark_archive_restored(
        &self,
        request: ArchiveRestoreRequest,
    ) -> Result<ArchiveRestoreReceipt, ArchiveStoreError> {
        request
            .scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        request
            .execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > 256
            || request.manifest_digest.trim().is_empty()
        {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let fingerprint = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(
                    &(&request.scope, &request.execution, &request.manifest_digest,)
                )
                .map_err(|_| ArchiveStoreError::Storage)?,
            ))
        );
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let existing = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_archive_restore_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        if let Some(row) = existing {
            let stored_fingerprint: String = row
                .try_get("fingerprint")
                .map_err(|_| ArchiveStoreError::Storage)?;
            if stored_fingerprint != fingerprint {
                return Err(ArchiveStoreError::CommandConflict);
            }
            let mut receipt: ArchiveRestoreReceipt = row
                .try_get::<Json<ArchiveRestoreReceipt>, _>("receipt_json")
                .map_err(|_| ArchiveStoreError::Storage)?
                .0;
            receipt.duplicate = true;
            transaction
                .commit()
                .await
                .map_err(|_| ArchiveStoreError::Storage)?;
            return Ok(receipt);
        }
        let row = sqlx::query(
            "SELECT archive_id, state, manifest_digest, restored_at
             FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?
        .ok_or(ArchiveStoreError::NotFound)?;
        let state: String = row
            .try_get("state")
            .map_err(|_| ArchiveStoreError::Storage)?;
        if !matches!(state.as_str(), "archived" | "purged") {
            return Err(ArchiveStoreError::NotFound);
        }
        let manifest_digest: String = row
            .try_get("manifest_digest")
            .map_err(|_| ArchiveStoreError::Storage)?;
        if manifest_digest != request.manifest_digest {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let archive_id: String = row
            .try_get("archive_id")
            .map_err(|_| ArchiveStoreError::Storage)?;
        let prior_restored_at = row
            .try_get::<Option<DateTime<Utc>>, _>("restored_at")
            .map_err(|_| ArchiveStoreError::Storage)?;
        let duplicate = prior_restored_at.is_some();
        let restored_at = prior_restored_at.unwrap_or(request.now);
        sqlx::query(
            "UPDATE flektor_archives SET restored_at = COALESCE(restored_at, $6), updated_at = $6
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(request.now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        let receipt = ArchiveRestoreReceipt {
            scope: request.scope.clone(),
            execution: request.execution.clone(),
            archive_id,
            command_id: request.command_id.clone(),
            fingerprint: fingerprint.clone(),
            restored_at,
            duplicate,
        };
        sqlx::query(
            "INSERT INTO flektor_archive_restore_receipts (
                organization_id, project_id, environment, execution_id, run_id,
                command_id, fingerprint, receipt_json, created_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.command_id)
        .bind(&fingerprint)
        .bind(Json(&receipt))
        .bind(request.now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        Ok(receipt)
    }

    async fn set_retention_hold(
        &self,
        request: ArchiveHoldRequest,
    ) -> Result<ArchiveHoldReceipt, ArchiveStoreError> {
        request
            .scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > 256
            || request.reason.len() > 512
            || (request.held && request.reason.trim().is_empty())
            || request
                .execution
                .as_ref()
                .is_some_and(|execution| execution.validate().is_err())
        {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let fingerprint = format!(
            "sha256:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&(
                    &request.scope,
                    &request.execution,
                    request.held,
                    &request.reason,
                ))
                .map_err(|_| ArchiveStoreError::Storage)?,
            ))
        );
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        sqlx::query("SELECT pg_advisory_xact_lock(1580001)")
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let existing = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_retention_hold_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        if let Some(row) = existing {
            let stored_fingerprint: String = row
                .try_get("fingerprint")
                .map_err(|_| ArchiveStoreError::Storage)?;
            if stored_fingerprint != fingerprint {
                return Err(ArchiveStoreError::CommandConflict);
            }
            let mut receipt: ArchiveHoldReceipt = row
                .try_get::<Json<ArchiveHoldReceipt>, _>("receipt_json")
                .map_err(|_| ArchiveStoreError::Storage)?
                .0;
            receipt.duplicate = true;
            transaction
                .commit()
                .await
                .map_err(|_| ArchiveStoreError::Storage)?;
            return Ok(receipt);
        }
        if request.held {
            let execution = request.execution.as_ref();
            sqlx::query(
                "INSERT INTO flektor_retention_holds (
                    organization_id, project_id, environment, execution_id, run_id,
                    reason, command_id, created_at
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT DO NOTHING",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(execution.map(|value| value.execution_id.as_str()))
            .bind(execution.map(|value| value.run_id.as_str()))
            .bind(&request.reason)
            .bind(&request.command_id)
            .bind(request.now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        } else {
            let execution = request.execution.as_ref();
            sqlx::query(
                "DELETE FROM flektor_retention_holds
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND ((execution_id IS NULL AND $4::TEXT IS NULL)
                     OR (execution_id = $4 AND run_id = $5))",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(execution.map(|value| value.execution_id.as_str()))
            .bind(execution.map(|value| value.run_id.as_str()))
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        }
        let receipt = ArchiveHoldReceipt {
            scope: request.scope.clone(),
            execution: request.execution,
            command_id: request.command_id.clone(),
            fingerprint: fingerprint.clone(),
            held: request.held,
            recorded_at: request.now,
            duplicate: false,
        };
        sqlx::query(
            "INSERT INTO flektor_retention_hold_receipts (
                organization_id, project_id, environment, command_id, fingerprint,
                receipt_json, created_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .bind(&fingerprint)
        .bind(Json(&receipt))
        .bind(request.now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        Ok(receipt)
    }

    async fn purge_blockers(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<Vec<PurgeBlocker>, ArchiveStoreError> {
        scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        let mut connection = self
            .storage
            .pool()
            .acquire()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let archived: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state IN ('archived', 'purged'))",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *connection)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        if !archived {
            return Err(ArchiveStoreError::NotFound);
        }
        Self::purge_blockers_on(&mut connection, scope, execution, now).await
    }

    async fn purge_archived(
        &self,
        request: ArchivePurgeRequest,
    ) -> Result<Result<ArchivePurgeReceipt, Vec<PurgeBlocker>>, ArchiveStoreError> {
        request
            .scope
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        request
            .execution
            .validate()
            .map_err(|_| ArchiveStoreError::InvalidRequest)?;
        if request.command_id.trim().is_empty()
            || request.command_id.len() > 256
            || request.manifest_digest.trim().is_empty()
            || request.verified_at > request.now
            || request.verified_within.is_zero()
            || request.verified_within > Duration::from_secs(365 * 24 * 60 * 60)
        {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let bytes =
            serde_json::to_vec(&(&request.scope, &request.execution, &request.manifest_digest))
                .map_err(|_| ArchiveStoreError::Storage)?;
        let fingerprint = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        let existing = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_archive_purge_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6 FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        if let Some(row) = existing {
            let stored_fingerprint = row
                .try_get::<String, _>("fingerprint")
                .map_err(|_| ArchiveStoreError::Storage)?;
            if stored_fingerprint != fingerprint {
                return Err(ArchiveStoreError::CommandConflict);
            }
            let mut receipt = serde_json::from_value::<ArchivePurgeReceipt>(
                row.try_get::<Json<Value>, _>("receipt_json")
                    .map_err(|_| ArchiveStoreError::Storage)?
                    .0,
            )
            .map_err(|_| ArchiveStoreError::Storage)?;
            receipt.duplicate = true;
            transaction
                .commit()
                .await
                .map_err(|_| ArchiveStoreError::Storage)?;
            return Ok(Ok(receipt));
        }
        let row = sqlx::query(
            "SELECT archive_id, state, manifest_digest, last_verified_at, purged_at
             FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?
        .ok_or(ArchiveStoreError::NotFound)?;
        let archive_id = row
            .try_get::<String, _>("archive_id")
            .map_err(|_| ArchiveStoreError::Storage)?;
        let state = row
            .try_get::<String, _>("state")
            .map_err(|_| ArchiveStoreError::Storage)?;
        let manifest_digest = row
            .try_get::<String, _>("manifest_digest")
            .map_err(|_| ArchiveStoreError::Storage)?;
        if manifest_digest != request.manifest_digest {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        let verified_at = row
            .try_get::<Option<DateTime<Utc>>, _>("last_verified_at")
            .map_err(|_| ArchiveStoreError::Storage)?
            .ok_or(ArchiveStoreError::InvalidRequest)?;
        let previous_purged_at = row
            .try_get::<Option<DateTime<Utc>>, _>("purged_at")
            .map_err(|_| ArchiveStoreError::Storage)?;
        if state == "exporting" {
            return Err(ArchiveStoreError::InvalidRequest);
        }
        if request.verified_at < verified_at
            || request.now.signed_duration_since(request.verified_at)
                > ChronoDuration::from_std(request.verified_within)
                    .map_err(|_| ArchiveStoreError::InvalidRequest)?
        {
            return Err(ArchiveStoreError::VerificationExpired);
        }
        if state != "purged" {
            let blockers = Self::purge_blockers_on(
                &mut transaction,
                &request.scope,
                &request.execution,
                request.now,
            )
            .await?;
            if !blockers.is_empty() {
                transaction
                    .commit()
                    .await
                    .map_err(|_| ArchiveStoreError::Storage)?;
                return Ok(Err(blockers));
            }
        }
        let purged_at = if state == "purged" {
            previous_purged_at.ok_or(ArchiveStoreError::Storage)?
        } else {
            let updated = sqlx::query(
                "UPDATE flektor_archives SET state = 'purged', purged_at = $6,
                    last_verified_at = $7, updated_at = $6
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5 AND state = 'archived'",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(request.execution.execution_id.as_str())
            .bind(request.execution.run_id.as_str())
            .bind(request.now)
            .bind(request.verified_at)
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
            if updated.rows_affected() != 1 {
                return Err(ArchiveStoreError::Storage);
            }
            sqlx::query(
                "DELETE FROM flektor_external_execution_journal
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(request.execution.execution_id.as_str())
            .bind(request.execution.run_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
            sqlx::query(
                "DELETE FROM flektor_executions
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5",
            )
            .bind(&request.scope.organization_id)
            .bind(&request.scope.project_id)
            .bind(&request.scope.environment)
            .bind(request.execution.execution_id.as_str())
            .bind(request.execution.run_id.as_str())
            .execute(&mut *transaction)
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
            request.now
        };
        let mut receipt = ArchivePurgeReceipt {
            scope: request.scope.clone(),
            execution: request.execution.clone(),
            archive_id,
            command_id: request.command_id.clone(),
            fingerprint: fingerprint.clone(),
            verified_at: request.verified_at,
            purged_at,
            duplicate: state == "purged",
        };
        let receipt_json =
            serde_json::to_value(&receipt).map_err(|_| ArchiveStoreError::Storage)?;
        sqlx::query(
            "INSERT INTO flektor_archive_purge_receipts
             (organization_id, project_id, environment, execution_id, run_id, command_id,
              fingerprint, receipt_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.command_id)
        .bind(&fingerprint)
        .bind(Json(receipt_json))
        .bind(request.now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| ArchiveStoreError::Storage)?;
        transaction
            .commit()
            .await
            .map_err(|_| ArchiveStoreError::Storage)?;
        receipt.duplicate = state == "purged";
        Ok(Ok(receipt))
    }
}
