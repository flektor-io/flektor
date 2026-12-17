use chrono::{DateTime, Duration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, Principal, ProductScope};
use flektor_contracts::domain::state::ScopeRetentionPolicy;
use flektor_contracts::ports::{
    BatchAction, BatchCandidate, BatchCommandReceipt, BatchControlAction, BatchControlCommand,
    BatchCursor, BatchIneligibleReason, BatchItemCompletion, BatchItemOutcome, BatchLedgerPort,
    BatchPreviewCompletion, BatchPreviewItem, BatchPreviewPage, BatchPreviewPort,
    BatchPreviewSummary, BatchReceipt, BatchSelector, BatchStartOutcome, BatchStartRequest,
    BatchState, BatchStoreError, BatchWorkClaim, BatchWorkItem, MAX_BATCH_RECOVERY_MAX_IN_FLIGHT,
    VisibilityConsistency,
};
use serde_json::Value;
use sqlx::postgres::PgRow as PostgresPgRow;
use sqlx::{Postgres, QueryBuilder, Row, postgres::PgRow, types::Json};
use std::collections::BTreeMap;

use crate::storage_postgres_implementation::PostgresStorage;

#[derive(Clone)]
pub struct PostgresBatchPreviewStore {
    storage: PostgresStorage,
}

impl PostgresBatchPreviewStore {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn validate_scope(scope: &ProductScope) -> Result<(), BatchStoreError> {
        scope.validate().map_err(|_| BatchStoreError::Unavailable)
    }

    fn action_json(action: &BatchAction) -> Result<Json<Value>, BatchStoreError> {
        serde_json::to_value(action)
            .map(Json)
            .map_err(|_| BatchStoreError::Unavailable)
    }

    fn action_from_json(action: Json<Value>) -> Result<BatchAction, BatchStoreError> {
        serde_json::from_value(action.0).map_err(|_| BatchStoreError::Unavailable)
    }

    fn map_item(row: &PostgresPgRow) -> Result<BatchPreviewItem, BatchStoreError> {
        let action_json: Option<Json<Value>> = row
            .try_get("action")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let warnings_json: Json<Value> = row
            .try_get("warnings")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let blocker_codes: Json<Vec<String>> = row
            .try_get("blocker_codes")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let reason: Option<String> = row
            .try_get("reason")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let action = action_json
            .map(|json| serde_json::from_value(json.0).map_err(|_| BatchStoreError::Unavailable))
            .transpose()?;
        let warnings =
            serde_json::from_value(warnings_json.0).map_err(|_| BatchStoreError::Unavailable)?;
        let reason = reason
            .map(|value| match value.as_str() {
                "purged" => Ok(BatchIneligibleReason::Purged),
                "stateless" => Ok(BatchIneligibleReason::Stateless),
                "active_lease" => Ok(BatchIneligibleReason::ActiveLease),
                "revision_changed" => Ok(BatchIneligibleReason::RevisionChanged),
                "version_not_registered" => Ok(BatchIneligibleReason::VersionNotRegistered),
                "no_reusable_prefix" => Ok(BatchIneligibleReason::NoReusablePrefix),
                "not_failed" => Ok(BatchIneligibleReason::NotFailed),
                _ => Err(BatchStoreError::Unavailable),
            })
            .transpose()?;
        let execution = ExecutionRef::new(
            row.try_get::<String, _>("execution_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
            row.try_get::<String, _>("run_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )
        .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(BatchPreviewItem {
            execution,
            observed_revision: row
                .try_get("observed_revision")
                .map_err(|_| BatchStoreError::Unavailable)?,
            eligible: row
                .try_get("eligible")
                .map_err(|_| BatchStoreError::Unavailable)?,
            reason,
            action,
            warnings,
            plan_class: row
                .try_get("plan_class")
                .map_err(|_| BatchStoreError::Unavailable)?,
            blocker_codes: blocker_codes.0,
            unblocks_at: row
                .try_get("unblocks_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
        })
    }

    async fn load_preview_summary(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchPreviewSummary>, BatchStoreError> {
        let row = sqlx::query(
            "SELECT action, selector, digest, expires_at, total, eligible, ineligible,
                    by_plan_class,
                    indexed_through, read_at, lag_ms
             FROM flektor_batch_recovery_previews
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND preview_id = $4 AND completed = TRUE AND expires_at > $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(preview_id)
        .bind(now)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let action = PostgresBatchPreviewStore::action_from_json(
            row.try_get("action")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )?;
        let selector = row
            .try_get::<Option<Json<Value>>, _>("selector")
            .map_err(|_| BatchStoreError::Unavailable)?
            .and_then(|json| serde_json::from_value(json.0).ok())
            .unwrap_or_default();
        Ok(Some(BatchPreviewSummary {
            scope: scope.clone(),
            preview_id: preview_id.into(),
            action,
            selector,
            digest: row
                .try_get("digest")
                .map_err(|_| BatchStoreError::Unavailable)?,
            expires_at: row
                .try_get("expires_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
            total: row
                .try_get::<i64, _>("total")
                .map_err(|_| BatchStoreError::Unavailable)?
                .try_into()
                .map_err(|_| BatchStoreError::Unavailable)?,
            eligible: row
                .try_get::<i64, _>("eligible")
                .map_err(|_| BatchStoreError::Unavailable)?
                .try_into()
                .map_err(|_| BatchStoreError::Unavailable)?,
            ineligible: row
                .try_get::<i64, _>("ineligible")
                .map_err(|_| BatchStoreError::Unavailable)?
                .try_into()
                .map_err(|_| BatchStoreError::Unavailable)?,
            by_plan_class: row
                .try_get::<Json<BTreeMap<String, i64>>, _>("by_plan_class")
                .map_err(|_| BatchStoreError::Unavailable)?
                .0
                .into_iter()
                .map(|(class, count)| {
                    u64::try_from(count)
                        .map(|count| (class, count))
                        .map_err(|_| BatchStoreError::Unavailable)
                })
                .collect::<Result<_, _>>()?,
            consistency: VisibilityConsistency {
                indexed_through: row
                    .try_get::<i64, _>("indexed_through")
                    .map_err(|_| BatchStoreError::Unavailable)?
                    .try_into()
                    .map_err(|_| BatchStoreError::Unavailable)?,
                read_at: row
                    .try_get("read_at")
                    .map_err(|_| BatchStoreError::Unavailable)?,
                lag_ms: row
                    .try_get::<i64, _>("lag_ms")
                    .map_err(|_| BatchStoreError::Unavailable)?
                    .try_into()
                    .map_err(|_| BatchStoreError::Unavailable)?,
            },
        }))
    }
}

#[async_trait::async_trait]
impl BatchPreviewPort for PostgresBatchPreviewStore {
    async fn begin_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        action: BatchAction,
        selector: &BatchSelector,
        expires_at: DateTime<Utc>,
        max_previews_per_scope: usize,
    ) -> Result<(), BatchStoreError> {
        Self::validate_scope(scope)?;
        if preview_id.trim().is_empty()
            || preview_id.len() > 128
            || max_previews_per_scope == 0
            || selector.validate().is_err()
        {
            return Err(BatchStoreError::Conflict);
        }
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let scope_key = serde_json::to_string(scope).map_err(|_| BatchStoreError::Unavailable)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(scope_key)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        sqlx::query(
            "DELETE FROM flektor_batch_recovery_previews
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND expires_at <= $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(Utc::now())
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM flektor_batch_recovery_previews
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND expires_at > $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(Utc::now())
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if usize::try_from(active).unwrap_or(usize::MAX) >= max_previews_per_scope {
            return Err(BatchStoreError::Capacity);
        }
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_previews
                 (organization_id, project_id, environment, preview_id, action, selector, expires_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(preview_id)
        .bind(Self::action_json(&action)?)
        .bind(Json(serde_json::to_value(selector).map_err(|_| BatchStoreError::Unavailable)?))
        .bind(expires_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Conflict)?;
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)
    }

    async fn append_preview_items(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        items: &[BatchPreviewItem],
        max_items: usize,
    ) -> Result<(), BatchStoreError> {
        Self::validate_scope(scope)?;
        if items.is_empty() || items.len() > 200 {
            return Err(BatchStoreError::ItemLimit);
        }
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let row = sqlx::query(
            "SELECT expires_at, completed,
                    (SELECT count(*) FROM flektor_batch_recovery_preview_items i
                     WHERE i.organization_id = p.organization_id
                       AND i.project_id = p.project_id AND i.environment = p.environment
                       AND i.preview_id = p.preview_id) AS item_count
             FROM flektor_batch_recovery_previews p
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND preview_id = $4 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(preview_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let expires_at: DateTime<Utc> = row
            .try_get("expires_at")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let completed: bool = row
            .try_get("completed")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let item_count: i64 = row
            .try_get("item_count")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let now = Utc::now();
        if expires_at <= now {
            return Err(BatchStoreError::NotFound);
        }
        if completed {
            return Err(BatchStoreError::Conflict);
        }
        let new_count = usize::try_from(item_count)
            .unwrap_or(usize::MAX)
            .saturating_add(items.len());
        if new_count > max_items {
            return Err(BatchStoreError::ItemLimit);
        }
        let prepared = items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let ordinal = item_count
                    .saturating_add(i64::try_from(index).map_err(|_| BatchStoreError::ItemLimit)?);
                let action = item
                    .action
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(|_| BatchStoreError::Unavailable)?
                    .map(Json);
                let warnings = Json(
                    serde_json::to_value(&item.warnings)
                        .map_err(|_| BatchStoreError::Unavailable)?,
                );
                let blocker_codes = Json(item.blocker_codes.clone());
                Ok::<_, BatchStoreError>((
                    ordinal,
                    item.execution.execution_id.clone(),
                    item.execution.run_id.clone(),
                    item.observed_revision,
                    item.eligible,
                    item.reason.map(BatchIneligibleReason::as_str),
                    action,
                    warnings,
                    item.plan_class.clone(),
                    blocker_codes,
                    item.unblocks_at,
                ))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut builder = QueryBuilder::<Postgres>::new(
            "INSERT INTO flektor_batch_recovery_preview_items
                 (organization_id, project_id, environment, preview_id, ordinal,
                  execution_id, run_id, observed_revision, eligible, reason, action, warnings,
                  plan_class, blocker_codes, unblocks_at) ",
        );
        builder.push_values(prepared.iter(), |mut row, item| {
            row.push_bind(&scope.organization_id)
                .push_bind(&scope.project_id)
                .push_bind(&scope.environment)
                .push_bind(preview_id)
                .push_bind(item.0)
                .push_bind(item.1.as_str())
                .push_bind(item.2.as_str())
                .push_bind(item.3)
                .push_bind(item.4)
                .push_bind(item.5)
                .push_bind(&item.6)
                .push_bind(&item.7)
                .push_bind(&item.8)
                .push_bind(&item.9)
                .push_bind(item.10);
        });
        builder
            .build()
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Conflict)?;
        let mut class_counts = BTreeMap::<String, i64>::new();
        for item in items.iter().filter_map(|item| item.plan_class.as_deref()) {
            *class_counts.entry(item.into()).or_default() += 1;
        }
        for (class, count) in class_counts {
            sqlx::query(
                "UPDATE flektor_batch_recovery_previews
                 SET by_plan_class = jsonb_set(
                     by_plan_class, ARRAY[$5]::TEXT[],
                     to_jsonb(COALESCE((by_plan_class ->> $5)::BIGINT, 0) + $6), TRUE)
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND preview_id = $4 AND completed = FALSE",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(preview_id)
            .bind(class)
            .bind(count)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)
    }

    async fn complete_preview(
        &self,
        completion: BatchPreviewCompletion<'_>,
    ) -> Result<(), BatchStoreError> {
        let BatchPreviewCompletion {
            scope,
            preview_id,
            digest,
            total,
            eligible,
            ineligible,
            consistency,
        } = completion;
        Self::validate_scope(scope)?;
        let valid_digest = digest.strip_prefix("sha256:").is_some_and(|value| {
            value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        });
        if eligible.checked_add(ineligible) != Some(total) || !valid_digest {
            return Err(BatchStoreError::Conflict);
        }
        let rows = sqlx::query(
            "UPDATE flektor_batch_recovery_previews AS p
             SET digest = $5, total = $6, eligible = $7, ineligible = $8,
                 indexed_through = $9, read_at = $10, lag_ms = $11, completed = TRUE
             WHERE p.organization_id = $1 AND p.project_id = $2 AND p.environment = $3
               AND p.preview_id = $4 AND p.completed = FALSE AND p.expires_at > $12
               AND (SELECT count(*) FROM flektor_batch_recovery_preview_items i
                    WHERE i.organization_id = p.organization_id
                      AND i.project_id = p.project_id AND i.environment = p.environment
                      AND i.preview_id = p.preview_id) = $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(preview_id)
        .bind(digest)
        .bind(i64::try_from(total).map_err(|_| BatchStoreError::ItemLimit)?)
        .bind(i64::try_from(eligible).map_err(|_| BatchStoreError::ItemLimit)?)
        .bind(i64::try_from(ineligible).map_err(|_| BatchStoreError::ItemLimit)?)
        .bind(i64::try_from(consistency.indexed_through).map_err(|_| BatchStoreError::Unavailable)?)
        .bind(consistency.read_at)
        .bind(i64::try_from(consistency.lag_ms).map_err(|_| BatchStoreError::Unavailable)?)
        .bind(Utc::now())
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .rows_affected();
        if rows != 1 {
            return Err(BatchStoreError::Conflict);
        }
        Ok(())
    }

    async fn load_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchPreviewSummary>, BatchStoreError> {
        Self::validate_scope(scope)?;
        self.load_preview_summary(scope, preview_id, now).await
    }

    async fn load_preview_page(
        &self,
        scope: &ProductScope,
        preview_id: &str,
        offset: u64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<BatchPreviewPage, BatchStoreError> {
        Self::validate_scope(scope)?;
        if !(1..=200).contains(&limit) {
            return Err(BatchStoreError::Conflict);
        }
        let summary = self
            .load_preview_summary(scope, preview_id, now)
            .await?
            .ok_or(BatchStoreError::NotFound)?;
        let limit_i64 = i64::try_from(limit + 1).map_err(|_| BatchStoreError::ItemLimit)?;
        let offset_i64 = i64::try_from(offset).map_err(|_| BatchStoreError::NotFound)?;
        let rows = sqlx::query(
            "SELECT execution_id, run_id, observed_revision, eligible, reason, action, warnings,
                    plan_class, blocker_codes, unblocks_at
             FROM flektor_batch_recovery_preview_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND preview_id = $4 ORDER BY ordinal LIMIT $5 OFFSET $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(preview_id)
        .bind(limit_i64)
        .bind(offset_i64)
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let has_more = rows.len() > limit;
        let items = rows
            .iter()
            .take(limit)
            .map(Self::map_item)
            .collect::<Result<Vec<_>, _>>()?;
        let next_offset = has_more.then(|| offset.saturating_add(items.len() as u64));
        Ok(BatchPreviewPage {
            summary,
            items,
            next_offset,
        })
    }

    async fn delete_preview(
        &self,
        scope: &ProductScope,
        preview_id: &str,
    ) -> Result<(), BatchStoreError> {
        Self::validate_scope(scope)?;
        sqlx::query(
            "DELETE FROM flektor_batch_recovery_previews
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND preview_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(preview_id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct PostgresBatchLedgerStore {
    storage: PostgresStorage,
}

impl PostgresBatchLedgerStore {
    #[must_use]
    pub fn new(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    fn validate_command(command_id: &str) -> Result<(), BatchStoreError> {
        if command_id.is_empty()
            || command_id.len() > 128
            || command_id.trim() != command_id
            || command_id.chars().any(char::is_control)
        {
            return Err(BatchStoreError::Conflict);
        }
        Ok(())
    }

    fn valid_digest(value: &str) -> bool {
        value.strip_prefix("sha256:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
    }

    fn state_from_name(name: &str) -> Result<BatchState, BatchStoreError> {
        match name {
            "running" => Ok(BatchState::Running),
            "paused" => Ok(BatchState::Paused),
            "tripped" => Ok(BatchState::Tripped),
            "completed" => Ok(BatchState::Completed),
            "cancelled" => Ok(BatchState::Cancelled),
            _ => Err(BatchStoreError::Unavailable),
        }
    }

    fn outcome_from_name(name: &str) -> Result<BatchItemOutcome, BatchStoreError> {
        match name {
            "pending" => Ok(BatchItemOutcome::Pending),
            "processing" => Ok(BatchItemOutcome::Processing),
            "restarted" => Ok(BatchItemOutcome::Restarted),
            "migrated" => Ok(BatchItemOutcome::Migrated),
            "cancelled" => Ok(BatchItemOutcome::Cancelled),
            "terminated" => Ok(BatchItemOutcome::Terminated),
            "blocked" => Ok(BatchItemOutcome::Blocked),
            "skipped" => Ok(BatchItemOutcome::Skipped),
            "conflict" => Ok(BatchItemOutcome::Conflict),
            "ineligible" => Ok(BatchItemOutcome::Ineligible),
            "failed" => Ok(BatchItemOutcome::Failed),
            _ => Err(BatchStoreError::Unavailable),
        }
    }

    fn map_receipt(row: &PgRow, scope: &ProductScope) -> Result<BatchReceipt, BatchStoreError> {
        let selector: Json<Value> = row
            .try_get("selector")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let selector =
            serde_json::from_value(selector.0).map_err(|_| BatchStoreError::Unavailable)?;
        let action = PostgresBatchPreviewStore::action_from_json(
            row.try_get("action")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )?;
        let state = Self::state_from_name(
            &row.try_get::<String, _>("state")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )?;
        let to_u64 = |column| -> Result<u64, BatchStoreError> {
            row.try_get::<i64, _>(column)
                .map_err(|_| BatchStoreError::Unavailable)?
                .try_into()
                .map_err(|_| BatchStoreError::Unavailable)
        };
        Ok(BatchReceipt {
            scope: scope.clone(),
            principal: row
                .try_get("principal")
                .map_err(|_| BatchStoreError::Unavailable)?,
            batch_id: row
                .try_get("batch_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
            command_id: row
                .try_get("command_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
            preview_id: row
                .try_get("preview_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
            preview_digest: row
                .try_get("preview_digest")
                .map_err(|_| BatchStoreError::Unavailable)?,
            selector,
            action,
            state,
            total: to_u64("total")?,
            eligible: to_u64("eligible")?,
            restarted: to_u64("restarted")?,
            skipped: to_u64("skipped")?,
            conflicts: to_u64("conflicts")?,
            ineligible: to_u64("ineligible")?,
            failed: to_u64("failed")?,
            consecutive_failures: to_u64("consecutive_failures")?,
            revision: to_u64("revision")?,
            created_at: row
                .try_get("created_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
            updated_at: row
                .try_get("updated_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
            deadline_at: row
                .try_get("deadline_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
        })
    }

    fn map_work_item(row: &PgRow, batch_id: &str) -> Result<BatchWorkItem, BatchStoreError> {
        let preview = PostgresBatchPreviewStore::map_item(row)?;
        let ordinal: i64 = row
            .try_get("ordinal")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let ordinal: u64 = ordinal
            .try_into()
            .map_err(|_| BatchStoreError::Unavailable)?;
        let outcome = Self::outcome_from_name(
            &row.try_get::<String, _>("outcome")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )?;
        Ok(BatchWorkItem {
            ordinal,
            preview,
            command_id: format!("batch-{batch_id}-{ordinal}"),
            outcome,
            error_code: row
                .try_get("error_code")
                .map_err(|_| BatchStoreError::Unavailable)?,
            migration_receipt_id: row
                .try_get("migration_receipt_id")
                .map_err(|_| BatchStoreError::Unavailable)?,
            blocker_codes: row
                .try_get::<Json<Vec<String>>, _>("blocker_codes")
                .map_err(|_| BatchStoreError::Unavailable)?
                .0,
            unblocks_at: row
                .try_get("unblocks_at")
                .map_err(|_| BatchStoreError::Unavailable)?,
        })
    }

    async fn receipt(
        &self,
        scope: &ProductScope,
        batch_id: &str,
    ) -> Result<Option<BatchReceipt>, BatchStoreError> {
        let row = sqlx::query(
            "SELECT batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                    total, eligible, restarted, skipped, conflicts, ineligible, failed,
                    consecutive_failures, revision, created_at, updated_at, deadline_at
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND batch_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        row.as_ref()
            .map(|row| Self::map_receipt(row, scope))
            .transpose()
    }

    async fn prune_expired_terminal_receipts(
        &self,
        scope: &ProductScope,
        now: DateTime<Utc>,
    ) -> Result<(), BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        let policy_json: Option<Json<Value>> = sqlx::query_scalar(
            "SELECT policy_json FROM flektor_scope_retention_policies
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let Some(policy_json) = policy_json else {
            return Ok(());
        };
        let policy: ScopeRetentionPolicy =
            serde_json::from_value(policy_json.0).map_err(|_| BatchStoreError::Unavailable)?;
        let policy = policy
            .normalize()
            .map_err(|_| BatchStoreError::Unavailable)?;
        if policy.scope != *scope {
            return Err(BatchStoreError::Unavailable);
        }
        let Some(receipts) = policy.receipts else {
            return Ok(());
        };
        let Ok(receipts) = chrono::Duration::from_std(receipts) else {
            return Ok(());
        };
        let Some(cutoff) = now.checked_sub_signed(receipts) else {
            return Ok(());
        };
        sqlx::query(
            "DELETE FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND state IN ('completed', 'cancelled') AND updated_at <= $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(cutoff)
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(())
    }

    fn valid_error_code(error_code: Option<&str>) -> bool {
        error_code.is_none_or(|code| {
            !code.is_empty()
                && code.len() <= 64
                && code
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        })
    }
}

#[async_trait::async_trait]
impl BatchLedgerPort for PostgresBatchLedgerStore {
    async fn begin_batch(
        &self,
        request: BatchStartRequest,
    ) -> Result<BatchStartOutcome, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(&request.scope)?;
        self.prune_expired_terminal_receipts(&request.scope, request.created_at)
            .await?;
        Self::validate_command(&request.command_id)?;
        if request.batch_id.trim().is_empty()
            || request.batch_id.len() > 128
            || request.principal.subject.trim().is_empty()
            || request.principal.subject.len() > 256
            || request
                .principal
                .on_behalf_of
                .as_deref()
                .is_some_and(|subject| subject.trim().is_empty() || subject.len() > 256)
            || !Self::valid_digest(&request.fingerprint)
            || !Self::valid_digest(&request.preview.digest)
            || request.preview.scope != request.scope
            || request.preview.expires_at <= request.created_at
            || request
                .preview
                .eligible
                .saturating_add(request.preview.ineligible)
                != request.preview.total
        {
            return Err(BatchStoreError::Conflict);
        }
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let lock_key = format!(
            "{}:{}:{}:{}",
            request.scope.organization_id,
            request.scope.project_id,
            request.scope.environment,
            request.command_id
        );
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(lock_key)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let control_command_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_batch_recovery_commands
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND command_id = $4
             )",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if control_command_exists {
            return Err(BatchStoreError::Conflict);
        }
        let existing = sqlx::query(
            "SELECT batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                    total, eligible, restarted, skipped, conflicts, ineligible, failed,
                    consecutive_failures, revision, created_at, updated_at, deadline_at, fingerprint
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4 FOR UPDATE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if let Some(row) = existing {
            let fingerprint: String = row
                .try_get("fingerprint")
                .map_err(|_| BatchStoreError::Unavailable)?;
            if fingerprint != request.fingerprint {
                return Err(BatchStoreError::Conflict);
            }
            let receipt = Self::map_receipt(&row, &request.scope)?;
            transaction
                .commit()
                .await
                .map_err(|_| BatchStoreError::Unavailable)?;
            return Ok(BatchStartOutcome::Existing(receipt));
        }
        let preview = sqlx::query(
            "SELECT action, selector, digest, expires_at, total, eligible, ineligible
             FROM flektor_batch_recovery_previews
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND preview_id = $4 AND completed = TRUE FOR SHARE",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.preview.preview_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let preview_digest: String = preview
            .try_get("digest")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let preview_action = PostgresBatchPreviewStore::action_from_json(
            preview
                .try_get("action")
                .map_err(|_| BatchStoreError::Unavailable)?,
        )?;
        let preview_selector: BatchSelector = preview
            .try_get::<Option<Json<Value>>, _>("selector")
            .map_err(|_| BatchStoreError::Unavailable)?
            .and_then(|json| serde_json::from_value(json.0).ok())
            .unwrap_or_default();
        let expires_at: DateTime<Utc> = preview
            .try_get("expires_at")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if expires_at <= request.created_at
            || preview_digest != request.preview.digest
            || preview_action != request.preview.action
            || preview_selector != request.selector
            || i64::try_from(request.preview.total).ok() != preview.try_get::<i64, _>("total").ok()
            || i64::try_from(request.preview.eligible).ok()
                != preview.try_get::<i64, _>("eligible").ok()
            || i64::try_from(request.preview.ineligible).ok()
                != preview.try_get::<i64, _>("ineligible").ok()
        {
            return Err(BatchStoreError::Conflict);
        }
        let initial_state = if request.preview.eligible == 0 {
            BatchState::Completed
        } else {
            BatchState::Running
        };
        let selector = Json(
            serde_json::to_value(&request.selector).map_err(|_| BatchStoreError::Unavailable)?,
        );
        let principal_context = Json(
            serde_json::to_value(&request.principal).map_err(|_| BatchStoreError::Unavailable)?,
        );
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_batches (
                 organization_id, project_id, environment, batch_id, principal, principal_context,
                 command_id, fingerprint, preview_id, preview_digest, selector, action, state, total, eligible,
                 ineligible, revision, created_at, updated_at, deadline_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, 1, $17, $17, $18)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.batch_id)
        .bind(&request.principal.subject)
        .bind(principal_context)
        .bind(&request.command_id)
        .bind(&request.fingerprint)
        .bind(&request.preview.preview_id)
        .bind(&request.preview.digest)
        .bind(selector)
        .bind(PostgresBatchPreviewStore::action_json(
            &request.preview.action,
        )?)
        .bind(initial_state.as_str())
        .bind(i64::try_from(request.preview.total).map_err(|_| BatchStoreError::ItemLimit)?)
        .bind(
            i64::try_from(request.preview.eligible)
                .map_err(|_| BatchStoreError::ItemLimit)?,
        )
        .bind(
            i64::try_from(request.preview.ineligible)
                .map_err(|_| BatchStoreError::ItemLimit)?,
        )
        .bind(request.created_at)
        .bind(request.expires_at)
        .execute(&mut *transaction)
        .await
        .map_err(|error| match error {
            sqlx::Error::Database(database)
                if database.code().as_deref() == Some("23505") =>
            {
                BatchStoreError::Conflict
            }
            _ => BatchStoreError::Unavailable,
        })?;
        let copied = sqlx::query(
            "INSERT INTO flektor_batch_recovery_batch_items (
                 organization_id, project_id, environment, batch_id, ordinal,
                 execution_id, run_id, observed_revision, eligible, reason, action, warnings,
                 plan_class, blocker_codes, unblocks_at, outcome)
             SELECT organization_id, project_id, environment, $4, ordinal,
                    execution_id, run_id, observed_revision, eligible, reason, action, warnings,
                    plan_class, blocker_codes, unblocks_at,
                    CASE WHEN eligible THEN 'pending' ELSE 'ineligible' END
             FROM flektor_batch_recovery_preview_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND preview_id = $5",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.batch_id)
        .bind(&request.preview.preview_id)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .rows_affected();
        if copied != request.preview.total {
            return Err(BatchStoreError::Conflict);
        }
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_audit_events (
                 organization_id, project_id, environment, batch_id, command_id, principal,
                 event_kind, occurred_at)
             VALUES ($1, $2, $3, $4, $5, $6, 'batch_started', $7)",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.batch_id)
        .bind(&request.command_id)
        .bind(&request.principal.subject)
        .bind(request.created_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let row = sqlx::query(
            "SELECT batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                    total, eligible, restarted, skipped, conflicts, ineligible, failed,
                    consecutive_failures, revision, created_at, updated_at, deadline_at
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4",
        )
        .bind(&request.scope.organization_id)
        .bind(&request.scope.project_id)
        .bind(&request.scope.environment)
        .bind(&request.batch_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let receipt = Self::map_receipt(&row, &request.scope)?;
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(BatchStartOutcome::Started(receipt))
    }

    async fn list_recoverable_batches(
        &self,
        now: DateTime<Utc>,
        after: Option<BatchCursor>,
        limit: usize,
    ) -> Result<Vec<BatchCandidate>, BatchStoreError> {
        if !(1..=MAX_BATCH_RECOVERY_MAX_IN_FLIGHT).contains(&limit) {
            return Err(BatchStoreError::ItemLimit);
        }
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, batch_id, principal, principal_context, updated_at
             FROM flektor_batch_recovery_batches
             WHERE state = 'running' AND principal_context IS NOT NULL
               AND (lease_expires_at IS NULL OR lease_expires_at <= $1)
               AND ($2::timestamptz IS NULL OR (updated_at, batch_id) > ($2, $3::text))
             ORDER BY updated_at, batch_id
             LIMIT $4",
        )
        .bind(now)
        .bind(after.as_ref().map(|cursor| cursor.updated_at))
        .bind(after.as_ref().map(|cursor| cursor.batch_id.as_str()))
        .bind(i64::try_from(limit).map_err(|_| BatchStoreError::ItemLimit)?)
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        rows.iter()
            .map(|row| {
                let organization_id: String = row
                    .try_get("organization_id")
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let project_id: String = row
                    .try_get("project_id")
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let environment: String = row
                    .try_get("environment")
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let scope = ProductScope::new(&organization_id, &project_id, &environment)
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let principal: String = row
                    .try_get("principal")
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let principal_context: Json<Value> = row
                    .try_get("principal_context")
                    .map_err(|_| BatchStoreError::Unavailable)?;
                let principal_context = serde_json::from_value::<Principal>(principal_context.0)
                    .map_err(|_| BatchStoreError::Unavailable)?;
                if principal_context.subject != principal {
                    return Err(BatchStoreError::Unavailable);
                }
                Ok(BatchCandidate {
                    scope,
                    batch_id: row
                        .try_get("batch_id")
                        .map_err(|_| BatchStoreError::Unavailable)?,
                    principal: principal_context,
                    updated_at: row
                        .try_get("updated_at")
                        .map_err(|_| BatchStoreError::Unavailable)?,
                })
            })
            .collect()
    }

    async fn load_batch(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        self.prune_expired_terminal_receipts(scope, now).await?;
        self.receipt(scope, batch_id).await
    }

    async fn load_batch_by_command(
        &self,
        scope: &ProductScope,
        command_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchReceipt>, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        self.prune_expired_terminal_receipts(scope, now).await?;
        let batch_id: Option<String> = sqlx::query_scalar(
            "SELECT batch_id FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        match batch_id {
            Some(batch_id) => self.receipt(scope, &batch_id).await,
            None => Ok(None),
        }
    }

    async fn load_control_receipt(
        &self,
        scope: &ProductScope,
        command_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchCommandReceipt>, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        self.prune_expired_terminal_receipts(scope, now).await?;
        let receipt: Option<Json<Value>> = sqlx::query_scalar(
            "SELECT receipt FROM flektor_batch_recovery_commands
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        receipt
            .map(|receipt| {
                let batch =
                    serde_json::from_value(receipt.0).map_err(|_| BatchStoreError::Unavailable)?;
                Ok(BatchCommandReceipt {
                    command_id: command_id.to_owned(),
                    batch,
                    duplicate: false,
                })
            })
            .transpose()
    }

    async fn load_batch_page(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        offset: u64,
        limit: usize,
        now: DateTime<Utc>,
    ) -> Result<(BatchReceipt, Vec<BatchWorkItem>, Option<u64>), BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        self.prune_expired_terminal_receipts(scope, now).await?;
        if !(1..=200).contains(&limit) {
            return Err(BatchStoreError::Conflict);
        }
        let receipt = self
            .receipt(scope, batch_id)
            .await?
            .ok_or(BatchStoreError::NotFound)?;
        let rows = sqlx::query(
            "SELECT ordinal, execution_id, run_id, observed_revision, eligible, reason, action,
                    warnings, plan_class, blocker_codes, unblocks_at, outcome, error_code,
                    migration_receipt_id
             FROM flektor_batch_recovery_batch_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
             ORDER BY ordinal LIMIT $5 OFFSET $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(i64::try_from(limit + 1).map_err(|_| BatchStoreError::ItemLimit)?)
        .bind(i64::try_from(offset).map_err(|_| BatchStoreError::NotFound)?)
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let has_more = rows.len() > limit;
        let items = rows
            .iter()
            .take(limit)
            .map(|row| Self::map_work_item(row, batch_id))
            .collect::<Result<Vec<_>, _>>()?;
        let next_offset = has_more.then(|| offset.saturating_add(items.len() as u64));
        Ok((receipt, items, next_offset))
    }

    async fn claim_batch(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        lease_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<Option<BatchWorkClaim>, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        if owner_id.trim().is_empty() || lease_ms == 0 {
            return Err(BatchStoreError::Conflict);
        }
        let lease_expires_at = now
            .checked_add_signed(Duration::milliseconds(
                i64::try_from(lease_ms).map_err(|_| BatchStoreError::Conflict)?,
            ))
            .ok_or(BatchStoreError::Conflict)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let row = sqlx::query(
            "SELECT state, lease_owner, lease_fence, lease_expires_at
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let state: String = row
            .try_get("state")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if state != BatchState::Running.as_str() {
            return Ok(None);
        }
        let current_owner: Option<String> = row
            .try_get("lease_owner")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let current_expires: Option<DateTime<Utc>> = row
            .try_get("lease_expires_at")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let current_fence: i64 = row
            .try_get("lease_fence")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if current_owner.as_deref().is_some_and(|owner| {
            owner != owner_id && current_expires.is_some_and(|expires| expires > now)
        }) {
            return Ok(None);
        }
        let same_live_claim = current_owner.as_deref() == Some(owner_id)
            && current_expires.is_some_and(|expires| expires > now);
        let fence = if same_live_claim {
            current_fence
        } else {
            current_fence
                .checked_add(1)
                .filter(|fence| *fence > 0)
                .ok_or(BatchStoreError::Conflict)?
        };
        sqlx::query(
            "UPDATE flektor_batch_recovery_batches
             SET lease_owner = $5, lease_fence = $6, lease_expires_at = $7
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(owner_id)
        .bind(fence)
        .bind(lease_expires_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if !same_live_claim {
            sqlx::query(
                "UPDATE flektor_batch_recovery_batch_items SET outcome = 'pending'
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND batch_id = $4 AND outcome = 'processing'",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(Some(BatchWorkClaim {
            fence: u64::try_from(fence).map_err(|_| BatchStoreError::Conflict)?,
            lease_expires_at,
        }))
    }

    async fn renew_batch_claim(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
        lease_ms: u64,
        now: DateTime<Utc>,
    ) -> Result<bool, BatchStoreError> {
        let lease_expires_at = now
            .checked_add_signed(Duration::milliseconds(
                i64::try_from(lease_ms).map_err(|_| BatchStoreError::Conflict)?,
            ))
            .ok_or(BatchStoreError::Conflict)?;
        let rows = sqlx::query(
            "UPDATE flektor_batch_recovery_batches
             SET lease_expires_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
               AND lease_owner = $5 AND lease_fence = $6
               AND state IN ('running', 'paused', 'tripped', 'cancelled')
               AND lease_expires_at > $7",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(owner_id)
        .bind(i64::try_from(fence).map_err(|_| BatchStoreError::Conflict)?)
        .bind(now)
        .bind(lease_expires_at)
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .rows_affected();
        Ok(rows == 1)
    }

    async fn release_batch_claim(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
    ) -> Result<bool, BatchStoreError> {
        let rows = sqlx::query(
            "UPDATE flektor_batch_recovery_batches
             SET lease_owner = NULL, lease_expires_at = NULL
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
               AND lease_owner = $5 AND lease_fence = $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(owner_id)
        .bind(i64::try_from(fence).map_err(|_| BatchStoreError::Conflict)?)
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .rows_affected();
        Ok(rows == 1)
    }

    async fn load_pending_batch_items(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        limit: usize,
        _now: DateTime<Utc>,
    ) -> Result<Vec<BatchWorkItem>, BatchStoreError> {
        PostgresBatchPreviewStore::validate_scope(scope)?;
        if !(1..=MAX_BATCH_RECOVERY_MAX_IN_FLIGHT).contains(&limit) {
            return Err(BatchStoreError::ItemLimit);
        }
        let rows = sqlx::query(
            "SELECT ordinal, execution_id, run_id, observed_revision, eligible, reason, action,
                    warnings, plan_class, blocker_codes, unblocks_at, outcome, error_code,
                    migration_receipt_id
             FROM flektor_batch_recovery_batch_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
               AND outcome IN ('pending', 'processing')
             ORDER BY ordinal LIMIT $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(i64::try_from(limit).map_err(|_| BatchStoreError::ItemLimit)?)
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        rows.iter()
            .map(|row| Self::map_work_item(row, batch_id))
            .collect()
    }

    async fn mark_batch_items_processing(
        &self,
        scope: &ProductScope,
        batch_id: &str,
        owner_id: &str,
        fence: u64,
        ordinals: &[u64],
        now: DateTime<Utc>,
    ) -> Result<(), BatchStoreError> {
        if ordinals.is_empty() {
            return Ok(());
        }
        let ordinals = ordinals
            .iter()
            .map(|ordinal| i64::try_from(*ordinal).map_err(|_| BatchStoreError::Conflict))
            .collect::<Result<Vec<_>, _>>()?;
        let expected_count = ordinals.len();
        let rows = sqlx::query(
            "UPDATE flektor_batch_recovery_batch_items AS i SET outcome = 'processing'
             FROM flektor_batch_recovery_batches AS b
             WHERE i.organization_id = $1 AND i.project_id = $2 AND i.environment = $3
               AND i.batch_id = $4 AND i.ordinal = ANY($7) AND i.outcome IN ('pending', 'processing')
               AND b.organization_id = i.organization_id AND b.project_id = i.project_id
               AND b.environment = i.environment AND b.batch_id = i.batch_id
               AND b.state = 'running' AND b.lease_owner = $5 AND b.lease_fence = $6
               AND b.lease_expires_at > $8",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(owner_id)
        .bind(i64::try_from(fence).map_err(|_| BatchStoreError::Conflict)?)
        .bind(&ordinals)
        .bind(now)
        .execute(self.storage.pool())
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .rows_affected();
        if usize::try_from(rows).unwrap_or(usize::MAX) != expected_count {
            return Err(BatchStoreError::Conflict);
        }
        Ok(())
    }

    async fn complete_batch_item(
        &self,
        completion: BatchItemCompletion<'_>,
    ) -> Result<BatchReceipt, BatchStoreError> {
        let BatchItemCompletion {
            scope,
            batch_id,
            owner_id,
            fence,
            ordinal,
            result,
            failure_threshold,
            now,
        } = completion;
        if matches!(
            result.outcome,
            BatchItemOutcome::Pending | BatchItemOutcome::Processing
        ) || !Self::valid_error_code(result.error_code.as_deref())
            || failure_threshold == 0
        {
            return Err(BatchStoreError::Conflict);
        }
        let ordinal = i64::try_from(ordinal).map_err(|_| BatchStoreError::Conflict)?;
        let fence = i64::try_from(fence).map_err(|_| BatchStoreError::Conflict)?;
        let failure_threshold =
            i64::try_from(failure_threshold).map_err(|_| BatchStoreError::Conflict)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let batch = sqlx::query(
            "SELECT state, lease_owner, lease_fence, lease_expires_at, principal
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let was_running = batch
            .try_get::<String, _>("state")
            .map_err(|_| BatchStoreError::Unavailable)?
            == BatchState::Running.as_str();
        let current_owner: Option<String> = batch
            .try_get("lease_owner")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let current_fence: i64 = batch
            .try_get("lease_fence")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let lease_expires_at: Option<DateTime<Utc>> = batch
            .try_get("lease_expires_at")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if current_owner.as_deref() != Some(owner_id)
            || current_fence != fence
            || !lease_expires_at.is_some_and(|expires| expires > now)
        {
            return Err(BatchStoreError::Conflict);
        }
        let batch_principal: String = batch
            .try_get("principal")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let item = sqlx::query(
            "SELECT outcome, execution_id, run_id FROM flektor_batch_recovery_batch_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND batch_id = $4 AND ordinal = $5 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(ordinal)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let current_outcome: String = item
            .try_get("outcome")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if current_outcome != "pending" && current_outcome != "processing" {
            let row = sqlx::query(
                "SELECT batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                        total, eligible, restarted, skipped, conflicts, ineligible, failed,
                        consecutive_failures, revision, created_at, updated_at, deadline_at
                 FROM flektor_batch_recovery_batches
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
            let receipt = Self::map_receipt(&row, scope)?;
            transaction
                .commit()
                .await
                .map_err(|_| BatchStoreError::Unavailable)?;
            return Ok(receipt);
        }
        let execution_id: String = item
            .try_get("execution_id")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let run_id: String = item
            .try_get("run_id")
            .map_err(|_| BatchStoreError::Unavailable)?;
        sqlx::query(
            "UPDATE flektor_batch_recovery_batch_items SET outcome = $6, error_code = $7,
                 migration_receipt_id = $8, blocker_codes = $9, unblocks_at = $10
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND batch_id = $4 AND ordinal = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(ordinal)
        .bind(result.outcome.as_str())
        .bind(result.error_code.as_deref())
        .bind(result.migration_receipt_id.as_deref())
        .bind(Json(result.blocker_codes.clone()))
        .bind(result.unblocks_at)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_audit_events (
                 organization_id, project_id, environment, batch_id, command_id, principal,
                 event_kind, execution_id, run_id, outcome, error_code, occurred_at)
             VALUES ($1, $2, $3, $4, $5, $6, 'item_completed', $7, $8, $9, $10, $11)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(format!("batch-{batch_id}-{ordinal}"))
        .bind(batch_principal)
        .bind(execution_id)
        .bind(run_id)
        .bind(result.outcome.as_str())
        .bind(result.error_code.as_deref())
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let has_work: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_batch_recovery_batch_items
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND batch_id = $4 AND outcome IN ('pending', 'processing'))",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let row = sqlx::query(
            "UPDATE flektor_batch_recovery_batches AS b SET
                 restarted = restarted + CASE WHEN $5 = 'restarted' THEN 1 ELSE 0 END,
                 skipped = skipped + CASE WHEN $5 = 'skipped' THEN 1 ELSE 0 END,
                 conflicts = conflicts + CASE WHEN $5 = 'conflict' THEN 1 ELSE 0 END,
                 ineligible = ineligible + CASE WHEN $5 = 'ineligible' THEN 1 ELSE 0 END,
                 failed = failed + CASE WHEN $5 = 'failed' THEN 1 ELSE 0 END,
                 consecutive_failures = CASE WHEN $5 = 'failed' THEN consecutive_failures + 1 ELSE 0 END,
                 state = CASE
                     WHEN b.state = 'cancelled' THEN b.state
                     WHEN b.state = 'running' AND $5 = 'failed'
                          AND b.consecutive_failures + 1 >= $7 THEN 'tripped'
                     WHEN NOT $6 THEN 'completed'
                     ELSE b.state END,
                 revision = revision + 1, updated_at = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
             RETURNING batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                       total, eligible, restarted, skipped, conflicts, ineligible, failed,
                       consecutive_failures, revision, created_at, updated_at, deadline_at",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(result.outcome.as_str())
        .bind(has_work)
        .bind(failure_threshold)
        .bind(now)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let receipt = Self::map_receipt(&row, scope)?;
        if was_running && receipt.state == BatchState::Tripped {
            sqlx::query(
                "INSERT INTO flektor_batch_recovery_audit_events (
                     organization_id, project_id, environment, batch_id, command_id, principal,
                     event_kind, occurred_at)
                 VALUES ($1, $2, $3, $4, $5, $6, 'batch_tripped', $7)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .bind(&receipt.command_id)
            .bind(&receipt.principal)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        }
        if was_running && receipt.state == BatchState::Completed {
            sqlx::query(
                "INSERT INTO flektor_batch_recovery_audit_events (
                     organization_id, project_id, environment, batch_id, command_id, principal,
                     event_kind, occurred_at)
                 VALUES ($1, $2, $3, $4, $5, $6, 'batch_completed', $7)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .bind(&receipt.command_id)
            .bind(&receipt.principal)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(receipt)
    }

    async fn control_batch(
        &self,
        command: BatchControlCommand<'_>,
    ) -> Result<BatchCommandReceipt, BatchStoreError> {
        let BatchControlCommand {
            scope,
            batch_id,
            command_id,
            principal,
            fingerprint,
            expected_revision,
            action,
            now,
        } = command;
        PostgresBatchPreviewStore::validate_scope(scope)?;
        self.prune_expired_terminal_receipts(scope, now).await?;
        Self::validate_command(command_id)?;
        if !Self::valid_digest(fingerprint) || principal.trim().is_empty() || principal.len() > 256
        {
            return Err(BatchStoreError::Conflict);
        }
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let lock_key = format!(
            "{}:{}:{}:{}",
            scope.organization_id, scope.project_id, scope.environment, command_id
        );
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(lock_key)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        let batch_command_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_batch_recovery_batches
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND command_id = $4
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if batch_command_exists {
            return Err(BatchStoreError::Conflict);
        }
        let existing = sqlx::query(
            "SELECT fingerprint, receipt FROM flektor_batch_recovery_commands
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND command_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        if let Some(row) = existing {
            let current_fingerprint: String = row
                .try_get("fingerprint")
                .map_err(|_| BatchStoreError::Unavailable)?;
            if current_fingerprint != fingerprint {
                return Err(BatchStoreError::Conflict);
            }
            let receipt: Json<Value> = row
                .try_get("receipt")
                .map_err(|_| BatchStoreError::Unavailable)?;
            let batch =
                serde_json::from_value(receipt.0).map_err(|_| BatchStoreError::Unavailable)?;
            transaction
                .commit()
                .await
                .map_err(|_| BatchStoreError::Unavailable)?;
            return Ok(BatchCommandReceipt {
                command_id: command_id.into(),
                batch,
                duplicate: true,
            });
        }
        let row = sqlx::query(
            "SELECT state, revision FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4
             FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?
        .ok_or(BatchStoreError::NotFound)?;
        let current_state: String = row
            .try_get("state")
            .map_err(|_| BatchStoreError::Unavailable)?;
        let current_revision: i64 = row
            .try_get("revision")
            .map_err(|_| BatchStoreError::Unavailable)?;
        if i64::try_from(expected_revision).ok() != Some(current_revision) {
            return Err(BatchStoreError::Conflict);
        }
        let current_state = Self::state_from_name(&current_state)?;
        let next_state = match (action, current_state) {
            (BatchControlAction::Pause, BatchState::Running) => BatchState::Paused,
            (BatchControlAction::Pause, BatchState::Paused) => BatchState::Paused,
            (BatchControlAction::Resume, BatchState::Paused)
            | (BatchControlAction::Resume, BatchState::Tripped) => BatchState::Running,
            (BatchControlAction::Resume, BatchState::Running) => BatchState::Running,
            (BatchControlAction::Cancel, BatchState::Running)
            | (BatchControlAction::Cancel, BatchState::Paused)
            | (BatchControlAction::Cancel, BatchState::Tripped)
            | (BatchControlAction::Cancel, BatchState::Cancelled) => BatchState::Cancelled,
            _ => return Err(BatchStoreError::InvalidState),
        };
        if action == BatchControlAction::Cancel && current_state != BatchState::Cancelled {
            sqlx::query(
                "UPDATE flektor_batch_recovery_batch_items SET outcome = 'skipped', error_code = 'BATCH_CANCELLED'
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND batch_id = $4 AND outcome = 'pending'",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
            sqlx::query(
                "UPDATE flektor_batch_recovery_batches SET
                     skipped = skipped + (SELECT count(*) FROM flektor_batch_recovery_batch_items
                         WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                           AND batch_id = $4 AND outcome = 'skipped' AND error_code = 'BATCH_CANCELLED'),
                     state = $5, revision = revision + 1, consecutive_failures = 0, updated_at = $6
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .bind(next_state.as_str())
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        } else {
            sqlx::query(
                "UPDATE flektor_batch_recovery_batches SET state = $5,
                     consecutive_failures = CASE WHEN $6 THEN 0 ELSE consecutive_failures END,
                     revision = revision + 1, updated_at = $7
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND batch_id = $4",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(batch_id)
            .bind(next_state.as_str())
            .bind(action == BatchControlAction::Resume)
            .bind(now)
            .execute(&mut *transaction)
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        }
        let row = sqlx::query(
            "SELECT batch_id, principal, command_id, preview_id, preview_digest, selector, action, state,
                    total, eligible, restarted, skipped, conflicts, ineligible, failed,
                    consecutive_failures, revision, created_at, updated_at, deadline_at
             FROM flektor_batch_recovery_batches
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3 AND batch_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let batch = Self::map_receipt(&row, scope)?;
        let event_kind = match action {
            BatchControlAction::Pause => "batch_paused",
            BatchControlAction::Resume => "batch_resumed",
            BatchControlAction::Cancel => "batch_cancelled",
        };
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_audit_events (
                 organization_id, project_id, environment, batch_id, command_id, principal,
                 event_kind, occurred_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(batch_id)
        .bind(command_id)
        .bind(principal)
        .bind(event_kind)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Unavailable)?;
        let receipt = Json(serde_json::to_value(&batch).map_err(|_| BatchStoreError::Unavailable)?);
        sqlx::query(
            "INSERT INTO flektor_batch_recovery_commands (
                 organization_id, project_id, environment, command_id, batch_id, fingerprint, receipt, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(command_id)
        .bind(batch_id)
        .bind(fingerprint)
        .bind(receipt)
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(|_| BatchStoreError::Conflict)?;
        transaction
            .commit()
            .await
            .map_err(|_| BatchStoreError::Unavailable)?;
        Ok(BatchCommandReceipt {
            command_id: command_id.into(),
            batch,
            duplicate: false,
        })
    }
}
