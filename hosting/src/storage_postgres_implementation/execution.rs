use std::time::Duration as TimeDuration;
use std::{collections::BTreeSet, sync::Arc};

use crate::storage_postgres_implementation::terminal_wakeups::TerminalWakeListener;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::{CoreError, StorageFailureKind};
use flektor_contracts::domain::runtime::RequestFingerprint;
use flektor_contracts::domain::state::{
    ExecutionView, FencingToken, NodeClaim, RetentionMarks, SafePoint,
};
use flektor_contracts::domain::utils::{Component, EVENT_SCHEMA_VERSION};
use flektor_contracts::domain::workflow::{
    MAX_WORKFLOW_TAG_HISTORY, MAX_WORKFLOW_VERSION_PAGE_SIZE, ReceiptOutcome, RegistrationDecision,
    SourceBindingRecord, SourceBindingRef, SourceBindingStatus, TagHistoryEntry, TagUpdate,
    VersionDisableUpdate, VersionSelector, VersionStatus, WorkflowRegistryRecord, WorkflowStatus,
    WorkflowTagMutation, WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionSummary,
    WorkflowVersionsQuery, validate_version_tag,
};
use flektor_contracts::ports::TerminalWakeup;
use flektor_contracts::ports::{
    BatchCommitResult, ChainedTransition, ControlReceiptClaim, ControlReceiptClaimOutcome,
    ControlReceiptClaimRequest, ControlReceiptIdentity, ControlReceiptRecord, Effects,
    EventIngressPlan, EventIngressRequest, EventIngressWake, EventWaitRequest,
    ExecutionClaimsAndGatesStore, ExecutionControlReceiptStore, ExecutionDeliveryView,
    ExecutionEvent, ExecutionEventIngressStore, ExecutionEventPage, ExecutionFlowControlStore,
    ExecutionJournalStore, ExecutionMessageUpdateStore, ExecutionRetentionStore,
    ExecutionScanCursor, ExecutionScanPage, ExecutionWorkflowRegistryStore,
    ExternalExecutionJournalClaim, ExternalExecutionJournalClaimOutcome,
    ExternalExecutionJournalRequest, FlowControlReleaseStats, InvocationOutcome, InvocationReceipt,
    MAX_EXECUTION_SCAN_PAGE_SIZE, MAX_EXTERNAL_EXECUTION_RECEIPT_BYTES, MAX_REPLAY_PAGE_SIZE,
    MigrationReceiptRecord, NodeClaimRelease, NodeClaimRenewal, NodeClaimRequest,
    NormalizedTransition, OrganizationRegistrationRemoval, PersistenceCapabilities, PurgeReport,
    PurgeScope, ReleaseFlowControl, RetainedObligation, StartRequest, SuccessfulExecutionRef,
    TransitionCommit, TransitionDelta,
};
use flektor_contracts::telemetry::Metrics;
use futures::stream::BoxStream;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row, ValueRef, postgres::PgRow, types::Json};

use crate::storage_postgres_implementation::storage::{
    ExecutionRow, MAX_CONTROL_RECEIPTS_PER_SCOPE, MAX_OUTBOX_BATCH,
};
use crate::storage_postgres_implementation::visibility::PostgresVisibilityIndexer;
use crate::storage_postgres_implementation::{PostgresJobOutbox, PostgresStorage};

impl PostgresStorage {
    async fn ensure_workflow_registry_revision(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_revisions
             (organization_id, project_id, environment, definition_id)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (organization_id, project_id, environment, definition_id) DO NOTHING",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(definition_id)
        .execute(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query_scalar(
            "SELECT revision FROM flektor_workflow_registry_revisions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(definition_id)
        .fetch_one(&mut *connection)
        .await
        .map_err(Self::core_sqlx)
    }

    async fn bump_workflow_registry_revision(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<i64, CoreError> {
        sqlx::query_scalar(
            "UPDATE flektor_workflow_registry_revisions
             SET revision = revision + 1
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND revision < 9223372036854775807
             RETURNING revision",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(definition_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?
        .ok_or(CoreError::ExecutionConflict)
    }

    async fn lock_workflow_registry(
        connection: &mut PgConnection,
        scope: &ProductScope,
        definition_id: &str,
    ) -> Result<(), CoreError> {
        let key = format!("{}:{}", scope.canonical_key(), definition_id);
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(key)
            .execute(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?;
        Ok(())
    }

    fn execution_scan_cursor(row: &PgRow) -> Result<ExecutionScanCursor, CoreError> {
        Ok(ExecutionScanCursor {
            execution_id: row.try_get("execution_id").map_err(Self::core_sqlx)?,
            run_id: row.try_get("run_id").map_err(Self::core_sqlx)?,
        })
    }

    async fn commit_delta_on(
        &self,
        context: &NodeContext,
        tx: &mut PgConnection,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        if delta.message_update.is_some() {
            return Err(CoreError::DurableAuthorityRequired);
        }
        if let Some(control_receipt) = &delta.control_receipt {
            control_receipt.validate(&delta.execution)?;
        }
        if let Some(state_migration) = &delta.state_migration {
            state_migration.validate(&delta)?;
        }
        let locked = self
            .execution_row_on(&mut *tx, &delta.execution, true)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        // Only a statement that starts after the lock sees the events of the writers it waited for.
        let position = Self::journal_position_on(&mut *tx, &delta).await?;
        if let Some(commit) = self
            .duplicate_commit_on(&mut *tx, &delta, &position, &locked)
            .await?
        {
            return Ok(commit);
        }
        let before = self.restore_execution(&locked)?;
        if before.revision != delta.expected_revision {
            return Err(CoreError::ExecutionConflict);
        }
        match (delta.engine_instance_id.as_deref(), delta.engine_epoch) {
            (Some(engine_instance_id), Some(engine_epoch)) => {
                let current = sqlx::query(
                    "SELECT epoch FROM flektor_engine_membership
                     WHERE instance_id = $1 AND epoch = $2
                       AND state IN ('active', 'draining') AND expires_at > clock_timestamp()
                     FOR SHARE",
                )
                .bind(engine_instance_id)
                .bind(i64::try_from(engine_epoch).map_err(|_| CoreError::InvalidFencing)?)
                .fetch_optional(&mut *tx)
                .await
                .map_err(Self::core_sqlx)?;
                if current.is_none() {
                    return Err(CoreError::InvalidFencing);
                }
            }
            (None, None) => {}
            _ => return Err(CoreError::InvalidFencing),
        }
        if !delta.lock_fences.is_empty() {
            let invocation_id = delta
                .invocation_id
                .as_deref()
                .ok_or(CoreError::InvalidFencing)?;
            let scope_key =
                serde_json::to_string(&context.execution.scope).map_err(|_| CoreError::Store {
                    reason: "PostgreSQL lock scope encoding failed".into(),
                })?;
            let mut seen_lock_keys = BTreeSet::new();
            for lock_fence in &delta.lock_fences {
                lock_fence.validate()?;
                if !seen_lock_keys.insert(lock_fence.lock_key.as_str()) {
                    return Err(CoreError::InvalidFencing);
                }
                let fencing_token = i64::try_from(lock_fence.fencing_token.0)
                    .map_err(|_| CoreError::InvalidFencing)?;
                let current = sqlx::query(
                    "SELECT fencing_token FROM flektor_resource_locks
                     WHERE scope_key = $1 AND lock_key = $2
                       AND execution_id = $3 AND run_id = $4 AND invocation_id = $5
                       AND fencing_token = $6
                       AND (expires_at IS NULL OR expires_at > $7)
                     FOR SHARE",
                )
                .bind(&scope_key)
                .bind(&lock_fence.lock_key)
                .bind(delta.execution.execution_id.as_str())
                .bind(delta.execution.run_id.as_str())
                .bind(invocation_id)
                .bind(fencing_token)
                .bind(context.authority_now())
                .fetch_optional(&mut *tx)
                .await
                .map_err(Self::core_sqlx)?;
                if current.is_none() {
                    return Err(CoreError::InvalidFencing);
                }
            }
        }
        if let Some(fencing_token) = delta.fencing_token.as_ref() {
            let invocation_id = delta
                .invocation_id
                .as_deref()
                .ok_or(CoreError::InvalidFencing)?;
            let claim_owner_id = delta
                .claim_owner_id
                .as_deref()
                .ok_or(CoreError::InvalidFencing)?;
            let claim = sqlx::query(
                "SELECT owner_id, engine_instance_id, engine_epoch, fencing_token, expires_at
                 FROM flektor_node_claims
                 WHERE execution_id = $1 AND run_id = $2
                   AND invocation_id = $3
                 FOR SHARE",
            )
            .bind(delta.execution.execution_id.as_str())
            .bind(delta.execution.run_id.as_str())
            .bind(invocation_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            .ok_or(CoreError::InvalidFencing)?;
            let valid = claim
                .try_get::<String, _>("owner_id")
                .map_err(Self::core_sqlx)?
                == claim_owner_id
                && claim
                    .try_get::<Option<String>, _>("engine_instance_id")
                    .map_err(Self::core_sqlx)?
                    == delta.engine_instance_id
                && claim
                    .try_get::<Option<i64>, _>("engine_epoch")
                    .map_err(Self::core_sqlx)?
                    == Self::checked_epoch(delta.engine_epoch)?
                && claim
                    .try_get::<i64, _>("fencing_token")
                    .map_err(Self::core_sqlx)?
                    == i64::try_from(fencing_token.0).map_err(|_| CoreError::InvalidFencing)?
                && claim
                    .try_get::<DateTime<Utc>, _>("expires_at")
                    .map_err(Self::core_sqlx)?
                    > delta.projection.now;
            if !valid {
                return Err(CoreError::InvalidFencing);
            }
        }
        let mut view = delta.materialize_owned(before)?;
        if let Some(state_migration) = &delta.state_migration {
            view.definition = Arc::clone(&state_migration.target_definition);
        }
        let sequence: i64 = position.try_get("next_sequence").map_err(Self::core_sqlx)?;
        let migration = delta
            .state_migration
            .as_ref()
            .map(|state_migration| state_migration.event());
        let event = ExecutionEvent {
            event_schema_version: EVENT_SCHEMA_VERSION,
            sequence: u64::try_from(sequence).map_err(|_| CoreError::ExecutionConflict)?,
            transition_id: delta.transition_id.clone(),
            execution: delta.execution.clone(),
            generation: view.generation,
            revision: view.revision,
            kind: if migration.is_some() {
                "execution.migrated"
            } else {
                "transition"
            }
            .into(),
            at: delta.projection.now,
            before: None,
            after: Arc::new(view),
            cause: None,
            error: None,
            migration,
        };
        Self::store_transition_on(&mut *tx, &delta, &event).await?;
        let view = Arc::unwrap_or_clone(event.after);
        if let Some(control_receipt) = &delta.control_receipt {
            let claim = &control_receipt.claim;
            let persisted = sqlx::query(
                "UPDATE flektor_scoped_control_receipts
                 SET receipt = $1, applied_revision = $2, applied_at = $3
                 WHERE organization_id = $4 AND project_id = $5 AND environment = $6
                   AND execution_id = $7 AND run_id = $8 AND command_id = $9
                   AND fingerprint = $10 AND owner_id = $11 AND fence = $12
                   AND expires_at > $3 AND receipt IS NULL",
            )
            .bind(&control_receipt.receipt_template)
            .bind(view.revision)
            .bind(delta.projection.now)
            .bind(&claim.identity.scope.organization_id)
            .bind(&claim.identity.scope.project_id)
            .bind(&claim.identity.scope.environment)
            .bind(claim.identity.execution.execution_id.as_str())
            .bind(claim.identity.execution.run_id.as_str())
            .bind(&claim.identity.command_id)
            .bind(&claim.fingerprint)
            .bind(&claim.owner_id)
            .bind(i64::try_from(claim.fence).map_err(|_| CoreError::InvalidFencing)?)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            .rows_affected();
            if persisted != 1 {
                return Err(CoreError::InvalidFencing);
            }
            Self::prune_control_receipts(&mut *tx).await?;
        }
        if let Some(state_migration) = &delta.state_migration {
            let receipt = &state_migration.receipt;
            let control_receipt =
                delta
                    .control_receipt
                    .as_ref()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "migration receipt claim is missing".into(),
                    })?;
            let record = MigrationReceiptRecord {
                fingerprint: control_receipt.claim.fingerprint.clone(),
                receipt: receipt.clone(),
            };
            record.validate()?;
            let persisted = sqlx::query(
                "INSERT INTO flektor_migration_receipts
                    (organization_id, project_id, environment, migration_id,
                     execution_id, run_id, command_id, fingerprint, receipt_json,
                     applied_revision, applied_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                 ON CONFLICT DO NOTHING",
            )
            .bind(&receipt.scope.organization_id)
            .bind(&receipt.scope.project_id)
            .bind(&receipt.scope.environment)
            .bind(&receipt.migration_id)
            .bind(receipt.execution.execution_id.as_str())
            .bind(receipt.execution.run_id.as_str())
            .bind(&receipt.command_id)
            .bind(&record.fingerprint)
            .bind(Json(record))
            .bind(receipt.applied_revision)
            .bind(receipt.applied_at)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            .rows_affected();
            if persisted != 1 {
                return Err(CoreError::MigrationCommandConflict);
            }
        }
        Self::append_outbox(
            &mut *tx,
            &delta.execution,
            &delta.transition_id,
            delta.projection.now,
            &effects,
        )
        .await?;
        PostgresVisibilityIndexer::append_update_on(&mut *tx, &view, delta.projection.now).await?;
        Ok(TransitionCommit {
            view,
            committed: true,
        })
    }

    /// Reads the next event sequence and the event that already holds this transition, if any.
    async fn journal_position_on(
        connection: &mut PgConnection,
        delta: &TransitionDelta,
    ) -> Result<PgRow, CoreError> {
        sqlx::query(
            "SELECT (SELECT COALESCE(MAX(sequence) + 1, 0) FROM flektor_execution_events
                     WHERE execution_id = $1 AND run_id = $2) AS next_sequence,
                    (SELECT event_json FROM flektor_execution_events
                     WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3) AS event_json",
        )
        .bind(delta.execution.execution_id.as_str())
        .bind(delta.execution.run_id.as_str())
        .bind(&delta.transition_id)
        .fetch_one(connection)
        .await
        .map_err(Self::core_sqlx)
    }

    /// Replaces the view with the one in `event` and appends the event. The view travels once: the
    /// server takes it from the event.
    async fn store_transition_on(
        connection: &mut PgConnection,
        delta: &TransitionDelta,
        event: &ExecutionEvent,
    ) -> Result<(), CoreError> {
        let view = &event.after;
        let definition = delta
            .state_migration
            .as_ref()
            .map(|state_migration| Json(&*state_migration.target_definition));
        let stored = sqlx::query(
            "WITH updated AS (
                UPDATE flektor_executions
                SET revision = $1, view_json = $2::jsonb -> 'after',
                    definition_json = COALESCE($3::jsonb, definition_json),
                    workflow_id = $4, status = $5, finished_at = $6, updated_at = $7
                WHERE execution_id = $8 AND run_id = $9 AND revision = $10
                RETURNING execution_id, run_id
             )
             INSERT INTO flektor_execution_events
                (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
             SELECT execution_id, run_id, $11, $12, $1, $2::jsonb, $7 FROM updated",
        )
        .bind(view.revision)
        .bind(Json(event))
        .bind(definition)
        .bind(&view.metadata.workflow_id)
        .bind(view.status.as_str())
        .bind(view.finished_at)
        .bind(event.at)
        .bind(event.execution.execution_id.as_str())
        .bind(event.execution.run_id.as_str())
        .bind(delta.expected_revision)
        .bind(i64::try_from(event.sequence).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(&event.transition_id)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        if stored.rows_affected() != 1 {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(())
    }

    async fn append_event(
        connection: &mut PgConnection,
        event: &ExecutionEvent,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_execution_events
             (execution_id, run_id, sequence, transition_id, revision, event_json, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(event.execution.execution_id.as_str())
        .bind(event.execution.run_id.as_str())
        .bind(i64::try_from(event.sequence).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(&event.transition_id)
        .bind(event.revision)
        .bind(Json(event))
        .bind(event.at)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    async fn workflow_call_parent_state_on(
        &self,
        connection: &mut PgConnection,
        scope: &ProductScope,
        parent: &ExecutionRef,
    ) -> Result<(u16, bool), CoreError> {
        let row = sqlx::query(
            "SELECT view_json, definition_json FROM flektor_executions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 FOR SHARE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(parent.execution_id.as_str())
        .bind(parent.run_id.as_str())
        .fetch_optional(connection)
        .await
        .map_err(Self::core_sqlx)?
        .ok_or(CoreError::ExecutionNotFound)?;
        let view = self.restore_row(&row)?;
        Ok((
            view.metadata.workflow_call_depth,
            view.control.cancellation_requested || view.status == WorkflowStatus::Cancelled,
        ))
    }

    async fn append_outbox(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        transition_id: &str,
        created_at: DateTime<Utc>,
        effects: &Effects,
    ) -> Result<(), CoreError> {
        let effect_count = effects
            .jobs
            .len()
            .saturating_add(effects.outbox.len())
            .saturating_add(effects.events.len())
            .saturating_add(effects.flow_control_releases.len());
        if effect_count > MAX_OUTBOX_BATCH {
            return Err(CoreError::InvalidCommand {
                reason: "transition exceeds the PostgreSQL outbox batch limit".into(),
            });
        }
        PostgresJobOutbox::append_transition_jobs_on(
            connection,
            execution,
            transition_id,
            created_at,
            effects,
        )
        .await?;
        for release in &effects.flow_control_releases {
            sqlx::query(
                "INSERT INTO flektor_flow_control_releases
                 (execution_id, run_id, transition_id, created_at)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (execution_id, run_id, transition_id) DO NOTHING",
            )
            .bind(release.execution.execution_id.as_str())
            .bind(release.execution.run_id.as_str())
            .bind(&release.transition_id)
            .bind(created_at)
            .execute(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?;
        }
        Ok(())
    }

    async fn replay_event_values(
        &self,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: Option<usize>,
    ) -> Result<(Vec<ExecutionEvent>, Option<u64>), CoreError> {
        let available_from = sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MIN(sequence) FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .map(u64::try_from)
        .transpose()
        .map_err(|_| CoreError::Store {
            reason: "negative journal sequence".into(),
        })?;
        let after_sequence = after_sequence
            .map(i64::try_from)
            .transpose()
            .map_err(|_| CoreError::ExecutionConflict)?
            .unwrap_or(-1);
        let events_row = match limit {
            Some(limit) => {
                let limit = i64::try_from(limit.min(MAX_REPLAY_PAGE_SIZE))
                    .map_err(|_| CoreError::ExecutionConflict)?;
                sqlx::query(
                    "SELECT COALESCE(jsonb_agg(event_json ORDER BY sequence), '[]'::jsonb) AS events
                     FROM (
                        SELECT sequence, event_json FROM flektor_execution_events
                        WHERE execution_id = $1 AND run_id = $2 AND sequence > $3
                        ORDER BY sequence LIMIT $4
                     ) AS page",
                )
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .bind(after_sequence)
                .bind(limit)
                .fetch_one(&self.pool)
                .await
                .map_err(Self::core_sqlx)?
            }
            None => sqlx::query(
                "SELECT COALESCE(jsonb_agg(event_json ORDER BY sequence), '[]'::jsonb) AS events
                 FROM flektor_execution_events
                 WHERE execution_id = $1 AND run_id = $2 AND sequence > $3",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(after_sequence)
            .fetch_one(&self.pool)
            .await
            .map_err(Self::core_sqlx)?,
        };
        let mut events: Vec<ExecutionEvent> = Self::decode_column(&events_row, "events")?;
        if !events.is_empty() {
            let definition = sqlx::query(
                "SELECT definition_json FROM flektor_executions
                 WHERE execution_id = $1 AND run_id = $2",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(Self::core_sqlx)?
            .ok_or(CoreError::ExecutionNotFound)?;
            let definition = Arc::new(Self::decode_column(&definition, "definition_json")?);
            for event in &mut events {
                Arc::make_mut(&mut event.after).definition = Arc::clone(&definition);
                if let Some(before) = &mut event.before {
                    Arc::make_mut(before).definition = Arc::clone(&definition);
                }
            }
        }
        Ok((events, available_from))
    }

    async fn claim_fence(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
    ) -> Result<u64, CoreError> {
        let fence = sqlx::query_scalar::<_, i64>(
            "INSERT INTO flektor_execution_fence_counters (execution_id, run_id, next_fence)
             VALUES ($1, $2, 2)
             ON CONFLICT (execution_id, run_id)
             DO UPDATE SET next_fence = flektor_execution_fence_counters.next_fence + 1
             RETURNING next_fence - 1",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(connection)
        .await
        .map_err(Self::core_sqlx)?;
        u64::try_from(fence).map_err(|_| CoreError::InvalidFencing)
    }

    async fn prune_control_receipts(connection: &mut PgConnection) -> Result<(), CoreError> {
        sqlx::query(
            "WITH ranked_receipts AS (
                SELECT ctid, row_number() OVER (
                    PARTITION BY organization_id, project_id, environment
                    ORDER BY applied_at DESC NULLS LAST, execution_id, run_id, command_id
                ) AS receipt_rank
                FROM flektor_scoped_control_receipts
                WHERE receipt IS NOT NULL
             )
             DELETE FROM flektor_scoped_control_receipts AS receipts
             USING ranked_receipts
             WHERE receipts.ctid = ranked_receipts.ctid
               AND ranked_receipts.receipt_rank > $1",
        )
        .bind(MAX_CONTROL_RECEIPTS_PER_SCOPE)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    /// Returns the commit that already stored this transition, read from its journal `position` and
    /// the `locked` execution row.
    async fn duplicate_commit_on(
        &self,
        connection: &mut PgConnection,
        delta: &TransitionDelta,
        position: &PgRow,
        locked: &ExecutionRow,
    ) -> Result<Option<TransitionCommit>, CoreError> {
        if position
            .try_get_raw("event_json")
            .map_err(Self::core_sqlx)?
            .is_null()
        {
            return Ok(None);
        }
        let stored: ExecutionEvent = Self::decode_column(position, "event_json")?;
        if stored.revision != delta.revision {
            return Err(CoreError::ExecutionConflict);
        }
        if let Some(control_receipt) = &delta.control_receipt {
            let claim = &control_receipt.claim;
            let receipt = sqlx::query(
                "SELECT fingerprint, receipt, applied_revision
                 FROM flektor_scoped_control_receipts
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5 AND command_id = $6",
            )
            .bind(&claim.identity.scope.organization_id)
            .bind(&claim.identity.scope.project_id)
            .bind(&claim.identity.scope.environment)
            .bind(claim.identity.execution.execution_id.as_str())
            .bind(claim.identity.execution.run_id.as_str())
            .bind(&claim.identity.command_id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?;
            let matches = if let Some(row) = receipt {
                let fingerprint: String = row.try_get("fingerprint").map_err(Self::core_sqlx)?;
                let receipt: Option<Vec<u8>> = row.try_get("receipt").map_err(Self::core_sqlx)?;
                let applied_revision: Option<i64> =
                    row.try_get("applied_revision").map_err(Self::core_sqlx)?;
                fingerprint == claim.fingerprint
                    && receipt.as_deref() == Some(control_receipt.receipt_template.as_slice())
                    && applied_revision == Some(stored.revision)
            } else {
                false
            };
            if !matches {
                return Err(CoreError::ExecutionConflict);
            }
        }
        let mut view = Arc::unwrap_or_clone(stored.after);
        view.definition = self.restore_known_definition(&view.definition_hash, locked)?;
        Ok(Some(TransitionCommit {
            view,
            committed: false,
        }))
    }
}

#[async_trait]
impl ExecutionWorkflowRegistryStore for PostgresStorage {
    async fn count_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let workflows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_workflow_registry WHERE organization_id = $1",
        )
        .bind(organization_id)
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        let entities: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM flektor_entities WHERE organization_id = $1")
                .bind(organization_id)
                .fetch_one(&self.pool)
                .await
                .map_err(Self::core_sqlx)?;
        let source_bindings: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_source_bindings WHERE organization_id = $1",
        )
        .bind(organization_id)
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(OrganizationRegistrationRemoval {
            workflows: usize::try_from(workflows).map_err(|_| CoreError::ExecutionConflict)?,
            entities: usize::try_from(entities).map_err(|_| CoreError::ExecutionConflict)?,
            source_bindings: usize::try_from(source_bindings)
                .map_err(|_| CoreError::ExecutionConflict)?,
        })
    }

    async fn remove_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let workflows =
            sqlx::query("DELETE FROM flektor_workflow_registry WHERE organization_id = $1")
                .bind(organization_id)
                .execute(&mut *transaction)
                .await
                .map_err(Self::core_sqlx)?
                .rows_affected();
        sqlx::query("DELETE FROM flektor_workflow_registry_revisions WHERE organization_id = $1")
            .bind(organization_id)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        let entities = sqlx::query("DELETE FROM flektor_entities WHERE organization_id = $1")
            .bind(organization_id)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?
            .rows_affected();
        let source_bindings =
            sqlx::query("DELETE FROM flektor_source_bindings WHERE organization_id = $1")
                .bind(organization_id)
                .execute(&mut *transaction)
                .await
                .map_err(Self::core_sqlx)?
                .rows_affected();
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(OrganizationRegistrationRemoval {
            workflows: usize::try_from(workflows).map_err(|_| CoreError::ExecutionConflict)?,
            entities: usize::try_from(entities).map_err(|_| CoreError::ExecutionConflict)?,
            source_bindings: usize::try_from(source_bindings)
                .map_err(|_| CoreError::ExecutionConflict)?,
        })
    }

    async fn register_workflow(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        record.validate().map_err(|_| CoreError::InvalidCommand {
            reason: "workflow registration is invalid".into(),
        })?;
        let registration = record.registration;
        let scope = &registration.scope;
        let version = registration.version.to_string();
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &registration.definition_id).await?;
        Self::ensure_workflow_registry_revision(
            &mut transaction,
            scope,
            &registration.definition_id,
        )
        .await?;

        if let Some(tag) = &registration.version_tag {
            let tag_version = sqlx::query_scalar::<_, String>(
                "SELECT version FROM flektor_workflow_registry_tags
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND tag = $5",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&registration.definition_id)
            .bind(tag)
            .fetch_optional(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            if tag_version.is_some_and(|existing| existing.as_str() != version.as_str()) {
                return Err(CoreError::ExecutionConflict);
            }
        }

        let existing = sqlx::query_scalar::<_, Json<Value>>(
            "SELECT record_json FROM flektor_workflow_registry
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND version = $5 FOR UPDATE",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&registration.definition_id)
        .bind(&version)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some(existing) = existing {
            let existing: WorkflowRegistryRecord = Self::decode(existing.0)?;
            let same_artifact = existing.registration.artifact.digest
                == registration.artifact.digest
                && existing.registration.program.owner_key() == registration.program.owner_key();
            if !same_artifact {
                return Err(CoreError::ExecutionConflict);
            }
            if let Some(tag) = &registration.version_tag {
                let inserted_tag = sqlx::query_scalar::<_, String>(
                    "INSERT INTO flektor_workflow_registry_tags
                     (organization_id, project_id, environment, definition_id, tag, version)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     ON CONFLICT (organization_id, project_id, environment, definition_id, tag)
                     DO NOTHING
                     RETURNING tag",
                )
                .bind(&scope.organization_id)
                .bind(&scope.project_id)
                .bind(&scope.environment)
                .bind(&registration.definition_id)
                .bind(tag)
                .bind(&version)
                .fetch_optional(&mut *transaction)
                .await
                .map_err(Self::core_sqlx)?;
                if inserted_tag.is_some() {
                    Self::bump_workflow_registry_revision(
                        &mut transaction,
                        scope,
                        &registration.definition_id,
                    )
                    .await?;
                }
            }
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(RegistrationDecision {
                registration: existing.registration,
                outcome: ReceiptOutcome::Deduplicated,
            });
        }

        sqlx::query(
            "INSERT INTO flektor_workflow_registry
             (organization_id, project_id, environment, definition_id, version,
              version_major, version_minor, version_patch, record_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&registration.definition_id)
        .bind(&version)
        .bind(i64::try_from(registration.version.major).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(i64::try_from(registration.version.minor).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(i64::try_from(registration.version.patch).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(Json(Self::encode(&WorkflowRegistryRecord::new(
            registration.clone(),
        ))?))
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some(tag) = &registration.version_tag {
            sqlx::query(
                "INSERT INTO flektor_workflow_registry_tags
                 (organization_id, project_id, environment, definition_id, tag, version)
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&registration.definition_id)
            .bind(tag)
            .bind(&version)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        }
        Self::bump_workflow_registry_revision(&mut transaction, scope, &registration.definition_id)
            .await?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(RegistrationDecision {
            registration,
            outcome: ReceiptOutcome::Created,
        })
    }

    async fn lookup_workflow(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT record_json FROM flektor_workflow_registry
             WHERE organization_id = ",
        );
        query
            .push_bind(&scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND environment = ")
            .push_bind(&scope.environment)
            .push(" AND definition_id = ")
            .push_bind(definition_id);
        match selector {
            VersionSelector::Version(version) => {
                query.push(" AND version = ").push_bind(version.to_string());
            }
            VersionSelector::Latest => {}
            VersionSelector::Deployment => {
                query
                    .push(
                        " AND version = (SELECT tag.version FROM flektor_workflow_registry_tags tag
                 WHERE tag.organization_id = flektor_workflow_registry.organization_id
                   AND tag.project_id = flektor_workflow_registry.project_id
                   AND tag.environment = flektor_workflow_registry.environment
                   AND tag.definition_id = flektor_workflow_registry.definition_id
                   AND tag.tag = ",
                    )
                    .push_bind("deployment")
                    .push(")");
            }
            VersionSelector::Tag(tag) => {
                query
                    .push(
                        " AND version = (SELECT tag.version FROM flektor_workflow_registry_tags tag
                     WHERE tag.organization_id = flektor_workflow_registry.organization_id
                       AND tag.project_id = flektor_workflow_registry.project_id
                       AND tag.environment = flektor_workflow_registry.environment
                       AND tag.definition_id = flektor_workflow_registry.definition_id
                       AND tag.tag = ",
                    )
                    .push_bind(tag)
                    .push(")");
            }
        }
        query.push(" ORDER BY version_major DESC, version_minor DESC, version_patch DESC LIMIT 1");
        let record = query
            .build_query_scalar::<Json<Value>>()
            .fetch_optional(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        record.map(|record| Self::decode(record.0)).transpose()
    }

    async fn lookup_workflow_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let record = self.lookup_workflow(scope, definition_id, selector).await?;
        let Some(record) = record else {
            return Ok(None);
        };
        let version = record.registration.version.to_string();
        let disabled = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry_version_lifecycle
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND version = $5
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(definition_id)
        .bind(&version)
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        if disabled {
            return Err(CoreError::WorkflowVersionDisabled {
                workflow_id: definition_id.to_owned(),
                version,
            });
        }
        Ok(Some(record))
    }

    async fn update_workflow_tag(
        &self,
        scope: &ProductScope,
        mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, CoreError> {
        mutation
            .context
            .validate()
            .map_err(|_| CoreError::PolicyRejected {
                reason: "workflow registry mutation was rejected".into(),
            })?;
        validate_version_tag(&mutation.tag).map_err(|_| CoreError::PolicyRejected {
            reason: "workflow registry mutation was rejected".into(),
        })?;
        let expected_revision =
            i64::try_from(mutation.expected_revision).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow registry revision is invalid".into(),
            })?;
        let target = mutation.target_version.to_string();
        let expected = mutation.expected_version.map(|version| version.to_string());
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &mutation.workflow_id).await?;
        let actual_revision =
            Self::ensure_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        if actual_revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: mutation.expected_revision,
                actual: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        let previous = sqlx::query_scalar::<_, String>(
            "SELECT version FROM flektor_workflow_registry_tags
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND tag = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if previous != expected {
            return Err(CoreError::WorkflowRegistrationConflict);
        }
        let target_exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND version = $5
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&target)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if !target_exists {
            return Err(CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            });
        }
        let disabled = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry_version_lifecycle
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND version = $5
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&target)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if disabled {
            return Err(CoreError::WorkflowVersionDisabled {
                workflow_id: mutation.workflow_id,
                version: target,
            });
        }
        let actual = u64::try_from(actual_revision).unwrap_or_default();
        if previous.as_deref() == Some(target.as_str()) {
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(TagUpdate {
                tag: mutation.tag,
                previous: mutation.expected_version,
                current: mutation.target_version,
                revision: actual,
            });
        }
        let revision =
            Self::bump_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_tags
             (organization_id, project_id, environment, definition_id, tag, version)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (organization_id, project_id, environment, definition_id, tag)
             DO UPDATE SET version = EXCLUDED.version",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(&target)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_workflow_registry_tag_history
             (organization_id, project_id, environment, definition_id, tag, revision,
              previous_version, current_version, actor, reason, changed_at, command_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(revision)
        .bind(previous.as_deref())
        .bind(&target)
        .bind(&mutation.context.actor)
        .bind(&mutation.context.reason)
        .bind(mutation.context.at)
        .bind(&mutation.context.command_id)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query(
            "DELETE FROM flektor_workflow_registry_tag_history
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND tag = $5 AND revision NOT IN (
                   SELECT revision FROM flektor_workflow_registry_tag_history
                   WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                     AND definition_id = $4 AND tag = $5
                   ORDER BY revision DESC LIMIT $6
               )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&mutation.tag)
        .bind(i64::try_from(MAX_WORKFLOW_TAG_HISTORY).unwrap_or(i64::MAX))
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        let previous = previous
            .map(|version| {
                version.parse().map_err(|_| CoreError::InvalidCommand {
                    reason: "stored workflow version is invalid".into(),
                })
            })
            .transpose()?;
        Ok(TagUpdate {
            tag: mutation.tag,
            previous,
            current: mutation.target_version,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn set_workflow_version_disabled(
        &self,
        scope: &ProductScope,
        mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, CoreError> {
        mutation
            .context
            .validate()
            .map_err(|_| CoreError::PolicyRejected {
                reason: "workflow registry mutation was rejected".into(),
            })?;
        let expected_revision =
            i64::try_from(mutation.expected_revision).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow registry revision is invalid".into(),
            })?;
        let version = mutation.version.to_string();
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        Self::lock_workflow_registry(&mut transaction, scope, &mutation.workflow_id).await?;
        let actual_revision =
            Self::ensure_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        if actual_revision != expected_revision {
            return Err(CoreError::AdminRevisionConflict {
                expected: mutation.expected_revision,
                actual: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        let version_exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND version = $5
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&version)
        .fetch_one(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if !version_exists {
            return Err(CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            });
        }
        let status = sqlx::query(
            "SELECT disabled_reason, disabled_actor, disabled_at
             FROM flektor_workflow_registry_version_lifecycle
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4 AND version = $5",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&mutation.workflow_id)
        .bind(&version)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        let existing_status = if let Some(row) = status {
            VersionStatus::Disabled {
                reason: row.try_get("disabled_reason").map_err(Self::core_sqlx)?,
                actor: row.try_get("disabled_actor").map_err(Self::core_sqlx)?,
                changed_at: row.try_get("disabled_at").map_err(Self::core_sqlx)?,
            }
        } else {
            VersionStatus::Active
        };
        if existing_status.is_disabled() == mutation.disabled {
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(VersionDisableUpdate {
                version: mutation.version,
                status: existing_status,
                revision: u64::try_from(actual_revision).unwrap_or_default(),
            });
        }
        if mutation.disabled {
            let selected = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (
                     SELECT 1 FROM flektor_workflow_registry_tags
                     WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                       AND definition_id = $4 AND version = $5
                 )",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&mutation.workflow_id)
            .bind(&version)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            if selected {
                return Err(CoreError::WorkflowVersionTagInUse);
            }
        }
        let revision =
            Self::bump_workflow_registry_revision(&mut transaction, scope, &mutation.workflow_id)
                .await?;
        let next_status = if mutation.disabled {
            sqlx::query(
                "INSERT INTO flektor_workflow_registry_version_lifecycle
                 (organization_id, project_id, environment, definition_id, version,
                  disabled_reason, disabled_actor, disabled_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (organization_id, project_id, environment, definition_id, version)
                 DO UPDATE SET disabled_reason = EXCLUDED.disabled_reason,
                               disabled_actor = EXCLUDED.disabled_actor,
                               disabled_at = EXCLUDED.disabled_at",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&mutation.workflow_id)
            .bind(&version)
            .bind(&mutation.context.reason)
            .bind(&mutation.context.actor)
            .bind(mutation.context.at)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            VersionStatus::Disabled {
                reason: mutation.context.reason,
                actor: mutation.context.actor,
                changed_at: mutation.context.at,
            }
        } else {
            sqlx::query(
                "DELETE FROM flektor_workflow_registry_version_lifecycle
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND version = $5",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(&mutation.workflow_id)
            .bind(&version)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            VersionStatus::Active
        };
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(VersionDisableUpdate {
            version: mutation.version,
            status: next_status,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn workflow_tag_history(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        validate_version_tag(tag).map_err(|_| CoreError::PolicyRejected {
            reason: "workflow registry mutation was rejected".into(),
        })?;
        let rows = sqlx::query(
            "SELECT organization_id, project_id, environment, definition_id, tag, revision,
                    previous_version, current_version, actor, reason, changed_at, command_id
             FROM (
                 SELECT * FROM flektor_workflow_registry_tag_history
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4 AND tag = $5
                 ORDER BY revision DESC LIMIT $6
             ) history
             ORDER BY revision ASC",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(workflow_id)
        .bind(tag)
        .bind(i64::try_from(MAX_WORKFLOW_TAG_HISTORY).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let previous = row
                    .try_get::<Option<String>, _>("previous_version")
                    .map_err(Self::core_sqlx)?
                    .map(|version| {
                        version.parse().map_err(|_| CoreError::InvalidCommand {
                            reason: "stored workflow version is invalid".into(),
                        })
                    })
                    .transpose()?;
                let current = row
                    .try_get::<String, _>("current_version")
                    .map_err(Self::core_sqlx)?
                    .parse()
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "stored workflow version is invalid".into(),
                    })?;
                let revision: i64 = row.try_get("revision").map_err(Self::core_sqlx)?;
                Ok(TagHistoryEntry {
                    scope: ProductScope::new(
                        row.try_get::<String, _>("organization_id")
                            .map_err(Self::core_sqlx)?,
                        row.try_get::<String, _>("project_id")
                            .map_err(Self::core_sqlx)?,
                        row.try_get::<String, _>("environment")
                            .map_err(Self::core_sqlx)?,
                    )
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "stored workflow scope is invalid".into(),
                    })?,
                    workflow_id: row.try_get("definition_id").map_err(Self::core_sqlx)?,
                    tag: row.try_get("tag").map_err(Self::core_sqlx)?,
                    previous,
                    current,
                    actor: row.try_get("actor").map_err(Self::core_sqlx)?,
                    reason: row.try_get("reason").map_err(Self::core_sqlx)?,
                    at: row.try_get("changed_at").map_err(Self::core_sqlx)?,
                    command_id: row.try_get("command_id").map_err(Self::core_sqlx)?,
                    revision: u64::try_from(revision).unwrap_or_default(),
                })
            })
            .collect()
    }

    async fn list_workflow_versions(
        &self,
        scope: &ProductScope,
        query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        let exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                 SELECT 1 FROM flektor_workflow_registry
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND definition_id = $4
             )",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&query.workflow_id)
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        if !exists {
            return Err(CoreError::CommandNotFound {
                identifier: "workflow version".into(),
            });
        }
        let limit = query.limit.clamp(1, MAX_WORKFLOW_VERSION_PAGE_SIZE);
        let fetch_limit = i64::try_from(limit + 1).unwrap_or(i64::MAX);
        let mut statement = QueryBuilder::<Postgres>::new(
            "SELECT registry.version, lifecycle.disabled_reason, lifecycle.disabled_actor,
                    lifecycle.disabled_at,
                    COALESCE(array_agg(tags.tag ORDER BY tags.tag)
                        FILTER (WHERE tags.tag IS NOT NULL), ARRAY[]::text[]) AS tags,
                    (SELECT COUNT(*) FROM flektor_executions executions
                     WHERE executions.organization_id = registry.organization_id
                       AND executions.project_id = registry.project_id
                       AND executions.environment = registry.environment
                       AND executions.workflow_id = registry.definition_id
                       AND executions.status NOT IN ('succeeded', 'compensated', 'failed', 'cancelled')
                       AND executions.view_json #>> '{pins,definition,version}' = registry.version)
                        AS active_executions
             FROM flektor_workflow_registry registry
             LEFT JOIN flektor_workflow_registry_version_lifecycle lifecycle
               ON lifecycle.organization_id = registry.organization_id
              AND lifecycle.project_id = registry.project_id
              AND lifecycle.environment = registry.environment
              AND lifecycle.definition_id = registry.definition_id
              AND lifecycle.version = registry.version
             LEFT JOIN flektor_workflow_registry_tags tags
               ON tags.organization_id = registry.organization_id
              AND tags.project_id = registry.project_id
              AND tags.environment = registry.environment
              AND tags.definition_id = registry.definition_id
              AND tags.version = registry.version
             WHERE registry.organization_id = ",
        );
        statement
            .push_bind(&scope.organization_id)
            .push(" AND registry.project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND registry.environment = ")
            .push_bind(&scope.environment)
            .push(" AND registry.definition_id = ")
            .push_bind(&query.workflow_id);
        if let Some(after) = query.after {
            let major = i64::try_from(after.major).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            let minor = i64::try_from(after.minor).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            let patch = i64::try_from(after.patch).map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
            statement
                .push(" AND (registry.version_major, registry.version_minor, registry.version_patch) > (")
                .push_bind(major)
                .push(", ")
                .push_bind(minor)
                .push(", ")
                .push_bind(patch)
                .push(")");
        }
        statement
            .push(" GROUP BY registry.organization_id, registry.project_id, registry.environment,")
            .push(" registry.definition_id, registry.version, registry.version_major,")
            .push(" registry.version_minor, registry.version_patch, lifecycle.disabled_reason,")
            .push(" lifecycle.disabled_actor, lifecycle.disabled_at")
            .push(" ORDER BY registry.version_major, registry.version_minor,")
            .push(" registry.version_patch LIMIT ")
            .push_bind(fetch_limit);
        let rows = statement
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        let has_more = rows.len() > limit;
        let mut items = Vec::with_capacity(rows.len().min(limit));
        for row in rows.into_iter().take(limit) {
            let version = row
                .try_get::<String, _>("version")
                .map_err(Self::core_sqlx)?
                .parse()
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "stored workflow version is invalid".into(),
                })?;
            let disabled_reason: Option<String> =
                row.try_get("disabled_reason").map_err(Self::core_sqlx)?;
            let status = if let Some(reason) = disabled_reason {
                VersionStatus::Disabled {
                    reason,
                    actor: row.try_get("disabled_actor").map_err(Self::core_sqlx)?,
                    changed_at: row.try_get("disabled_at").map_err(Self::core_sqlx)?,
                }
            } else {
                VersionStatus::Active
            };
            let tags: Vec<String> = row.try_get("tags").map_err(Self::core_sqlx)?;
            let active_executions: i64 =
                row.try_get("active_executions").map_err(Self::core_sqlx)?;
            items.push(WorkflowVersionSummary {
                version,
                status,
                tags,
                active_executions: u64::try_from(active_executions).unwrap_or_default(),
            });
        }
        let next_after = has_more
            .then(|| items.last().map(|item| item.version))
            .flatten();
        let revision: i64 = sqlx::query_scalar(
            "SELECT revision FROM flektor_workflow_registry_revisions
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND definition_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&query.workflow_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .unwrap_or_default();
        Ok(WorkflowVersionPage {
            items,
            next_after,
            active_counts_approximate: false,
            revision: u64::try_from(revision).unwrap_or_default(),
        })
    }

    async fn register_source_binding(
        &self,
        record: SourceBindingRecord,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.register_source_binding_pg(record).await
    }

    async fn set_source_binding_status(
        &self,
        binding: &SourceBindingRef,
        status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.set_source_binding_status_pg(binding, status).await
    }

    async fn lookup_source_binding(
        &self,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        self.lookup_source_binding_pg(binding).await
    }

    async fn list_source_bindings(
        &self,
        context: &NodeContext,
    ) -> Result<Vec<SourceBindingRecord>, CoreError> {
        self.list_source_bindings_pg(context).await
    }
}

#[async_trait]
impl ExecutionControlReceiptStore for PostgresStorage {
    async fn lookup_scoped_control_receipt(
        &self,
        identity: &ControlReceiptIdentity,
    ) -> Result<Option<ControlReceiptRecord>, CoreError> {
        identity.validate()?;
        let row = sqlx::query(
            "SELECT fingerprint, receipt, applied_revision, applied_at
             FROM flektor_scoped_control_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6",
        )
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&identity.command_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let Some(receipt) = row
            .try_get::<Option<Vec<u8>>, _>("receipt")
            .map_err(Self::core_sqlx)?
        else {
            return Ok(None);
        };
        let record = ControlReceiptRecord {
            fingerprint: row.try_get("fingerprint").map_err(Self::core_sqlx)?,
            receipt,
            applied_revision: row.try_get("applied_revision").map_err(Self::core_sqlx)?,
            applied_at: row.try_get("applied_at").map_err(Self::core_sqlx)?,
        };
        record.validate()?;
        Ok(Some(record))
    }

    async fn claim_scoped_control_receipt(
        &self,
        request: ControlReceiptClaimRequest,
    ) -> Result<ControlReceiptClaimOutcome, CoreError> {
        request.validate()?;
        let now = Utc::now();
        let expires_at = now
            .checked_add_signed(ChronoDuration::milliseconds(
                i64::try_from(request.lease_ms).map_err(|_| CoreError::InvalidFencing)?,
            ))
            .ok_or(CoreError::InvalidFencing)?;
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let identity = &request.identity;
        let advisory_key = format!(
            "{}:{}:{}",
            identity.scope.canonical_key(),
            identity.execution.canonical(),
            identity.command_id
        );
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(advisory_key)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
        let row = sqlx::query(
            "SELECT fingerprint, owner_id, fence, expires_at, receipt, applied_revision, applied_at
             FROM flektor_scoped_control_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6 FOR UPDATE",
        )
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&identity.command_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        let outcome = if let Some(row) = row {
            let fingerprint: String = row.try_get("fingerprint").map_err(Self::core_sqlx)?;
            if fingerprint != request.fingerprint {
                ControlReceiptClaimOutcome::Conflict { fingerprint }
            } else if let Some(receipt) = row
                .try_get::<Option<Vec<u8>>, _>("receipt")
                .map_err(Self::core_sqlx)?
            {
                ControlReceiptClaimOutcome::Existing {
                    record: ControlReceiptRecord {
                        fingerprint,
                        receipt,
                        applied_revision: row
                            .try_get("applied_revision")
                            .map_err(Self::core_sqlx)?,
                        applied_at: row.try_get("applied_at").map_err(Self::core_sqlx)?,
                    },
                }
            } else {
                let current_expiry: DateTime<Utc> =
                    row.try_get("expires_at").map_err(Self::core_sqlx)?;
                if current_expiry > now {
                    ControlReceiptClaimOutcome::InProgress {
                        fingerprint,
                        expires_at: current_expiry,
                    }
                } else {
                    let fence = row
                        .try_get::<i64, _>("fence")
                        .map_err(Self::core_sqlx)?
                        .checked_add(1)
                        .ok_or(CoreError::InvalidFencing)?;
                    sqlx::query(
                        "UPDATE flektor_scoped_control_receipts
                         SET owner_id = $1, fence = $2, expires_at = $3
                         WHERE organization_id = $4 AND project_id = $5 AND environment = $6
                           AND execution_id = $7 AND run_id = $8 AND command_id = $9",
                    )
                    .bind(&request.owner_id)
                    .bind(fence)
                    .bind(expires_at)
                    .bind(&identity.scope.organization_id)
                    .bind(&identity.scope.project_id)
                    .bind(&identity.scope.environment)
                    .bind(identity.execution.execution_id.as_str())
                    .bind(identity.execution.run_id.as_str())
                    .bind(&identity.command_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(Self::core_sqlx)?;
                    ControlReceiptClaimOutcome::Claimed {
                        claim: ControlReceiptClaim {
                            identity: identity.clone(),
                            fingerprint,
                            owner_id: request.owner_id,
                            fence: u64::try_from(fence).map_err(|_| CoreError::InvalidFencing)?,
                            expires_at,
                        },
                    }
                }
            }
        } else {
            sqlx::query(
                "INSERT INTO flektor_scoped_control_receipts
                 (organization_id, project_id, environment, execution_id, run_id, command_id,
                  fingerprint, owner_id, fence, expires_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1, $9)",
            )
            .bind(&identity.scope.organization_id)
            .bind(&identity.scope.project_id)
            .bind(&identity.scope.environment)
            .bind(identity.execution.execution_id.as_str())
            .bind(identity.execution.run_id.as_str())
            .bind(&identity.command_id)
            .bind(&request.fingerprint)
            .bind(&request.owner_id)
            .bind(expires_at)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
            ControlReceiptClaimOutcome::Claimed {
                claim: ControlReceiptClaim {
                    identity: identity.clone(),
                    fingerprint: request.fingerprint,
                    owner_id: request.owner_id,
                    fence: 1,
                    expires_at,
                },
            }
        };
        tx.commit().await.map_err(Self::core_sqlx)?;
        Ok(outcome)
    }

    async fn renew_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
        lease_ms: u64,
    ) -> Result<Option<ControlReceiptClaim>, CoreError> {
        claim.validate()?;
        if lease_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt lease must be positive".into(),
            });
        }
        let now = Utc::now();
        let expires_at = now
            .checked_add_signed(ChronoDuration::milliseconds(
                i64::try_from(lease_ms).map_err(|_| CoreError::InvalidFencing)?,
            ))
            .ok_or(CoreError::InvalidFencing)?;
        let identity = &claim.identity;
        let updated = sqlx::query(
            "UPDATE flektor_scoped_control_receipts SET expires_at = $1
             WHERE organization_id = $2 AND project_id = $3 AND environment = $4
               AND execution_id = $5 AND run_id = $6 AND command_id = $7
               AND fingerprint = $8 AND owner_id = $9 AND fence = $10
               AND expires_at > $11 AND receipt IS NULL",
        )
        .bind(expires_at)
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&identity.command_id)
        .bind(&claim.fingerprint)
        .bind(&claim.owner_id)
        .bind(i64::try_from(claim.fence).map_err(|_| CoreError::InvalidFencing)?)
        .bind(now)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        Ok((updated == 1).then(|| ControlReceiptClaim {
            identity: identity.clone(),
            fingerprint: claim.fingerprint.clone(),
            owner_id: claim.owner_id.clone(),
            fence: claim.fence,
            expires_at,
        }))
    }

    async fn persist_scoped_control_receipt(
        &self,
        claim: &ControlReceiptClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        claim.validate()?;
        if receipt.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "control receipt is empty".into(),
            });
        }
        let identity = &claim.identity;
        let updated = sqlx::query(
            "UPDATE flektor_scoped_control_receipts SET receipt = $1
             WHERE organization_id = $2 AND project_id = $3 AND environment = $4
               AND execution_id = $5 AND run_id = $6 AND command_id = $7
               AND fingerprint = $8 AND owner_id = $9 AND fence = $10
               AND expires_at > clock_timestamp() AND receipt IS NULL",
        )
        .bind(receipt)
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&identity.command_id)
        .bind(&claim.fingerprint)
        .bind(&claim.owner_id)
        .bind(i64::try_from(claim.fence).map_err(|_| CoreError::InvalidFencing)?)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        if updated != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn release_scoped_control_receipt_claim(
        &self,
        claim: &ControlReceiptClaim,
    ) -> Result<(), CoreError> {
        claim.validate()?;
        let identity = &claim.identity;
        sqlx::query(
            "UPDATE flektor_scoped_control_receipts SET expires_at = clock_timestamp()
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6
               AND fingerprint = $7 AND owner_id = $8 AND fence = $9 AND receipt IS NULL",
        )
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&identity.command_id)
        .bind(&claim.fingerprint)
        .bind(&claim.owner_id)
        .bind(i64::try_from(claim.fence).map_err(|_| CoreError::InvalidFencing)?)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }
}

#[async_trait]
impl ExecutionJournalStore for PostgresStorage {
    fn capabilities(&self) -> PersistenceCapabilities {
        PersistenceCapabilities {
            migration_apply: true,
            ..PersistenceCapabilities::durable()
        }
    }

    async fn load(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, CoreError> {
        self.load_view(execution).await
    }

    async fn load_delivery_view(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionDeliveryView>, CoreError> {
        self.load_delivery_facts(execution).await
    }

    fn terminal_wakeups(&self) -> Option<BoxStream<'static, TerminalWakeup>> {
        Some(TerminalWakeListener::stream(self.clone()))
    }

    async fn view_revision_matches(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        revision: i64,
    ) -> Result<bool, CoreError> {
        sqlx::query_scalar::<_, bool>(
            "SELECT revision = $3 FROM flektor_executions
             WHERE execution_id = $1 AND run_id = $2",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(revision)
        .fetch_optional(&self.pool)
        .await
        .map(|matches| matches.unwrap_or(false))
        .map_err(Self::core_sqlx)
    }

    async fn start(
        &self,
        context: &NodeContext,
        request: StartRequest,
    ) -> Result<InvocationReceipt, CoreError> {
        let execution = request.view.execution.clone();
        execution.validate()?;
        request.view.metadata.scope.validate()?;
        if request.view.metadata.execution != execution {
            return Err(CoreError::InvalidCommand {
                reason: "execution metadata identity does not match the snapshot".into(),
            });
        }
        let scope = &request.view.metadata.scope;
        let now = request.view.metadata.now.unwrap_or_else(|| context.now());
        let idempotency_key = request.idempotency.key().map(|key| key.as_str().to_owned());
        if idempotency_key.is_some() && request.fingerprint.is_none() {
            return Err(CoreError::IdempotencyRequired);
        }
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        if let Some(key) = &idempotency_key {
            let advisory_key = format!("{}:{key}", scope.canonical_key());
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(advisory_key)
                .execute(&mut *tx)
                .await
                .map_err(Self::core_sqlx)?;
            if let Some(row) = sqlx::query(
                "SELECT fingerprint, execution_id, run_id FROM flektor_execution_idempotency
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND idempotency_key = $4 FOR UPDATE",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            {
                let existing_execution = ExecutionRef::new(
                    row.try_get::<String, _>("execution_id")
                        .map_err(Self::core_sqlx)?,
                    row.try_get::<String, _>("run_id")
                        .map_err(Self::core_sqlx)?,
                )?;
                let existing = self
                    .load_view_on(&mut tx, &existing_execution, false)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)?;
                let stored_fingerprint = row
                    .try_get::<Option<String>, _>("fingerprint")
                    .map_err(Self::core_sqlx)?
                    .ok_or(CoreError::IdempotencyRequired)?;
                let received = request
                    .fingerprint
                    .as_ref()
                    .ok_or(CoreError::IdempotencyRequired)?;
                let outcome = if stored_fingerprint == received.as_str() {
                    InvocationOutcome::Deduplicated
                } else {
                    InvocationOutcome::Conflict {
                        existing: RequestFingerprint::new(stored_fingerprint)
                            .map_err(|_| CoreError::IdempotencyRequired)?,
                    }
                };
                tx.commit().await.map_err(Self::core_sqlx)?;
                return Ok(InvocationReceipt {
                    execution: existing_execution,
                    outcome,
                    view: existing,
                });
            }
        }
        let execution_lock = format!("execution:{}", execution.canonical());
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(execution_lock)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
        if let Some(existing) = self.load_view_on(&mut tx, &execution, true).await? {
            tx.commit().await.map_err(Self::core_sqlx)?;
            return Ok(InvocationReceipt {
                execution,
                outcome: InvocationOutcome::Deduplicated,
                view: existing,
            });
        }
        let workflow_call_invocation = request
            .view
            .metadata
            .invocation_id
            .starts_with("workflow-call:");
        let parent = request.view.metadata.parent_execution.as_ref();
        let workflow_call_child = if let Some(parent) = parent
            .filter(|_| workflow_call_invocation || request.view.metadata.workflow_call_depth > 0)
        {
            let (parent_depth, parent_cancelled) = self
                .workflow_call_parent_state_on(&mut tx, scope, parent)
                .await?;
            let is_workflow_call = workflow_call_invocation
                || request.view.metadata.workflow_call_depth > parent_depth;
            if is_workflow_call && parent_cancelled {
                return Err(CoreError::PolicyRejected {
                    reason: "workflow call parent has been cancelled".into(),
                });
            }
            is_workflow_call
        } else if workflow_call_invocation {
            return Err(CoreError::InvalidCommand {
                reason: "workflow call child must identify its parent execution".into(),
            });
        } else {
            false
        };
        sqlx::query(
            "INSERT INTO flektor_executions
             (execution_id, run_id, organization_id, project_id, environment, workflow_id,
              status, revision, view_json, definition_json, started_at, finished_at, updated_at,
              parent_execution_id, parent_run_id, workflow_call_child)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(&request.view.metadata.workflow_id)
        .bind(request.view.status.as_str())
        .bind(request.view.revision)
        .bind(Json(&request.view))
        .bind(Json(&*request.view.definition))
        .bind(request.view.started_at)
        .bind(request.view.finished_at)
        .bind(now)
        .bind(
            request
                .view
                .metadata
                .parent_execution
                .as_ref()
                .map(|parent| parent.execution_id.as_str()),
        )
        .bind(
            request
                .view
                .metadata
                .parent_execution
                .as_ref()
                .map(|parent| parent.run_id.as_str()),
        )
        .bind(workflow_call_child)
        .execute(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        let transition_id = format!("start:{}", execution.canonical());
        let event = ExecutionEvent {
            event_schema_version: EVENT_SCHEMA_VERSION,
            sequence: 0,
            transition_id: transition_id.clone(),
            execution: execution.clone(),
            generation: request.view.generation,
            revision: request.view.revision,
            kind: "execution_started".into(),
            at: now,
            before: None,
            after: Arc::new(request.view.clone()),
            cause: None,
            error: None,
            migration: None,
        };
        Self::append_event(&mut tx, &event).await?;
        PostgresVisibilityIndexer::append_update_on(&mut tx, &request.view, now).await?;
        if let Some(key) = idempotency_key {
            sqlx::query(
                "INSERT INTO flektor_execution_idempotency
                 (organization_id, project_id, environment, idempotency_key, fingerprint,
                  execution_id, run_id, expires_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(&scope.organization_id)
            .bind(&scope.project_id)
            .bind(&scope.environment)
            .bind(key)
            .bind(request.fingerprint.as_ref().map(ToString::to_string))
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .bind(request.idempotency_expires_at)
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
        }
        let effects = Effects {
            jobs: request.jobs,
            ..Effects::default()
        };
        Self::append_outbox(&mut tx, &execution, &transition_id, now, &effects).await?;
        tx.commit().await.map_err(Self::core_sqlx)?;
        Ok(InvocationReceipt {
            execution,
            outcome: InvocationOutcome::Created,
            view: request.view,
        })
    }

    async fn commit(
        &self,
        context: &NodeContext,
        transition: NormalizedTransition<()>,
    ) -> Result<TransitionCommit, CoreError> {
        let before = self
            .load_view(&transition.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if transition.expected_revision != before.revision {
            return Err(CoreError::ExecutionConflict);
        }
        let mut delta = TransitionDelta::from_transition(
            &before,
            &transition.view,
            transition.transition_id,
            transition.execution,
            transition.invocation_id,
            transition.fencing_token,
            transition.state_mutation,
        )?;
        delta.engine_instance_id = transition.engine_instance_id;
        delta.engine_epoch = transition.engine_epoch;
        self.commit_delta(
            context,
            delta,
            Effects {
                jobs: transition.jobs,
                events: transition.events,
                ..Effects::default()
            },
        )
        .await
    }

    async fn commit_delta(
        &self,
        context: &NodeContext,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let commit = self
            .commit_delta_on(context, &mut tx, delta, effects)
            .await?;
        tx.commit().await.map_err(Self::core_sqlx)?;
        if commit.view.status.is_terminal() {
            self.announce_terminal(&commit.view.execution).await;
        }
        Ok(commit)
    }

    fn supports_delta_chain(&self) -> bool {
        true
    }

    async fn commit_delta_chain(
        &self,
        context: &NodeContext,
        chain: Vec<ChainedTransition>,
    ) -> Result<Vec<TransitionCommit>, CoreError> {
        ChainedTransition::validate_chain(&chain)?;
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let mut commits = Vec::with_capacity(chain.len());
        for step in chain {
            commits.push(
                self.commit_delta_on(context, &mut tx, step.delta, step.effects)
                    .await?,
            );
        }
        tx.commit().await.map_err(Self::core_sqlx)?;
        if let Some(last) = commits.last()
            && last.view.status.is_terminal()
        {
            self.announce_terminal(&last.view.execution).await;
        }
        Ok(commits)
    }

    async fn commit_state_migration(
        &self,
        context: &NodeContext,
        delta: TransitionDelta,
        effects: Effects,
    ) -> Result<TransitionCommit, CoreError> {
        if delta.state_migration.is_none()
            || delta.control_receipt.is_none()
            || !delta.timeline_append.is_empty()
            || !effects.jobs.is_empty()
            || !effects.events.is_empty()
            || !effects.outbox.is_empty()
            || !effects.flow_control_releases.is_empty()
        {
            return Err(CoreError::InvalidCommand {
                reason: "state migration requires a receipt and cannot enqueue execution effects"
                    .into(),
            });
        }
        self.commit_delta(context, delta, effects).await
    }

    async fn lookup_migration_receipt_by_command(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<Option<MigrationReceiptRecord>, CoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_migration_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND command_id = $6",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(command_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            let fingerprint = row
                .try_get::<String, _>("fingerprint")
                .map_err(Self::core_sqlx)?;
            let record = row
                .try_get::<Json<MigrationReceiptRecord>, _>("receipt_json")
                .map_err(Self::core_sqlx)?
                .0;
            if record.fingerprint != fingerprint {
                return Err(CoreError::Store {
                    reason: "migration receipt fingerprint mismatch".into(),
                });
            }
            record.validate()?;
            Ok(record)
        })
        .transpose()
    }

    async fn get_migration_receipt(
        &self,
        scope: &ProductScope,
        migration_id: &str,
    ) -> Result<Option<MigrationReceiptRecord>, CoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, receipt_json FROM flektor_migration_receipts
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND migration_id = $4",
        )
        .bind(&scope.organization_id)
        .bind(&scope.project_id)
        .bind(&scope.environment)
        .bind(migration_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            let fingerprint = row
                .try_get::<String, _>("fingerprint")
                .map_err(Self::core_sqlx)?;
            let record = row
                .try_get::<Json<MigrationReceiptRecord>, _>("receipt_json")
                .map_err(Self::core_sqlx)?
                .0;
            if record.fingerprint != fingerprint {
                return Err(CoreError::Store {
                    reason: "migration receipt fingerprint mismatch".into(),
                });
            }
            record.validate()?;
            Ok(record)
        })
        .transpose()
    }

    async fn last_successful_execution(
        &self,
        workflow_id: &str,
        from: DateTime<Utc>,
        until: DateTime<Utc>,
    ) -> Result<Option<SuccessfulExecutionRef>, CoreError> {
        let row = sqlx::query(
            "SELECT execution_id, run_id, finished_at FROM flektor_executions
             WHERE workflow_id = $1 AND status = 'succeeded'
               AND finished_at >= $2 AND finished_at <= $3
             ORDER BY finished_at DESC, execution_id DESC, run_id DESC LIMIT 1",
        )
        .bind(workflow_id)
        .bind(from)
        .bind(until)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            Ok(SuccessfulExecutionRef {
                execution: ExecutionRef::new(
                    row.try_get::<String, _>("execution_id")
                        .map_err(Self::core_sqlx)?,
                    row.try_get::<String, _>("run_id")
                        .map_err(Self::core_sqlx)?,
                )?,
                finished_at: row.try_get("finished_at").map_err(Self::core_sqlx)?,
                fully_skipped: false,
            })
        })
        .transpose()
    }

    async fn replay_events(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<ExecutionEvent>, CoreError> {
        self.replay_event_values(execution, None, None)
            .await
            .map(|(events, _)| events)
    }

    async fn replay_events_page(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<ExecutionEventPage, CoreError> {
        let (events, available_from) = self
            .replay_event_values(execution, after_sequence, Some(limit))
            .await?;
        Ok(ExecutionEventPage {
            next_sequence: events.last().map(|event| event.sequence),
            available_from,
            events,
        })
    }

    async fn commit_batch(
        &self,
        context: &NodeContext,
        transitions: Vec<NormalizedTransition<()>>,
    ) -> Vec<BatchCommitResult> {
        let mut results = Vec::with_capacity(transitions.len());
        for transition in transitions {
            let transition_id = transition.transition_id.clone();
            results.push(BatchCommitResult {
                transition_id,
                outcome: self.commit(context, transition).await,
            });
        }
        results
    }

    async fn list_executions(
        &self,
        context: &NodeContext,
        workflow_id: Option<&str>,
        statuses: &[String],
        limit: usize,
    ) -> Result<Vec<ExecutionView>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scope = &context.execution.scope;
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT view_json, definition_json FROM flektor_executions
             WHERE organization_id = ",
        );
        query
            .push_bind(&scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND environment = ")
            .push_bind(&scope.environment);
        if let Some(workflow_id) = workflow_id {
            query.push(" AND workflow_id = ").push_bind(workflow_id);
        }
        if !statuses.is_empty() {
            query
                .push(" AND status = ANY(")
                .push_bind(statuses.to_vec())
                .push(")");
        }
        query
            .push(" ORDER BY updated_at DESC, execution_id DESC, run_id DESC LIMIT ")
            .push_bind(i64::try_from(limit.min(1000)).map_err(|_| CoreError::ExecutionConflict)?);
        let rows = query
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        let mut views = Vec::with_capacity(rows.len());
        for row in rows {
            let restored = self.restore_row(&row);
            match restored {
                Ok(view) => views.push(view),
                Err(CoreError::StorageFailure(StorageFailureKind::Permanent)) => {
                    Metrics::execution_snapshot_corrupt();
                }
                Err(error) => return Err(error),
            }
        }
        Ok(views)
    }

    async fn list_workflow_call_child_page(
        &self,
        context: &NodeContext,
        parent: &ExecutionRef,
        after: Option<&ExecutionScanCursor>,
        limit: usize,
    ) -> Result<ExecutionScanPage, CoreError> {
        if limit == 0 {
            return Ok(ExecutionScanPage::default());
        }
        if limit > MAX_EXECUTION_SCAN_PAGE_SIZE {
            return Err(CoreError::InvalidCommand {
                reason: "workflow-call child page limit is invalid".into(),
            });
        }
        parent.validate()?;
        let scope = &context.execution.scope;
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT execution_id, run_id, view_json, definition_json
             FROM flektor_executions WHERE organization_id = ",
        );
        query
            .push_bind(&scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND environment = ")
            .push_bind(&scope.environment)
            .push(" AND parent_execution_id = ")
            .push_bind(parent.execution_id.as_str())
            .push(" AND parent_run_id = ")
            .push_bind(parent.run_id.as_str())
            .push(" AND workflow_call_child = TRUE AND status = ANY(")
            .push_bind(vec![
                "running".to_owned(),
                "pausing".to_owned(),
                "paused".to_owned(),
                "compensating".to_owned(),
            ])
            .push(")");
        if let Some(after) = after {
            query
                .push(" AND (execution_id, run_id) > (")
                .push_bind(&after.execution_id)
                .push(", ")
                .push_bind(&after.run_id)
                .push(")");
        }
        query
            .push(" ORDER BY execution_id ASC, run_id ASC LIMIT ")
            .push_bind(
                i64::try_from(limit.saturating_add(1)).map_err(|_| CoreError::ExecutionConflict)?,
            );
        let rows = query
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        let has_more = rows.len() > limit;
        let next_cursor = if has_more {
            Some(Self::execution_scan_cursor(&rows[limit - 1])?)
        } else {
            None
        };
        let mut executions = Vec::with_capacity(limit.min(rows.len()));
        for row in rows.into_iter().take(limit) {
            let restored = self.restore_row(&row);
            match restored {
                Ok(view) => executions.push(view),
                Err(CoreError::StorageFailure(StorageFailureKind::Permanent)) => {
                    Metrics::execution_snapshot_corrupt();
                }
                Err(error) => return Err(error),
            }
        }
        Ok(ExecutionScanPage {
            executions,
            next_cursor,
        })
    }

    async fn list_execution_scan_page(
        &self,
        context: &NodeContext,
        after: Option<&ExecutionScanCursor>,
        limit: usize,
    ) -> Result<ExecutionScanPage, CoreError> {
        if limit == 0 {
            return Ok(ExecutionScanPage::default());
        }
        if limit > MAX_EXECUTION_SCAN_PAGE_SIZE {
            return Err(CoreError::InvalidCommand {
                reason: "execution scan page limit is invalid".into(),
            });
        }
        let scope = &context.execution.scope;
        let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            "SELECT execution_id, run_id, view_json, definition_json
             FROM flektor_executions WHERE organization_id = ",
        );
        query
            .push_bind(&scope.organization_id)
            .push(" AND project_id = ")
            .push_bind(&scope.project_id)
            .push(" AND environment = ")
            .push_bind(&scope.environment);
        if let Some(after) = after {
            query
                .push(" AND (execution_id, run_id) > (")
                .push_bind(&after.execution_id)
                .push(", ")
                .push_bind(&after.run_id)
                .push(")");
        }
        query
            .push(" ORDER BY execution_id ASC, run_id ASC LIMIT ")
            .push_bind(
                i64::try_from(limit.saturating_add(1)).map_err(|_| CoreError::ExecutionConflict)?,
            );
        let rows = query
            .build()
            .fetch_all(&self.pool)
            .await
            .map_err(Self::core_sqlx)?;
        let has_more = rows.len() > limit;
        let next_cursor = if has_more {
            Some(Self::execution_scan_cursor(&rows[limit - 1])?)
        } else {
            None
        };
        let mut executions = Vec::with_capacity(limit.min(rows.len()));
        for row in rows.into_iter().take(limit) {
            let restored = self.restore_row(&row);
            match restored {
                Ok(view) => executions.push(view),
                Err(CoreError::StorageFailure(StorageFailureKind::Permanent)) => {
                    Metrics::execution_snapshot_corrupt();
                }
                Err(error) => return Err(error),
            }
        }
        Ok(ExecutionScanPage {
            executions,
            next_cursor,
        })
    }
}

#[async_trait]
impl ExecutionClaimsAndGatesStore for PostgresStorage {
    async fn claim_external_execution(
        &self,
        context: &NodeContext,
        request: ExternalExecutionJournalRequest,
    ) -> Result<ExternalExecutionJournalClaimOutcome, CoreError> {
        request.validate()?;
        context.execution.scope.validate()?;
        context.execution.execution.validate()?;
        let identity = &context.execution;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let claim_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO flektor_external_execution_journal
                (organization_id, project_id, environment, execution_id, run_id, invocation_id,
                 connector, fingerprint, status, receipt, created_at, completed_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'claimed', NULL, clock_timestamp(), NULL)
             ON CONFLICT (organization_id, project_id, environment, execution_id, run_id,
                          invocation_id, connector) DO NOTHING
             RETURNING claim_id",
        )
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&request.invocation_id)
        .bind(&request.connector)
        .bind(&request.fingerprint)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        let outcome = if let Some(claim_id) = claim_id {
            ExternalExecutionJournalClaimOutcome::Claimed {
                claim: ExternalExecutionJournalClaim { claim_id, request },
            }
        } else {
            let row = sqlx::query(
                "SELECT claim_id, fingerprint, status, receipt
                 FROM flektor_external_execution_journal
                 WHERE organization_id = $1 AND project_id = $2 AND environment = $3
                   AND execution_id = $4 AND run_id = $5 AND invocation_id = $6 AND connector = $7
                 FOR UPDATE",
            )
            .bind(&identity.scope.organization_id)
            .bind(&identity.scope.project_id)
            .bind(&identity.scope.environment)
            .bind(identity.execution.execution_id.as_str())
            .bind(identity.execution.run_id.as_str())
            .bind(&request.invocation_id)
            .bind(&request.connector)
            .fetch_one(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
            let fingerprint = row
                .try_get::<String, _>("fingerprint")
                .map_err(Self::core_sqlx)?;
            if fingerprint != request.fingerprint {
                ExternalExecutionJournalClaimOutcome::Conflict
            } else {
                match row
                    .try_get::<String, _>("status")
                    .map_err(Self::core_sqlx)?
                    .as_str()
                {
                    "claimed" => ExternalExecutionJournalClaimOutcome::InProgress {
                        claim: ExternalExecutionJournalClaim {
                            claim_id: row.try_get("claim_id").map_err(Self::core_sqlx)?,
                            request,
                        },
                    },
                    "completed" => {
                        let receipt = row
                            .try_get::<Option<Vec<u8>>, _>("receipt")
                            .map_err(Self::core_sqlx)?
                            .ok_or(CoreError::ExecutionConflict)?;
                        ExternalExecutionJournalClaimOutcome::Completed { receipt }
                    }
                    _ => return Err(CoreError::ExecutionConflict),
                }
            }
        };
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(outcome)
    }

    async fn complete_external_execution(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
        receipt: &[u8],
    ) -> Result<(), CoreError> {
        claim.validate()?;
        if receipt.is_empty() || receipt.len() > MAX_EXTERNAL_EXECUTION_RECEIPT_BYTES {
            return Err(CoreError::InvalidCommand {
                reason: "external execution receipt is outside the allowed size".into(),
            });
        }
        context.execution.scope.validate()?;
        context.execution.execution.validate()?;
        let identity = &context.execution;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let result = sqlx::query(
            "UPDATE flektor_external_execution_journal
             SET status = 'completed', receipt = $1, completed_at = clock_timestamp()
             WHERE claim_id = $2 AND organization_id = $3 AND project_id = $4 AND environment = $5
               AND execution_id = $6 AND run_id = $7 AND invocation_id = $8 AND connector = $9
               AND fingerprint = $10 AND status = 'claimed'",
        )
        .bind(receipt)
        .bind(claim.claim_id)
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&claim.request.invocation_id)
        .bind(&claim.request.connector)
        .bind(&claim.request.fingerprint)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if result.rows_affected() != 1 {
            transaction.rollback().await.map_err(Self::core_sqlx)?;
            return Err(CoreError::ExecutionConflict);
        }
        transaction.commit().await.map_err(Self::core_sqlx)
    }

    async fn release_external_execution_claim(
        &self,
        context: &NodeContext,
        claim: &ExternalExecutionJournalClaim,
    ) -> Result<(), CoreError> {
        claim.validate()?;
        context.execution.scope.validate()?;
        context.execution.execution.validate()?;
        let identity = &context.execution;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let result = sqlx::query(
            "DELETE FROM flektor_external_execution_journal
             WHERE claim_id = $1 AND organization_id = $2 AND project_id = $3 AND environment = $4
               AND execution_id = $5 AND run_id = $6 AND invocation_id = $7 AND connector = $8
               AND fingerprint = $9 AND status = 'claimed'",
        )
        .bind(claim.claim_id)
        .bind(&identity.scope.organization_id)
        .bind(&identity.scope.project_id)
        .bind(&identity.scope.environment)
        .bind(identity.execution.execution_id.as_str())
        .bind(identity.execution.run_id.as_str())
        .bind(&claim.request.invocation_id)
        .bind(&claim.request.connector)
        .bind(&claim.request.fingerprint)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if result.rows_affected() != 1 {
            transaction.rollback().await.map_err(Self::core_sqlx)?;
            return Err(CoreError::ExecutionConflict);
        }
        transaction.commit().await.map_err(Self::core_sqlx)
    }

    async fn claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRequest,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        if !Self::lock_claimable_on(&mut tx, &request).await? {
            tx.commit().await.map_err(Self::core_sqlx)?;
            return Ok(None);
        }
        let current = sqlx::query_scalar::<_, Option<DateTime<Utc>>>(
            "SELECT expires_at FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3 FOR UPDATE",
        )
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.invocation_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?
        .flatten();
        let reclaimed = current.is_some();
        if current.is_some_and(|expires_at| expires_at > request.now) {
            tx.commit().await.map_err(Self::core_sqlx)?;
            return Ok(None);
        }
        let fence = Self::claim_fence(&mut tx, &request.execution).await?;
        let expires_at = Self::lease_expiry(request.now, request.lease_duration)?;
        sqlx::query(
            "INSERT INTO flektor_node_claims
             (execution_id, run_id, invocation_id, node, generation, owner_id,
              engine_instance_id, engine_epoch, fencing_token, expires_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (execution_id, run_id, invocation_id) DO UPDATE SET
              node = EXCLUDED.node, generation = EXCLUDED.generation,
              owner_id = EXCLUDED.owner_id, engine_instance_id = EXCLUDED.engine_instance_id,
              engine_epoch = EXCLUDED.engine_epoch, fencing_token = EXCLUDED.fencing_token,
              expires_at = EXCLUDED.expires_at",
        )
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.invocation_id)
        .bind(&request.node)
        .bind(request.generation)
        .bind(&request.owner_id)
        .bind(&request.engine_instance_id)
        .bind(Self::checked_epoch(request.engine_epoch)?)
        .bind(i64::try_from(fence).map_err(|_| CoreError::InvalidFencing)?)
        .bind(expires_at)
        .execute(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        tx.commit().await.map_err(Self::core_sqlx)?;
        if reclaimed {
            Metrics::node_claim_reclaimed();
        }
        Ok(Some(NodeClaim {
            execution: request.execution,
            node: request.node,
            invocation_id: request.invocation_id,
            generation: request.generation,
            owner_id: request.owner_id,
            engine_instance_id: request.engine_instance_id,
            engine_epoch: request.engine_epoch,
            fencing_token: FencingToken(fence),
            expires_at,
        }))
    }

    async fn renew_claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRenewal,
    ) -> Result<Option<NodeClaim>, CoreError> {
        let expires_at = Self::lease_expiry(request.now, request.lease_duration)?;
        let row = sqlx::query(
            "UPDATE flektor_node_claims SET expires_at = $1
             WHERE execution_id = $2 AND run_id = $3 AND invocation_id = $4
               AND owner_id = $5 AND engine_instance_id IS NOT DISTINCT FROM $6
               AND engine_epoch IS NOT DISTINCT FROM $7 AND fencing_token = $8
               AND expires_at > $9
             RETURNING node, generation",
        )
        .bind(expires_at)
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.invocation_id)
        .bind(&request.owner_id)
        .bind(&request.engine_instance_id)
        .bind(Self::checked_epoch(request.engine_epoch)?)
        .bind(i64::try_from(request.fencing_token.0).map_err(|_| CoreError::InvalidFencing)?)
        .bind(request.now)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            Ok(NodeClaim {
                execution: request.execution,
                node: row.try_get("node").map_err(Self::core_sqlx)?,
                invocation_id: request.invocation_id,
                generation: row.try_get("generation").map_err(Self::core_sqlx)?,
                owner_id: request.owner_id,
                engine_instance_id: request.engine_instance_id,
                engine_epoch: request.engine_epoch,
                fencing_token: request.fencing_token,
                expires_at,
            })
        })
        .transpose()
    }

    async fn release_claim(
        &self,
        _context: &NodeContext,
        request: NodeClaimRelease,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "DELETE FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND invocation_id = $3
               AND owner_id = $4 AND engine_instance_id IS NOT DISTINCT FROM $5
               AND engine_epoch IS NOT DISTINCT FROM $6 AND fencing_token = $7",
        )
        .bind(request.execution.execution_id.as_str())
        .bind(request.execution.run_id.as_str())
        .bind(&request.invocation_id)
        .bind(&request.owner_id)
        .bind(&request.engine_instance_id)
        .bind(Self::checked_epoch(request.engine_epoch)?)
        .bind(i64::try_from(request.fencing_token.0).map_err(|_| CoreError::InvalidFencing)?)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    async fn active_claims_for_execution(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
    ) -> Result<Vec<NodeClaim>, CoreError> {
        let rows = sqlx::query(
            "SELECT invocation_id, node, generation, owner_id, engine_instance_id,
                    engine_epoch, fencing_token, expires_at
             FROM flektor_node_claims
             WHERE execution_id = $1 AND run_id = $2 AND expires_at > $3
             ORDER BY expires_at, invocation_id",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(now)
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let engine_epoch = row
                    .try_get::<Option<i64>, _>("engine_epoch")
                    .map_err(Self::core_sqlx)?
                    .map(|epoch| u64::try_from(epoch).map_err(|_| CoreError::InvalidFencing))
                    .transpose()?;
                let fence = row
                    .try_get::<i64, _>("fencing_token")
                    .map_err(Self::core_sqlx)?;
                Ok(NodeClaim {
                    execution: execution.clone(),
                    invocation_id: row.try_get("invocation_id").map_err(Self::core_sqlx)?,
                    node: row.try_get("node").map_err(Self::core_sqlx)?,
                    generation: row.try_get("generation").map_err(Self::core_sqlx)?,
                    owner_id: row.try_get("owner_id").map_err(Self::core_sqlx)?,
                    engine_instance_id: row
                        .try_get("engine_instance_id")
                        .map_err(Self::core_sqlx)?,
                    engine_epoch,
                    fencing_token: FencingToken(
                        u64::try_from(fence).map_err(|_| CoreError::InvalidFencing)?,
                    ),
                    expires_at: row.try_get("expires_at").map_err(Self::core_sqlx)?,
                })
            })
            .collect()
    }
}

#[async_trait]
impl ExecutionFlowControlStore for PostgresStorage {
    async fn sweep_outbox(&self, _context: &NodeContext) -> Result<usize, CoreError> {
        Ok(0)
    }

    fn supports_flow_control_release_recovery(&self) -> bool {
        true
    }

    async fn flow_control_release_stats(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
    ) -> Result<FlowControlReleaseStats, CoreError> {
        let row = sqlx::query(
            "SELECT COUNT(*) AS pending, MIN(created_at) AS oldest
             FROM flektor_flow_control_releases
             WHERE acknowledged_at IS NULL",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        let pending = usize::try_from(row.try_get::<i64, _>("pending").map_err(Self::core_sqlx)?)
            .map_err(|_| CoreError::Store {
            reason: "flow-control release count overflows usize".into(),
        })?;
        let oldest = row
            .try_get::<Option<DateTime<Utc>>, _>("oldest")
            .map_err(Self::core_sqlx)?;
        let oldest_age =
            oldest.and_then(|created_at| now.signed_duration_since(created_at).to_std().ok());
        Ok(FlowControlReleaseStats {
            pending,
            oldest_age,
        })
    }

    async fn claim_flow_control_releases(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        limit: usize,
        lease: TimeDuration,
    ) -> Result<Vec<ReleaseFlowControl>, CoreError> {
        let limit =
            i64::try_from(limit.min(MAX_OUTBOX_BATCH)).map_err(|_| CoreError::InvalidCommand {
                reason: "flow-control release limit is too large".into(),
            })?;
        let lease_until = now
            .checked_add_signed(ChronoDuration::from_std(lease).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "flow-control release lease is too large".into(),
                }
            })?)
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "flow-control release lease overflows time".into(),
            })?;
        let rows = sqlx::query(
            "WITH pending AS (
                SELECT execution_id, run_id, transition_id
                FROM flektor_flow_control_releases
                WHERE acknowledged_at IS NULL
                  AND (leased_until IS NULL OR leased_until <= $1)
                ORDER BY created_at, execution_id, run_id, transition_id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_flow_control_releases AS releases
             SET leased_until = $3, attempts = releases.attempts + 1
             FROM pending
             WHERE releases.execution_id = pending.execution_id
               AND releases.run_id = pending.run_id
               AND releases.transition_id = pending.transition_id
             RETURNING releases.execution_id, releases.run_id, releases.transition_id",
        )
        .bind(now)
        .bind(limit)
        .bind(lease_until)
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let execution_id = row
                    .try_get::<String, _>("execution_id")
                    .map_err(Self::core_sqlx)?;
                let run_id = row
                    .try_get::<String, _>("run_id")
                    .map_err(Self::core_sqlx)?;
                Ok(ReleaseFlowControl {
                    execution: ExecutionRef::new(execution_id, run_id)?,
                    transition_id: row.try_get("transition_id").map_err(Self::core_sqlx)?,
                })
            })
            .collect()
    }

    async fn ack_flow_control_release(
        &self,
        _context: &NodeContext,
        release: &ReleaseFlowControl,
    ) -> Result<(), CoreError> {
        let result = sqlx::query(
            "UPDATE flektor_flow_control_releases
             SET acknowledged_at = COALESCE(acknowledged_at, now()),
                 leased_until = NULL, last_error = NULL
             WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3",
        )
        .bind(release.execution.execution_id.as_str())
        .bind(release.execution.run_id.as_str())
        .bind(&release.transition_id)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        if result.rows_affected() != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }

    async fn fail_flow_control_release(
        &self,
        _context: &NodeContext,
        release: &ReleaseFlowControl,
        _now: DateTime<Utc>,
        error: &str,
    ) -> Result<(), CoreError> {
        let bounded_error = error.chars().take(1_024).collect::<String>();
        let result = sqlx::query(
            "UPDATE flektor_flow_control_releases
             SET leased_until = NULL, last_error = $4
             WHERE execution_id = $1 AND run_id = $2 AND transition_id = $3
               AND acknowledged_at IS NULL",
        )
        .bind(release.execution.execution_id.as_str())
        .bind(release.execution.run_id.as_str())
        .bind(&release.transition_id)
        .bind(bounded_error)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        if result.rows_affected() != 1 {
            return Err(CoreError::InvalidFencing);
        }
        Ok(())
    }
}

#[async_trait]
impl ExecutionEventIngressStore for PostgresStorage {
    fn supports_event_ingress(&self) -> bool {
        true
    }

    async fn validate_event_ingress(
        &self,
        _context: &NodeContext,
        request: &EventIngressRequest,
    ) -> Result<(), CoreError> {
        self.validate_event_ingress_pg(request).await
    }

    async fn persist_event_ingress(
        &self,
        _context: &NodeContext,
        request: EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<EventIngressPlan, CoreError> {
        self.persist_event_ingress_pg(request, now, expires_at)
            .await
    }

    async fn register_event_ingress_wait(
        &self,
        _context: &NodeContext,
        request: EventWaitRequest,
        wait_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        self.register_event_ingress_wait_pg(request, wait_id, now)
            .await
    }

    async fn lease_event_ingress_wakes(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        lease_for: TimeDuration,
        limit: usize,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        self.lease_event_ingress_wakes_pg(now, lease_for, limit)
            .await
    }

    async fn settle_event_ingress_wake(
        &self,
        _context: &NodeContext,
        delivery_id: &str,
    ) -> Result<(), CoreError> {
        self.settle_event_ingress_wake_pg(delivery_id).await
    }

    async fn expire_event_ingress(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
    ) -> Result<usize, CoreError> {
        self.expire_event_ingress_pg(now).await
    }
}

#[async_trait]
impl ExecutionRetentionStore for PostgresStorage {
    async fn retention_marks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<RetentionMarks>, CoreError> {
        let Some(view) = self.load_view(execution).await? else {
            return Ok(None);
        };
        if view.metadata.scope != context.execution.scope {
            return Err(CoreError::ScopeNotFound);
        }
        Ok(Some(view.retention.unwrap_or_default()))
    }

    async fn compact_journal(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        safe_point: &SafePoint,
    ) -> Result<usize, CoreError> {
        if safe_point.blocked_by.is_some() {
            return Ok(0);
        }
        let below = i64::try_from(safe_point.compactable_below)
            .map_err(|_| CoreError::ExecutionConflict)?;
        let removed = sqlx::query(
            "DELETE FROM flektor_execution_events
             WHERE execution_id = $1 AND run_id = $2 AND sequence < $3",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .bind(below)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        let removed = usize::try_from(removed).map_err(|_| CoreError::ExecutionConflict)?;
        if removed > 0 {
            Metrics::journal_events_compacted(removed);
        }
        Ok(removed)
    }

    async fn purge_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        scope: PurgeScope,
    ) -> Result<PurgeReport, CoreError> {
        let mut tx = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let Some(mut view) = self.load_view_on(&mut tx, execution, true).await? else {
            tx.commit().await.map_err(Self::core_sqlx)?;
            return Ok(PurgeReport {
                scope,
                already_absent: true,
                journal_events_removed: 0,
                snapshots_removed: 0,
                receipts_removed: 0,
                result_removed: false,
                metadata_removed: false,
                retained: Vec::new(),
            });
        };
        if view.metadata.scope != context.execution.scope {
            return Err(CoreError::ScopeNotFound);
        }
        let archived: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_archives
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND state IN ('archived', 'purged'))",
        )
        .bind(&context.execution.scope.organization_id)
        .bind(&context.execution.scope.project_id)
        .bind(&context.execution.scope.environment)
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        if archived {
            return Err(CoreError::RetentionViolation {
                execution_id: execution.execution_id.to_string(),
                reason: "archived execution requires guarded archive purge".into(),
            });
        }
        if !view.status.is_terminal() {
            return Err(CoreError::RetentionViolation {
                execution_id: execution.execution_id.to_string(),
                reason: "active execution cannot be purged".into(),
            });
        }
        let now = context.now();
        if let Some(marks) = &view.retention
            && [
                marks.result_expires_at,
                marks.journal_expires_at,
                marks.snapshots_expire_at,
                marks.idempotency_expires_at,
                marks.metadata_expires_at,
            ]
            .into_iter()
            .flatten()
            .any(|expires_at| expires_at > now)
        {
            return Err(CoreError::RetentionViolation {
                execution_id: execution.execution_id.to_string(),
                reason: "a retention window has not expired".into(),
            });
        }
        let pending_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_internal_job_outbox
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        let pending_flow_control_releases: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM flektor_flow_control_releases
             WHERE execution_id = $1 AND run_id = $2 AND acknowledged_at IS NULL",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?;
        let mut retained_obligations = Vec::with_capacity(2);
        if pending_outbox > 0 {
            retained_obligations.push(RetainedObligation::PublishEventJobs);
        }
        if pending_flow_control_releases > 0 {
            retained_obligations.push(RetainedObligation::UnacknowledgedFlowControlReleases);
        }
        let retained = PurgeReport::retained_classes(retained_obligations);
        if !retained.is_empty() && !matches!(scope, PurgeScope::JournalOnly) {
            tx.commit().await.map_err(Self::core_sqlx)?;
            return Ok(PurgeReport {
                scope,
                already_absent: false,
                journal_events_removed: 0,
                snapshots_removed: 0,
                receipts_removed: 0,
                result_removed: false,
                metadata_removed: false,
                retained,
            });
        }
        let journal_events_removed = sqlx::query(
            "DELETE FROM flektor_execution_events WHERE execution_id = $1 AND run_id = $2",
        )
        .bind(execution.execution_id.as_str())
        .bind(execution.run_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected() as usize;
        let external_execution_receipts_removed =
            if matches!(scope, PurgeScope::ResultAndJournal | PurgeScope::Everything) {
                sqlx::query(
                    "DELETE FROM flektor_external_execution_journal
                 WHERE execution_id = $1 AND run_id = $2",
                )
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(Self::core_sqlx)?
                .rows_affected() as usize
            } else {
                0
            };
        let mut result_removed = false;
        let mut metadata_removed = false;
        let mut snapshots_removed = 0;
        let mut receipts_removed = external_execution_receipts_removed;
        if matches!(scope, PurgeScope::ResultAndJournal) {
            view.nodes_mut().clear();
            view.variables.clear();
            Arc::make_mut(&mut view.event).clear();
            Arc::make_mut(&mut view.context).clear();
            view.state.clear();
            view.kv_state.clear();
            view.timeline = Default::default();
            view.hook_results.clear();
            result_removed = true;
            sqlx::query(
                "UPDATE flektor_executions SET view_json = $1, updated_at = clock_timestamp()
                 WHERE execution_id = $2 AND run_id = $3",
            )
            .bind(Json(&view))
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?;
        } else if matches!(scope, PurgeScope::Everything) && retained.is_empty() {
            let control_receipts_removed = sqlx::query(
                "DELETE FROM flektor_scoped_control_receipts
                 WHERE execution_id = $1 AND run_id = $2",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            .rows_affected() as usize;
            let migration_receipts_removed = sqlx::query(
                "DELETE FROM flektor_migration_receipts
                 WHERE execution_id = $1 AND run_id = $2",
            )
            .bind(execution.execution_id.as_str())
            .bind(execution.run_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(Self::core_sqlx)?
            .rows_affected() as usize;
            receipts_removed = control_receipts_removed
                .checked_add(migration_receipts_removed)
                .and_then(|count| count.checked_add(external_execution_receipts_removed))
                .ok_or_else(|| CoreError::Store {
                    reason: "receipt count overflow".into(),
                })?;
            sqlx::query("DELETE FROM flektor_executions WHERE execution_id = $1 AND run_id = $2")
                .bind(execution.execution_id.as_str())
                .bind(execution.run_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(Self::core_sqlx)?;
            metadata_removed = true;
            result_removed = true;
            snapshots_removed = 1;
        }
        tx.commit().await.map_err(Self::core_sqlx)?;
        Metrics::executions_purged(scope.as_str());
        Ok(PurgeReport {
            scope,
            already_absent: false,
            journal_events_removed,
            snapshots_removed,
            receipts_removed,
            result_removed,
            metadata_removed,
            retained,
        })
    }
}

#[async_trait]
impl ExecutionMessageUpdateStore for PostgresStorage {}
