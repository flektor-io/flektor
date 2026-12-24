//! Receipts of the signals and updates that an execution accepted.

use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::context::{ExecutionRef, NodeContext, ProductScope};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::ExecutionView;
use flektor_contracts::domain::utils::Component;
use flektor_contracts::durable_signals::{
    MessageUpdateAdmission, SignalReceipt, SignalRequest, UpdateReceipt, UpdateRequest,
    UpdateResult, UpdateStatus,
};
use flektor_contracts::ports::{
    ExecutionMessageUpdateStore, MessageUpdateCompletionCommit, SignalIngressPlan,
    SignalIngressRequest,
};
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, Row, types::Json};

use crate::storage_postgres_implementation::query_keys::BindKeys;
use crate::storage_postgres_implementation::{PostgresModule, PostgresStorage};

/// How long an accepted update without a claim counts as in flight, so that an update whose caller
/// stopped cannot use up the limits. It equals the longest message deadline.
const UNCLAIMED_UPDATE_HOLD_SECONDS: i64 = 300;

#[derive(Clone, Copy)]
enum MessageKind {
    Signal,
    Update,
}

impl MessageKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Signal => "signal",
            Self::Update => "update",
        }
    }

    const fn initial_status(self) -> Option<&'static str> {
        match self {
            Self::Signal => None,
            Self::Update => Some("accepted"),
        }
    }
}

/// The stored part of a receipt that signals and updates share.
struct StoredMessage {
    sequence: u64,
    accepted_at: DateTime<Utc>,
    accepted_revision: u64,
    status: Option<UpdateStatus>,
}

impl StoredMessage {
    fn from_row(row: &PgRow) -> Result<Self, CoreError> {
        let sequence: i64 = row
            .try_get("sequence")
            .map_err(PostgresStorage::core_sqlx)?;
        let revision: i64 = row
            .try_get("accepted_revision")
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(Self {
            sequence: u64::try_from(sequence).map_err(|_| CoreError::ExecutionConflict)?,
            accepted_at: row
                .try_get("accepted_at")
                .map_err(PostgresStorage::core_sqlx)?,
            accepted_revision: u64::try_from(revision).map_err(|_| CoreError::ExecutionConflict)?,
            status: row
                .try_get::<Option<String>, _>("status")
                .map_err(PostgresStorage::core_sqlx)?
                .as_deref()
                .map(Self::update_status)
                .transpose()?,
        })
    }

    fn update_status(status: &str) -> Result<UpdateStatus, CoreError> {
        match status {
            "accepted" => Ok(UpdateStatus::Accepted),
            "completed" => Ok(UpdateStatus::Completed),
            "failed" => Ok(UpdateStatus::Failed),
            _ => Err(CoreError::Store {
                reason: "stored message update status is unknown".into(),
            }),
        }
    }

    fn signal_receipt(self, request_id: String, duplicate: bool) -> SignalReceipt {
        SignalReceipt {
            request_id,
            accepted: true,
            duplicate,
            sequence: self.sequence,
            accepted_at: self.accepted_at,
            revision: self.accepted_revision,
            value: None,
        }
    }

    fn update_admission(
        self,
        update_id: &str,
        duplicate: bool,
        snapshot: ExecutionView,
    ) -> Result<MessageUpdateAdmission, CoreError> {
        Ok(MessageUpdateAdmission {
            receipt: UpdateReceipt {
                update_id: update_id.to_owned(),
                status: self.status.ok_or_else(|| CoreError::Store {
                    reason: "stored message update has no status".into(),
                })?,
                duplicate,
                accepted_at: self.accepted_at,
                revision: self.accepted_revision,
            },
            snapshot,
        })
    }
}

impl PostgresStorage {
    fn signal_fingerprint(signal: &SignalRequest) -> Result<String, CoreError> {
        Ok(Component::fingerprint(&(
            &signal.name,
            &signal.handler_node,
            &signal.payload,
            &signal.on_conflict,
        ))?)
    }

    fn update_fingerprint(request: &UpdateRequest) -> Result<String, CoreError> {
        Ok(Component::fingerprint(&(
            &request.operation,
            &request.payload,
        ))?)
    }

    /// Loads the execution that a message targets. The row lock puts the messages of one execution
    /// in order.
    async fn message_target_on(
        &self,
        connection: &mut PgConnection,
        scope: &ProductScope,
        execution: &ExecutionRef,
        for_update: bool,
    ) -> Result<ExecutionView, CoreError> {
        self.load_view_on(connection, execution, for_update)
            .await?
            .filter(|view| &view.metadata.scope == scope)
            .ok_or(CoreError::MessageTargetNotFound)
    }

    async fn stored_message_on(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        kind: MessageKind,
        request_id: &str,
        fingerprint: &str,
    ) -> Result<Option<StoredMessage>, CoreError> {
        let row = sqlx::query(
            "SELECT fingerprint, sequence, accepted_at, accepted_revision, status
             FROM flektor_execution_messages
             WHERE execution_id = $1 AND run_id = $2 AND kind = $3 AND request_id = $4",
        )
        .bind_execution(execution)
        .bind(kind.as_str())
        .bind(request_id)
        .fetch_optional(connection)
        .await
        .map_err(Self::core_sqlx)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let stored: String = row.try_get("fingerprint").map_err(Self::core_sqlx)?;
        if stored != fingerprint {
            return Err(CoreError::MessageIdempotencyConflict);
        }
        StoredMessage::from_row(&row).map(Some)
    }

    /// Stores a new message. The caller holds the lock of the execution row.
    async fn insert_message_on(
        connection: &mut PgConnection,
        view: &ExecutionView,
        kind: MessageKind,
        request_id: &str,
        fingerprint: &str,
        accepted_at: DateTime<Utc>,
    ) -> Result<StoredMessage, CoreError> {
        let row = sqlx::query(
            "INSERT INTO flektor_execution_messages
                (organization_id, project_id, environment, execution_id, run_id, kind, request_id,
                 fingerprint, accepted_at, accepted_revision, status, sequence)
             SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, COALESCE(MAX(sequence), 0) + 1
             FROM flektor_execution_messages
             WHERE execution_id = $4 AND run_id = $5 AND kind = $6
             RETURNING sequence, accepted_at, accepted_revision, status",
        )
        .bind_scope(&view.metadata.scope)
        .bind_execution(&view.execution)
        .bind(kind.as_str())
        .bind(request_id)
        .bind(fingerprint)
        .bind(accepted_at)
        .bind(view.revision)
        .bind(kind.initial_status())
        .fetch_one(connection)
        .await
        .map_err(Self::core_sqlx)?;
        StoredMessage::from_row(&row)
    }

    /// Stores a signal receipt together with the targeted event and the wakes of that event.
    pub(crate) async fn persist_signal_ingress_pg(
        &self,
        request: SignalIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<SignalIngressPlan, CoreError> {
        self.require_module(PostgresModule::Events)?;
        request.validate()?;
        let SignalIngressRequest { signal, ingress } = request;
        let scope = ingress
            .event
            .scope
            .clone()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "signal ingress has no product scope".into(),
            })?;
        let fingerprint = Self::signal_fingerprint(&signal)?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let view = self
            .message_target_on(&mut transaction, &scope, &signal.execution, true)
            .await?;
        if let Some(stored) = Self::stored_message_on(
            &mut transaction,
            &signal.execution,
            MessageKind::Signal,
            &signal.request_id,
            &fingerprint,
        )
        .await?
        {
            return Ok(SignalIngressPlan {
                receipt: stored.signal_receipt(signal.request_id, true),
                wakes: Vec::new(),
            });
        }
        if view.status.is_terminal() {
            return Err(CoreError::MessageTargetTerminal);
        }
        let stored = Self::insert_message_on(
            &mut transaction,
            &view,
            MessageKind::Signal,
            &signal.request_id,
            &fingerprint,
            now,
        )
        .await?;
        let wakes = if view
            .program
            .as_ref()
            .is_some_and(|program| program.owner_key != "graph")
        {
            vec![
                Self::persist_extension_signal_on(
                    &mut transaction,
                    &view,
                    &signal,
                    &ingress,
                    now,
                    expires_at,
                )
                .await?,
            ]
        } else {
            self.persist_event_on(&mut transaction, &ingress, now, expires_at)
                .await?
                .wakes
        };
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(SignalIngressPlan {
            receipt: stored.signal_receipt(signal.request_id, false),
            wakes,
        })
    }

    async fn check_update_limits_on(
        connection: &mut PgConnection,
        scope: &ProductScope,
        execution: &ExecutionRef,
        now: DateTime<Utc>,
        max_per_execution: u64,
        max_per_scope: u64,
    ) -> Result<(), CoreError> {
        let row = sqlx::query(
            "SELECT COUNT(*) AS in_scope,
                    COUNT(*) FILTER (WHERE execution_id = $4 AND run_id = $5) AS in_execution
             FROM flektor_execution_messages
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND status = 'accepted'
               AND COALESCE(claimed_until, accepted_at + make_interval(secs => $7)) > $6",
        )
        .bind_scope(scope)
        .bind_execution(execution)
        .bind(now)
        .bind(UNCLAIMED_UPDATE_HOLD_SECONDS as f64)
        .fetch_one(connection)
        .await
        .map_err(Self::core_sqlx)?;
        for (column, limit) in [
            ("in_execution", max_per_execution),
            ("in_scope", max_per_scope),
        ] {
            let in_flight: i64 = row.try_get(column).map_err(Self::core_sqlx)?;
            if u64::try_from(in_flight).is_ok_and(|in_flight| in_flight >= limit) {
                return Err(CoreError::MessageInflightLimitExceeded { limit });
            }
        }
        Ok(())
    }

    /// Stores the result of an accepted update in the transaction that applies it.
    pub(crate) async fn complete_message_update_on(
        connection: &mut PgConnection,
        execution: &ExecutionRef,
        commit: &MessageUpdateCompletionCommit,
        now: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let (status, result, error) = match &commit.completion.result {
            Ok(result) => ("completed", Some(Json(result)), None),
            Err(error) => ("failed", None, Some(error)),
        };
        let completed = sqlx::query(
            "UPDATE flektor_execution_messages
             SET status = $5, result_json = $6, error = $7, completed_at = $8, claimed_until = NULL
             WHERE execution_id = $1 AND run_id = $2 AND kind = $3 AND request_id = $4
               AND status = 'accepted'",
        )
        .bind_execution(execution)
        .bind(MessageKind::Update.as_str())
        .bind(&commit.update_id)
        .bind(status)
        .bind(result)
        .bind(error)
        .bind(now)
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        if completed != 1 {
            return Err(CoreError::MessageUpdateNotFound);
        }
        Ok(())
    }
}

#[async_trait]
impl ExecutionMessageUpdateStore for PostgresStorage {
    async fn admit_message_update(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        request: UpdateRequest,
        max_per_execution: u64,
        max_per_scope: u64,
    ) -> Result<MessageUpdateAdmission, CoreError> {
        Component::validate(&request.update_id, "update id")?;
        let fingerprint = Self::update_fingerprint(&request)?;
        let now = context.authority_now();
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        // Updates of other executions count toward the scope limit, so the row lock is not enough.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("message-updates:{}", scope.canonical_key()))
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        let view = self
            .message_target_on(&mut transaction, scope, &request.execution, true)
            .await?;
        if let Some(stored) = Self::stored_message_on(
            &mut transaction,
            &request.execution,
            MessageKind::Update,
            &request.update_id,
            &fingerprint,
        )
        .await?
        {
            return stored.update_admission(&request.update_id, true, view);
        }
        if view.status.is_terminal() {
            return Err(CoreError::MessageTargetTerminal);
        }
        Self::check_update_limits_on(
            &mut transaction,
            scope,
            &request.execution,
            now,
            max_per_execution,
            max_per_scope,
        )
        .await?;
        let stored = Self::insert_message_on(
            &mut transaction,
            &view,
            MessageKind::Update,
            &request.update_id,
            &fingerprint,
            now,
        )
        .await?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        stored.update_admission(&request.update_id, false, view)
    }

    async fn lookup_message_update(
        &self,
        scope: &ProductScope,
        request: &UpdateRequest,
    ) -> Result<Option<MessageUpdateAdmission>, CoreError> {
        let fingerprint = Self::update_fingerprint(request)?;
        let mut connection = self.pool.acquire().await.map_err(Self::core_sqlx)?;
        let stored = Self::stored_message_on(
            &mut connection,
            &request.execution,
            MessageKind::Update,
            &request.update_id,
            &fingerprint,
        )
        .await?;
        let Some(stored) = stored else {
            return Ok(None);
        };
        let view = self
            .message_target_on(&mut connection, scope, &request.execution, false)
            .await?;
        stored
            .update_admission(&request.update_id, true, view)
            .map(Some)
    }

    async fn claim_message_update(
        &self,
        context: &NodeContext,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
        lease: Duration,
    ) -> Result<bool, CoreError> {
        let now = context.authority_now();
        let claimed_until = ChronoDuration::from_std(lease)
            .ok()
            .and_then(|lease| now.checked_add_signed(lease))
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "message update lease is too long".into(),
            })?;
        let claimed = sqlx::query(
            "UPDATE flektor_execution_messages SET claimed_until = $8
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND kind = 'update' AND request_id = $6
               AND status = 'accepted' AND (claimed_until IS NULL OR claimed_until <= $7)",
        )
        .bind_scope(scope)
        .bind_execution(execution)
        .bind(update_id)
        .bind(now)
        .bind(claimed_until)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        Ok(claimed == 1)
    }

    async fn release_message_update_claim(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_execution_messages SET claimed_until = NULL
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND kind = 'update' AND request_id = $6
               AND status = 'accepted'",
        )
        .bind_scope(scope)
        .bind_execution(execution)
        .bind(update_id)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    async fn message_update_result(
        &self,
        scope: &ProductScope,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        let row = sqlx::query(
            "SELECT status, result_json, error FROM flektor_execution_messages
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND execution_id = $4 AND run_id = $5 AND kind = 'update' AND request_id = $6",
        )
        .bind_scope(scope)
        .bind_execution(execution)
        .bind(update_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            Ok(UpdateResult {
                update_id: update_id.to_owned(),
                status: StoredMessage::update_status(
                    row.try_get("status").map_err(Self::core_sqlx)?,
                )?,
                result: row
                    .try_get::<Option<Json<Value>>, _>("result_json")
                    .map_err(Self::core_sqlx)?
                    .map(|result| result.0),
                error: row.try_get("error").map_err(Self::core_sqlx)?,
            })
        })
        .transpose()
    }
}
