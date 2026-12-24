use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::PostgresStorageError;
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::utils::Component;
use flektor_contracts::ports::{
    ActivationCompletion, ActivationIntent, ActivationOutcome, ActivationReceipt,
    DURABLE_ACTIVATION_CAPABILITIES_V1, DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY,
    DurableActivationCancelRequest, DurableActivationClaimRequest, DurableActivationError,
    DurableActivationLease, DurableActivationPort, DurableActivationReconcileRequest,
    DurableActivationRecord, DurableActivationReleaseRequest, DurableActivationRenewal,
    DurableActivationState, DurableActivationStatus, MAX_ACTIVATION_ID_BYTES,
    MAX_ACTIVATION_REASON_BYTES, MAX_LEASE_TOKEN_BYTES, MAX_RECONNECT_MANIFEST_ENTRIES,
    MAX_SESSION_ID_BYTES, SemanticCommitRequest,
};
use serde_json::Value;
use sqlx::{PgConnection, Row, Transaction, types::Json};
use std::iter::once as IterOnce;

const MAX_ACTIVATION_RECONCILE: usize = 256;

/// Selects claimable activations. `$ready_build` extends the condition on the build that an activation
/// is pinned to.
macro_rules! claim_statement {
    ($ready_build:literal) => {
        concat!(
            "SELECT a.activation_id FROM flektor_durable_activations a
             WHERE a.state = 'pending' AND ($1 = '' OR a.queue = $1)
               AND ($2::text IS NULL OR a.activation_id = $2)
               AND (a.record_json #>> '{intent,workerId}' IS NULL
                    OR a.record_json #>> '{intent,workerId}' = $4)
               AND (a.record_json #>> '{intent,deploymentPin,buildId}' IS NULL",
            $ready_build,
            ")
             ORDER BY a.updated_at, a.activation_id
             LIMIT $3 FOR UPDATE OF a SKIP LOCKED"
        )
    };
}

const CLAIM_WITH_BUILDS: &str = claim_statement!(
    "
                    OR EXISTS (
                        SELECT 1
                        FROM flektor_deployment_builds b
                        JOIN flektor_deployment_workers dw
                          ON dw.organization_id = b.organization_id
                         AND dw.project_id = b.project_id
                         AND dw.environment = b.environment
                         AND dw.deployment_name = b.deployment_name
                         AND dw.build_id = b.build_id
                        WHERE b.organization_id = a.record_json #>> '{intent,deploymentPin,deployment,scope,organizationId}'
                          AND b.project_id = a.record_json #>> '{intent,deploymentPin,deployment,scope,projectId}'
                          AND b.environment = a.record_json #>> '{intent,deploymentPin,deployment,scope,environment}'
                          AND b.deployment_name = a.record_json #>> '{intent,deploymentPin,deployment,name}'
                          AND b.build_id = a.record_json #>> '{intent,deploymentPin,buildId}'
                          AND dw.worker_id = $4
                          AND dw.session_id = $5
                          AND dw.engine_instance_id = $6
                          AND dw.engine_epoch = $7
                          AND (b.state = 'ready'
                               OR (a.delivery_attempt > 0 AND b.state = 'draining'))
                        FOR SHARE OF b, dw
                    )"
);

/// Without the `deployments` module no worker can prove that it serves a build.
const CLAIM_WITHOUT_BUILDS: &str = claim_statement!("");

#[derive(Clone)]
pub struct PostgresDurableActivationStore {
    storage: PostgresStorage,
}

impl PostgresDurableActivationStore {
    /// Creates an activation store. It requires the `cluster` module.
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Cluster)?;
        Ok(Self { storage })
    }

    /// Creates a store for a maintenance task that found the `cluster` module installed.
    pub(crate) const fn for_installed(storage: PostgresStorage) -> Self {
        Self { storage }
    }

    async fn load_on(
        connection: &mut PgConnection,
        activation_id: &str,
    ) -> Result<Option<DurableActivationRecord>, DurableActivationError> {
        let row = sqlx::query(
            "SELECT record_json FROM flektor_durable_activations
             WHERE activation_id = $1 FOR UPDATE",
        )
        .bind(activation_id)
        .fetch_optional(connection)
        .await
        .map_err(Self::storage_error)?;
        row.map(|row| {
            let value = row
                .try_get::<Json<Value>, _>("record_json")
                .map_err(Self::storage_error)?
                .0;
            serde_json::from_value(value).map_err(|_| Self::unavailable())
        })
        .transpose()
    }

    async fn save_on(
        connection: &mut PgConnection,
        record: &DurableActivationRecord,
        now: DateTime<Utc>,
    ) -> Result<(), DurableActivationError> {
        record.validate()?;
        let record_json = serde_json::to_value(record).map_err(|_| Self::unavailable())?;
        sqlx::query(
            "INSERT INTO flektor_durable_activations
             (activation_id, idempotency_key, intent_digest, queue, state, fence,
              delivery_attempt, worker_instance_id, session_id, lease_token,
              lease_expires_at, semantic_committed_at, updated_at, record_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT (activation_id) DO UPDATE SET
              idempotency_key = EXCLUDED.idempotency_key,
              intent_digest = EXCLUDED.intent_digest,
              queue = EXCLUDED.queue,
              state = EXCLUDED.state,
              fence = EXCLUDED.fence,
              delivery_attempt = EXCLUDED.delivery_attempt,
              worker_instance_id = EXCLUDED.worker_instance_id,
              session_id = EXCLUDED.session_id,
              lease_token = EXCLUDED.lease_token,
              lease_expires_at = EXCLUDED.lease_expires_at,
              semantic_committed_at = EXCLUDED.semantic_committed_at,
              updated_at = EXCLUDED.updated_at,
              record_json = EXCLUDED.record_json",
        )
        .bind(&record.intent.activation_id)
        .bind(&record.intent.idempotency_key)
        .bind(&record.intent_digest)
        .bind(&record.intent.queue)
        .bind(Self::state_name(record.state))
        .bind(i64::try_from(record.fence).map_err(|_| Self::unavailable())?)
        .bind(i64::from(record.delivery_attempt))
        .bind(&record.worker_instance_id)
        .bind(&record.session_id)
        .bind(&record.lease_token)
        .bind(record.lease_expires_at)
        .bind(record.semantic_committed_at)
        .bind(now)
        .bind(Json(record_json))
        .execute(connection)
        .await
        .map_err(Self::storage_error)?;
        Ok(())
    }

    fn state_name(state: DurableActivationState) -> &'static str {
        match state {
            DurableActivationState::Pending => "pending",
            DurableActivationState::Leased => "leased",
            DurableActivationState::Accepted => "accepted",
            DurableActivationState::Completed => "completed",
            DurableActivationState::Failed => "failed",
            DurableActivationState::Cancelled => "cancelled",
            DurableActivationState::SemanticCommitted => "semantic_committed",
        }
    }

    fn unavailable() -> DurableActivationError {
        DurableActivationError::Unavailable("PostgreSQL activation operation failed".into())
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    fn storage_error(error: sqlx::Error) -> DurableActivationError {
        if let sqlx::Error::Database(database) = &error
            && database.code().as_deref() == Some("57014")
        {
            return DurableActivationError::Unavailable(
                "PostgreSQL activation operation timed out".into(),
            );
        }
        Self::unavailable()
    }

    fn clear_lease(record: &mut DurableActivationRecord) {
        record.lease_token = None;
        record.lease_expires_at = None;
        record.worker_id = None;
        record.worker_instance_id = None;
        record.session_id = None;
        record.engine_instance_id = None;
        record.engine_epoch = None;
    }

    fn lease_expiration(
        now: DateTime<Utc>,
        lease_ms: u64,
    ) -> Result<DateTime<Utc>, DurableActivationError> {
        let lease_ms = i64::try_from(lease_ms).map_err(|_| Self::unavailable())?;
        now.checked_add_signed(ChronoDuration::milliseconds(lease_ms))
            .ok_or_else(Self::unavailable)
    }

    fn ensure_current_lease(
        record: &DurableActivationRecord,
        activation_id: &str,
        session_id: &str,
        lease_token: &str,
        fence: u64,
        now: DateTime<Utc>,
    ) -> Result<(), DurableActivationError> {
        if record.session_id.as_deref() != Some(session_id) {
            return Err(DurableActivationError::StaleSession {
                activation_id: activation_id.to_owned(),
            });
        }
        if record.lease_token.as_deref() != Some(lease_token)
            || record.fence != fence
            || record
                .lease_expires_at
                .is_none_or(|expires_at| expires_at <= now)
        {
            return Err(DurableActivationError::StaleFence {
                activation_id: activation_id.to_owned(),
            });
        }
        Ok(())
    }

    fn validate_reconcile(
        request: &DurableActivationReconcileRequest,
    ) -> Result<(), DurableActivationError> {
        if request.manifest.len() > MAX_RECONNECT_MANIFEST_ENTRIES
            || request.worker_id.trim().is_empty()
            || request.worker_instance_id.trim().is_empty()
            || request.session_id.trim().is_empty()
            || request.engine_instance_id.trim().is_empty()
            || request.engine_epoch == 0
            || request.lease_duration_ms == 0
        {
            return Err(DurableActivationError::Validation(
                "activation reconciliation identity and lease are required".into(),
            ));
        }
        Ok(())
    }

    fn validate_cancel(
        request: &DurableActivationCancelRequest,
    ) -> Result<(), DurableActivationError> {
        if request.activation_id.trim().is_empty()
            || request.session_id.trim().is_empty()
            || request.lease_token.trim().is_empty()
            || request.fence == 0
            || request.reason.len() > MAX_ACTIVATION_REASON_BYTES
        {
            return Err(DurableActivationError::Validation(
                "activation cancellation identity and bounded reason are required".into(),
            ));
        }
        for (name, value, limit) in [
            (
                "activation_id",
                request.activation_id.as_str(),
                MAX_ACTIVATION_ID_BYTES,
            ),
            (
                "session_id",
                request.session_id.as_str(),
                MAX_SESSION_ID_BYTES,
            ),
            (
                "lease_token",
                request.lease_token.as_str(),
                MAX_LEASE_TOKEN_BYTES,
            ),
        ] {
            Component::validate_bounded(value, name, limit)
                .map_err(|error| DurableActivationError::Validation(error.to_string()))?;
        }
        Ok(())
    }

    async fn load_for_update(
        tx: &mut Transaction<'_, sqlx::Postgres>,
        activation_id: &str,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Self::load_on(tx, activation_id)
            .await?
            .ok_or_else(|| DurableActivationError::NotFound {
                activation_id: activation_id.to_owned(),
            })
    }

    async fn save(
        tx: &mut Transaction<'_, sqlx::Postgres>,
        record: &DurableActivationRecord,
        now: DateTime<Utc>,
    ) -> Result<(), DurableActivationError> {
        Self::save_on(tx, record, now).await
    }

    async fn expired_ids(
        tx: &mut Transaction<'_, sqlx::Postgres>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<String>, DurableActivationError> {
        let limit = i64::try_from(limit).map_err(|_| Self::unavailable())?;
        sqlx::query_scalar(
            "SELECT activation_id FROM flektor_durable_activations
             WHERE state IN ('leased', 'accepted') AND lease_expires_at <= $1
             ORDER BY lease_expires_at, activation_id
             LIMIT $2 FOR UPDATE SKIP LOCKED",
        )
        .bind(now)
        .bind(limit)
        .fetch_all(&mut **tx)
        .await
        .map_err(Self::storage_error)
    }

    async fn recover_expired_on(
        tx: &mut Transaction<'_, sqlx::Postgres>,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        let ids = Self::expired_ids(tx, now, limit).await?;
        let mut recovered = Vec::with_capacity(ids.len());
        for activation_id in ids {
            let mut record = Self::load_for_update(tx, &activation_id).await?;
            record.state = DurableActivationState::Pending;
            Self::clear_lease(&mut record);
            Self::save(tx, &record, now).await?;
            recovered.push(record);
        }
        Ok(recovered)
    }
}

#[async_trait]
impl DurableActivationPort for PostgresDurableActivationStore {
    fn capabilities(&self) -> Vec<String> {
        DURABLE_ACTIVATION_CAPABILITIES_V1
            .iter()
            .map(|capability| (*capability).to_owned())
            .chain(IterOnce(
                DURABLE_ACTIVATION_DEPLOYMENT_PIN_CAPABILITY.to_owned(),
            ))
            .collect()
    }

    async fn enqueue(
        &self,
        intent: ActivationIntent,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        intent.validate()?;
        let intent_digest = intent.digest()?;
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        if let Some(existing) = Self::load_on(&mut tx, &intent.activation_id).await? {
            if existing.intent_digest != intent_digest {
                return Err(DurableActivationError::DuplicateIntent {
                    activation_id: intent.activation_id,
                });
            }
            tx.commit().await.map_err(Self::storage_error)?;
            return Ok(existing);
        }
        let record = DurableActivationRecord {
            intent,
            intent_digest,
            state: DurableActivationState::Pending,
            delivery_attempt: 0,
            fence: 0,
            lease_token: None,
            lease_expires_at: None,
            worker_id: None,
            worker_instance_id: None,
            session_id: None,
            engine_instance_id: None,
            engine_epoch: None,
            terminal_outcome: None,
            terminal_digest: None,
            transition_id: None,
            transition_revision: None,
            semantic_committed_at: None,
        };
        Self::save(&mut tx, &record, Utc::now()).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn activation_status(
        &self,
        activation_id: &str,
    ) -> Result<Option<DurableActivationStatus>, DurableActivationError> {
        let row = sqlx::query(
            "SELECT state, delivery_attempt, fence, lease_token, lease_expires_at, session_id,
                    CASE WHEN state IN ('completed', 'failed', 'cancelled', 'semantic_committed')
                         THEN record_json -> 'terminalOutcome' ELSE NULL END AS terminal_outcome
             FROM flektor_durable_activations
             WHERE activation_id = $1",
        )
        .bind(activation_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(Self::storage_error)?;
        let Some(row) = row else {
            return Err(DurableActivationError::NotFound {
                activation_id: activation_id.to_owned(),
            });
        };
        let state = row
            .try_get::<String, _>("state")
            .map_err(Self::storage_error)?;
        let state =
            serde_json::from_value(Value::String(state)).map_err(|_| Self::unavailable())?;
        let delivery_attempt = row
            .try_get::<i64, _>("delivery_attempt")
            .map_err(Self::storage_error)?;
        let fence = row
            .try_get::<i64, _>("fence")
            .map_err(Self::storage_error)?;
        let terminal_outcome = row
            .try_get::<Option<Json<Value>>, _>("terminal_outcome")
            .map_err(Self::storage_error)?
            .map(|Json(value)| serde_json::from_value(value).map_err(|_| Self::unavailable()))
            .transpose()?;
        Ok(Some(DurableActivationStatus {
            state,
            delivery_attempt: u32::try_from(delivery_attempt).map_err(|_| Self::unavailable())?,
            fence: u64::try_from(fence).map_err(|_| Self::unavailable())?,
            lease_token: row.try_get("lease_token").map_err(Self::storage_error)?,
            lease_expires_at: row
                .try_get("lease_expires_at")
                .map_err(Self::storage_error)?,
            session_id: row.try_get("session_id").map_err(Self::storage_error)?,
            terminal_outcome,
        }))
    }

    async fn claim_batch(
        &self,
        request: DurableActivationClaimRequest,
    ) -> Result<Vec<DurableActivationLease>, DurableActivationError> {
        request.validate()?;
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        Self::recover_expired_on(&mut tx, now, MAX_ACTIVATION_RECONCILE).await?;
        let limit = i64::from(request.available_slots);
        let installed = self
            .storage
            .installed_modules_on(&mut tx)
            .await
            .map_err(|_| Self::unavailable())?;
        let rows = sqlx::query(if installed.contains(PostgresModule::Deployments) {
            CLAIM_WITH_BUILDS
        } else {
            CLAIM_WITHOUT_BUILDS
        })
        .bind(&request.queue)
        .bind(&request.activation_id)
        .bind(limit)
        .bind(&request.worker_id)
        .bind(&request.session_id)
        .bind(&request.engine_instance_id)
        .bind(i64::try_from(request.engine_epoch).map_err(|_| Self::unavailable())?)
        .fetch_all(&mut *tx)
        .await
        .map_err(Self::storage_error)?;
        let mut leases = Vec::with_capacity(rows.len());
        for row in rows {
            let activation_id: String =
                row.try_get("activation_id").map_err(Self::storage_error)?;
            let mut record = Self::load_for_update(&mut tx, &activation_id).await?;
            record.state = DurableActivationState::Leased;
            record.delivery_attempt = record.delivery_attempt.saturating_add(1);
            record.fence = record.fence.checked_add(1).ok_or_else(Self::unavailable)?;
            record.lease_token = Some(uuid::Uuid::new_v4().to_string());
            record.lease_expires_at = Some(Self::lease_expiration(now, request.lease_duration_ms)?);
            record.worker_id = Some(request.worker_id.clone());
            record.worker_instance_id = Some(request.worker_instance_id.clone());
            record.session_id = Some(request.session_id.clone());
            record.engine_instance_id = Some(request.engine_instance_id.clone());
            record.engine_epoch = Some(request.engine_epoch);
            Self::save(&mut tx, &record, now).await?;
            leases.push(DurableActivationLease { record });
        }
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(leases)
    }

    async fn reconcile(
        &self,
        request: DurableActivationReconcileRequest,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        Self::validate_reconcile(&request)?;
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut result = Vec::with_capacity(request.manifest.len());
        for reference in request.manifest {
            let mut record = Self::load_for_update(&mut tx, &reference.activation_id).await?;
            if record.worker_id.as_deref() != Some(request.worker_id.as_str()) {
                return Err(DurableActivationError::StaleSession {
                    activation_id: reference.activation_id,
                });
            }
            let previous_session = record.session_id.as_deref().ok_or_else(|| {
                DurableActivationError::StaleSession {
                    activation_id: reference.activation_id.clone(),
                }
            })?;
            Self::ensure_current_lease(
                &record,
                &reference.activation_id,
                previous_session,
                &reference.lease_token,
                reference.fence,
                now,
            )?;
            if matches!(
                record.state,
                DurableActivationState::Leased | DurableActivationState::Accepted
            ) {
                record.worker_instance_id = Some(request.worker_instance_id.clone());
                record.session_id = Some(request.session_id.clone());
                record.engine_instance_id = Some(request.engine_instance_id.clone());
                record.engine_epoch = Some(request.engine_epoch);
                record.lease_expires_at =
                    Some(Self::lease_expiration(now, request.lease_duration_ms)?);
                Self::save(&mut tx, &record, now).await?;
            }
            result.push(record);
        }
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(result)
    }

    async fn accept(
        &self,
        receipt: ActivationReceipt,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        receipt.validate().map_err(|_| {
            DurableActivationError::Validation("activation receipt is invalid".into())
        })?;
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &receipt.activation_id).await?;
        if matches!(
            record.state,
            DurableActivationState::Cancelled | DurableActivationState::SemanticCommitted
        ) {
            tx.commit().await.map_err(Self::storage_error)?;
            return Ok(record);
        }
        Self::ensure_current_lease(
            &record,
            &receipt.activation_id,
            &receipt.session_id,
            &receipt.lease_token,
            receipt.fence,
            now,
        )?;
        if receipt.accepted {
            record.state = DurableActivationState::Accepted;
        } else {
            record.state = DurableActivationState::Pending;
            Self::clear_lease(&mut record);
        }
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn renew(
        &self,
        renewal: DurableActivationRenewal,
    ) -> Result<DurableActivationLease, DurableActivationError> {
        if renewal.lease_duration_ms == 0 {
            return Err(DurableActivationError::Validation(
                "activation renewal requires a positive lease".into(),
            ));
        }
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &renewal.activation_id).await?;
        if record.worker_instance_id.as_deref() != Some(renewal.worker_instance_id.as_str()) {
            return Err(DurableActivationError::StaleSession {
                activation_id: renewal.activation_id,
            });
        }
        Self::ensure_current_lease(
            &record,
            &renewal.activation_id,
            &renewal.session_id,
            &renewal.lease_token,
            renewal.fence,
            now,
        )?;
        if !matches!(
            record.state,
            DurableActivationState::Leased | DurableActivationState::Accepted
        ) {
            return Err(DurableActivationError::StaleFence {
                activation_id: renewal.activation_id,
            });
        }
        record.lease_expires_at = Some(Self::lease_expiration(now, renewal.lease_duration_ms)?);
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(DurableActivationLease { record })
    }

    async fn complete(
        &self,
        completion: ActivationCompletion,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        completion.validate().map_err(|_| {
            DurableActivationError::Validation("activation completion is invalid".into())
        })?;
        let terminal_digest = DurableActivationRecord::terminal_digest(&completion.outcome)?;
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &completion.activation_id).await?;
        if record.state.is_terminal() {
            if record.terminal_digest.as_deref() == Some(terminal_digest.as_str())
                && record.session_id.as_deref() == Some(completion.session_id.as_str())
                && record.lease_token.as_deref() == Some(completion.lease_token.as_str())
                && record.fence == completion.fence
            {
                tx.commit().await.map_err(Self::storage_error)?;
                return Ok(record);
            }
            return Err(DurableActivationError::TerminalConflict {
                activation_id: completion.activation_id,
            });
        }
        Self::ensure_current_lease(
            &record,
            &completion.activation_id,
            &completion.session_id,
            &completion.lease_token,
            completion.fence,
            now,
        )?;
        record.state = if matches!(completion.outcome, ActivationOutcome::Succeeded(_)) {
            DurableActivationState::Completed
        } else {
            DurableActivationState::Failed
        };
        record.terminal_digest = Some(terminal_digest);
        record.terminal_outcome = Some(completion.outcome);
        record.lease_expires_at = None;
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn cancel(
        &self,
        request: DurableActivationCancelRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        Self::validate_cancel(&request)?;
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &request.activation_id).await?;
        if record.state == DurableActivationState::Cancelled {
            tx.commit().await.map_err(Self::storage_error)?;
            return Ok(record);
        }
        if record.state.is_terminal() {
            return Err(DurableActivationError::TerminalConflict {
                activation_id: request.activation_id,
            });
        }
        Self::ensure_current_lease(
            &record,
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
            now,
        )?;
        record.fence = record.fence.checked_add(1).ok_or_else(Self::unavailable)?;
        record.state = DurableActivationState::Cancelled;
        Self::clear_lease(&mut record);
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn release(
        &self,
        request: DurableActivationReleaseRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &request.activation_id).await?;
        if record.state == DurableActivationState::Pending || record.state.is_terminal() {
            tx.commit().await.map_err(Self::storage_error)?;
            return Ok(record);
        }
        Self::ensure_current_lease(
            &record,
            &request.activation_id,
            &request.session_id,
            &request.lease_token,
            request.fence,
            now,
        )?;
        record.state = DurableActivationState::Pending;
        Self::clear_lease(&mut record);
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn recover_expired(
        &self,
        limit: usize,
    ) -> Result<Vec<DurableActivationRecord>, DurableActivationError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let recovered = Self::recover_expired_on(&mut tx, Utc::now(), limit).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(recovered)
    }

    async fn mark_semantic_committed(
        &self,
        request: SemanticCommitRequest,
    ) -> Result<DurableActivationRecord, DurableActivationError> {
        if request.activation_id.trim().is_empty()
            || request.transition_id.trim().is_empty()
            || request.transition_revision < 0
        {
            return Err(DurableActivationError::Validation(
                "semantic commit requires transition identity".into(),
            ));
        }
        let now = Utc::now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(Self::storage_error)?;
        let mut record = Self::load_for_update(&mut tx, &request.activation_id).await?;
        if record.state == DurableActivationState::SemanticCommitted {
            if record.transition_id.as_deref() == Some(request.transition_id.as_str())
                && record.transition_revision == Some(request.transition_revision)
            {
                tx.commit().await.map_err(Self::storage_error)?;
                return Ok(record);
            }
            return Err(DurableActivationError::TerminalConflict {
                activation_id: request.activation_id,
            });
        }
        if !record.state.is_terminal() {
            return Err(DurableActivationError::Validation(
                "semantic commit requires a terminal activation".into(),
            ));
        }
        record.state = DurableActivationState::SemanticCommitted;
        record.transition_id = Some(request.transition_id);
        record.transition_revision = Some(request.transition_revision);
        record.semantic_committed_at = Some(now);
        Self::save(&mut tx, &record, now).await?;
        tx.commit().await.map_err(Self::storage_error)?;
        Ok(record)
    }

    async fn purge_terminal(
        &self,
        retention: ChronoDuration,
        limit: usize,
    ) -> Result<u64, DurableActivationError> {
        if retention < ChronoDuration::zero() {
            return Err(DurableActivationError::Validation(
                "terminal retention cannot be negative".into(),
            ));
        }
        if limit == 0 {
            return Ok(0);
        }
        let cutoff = Utc::now() - retention;
        let limit = i64::try_from(limit).map_err(|_| Self::unavailable())?;
        sqlx::query(
            "DELETE FROM flektor_durable_activations
             WHERE activation_id IN (
                SELECT activation_id FROM flektor_durable_activations
                WHERE state = 'semantic_committed' AND semantic_committed_at <= $1
                ORDER BY semantic_committed_at, activation_id
                LIMIT $2 FOR UPDATE SKIP LOCKED
             )",
        )
        .bind(cutoff)
        .bind(limit)
        .execute(self.storage.pool())
        .await
        .map(|result| result.rows_affected())
        .map_err(Self::storage_error)
    }
}
