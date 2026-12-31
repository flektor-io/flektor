use crate::storage_postgres_implementation::PostgresModule;
use sqlx::postgres::PgRow as PostgresPgRow;
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::utils::Component;
use flektor_contracts::domain::{
    context::{NodeContext, ProductScope},
    error::CoreError,
    runtime::{AdminCommandId, QuarantineState},
    workflow::SourceBindingRef,
};
use flektor_contracts::ports::{
    EventEnvelope, IngressEnvelope, IngressError, QuarantineListRequest, QuarantinePage,
    QuarantinePort, QuarantineReceipt, QuarantineReprocessItemResult, QuarantineReprocessPort,
    QuarantineReprocessReceipt, QuarantineReprocessRequest, QuarantineStorePort,
    QuarantinedIngress, QuarantinedIngressSummary, ResourceLifecycle, RuntimeEventSource,
};
use sha2::{Digest, Sha256};
use sqlx::Row;
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

pub const DEFAULT_INGRESS_QUARANTINE_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub const MAX_INGRESS_QUARANTINE_RETENTION: Duration = Duration::from_secs(365 * 24 * 60 * 60);
const MAX_INGRESS_QUARANTINE_EXPIRY_BATCH: i64 = 4096;
const MIN_INGRESS_QUARANTINE_RETENTION: Duration = Duration::from_secs(1);
const EXPIRY_PERIOD: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct PostgresQuarantineStore {
    storage: PostgresStorage,
    retention: ChronoDuration,
    event_source: Arc<OnceLock<Arc<dyn RuntimeEventSource>>>,
}

impl PostgresQuarantineStore {
    pub fn new(storage: PostgresStorage, retention: Duration) -> Result<Self, CoreError> {
        storage.require_module(PostgresModule::Quarantine)?;
        let maximum = MAX_INGRESS_QUARANTINE_RETENTION;
        if retention < MIN_INGRESS_QUARANTINE_RETENTION || retention > maximum {
            return Err(CoreError::InvalidCommand {
                reason: "ingress quarantine retention is invalid".into(),
            });
        }
        let retention =
            ChronoDuration::from_std(retention).map_err(|_| CoreError::InvalidCommand {
                reason: "ingress quarantine retention is invalid".into(),
            })?;
        Ok(Self {
            storage,
            retention,
            event_source: Arc::default(),
        })
    }

    pub fn with_event_source(mut self, event_source: Arc<dyn RuntimeEventSource>) -> Self {
        self.event_source = Arc::new(OnceLock::from(event_source));
        self
    }

    /// Returns the Host resource that removes expired payloads once a minute.
    #[must_use]
    pub fn expiry_resource(&self) -> Arc<dyn ResourceLifecycle> {
        Arc::new(PostgresQuarantineExpiry {
            store: self.clone(),
            task: Mutex::new(None),
        })
    }

    fn quarantine_id(request: &QuarantinedIngress) -> Result<String, CoreError> {
        Ok(Component::fingerprint(&(
            &request.binding.scope,
            &request.binding.binding_id,
            &request.topic,
            request.partition,
            request.offset,
        ))?)
    }

    fn payload_digest(payload: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(payload)))
    }

    pub async fn expire_payloads(&self, limit: usize) -> Result<u64, CoreError> {
        if limit == 0 || limit > MAX_INGRESS_QUARANTINE_EXPIRY_BATCH as usize {
            return Err(CoreError::InvalidCommand {
                reason: "ingress quarantine expiry batch is invalid".into(),
            });
        }
        let result = sqlx::query(
            "WITH expired AS (
                SELECT quarantine_id
                FROM flektor_quarantined_ingress
                WHERE payload IS NOT NULL AND payload_expires_at <= $1
                ORDER BY payload_expires_at, quarantine_id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_quarantined_ingress AS quarantined
             SET payload = NULL
             FROM expired
             WHERE quarantined.quarantine_id = expired.quarantine_id",
        )
        .bind(Utc::now())
        .bind(i64::try_from(limit).map_err(|_| CoreError::ExecutionConflict)?)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(result.rows_affected())
    }
}

#[async_trait::async_trait]
impl QuarantinePort for PostgresQuarantineStore {
    async fn quarantine(
        &self,
        request: QuarantinedIngress,
    ) -> Result<QuarantineReceipt, CoreError> {
        request.validate()?;
        let scope = &request.binding.scope;
        let quarantine_id = Self::quarantine_id(&request)?;
        let payload_digest = Self::payload_digest(&request.payload);
        let payload_size =
            i64::try_from(request.payload.len()).map_err(|_| CoreError::InvalidCommand {
                reason: "quarantine payload is too large".into(),
            })?;
        let now = Utc::now();
        let expires_at = now
            .checked_add_signed(self.retention)
            .ok_or(CoreError::ExecutionConflict)?;
        let inserted = sqlx::query(
            "INSERT INTO flektor_quarantined_ingress (
                quarantine_id, organization_id, project_id, environment, binding_id,
                binding_revision, topic, partition_id, kafka_offset, poison_code,
                payload_digest, payload_size, payload_reference, payload,
                payload_expires_at, quarantined_at
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
             ON CONFLICT DO NOTHING",
        )
        .bind(&quarantine_id)
        .bind_scope(scope)
        .bind(&request.binding.binding_id)
        .bind(i64::try_from(request.binding.revision).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(&request.topic)
        .bind(request.partition)
        .bind(request.offset)
        .bind(request.code.as_str())
        .bind(&payload_digest)
        .bind(payload_size)
        .bind(&quarantine_id)
        .bind(&request.payload)
        .bind(expires_at)
        .bind(now)
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .rows_affected();
        if inserted > 0 {
            return Ok(QuarantineReceipt {
                quarantine_id,
                duplicate: false,
                payload_expires_at: expires_at,
            });
        }

        let existing = sqlx::query(
            "SELECT quarantine_id, payload_digest, payload_expires_at
             FROM flektor_quarantined_ingress
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND binding_id = $4 AND topic = $5 AND partition_id = $6 AND kafka_offset = $7",
        )
        .bind_scope(scope)
        .bind(&request.binding.binding_id)
        .bind(&request.topic)
        .bind(request.partition)
        .bind(request.offset)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or(CoreError::ExecutionConflict)?;
        let existing_digest = existing
            .try_get::<String, _>("payload_digest")
            .map_err(PostgresStorage::core_sqlx)?;
        if existing_digest != payload_digest {
            return Err(CoreError::ExecutionConflict);
        }
        Ok(QuarantineReceipt {
            quarantine_id: existing
                .try_get("quarantine_id")
                .map_err(PostgresStorage::core_sqlx)?,
            duplicate: true,
            payload_expires_at: existing
                .try_get("payload_expires_at")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }

    async fn expire_payloads(&self, limit: usize) -> Result<u64, CoreError> {
        Self::expire_payloads(self, limit).await
    }
}

struct QuarantinedIngressRecord {
    quarantine_id: String,
    scope: ProductScope,
    binding: SourceBindingRef,
    topic: String,
    partition: i32,
    offset: i64,
    payload: Option<Vec<u8>>,
    state: QuarantineState,
    revision: u64,
    command_id: Option<String>,
}

impl QuarantinedIngressRecord {
    fn from_row(row: &PostgresPgRow) -> Result<Self, CoreError> {
        let scope = ProductScope::new(
            row.try_get::<String, _>("organization_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("project_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("environment")
                .map_err(PostgresStorage::core_sqlx)?,
        )?;
        let binding = SourceBindingRef {
            scope: scope.clone(),
            binding_id: row
                .try_get("binding_id")
                .map_err(PostgresStorage::core_sqlx)?,
            revision: u64::try_from(
                row.try_get::<i64, _>("binding_revision")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| CoreError::ExecutionConflict)?,
        };
        let state_name: String = row
            .try_get("reprocess_state")
            .map_err(PostgresStorage::core_sqlx)?;
        let state = PostgresQuarantineStore::state(&state_name)?;
        Ok(Self {
            quarantine_id: row
                .try_get("quarantine_id")
                .map_err(PostgresStorage::core_sqlx)?,
            scope,
            binding,
            topic: row.try_get("topic").map_err(PostgresStorage::core_sqlx)?,
            partition: row
                .try_get("partition_id")
                .map_err(PostgresStorage::core_sqlx)?,
            offset: row
                .try_get("kafka_offset")
                .map_err(PostgresStorage::core_sqlx)?,
            payload: row.try_get("payload").map_err(PostgresStorage::core_sqlx)?,
            state,
            revision: u64::try_from(
                row.try_get::<i64, _>("reprocess_revision")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| CoreError::ExecutionConflict)?,
            command_id: row
                .try_get("reprocess_command_id")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }
}

impl PostgresQuarantineStore {
    async fn claim_reprocess_rows(
        &self,
        request: &QuarantineReprocessRequest,
    ) -> Result<Vec<QuarantinedIngressRecord>, CoreError> {
        request.validate()?;
        let next_revision = request
            .expected_revision
            .checked_add(1)
            .ok_or(CoreError::ExecutionConflict)?;
        let next_revision =
            i64::try_from(next_revision).map_err(|_| CoreError::ExecutionConflict)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT quarantine_id, organization_id, project_id, environment,
                    binding_id, binding_revision, topic, partition_id, kafka_offset,
                    payload, reprocess_state, reprocess_revision, reprocess_command_id
             FROM flektor_quarantined_ingress
             WHERE organization_id = $1 AND quarantine_id = ANY($2)
             ORDER BY quarantine_id
             FOR UPDATE",
        )
        .bind(&request.tenant_id)
        .bind(&request.quarantine_ids)
        .fetch_all(&mut *transaction)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        if rows.len() != request.quarantine_ids.len() {
            return Err(CoreError::CommandNotFound {
                identifier: "quarantine record".into(),
            });
        }
        let mut records = rows
            .iter()
            .map(QuarantinedIngressRecord::from_row)
            .collect::<Result<Vec<_>, _>>()?;
        for record in &mut records {
            let is_same_command = record.command_id.as_deref() == Some(request.command_id.as_str());
            if is_same_command {
                if matches!(
                    record.state,
                    QuarantineState::Reprocessed | QuarantineState::Failed
                ) {
                    continue;
                }
                if record.state == QuarantineState::Processing {
                    continue;
                }
            }
            if record.state != request.expected_state
                || record.revision != request.expected_revision
            {
                return Err(CoreError::ExecutionConflict);
            }
            sqlx::query(
                "UPDATE flektor_quarantined_ingress
                 SET reprocess_state = 'processing', reprocess_revision = $1,
                     reprocess_command_id = $2, last_failure_code = NULL
                 WHERE quarantine_id = $3",
            )
            .bind(next_revision)
            .bind(request.command_id.as_str())
            .bind(&record.quarantine_id)
            .execute(&mut *transaction)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            record.state = QuarantineState::Processing;
            record.revision =
                u64::try_from(next_revision).map_err(|_| CoreError::ExecutionConflict)?;
            record.command_id = Some(request.command_id.as_str().to_owned());
        }
        transaction
            .commit()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(records)
    }

    async fn finish_reprocess_row(
        &self,
        record: &QuarantinedIngressRecord,
        command_id: &AdminCommandId,
        state: QuarantineState,
        failure_code: Option<&str>,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_quarantined_ingress
             SET reprocess_state = $1, last_failure_code = $2, last_reprocessed_at = $3
             WHERE quarantine_id = $4 AND reprocess_command_id = $5
               AND reprocess_state = 'processing'",
        )
        .bind(state.as_str())
        .bind(failure_code)
        .bind(Utc::now())
        .bind(&record.quarantine_id)
        .bind(command_id.as_str())
        .execute(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    async fn reprocess_record(
        &self,
        record: &QuarantinedIngressRecord,
        request: &QuarantineReprocessRequest,
        source: &dyn RuntimeEventSource,
    ) -> Result<QuarantineReprocessItemResult, CoreError> {
        if record.state == QuarantineState::Reprocessed || record.state == QuarantineState::Failed {
            let failure_code = sqlx::query_scalar::<_, Option<String>>(
                "SELECT last_failure_code FROM flektor_quarantined_ingress WHERE quarantine_id = $1",
            )
            .bind(&record.quarantine_id)
            .fetch_one(self.storage.pool())
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            return Ok(QuarantineReprocessItemResult {
                quarantine_id: record.quarantine_id.clone(),
                state: record.state,
                failure_code,
            });
        }
        let payload = record.payload.as_deref();
        let event = payload.and_then(|bytes| serde_json::from_slice::<EventEnvelope>(bytes).ok());
        let failure_code = match (payload, event) {
            (None, _) => Some("PAYLOAD_EXPIRED"),
            (Some(_), None) => Some("UNDECODABLE"),
            (Some(_), Some(event)) => {
                let offset =
                    u64::try_from(record.offset).map_err(|_| CoreError::ExecutionConflict)?;
                let envelope = IngressEnvelope::new(
                    record.binding.binding_id.clone(),
                    format!("{}:{}", record.topic, record.partition),
                    offset,
                    event,
                )
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "quarantine ingress identity is invalid".into(),
                })?;
                let mut context = NodeContext::new();
                context.execution.scope = record.scope.clone();
                context.execution.principal = request.actor.clone();
                context.execution.invocation_id = request.command_id.as_str().to_owned();
                context.execution.idempotency_key = request.command_id.as_str().to_owned();
                match source
                    .ingest(&context, record.binding.clone(), envelope)
                    .await
                {
                    Ok(_) | Err(IngressError::Duplicate) => None,
                    Err(IngressError::DigestConflict) => Some("DIGEST_CONFLICT"),
                    Err(IngressError::Invalid) => Some("SCHEMA_MISMATCH"),
                    Err(IngressError::BindingNotFound | IngressError::BindingDisabled) => {
                        Some("BINDING_INACTIVE")
                    }
                    Err(IngressError::Unavailable) => Some("REPROCESS_UNAVAILABLE"),
                }
            }
        };
        let state = if failure_code.is_some() {
            QuarantineState::Failed
        } else {
            QuarantineState::Reprocessed
        };
        self.finish_reprocess_row(record, &request.command_id, state, failure_code)
            .await?;
        Ok(QuarantineReprocessItemResult {
            quarantine_id: record.quarantine_id.clone(),
            state,
            failure_code: failure_code.map(str::to_owned),
        })
    }
}

#[async_trait::async_trait]
impl QuarantineReprocessPort for PostgresQuarantineStore {
    async fn reprocess(
        &self,
        request: QuarantineReprocessRequest,
    ) -> Result<QuarantineReprocessReceipt, CoreError> {
        let source = self
            .event_source
            .get()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "PostgresQuarantineStore.event_source".into(),
            })?;
        let revision = request
            .expected_revision
            .checked_add(1)
            .ok_or(CoreError::ExecutionConflict)?;
        let records = self.claim_reprocess_rows(&request).await?;
        let mut items = Vec::with_capacity(records.len());
        for record in &records {
            items.push(
                self.reprocess_record(record, &request, source.as_ref())
                    .await?,
            );
        }
        Ok(QuarantineReprocessReceipt { revision, items })
    }
}

#[async_trait::async_trait]
impl QuarantineStorePort for PostgresQuarantineStore {
    async fn list(&self, request: QuarantineListRequest) -> Result<QuarantinePage, CoreError> {
        request.validate()?;
        // One row more than the page tells whether another page follows.
        let rows = sqlx::query(
            "SELECT quarantine_id, organization_id, project_id, environment, binding_id,
                    binding_revision, topic, partition_id, kafka_offset, poison_code,
                    payload_size, payload IS NOT NULL AS payload_available, reprocess_state,
                    reprocess_revision, last_failure_code, quarantined_at
             FROM flektor_quarantined_ingress
             WHERE organization_id = $1
               AND ($2::TEXT IS NULL OR reprocess_state = $2)
               AND ($3::TEXT IS NULL OR quarantine_id > $3)
             ORDER BY quarantine_id
             LIMIT $4",
        )
        .bind(&request.tenant_id)
        .bind(request.state.map(QuarantineState::as_str))
        .bind(request.after.as_deref())
        .bind(i64::from(request.page_size) + 1)
        .fetch_all(self.storage.pool())
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let page_size = request.page_size as usize;
        let mut items = rows
            .iter()
            .take(page_size)
            .map(Self::summary)
            .collect::<Result<Vec<_>, _>>()?;
        let next_after = (rows.len() > page_size)
            .then(|| items.last().map(|item| item.quarantine_id.clone()))
            .flatten();
        items.shrink_to_fit();
        Ok(QuarantinePage { items, next_after })
    }

    fn bind_event_source(&self, source: Arc<dyn RuntimeEventSource>) {
        // An event source given with `with_event_source` stays.
        let _ = self.event_source.set(source);
    }
}

impl PostgresQuarantineStore {
    fn summary(row: &PostgresPgRow) -> Result<QuarantinedIngressSummary, CoreError> {
        let scope = ProductScope::new(
            row.try_get::<String, _>("organization_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("project_id")
                .map_err(PostgresStorage::core_sqlx)?,
            row.try_get::<String, _>("environment")
                .map_err(PostgresStorage::core_sqlx)?,
        )?;
        let unsigned = |column: &str| -> Result<u64, CoreError> {
            let value: i64 = row.try_get(column).map_err(PostgresStorage::core_sqlx)?;
            u64::try_from(value).map_err(|_| CoreError::ExecutionConflict)
        };
        let state_name: String = row
            .try_get("reprocess_state")
            .map_err(PostgresStorage::core_sqlx)?;
        Ok(QuarantinedIngressSummary {
            quarantine_id: row
                .try_get("quarantine_id")
                .map_err(PostgresStorage::core_sqlx)?,
            binding: SourceBindingRef {
                scope,
                binding_id: row
                    .try_get("binding_id")
                    .map_err(PostgresStorage::core_sqlx)?,
                revision: unsigned("binding_revision")?,
            },
            topic: row.try_get("topic").map_err(PostgresStorage::core_sqlx)?,
            partition: row
                .try_get("partition_id")
                .map_err(PostgresStorage::core_sqlx)?,
            offset: row
                .try_get("kafka_offset")
                .map_err(PostgresStorage::core_sqlx)?,
            poison_code: row
                .try_get("poison_code")
                .map_err(PostgresStorage::core_sqlx)?,
            payload_size: unsigned("payload_size")?,
            payload_available: row
                .try_get("payload_available")
                .map_err(PostgresStorage::core_sqlx)?,
            state: Self::state(&state_name)?,
            revision: unsigned("reprocess_revision")?,
            failure_code: row
                .try_get("last_failure_code")
                .map_err(PostgresStorage::core_sqlx)?,
            quarantined_at: row
                .try_get("quarantined_at")
                .map_err(PostgresStorage::core_sqlx)?,
        })
    }

    fn state(name: &str) -> Result<QuarantineState, CoreError> {
        match name {
            "quarantined" => Ok(QuarantineState::Quarantined),
            "processing" => Ok(QuarantineState::Processing),
            "reprocessed" => Ok(QuarantineState::Reprocessed),
            "failed" => Ok(QuarantineState::Failed),
            _ => Err(CoreError::ExecutionConflict),
        }
    }
}

struct PostgresQuarantineExpiry {
    store: PostgresQuarantineStore,
    task: Mutex<Option<JoinHandle<()>>>,
}

#[async_trait::async_trait]
impl ResourceLifecycle for PostgresQuarantineExpiry {
    fn start(&self) -> Result<(), CoreError> {
        let mut task = self.task.lock().map_err(|_| CoreError::ExecutionConflict)?;
        if task.is_none() {
            let store = self.store.clone();
            *task = Some(tokio::spawn(async move {
                let mut ticks = interval(EXPIRY_PERIOD);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
                loop {
                    ticks.tick().await;
                    if store
                        .expire_payloads(MAX_INGRESS_QUARANTINE_EXPIRY_BATCH as usize)
                        .await
                        .is_err()
                    {
                        tracing::warn!("quarantine payload expiry failed; retrying later");
                    }
                }
            }));
        }
        Ok(())
    }

    fn name(&self) -> &str {
        "quarantine_expiry"
    }

    fn quiesce(&self) {
        // The sweep is one statement, so stopping it loses no work.
        if let Ok(mut task) = self.task.lock()
            && let Some(task) = task.take()
        {
            task.abort();
        }
    }
}
