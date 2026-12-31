//! Durable append-only business audit store.

use async_trait::async_trait;
use chrono::{SecondsFormat, Utc};
use flektor_contracts::ports::{
    AuditAppendContext, AuditCursorSigner, AuditDurability, AuditError, AuditEvent,
    AuditEventInput, AuditEventPage, AuditQuery, AuditReceipt, AuditStorePort,
};
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

use crate::storage_postgres_implementation::{
    PostgresModule, PostgresStorage, PostgresStorageError, PostgresSynchronousCommit,
};

/// Append-only business audit in the `audit` schema module.
///
/// A counter row per tenant makes the sequence order equal to the commit order, which high-water
/// paging needs. It also serializes the appends of one tenant.
pub struct PostgresAuditStore {
    storage: PostgresStorage,
    cursor_signer: AuditCursorSigner,
}

impl PostgresAuditStore {
    /// Creates the store. `cursor_key` has at least 32 bytes, is stable across restarts, and is
    /// shared by every Host.
    pub fn new(
        storage: PostgresStorage,
        cursor_key: impl AsRef<[u8]>,
    ) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Audit)?;
        let cursor_signer = AuditCursorSigner::new(cursor_key)
            .map_err(|_| PostgresStorageError::InvalidOption { name: "cursorKey" })?;
        Ok(Self {
            storage,
            cursor_signer,
        })
    }

    fn unavailable(_error: sqlx::Error) -> AuditError {
        AuditError::StorageUnavailable
    }

    fn sequence(value: i64) -> Result<u64, AuditError> {
        u64::try_from(value).map_err(|_| AuditError::StorageUnavailable)
    }

    fn column(value: u64) -> Result<i64, AuditError> {
        i64::try_from(value).map_err(|_| AuditError::CursorInvalid)
    }
}

#[async_trait]
impl AuditStorePort for PostgresAuditStore {
    fn durability(&self) -> AuditDurability {
        match self.storage.synchronous_commit() {
            PostgresSynchronousCommit::On | PostgresSynchronousCommit::RemoteApply => {
                AuditDurability::Durable
            }
            _ => AuditDurability::Volatile,
        }
    }

    async fn append(
        &self,
        context: AuditAppendContext,
        mut input: AuditEventInput,
    ) -> Result<AuditReceipt, AuditError> {
        input.normalize()?;
        let digest =
            input.content_digest(&context.tenant_id, &context.producer_id, &context.actor)?;
        let mut transaction = self
            .storage
            .pool()
            .begin()
            .await
            .map_err(Self::unavailable)?;
        sqlx::query(
            "INSERT INTO flektor_audit_sequences (tenant_id, last_sequence) VALUES ($1, 0)
             ON CONFLICT (tenant_id) DO NOTHING",
        )
        .bind(&context.tenant_id)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        // The row lock serializes the appends of the tenant until the commit.
        let last: i64 = sqlx::query(
            "SELECT last_sequence FROM flektor_audit_sequences WHERE tenant_id = $1 FOR UPDATE",
        )
        .bind(&context.tenant_id)
        .fetch_one(&mut *transaction)
        .await
        .and_then(|row| row.try_get(0))
        .map_err(Self::unavailable)?;
        let stored = sqlx::query(
            "SELECT content_digest, event_id, sequence FROM flektor_audit_keys
             WHERE tenant_id = $1 AND producer_id = $2 AND event_key = $3",
        )
        .bind(&context.tenant_id)
        .bind(&context.producer_id)
        .bind(&input.event_key)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        if let Some(row) = stored {
            let stored_digest: Vec<u8> = row.try_get(0).map_err(Self::unavailable)?;
            if stored_digest != digest {
                return Err(AuditError::EventConflict);
            }
            return Ok(AuditReceipt {
                event_id: row.try_get(1).map_err(Self::unavailable)?,
                sequence: Self::sequence(row.try_get(2).map_err(Self::unavailable)?)?,
            });
        }
        let next = last.checked_add(1).ok_or(AuditError::StorageUnavailable)?;
        let event = AuditEvent {
            tenant_id: context.tenant_id,
            producer_id: context.producer_id,
            actor: context.actor,
            received_at: Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true),
            event_id: format!("audit_{}", Uuid::new_v4().simple()),
            sequence: Self::sequence(next)?,
            input,
        };
        let encoded = serde_json::to_string(&event).map_err(|_| AuditError::StorageUnavailable)?;
        sqlx::query("UPDATE flektor_audit_sequences SET last_sequence = $2 WHERE tenant_id = $1")
            .bind(&event.tenant_id)
            .bind(next)
            .execute(&mut *transaction)
            .await
            .map_err(Self::unavailable)?;
        sqlx::query(
            "INSERT INTO flektor_audit_keys
             (tenant_id, producer_id, event_key, content_digest, event_id, sequence)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(&event.tenant_id)
        .bind(&event.producer_id)
        .bind(&event.input.event_key)
        .bind(digest.as_slice())
        .bind(&event.event_id)
        .bind(next)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        let execution = event.input.execution_ref.as_ref();
        sqlx::query(
            "INSERT INTO flektor_audit_events
             (tenant_id, sequence, event_type, resource_type, resource_id, execution_id, run_id,
              occurred_at, event_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(&event.tenant_id)
        .bind(next)
        .bind(&event.input.event_type)
        .bind(&event.input.resource.r#type)
        .bind(&event.input.resource.id)
        .bind(execution.map(|reference| reference.execution_id.as_str()))
        .bind(execution.map(|reference| reference.run_id.as_str()))
        .bind(&event.input.occurred_at)
        .bind(encoded)
        .execute(&mut *transaction)
        .await
        .map_err(Self::unavailable)?;
        transaction.commit().await.map_err(Self::unavailable)?;
        Ok(AuditReceipt {
            event_id: event.event_id,
            sequence: event.sequence,
        })
    }

    async fn query(
        &self,
        tenant_id: &str,
        mut query: AuditQuery,
    ) -> Result<AuditEventPage, AuditError> {
        if tenant_id.trim().is_empty() || tenant_id.len() > 256 {
            return Err(AuditError::QueryInvalid(
                "tenantId must contain 1 to 256 UTF-8 bytes",
            ));
        }
        let page_size = query.normalize().map_err(AuditError::as_query_error)?;
        let filter_digest = query
            .filter
            .canonical_digest()
            .map_err(AuditError::as_query_error)?;
        let (last_sequence, high_water) = match query.cursor.as_deref() {
            Some(cursor) => {
                self.cursor_signer
                    .verify(cursor, tenant_id, filter_digest, page_size)?
            }
            None => {
                let row = sqlx::query(
                    "SELECT last_sequence FROM flektor_audit_sequences WHERE tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(self.storage.pool())
                .await
                .map_err(Self::unavailable)?;
                let high_water = row
                    .map(|row| row.try_get::<i64, _>(0))
                    .transpose()
                    .map_err(Self::unavailable)?
                    .unwrap_or_default();
                (0, Self::sequence(high_water)?)
            }
        };
        let filter = &query.filter;
        let mut select = QueryBuilder::<Postgres>::new(
            "SELECT event_json FROM flektor_audit_events WHERE tenant_id = ",
        );
        select
            .push_bind(tenant_id)
            .push(" AND sequence > ")
            .push_bind(Self::column(last_sequence)?)
            .push(" AND sequence <= ")
            .push_bind(Self::column(high_water)?);
        if let Some(resource) = &filter.resource {
            select
                .push(" AND resource_type = ")
                .push_bind(&resource.r#type)
                .push(" AND resource_id = ")
                .push_bind(&resource.id);
        }
        if let Some(execution) = &filter.execution_ref {
            select
                .push(" AND execution_id = ")
                .push_bind(&execution.execution_id)
                .push(" AND run_id = ")
                .push_bind(&execution.run_id);
        }
        if !filter.event_types.is_empty() {
            select
                .push(" AND event_type = ANY(")
                .push_bind(&filter.event_types)
                .push(")");
        }
        if let Some(from) = &filter.occurred_at_from {
            select.push(" AND occurred_at >= ").push_bind(from);
        }
        if let Some(until) = &filter.occurred_at_until {
            select.push(" AND occurred_at < ").push_bind(until);
        }
        select
            .push(" ORDER BY sequence LIMIT ")
            .push_bind(i64::from(page_size) + 1);
        let mut events = select
            .build()
            .fetch_all(self.storage.pool())
            .await
            .map_err(Self::unavailable)?
            .iter()
            .map(|row| {
                let encoded: String = row.try_get(0).map_err(Self::unavailable)?;
                serde_json::from_str::<AuditEvent>(&encoded)
                    .map_err(|_| AuditError::StorageUnavailable)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = if events.len() > usize::from(page_size) {
            events.pop();
            let last = events.last().ok_or(AuditError::StorageUnavailable)?;
            Some(self.cursor_signer.sign(
                tenant_id,
                filter_digest,
                page_size,
                last.sequence,
                high_water,
            )?)
        } else {
            None
        };
        Ok(AuditEventPage {
            events,
            next_cursor,
        })
    }
}
