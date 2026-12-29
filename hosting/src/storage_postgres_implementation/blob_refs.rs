//! PostgreSQL registry and recoverable upload obligations for external blob stores.

use crate::storage_postgres_implementation::PostgresModule;
use crate::storage_postgres_implementation::PostgresStorageError;
use std::{collections::BTreeSet, time::Duration};

use chrono::{DateTime, Duration as ChronoDuration};
use flektor_contracts::domain::{context::NodeContext, error::CoreError, state::FencingToken};
use flektor_contracts::ports::{BlobRef, DEFAULT_BLOB_MAX_BYTES};
use sqlx::Row;

use crate::storage_postgres_implementation::PostgresStorage;

pub const MAX_POSTGRES_BLOB_UPLOAD_BATCH: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobUploadLease {
    pub reference: BlobRef,
    pub payload: Option<Vec<u8>>,
    pub delivery_token: FencingToken,
    pub lease_expires_at: DateTime<chrono::Utc>,
    pub attempt: u64,
}

#[derive(Clone)]
pub struct PostgresBlobReferenceRegistry {
    storage: PostgresStorage,
}

impl PostgresBlobReferenceRegistry {
    pub fn new(storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Artifacts)?;
        Ok(Self { storage })
    }

    fn lease_until(now: DateTime<chrono::Utc>, lease: Duration) -> DateTime<chrono::Utc> {
        now + ChronoDuration::from_std(lease).unwrap_or_else(|_| ChronoDuration::zero())
    }

    fn blob_error(message: &'static str) -> CoreError {
        CoreError::Blob {
            reason: message.into(),
        }
    }

    pub async fn register_pending(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
    ) -> Result<(), CoreError> {
        self.register_pending_with_payload(context, reference, None)
            .await
    }

    pub async fn register_pending_with_payload(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
        payload: Option<&[u8]>,
    ) -> Result<(), CoreError> {
        reference.validate()?;
        if let Some(payload) = payload
            && (payload.len() > DEFAULT_BLOB_MAX_BYTES
                || payload.len() as u64 != reference.size
                || BlobRef::content_hash(payload) != reference.hash)
        {
            return Err(Self::blob_error(
                "blob upload payload does not match its reference",
            ));
        }
        let size = i64::try_from(reference.size)
            .map_err(|_| Self::blob_error("blob size exceeds PostgreSQL integer range"))?;
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query(
            "INSERT INTO flektor_blob_refs
             (digest, size, store_uri, content_type, schema_version, state, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, 'upload_pending', $6, $6)
             ON CONFLICT (digest) DO NOTHING",
        )
        .bind(&reference.hash)
        .bind(size)
        .bind(&reference.location)
        .bind(&reference.content_type)
        .bind(i32::from(reference.schema_version))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let row = sqlx::query(
            "SELECT size, store_uri, content_type, schema_version, state
             FROM flektor_blob_refs WHERE digest = $1 FOR UPDATE",
        )
        .bind(&reference.hash)
        .fetch_one(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let existing_size = row
            .try_get::<i64, _>("size")
            .map_err(PostgresStorage::core_sqlx)?;
        let existing_schema = row
            .try_get::<i32, _>("schema_version")
            .map_err(PostgresStorage::core_sqlx)?;
        let identical = existing_size == size
            && row
                .try_get::<String, _>("store_uri")
                .map_err(PostgresStorage::core_sqlx)?
                == reference.location
            && row
                .try_get::<String, _>("content_type")
                .map_err(PostgresStorage::core_sqlx)?
                == reference.content_type
            && existing_schema == i32::from(reference.schema_version);
        if !identical {
            return Err(Self::blob_error(
                "blob digest is already registered with different metadata",
            ));
        }
        let state = row
            .try_get::<String, _>("state")
            .map_err(PostgresStorage::core_sqlx)?;
        if state == "upload_pending" {
            if let Some(payload) = payload {
                sqlx::query(
                    "UPDATE flektor_blob_upload_outbox
                     SET upload_payload = COALESCE(upload_payload, $1), updated_at = $2
                     WHERE digest = $3",
                )
                .bind(payload)
                .bind(now)
                .bind(&reference.hash)
                .execute(&mut *tx)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
            }
            sqlx::query(
                "INSERT INTO flektor_blob_upload_outbox
                 (digest, upload_payload, created_at, updated_at)
                 VALUES ($1, $2, $3, $3) ON CONFLICT (digest) DO NOTHING",
            )
            .bind(&reference.hash)
            .bind(payload)
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }

    pub async fn lookup_available(
        &self,
        _context: &NodeContext,
        digest: &str,
    ) -> Result<Option<BlobRef>, CoreError> {
        let row = sqlx::query(
            "SELECT digest, size, store_uri, content_type, schema_version
             FROM flektor_blob_refs WHERE digest = $1 AND state = 'available'",
        )
        .bind(digest)
        .fetch_optional(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        row.map(|row| {
            let size = u64::try_from(
                row.try_get::<i64, _>("size")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob size is invalid"))?;
            let schema_version = u16::try_from(
                row.try_get::<i32, _>("schema_version")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob schema version is invalid"))?;
            let reference = BlobRef {
                hash: row.try_get("digest").map_err(PostgresStorage::core_sqlx)?,
                size,
                location: row
                    .try_get("store_uri")
                    .map_err(PostgresStorage::core_sqlx)?,
                content_type: row
                    .try_get("content_type")
                    .map_err(PostgresStorage::core_sqlx)?,
                schema_version,
            };
            reference.validate()?;
            Ok(reference)
        })
        .transpose()
    }

    pub async fn unreferenced_before(
        &self,
        context: &NodeContext,
        live_hashes: &BTreeSet<String>,
        minimum_age: Duration,
        limit: usize,
    ) -> Result<Vec<BlobRef>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let age = ChronoDuration::from_std(minimum_age)
            .map_err(|_| Self::blob_error("blob sweep age is out of range"))?;
        let cutoff = context
            .authority_now()
            .checked_sub_signed(age)
            .ok_or_else(|| Self::blob_error("blob sweep age is out of range"))?;
        let live_hashes: Vec<String> = live_hashes.iter().cloned().collect();
        let rows = sqlx::query(
            "SELECT digest, size, store_uri, content_type, schema_version
             FROM flektor_blob_refs
             WHERE state = 'available' AND updated_at <= $1
               AND NOT (digest = ANY($2))
             ORDER BY updated_at, digest LIMIT $3",
        )
        .bind(cutoff)
        .bind(live_hashes)
        .bind(i64::try_from(limit.min(MAX_POSTGRES_BLOB_UPLOAD_BATCH)).unwrap_or(i64::MAX))
        .fetch_all(&self.storage.pool)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                let reference = BlobRef {
                    hash: row.try_get("digest").map_err(PostgresStorage::core_sqlx)?,
                    size: u64::try_from(
                        row.try_get::<i64, _>("size")
                            .map_err(PostgresStorage::core_sqlx)?,
                    )
                    .map_err(|_| Self::blob_error("stored blob size is invalid"))?,
                    location: row
                        .try_get("store_uri")
                        .map_err(PostgresStorage::core_sqlx)?,
                    content_type: row
                        .try_get("content_type")
                        .map_err(PostgresStorage::core_sqlx)?,
                    schema_version: u16::try_from(
                        row.try_get::<i32, _>("schema_version")
                            .map_err(PostgresStorage::core_sqlx)?,
                    )
                    .map_err(|_| Self::blob_error("stored blob schema version is invalid"))?,
                };
                reference.validate()?;
                Ok(reference)
            })
            .collect()
    }

    pub async fn delete_available(
        &self,
        _context: &NodeContext,
        digest: &str,
    ) -> Result<bool, CoreError> {
        let result =
            sqlx::query("DELETE FROM flektor_blob_refs WHERE digest = $1 AND state = 'available'")
                .bind(digest)
                .execute(&self.storage.pool)
                .await
                .map_err(PostgresStorage::core_sqlx)?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn lease_uploads(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
    ) -> Result<Vec<BlobUploadLease>, CoreError> {
        self.lease_uploads_for_digest(context, consumer_id, lease, limit, None)
            .await
    }

    pub async fn pending_upload_count(&self) -> Result<u64, CoreError> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM flektor_blob_upload_outbox")
            .fetch_one(&self.storage.pool)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        u64::try_from(count).map_err(|_| Self::blob_error("pending blob upload count is invalid"))
    }

    pub async fn lease_upload_by_digest(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        digest: &str,
    ) -> Result<Vec<BlobUploadLease>, CoreError> {
        self.lease_uploads_for_digest(context, consumer_id, lease, 1, Some(digest))
            .await
    }

    async fn lease_uploads_for_digest(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        lease: Duration,
        limit: usize,
        digest: Option<&str>,
    ) -> Result<Vec<BlobUploadLease>, CoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let now = context.authority_now();
        let expires_at = Self::lease_until(now, lease);
        let limit = i64::try_from(limit.min(MAX_POSTGRES_BLOB_UPLOAD_BATCH)).unwrap_or(i64::MAX);
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let rows = sqlx::query(
            "SELECT o.digest, o.delivery_token, o.attempt, o.upload_payload,
                    r.size, r.store_uri, r.content_type, r.schema_version
             FROM flektor_blob_upload_outbox AS o
             JOIN flektor_blob_refs AS r USING (digest)
             WHERE r.state = 'upload_pending'
               AND ($2::TEXT IS NULL OR o.digest = $2)
               AND (o.lease_expires_at IS NULL OR o.lease_expires_at <= $1)
             ORDER BY o.created_at, o.digest
             LIMIT $3 FOR UPDATE OF o SKIP LOCKED",
        )
        .bind(now)
        .bind(digest)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        let mut leases = Vec::with_capacity(rows.len());
        for row in rows {
            let previous_token = row
                .try_get::<i64, _>("delivery_token")
                .map_err(PostgresStorage::core_sqlx)?;
            let token = previous_token
                .checked_add(1)
                .and_then(|token| u64::try_from(token).ok())
                .ok_or(CoreError::InvalidFencing)?;
            let attempt = row
                .try_get::<i64, _>("attempt")
                .map_err(PostgresStorage::core_sqlx)?
                .checked_add(1)
                .and_then(|attempt| u64::try_from(attempt).ok())
                .ok_or(CoreError::InvalidFencing)?;
            let digest: String = row.try_get("digest").map_err(PostgresStorage::core_sqlx)?;
            let size = u64::try_from(
                row.try_get::<i64, _>("size")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob size is invalid"))?;
            let schema_version = u16::try_from(
                row.try_get::<i32, _>("schema_version")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob schema version is invalid"))?;
            let reference = BlobRef {
                hash: digest.clone(),
                size,
                location: row
                    .try_get("store_uri")
                    .map_err(PostgresStorage::core_sqlx)?,
                content_type: row
                    .try_get("content_type")
                    .map_err(PostgresStorage::core_sqlx)?,
                schema_version,
            };
            reference.validate()?;
            sqlx::query(
                "UPDATE flektor_blob_upload_outbox
                 SET consumer_id = $1, delivery_token = $2, lease_expires_at = $3,
                     attempt = $4, updated_at = $5 WHERE digest = $6",
            )
            .bind(consumer_id)
            .bind(i64::try_from(token).map_err(|_| CoreError::InvalidFencing)?)
            .bind(expires_at)
            .bind(i64::try_from(attempt).map_err(|_| CoreError::InvalidFencing)?)
            .bind(now)
            .bind(&digest)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
            leases.push(BlobUploadLease {
                reference,
                payload: row
                    .try_get("upload_payload")
                    .map_err(PostgresStorage::core_sqlx)?,
                delivery_token: FencingToken(token),
                lease_expires_at: expires_at,
                attempt,
            });
        }
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(leases)
    }

    pub async fn complete_upload(
        &self,
        context: &NodeContext,
        digest: &str,
        delivery_token: &FencingToken,
        confirmed_reference: &BlobRef,
    ) -> Result<(), CoreError> {
        confirmed_reference.validate()?;
        if confirmed_reference.hash != digest {
            return Err(Self::blob_error(
                "uploaded blob digest does not match its registration",
            ));
        }
        let now = context.authority_now();
        let mut tx = self
            .storage
            .pool
            .begin()
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        let row = sqlx::query(
            "SELECT r.digest, r.size, r.store_uri, r.content_type, r.schema_version,
                    r.state, o.delivery_token, o.lease_expires_at
             FROM flektor_blob_refs AS r
             LEFT JOIN flektor_blob_upload_outbox AS o USING (digest)
             WHERE r.digest = $1 FOR UPDATE OF r",
        )
        .bind(digest)
        .fetch_optional(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?
        .ok_or_else(|| Self::blob_error("blob reference was not found"))?;
        let state = row
            .try_get::<String, _>("state")
            .map_err(PostgresStorage::core_sqlx)?;
        let registered = BlobRef {
            hash: row.try_get("digest").map_err(PostgresStorage::core_sqlx)?,
            size: u64::try_from(
                row.try_get::<i64, _>("size")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob size is invalid"))?,
            location: row
                .try_get("store_uri")
                .map_err(PostgresStorage::core_sqlx)?,
            content_type: row
                .try_get("content_type")
                .map_err(PostgresStorage::core_sqlx)?,
            schema_version: u16::try_from(
                row.try_get::<i32, _>("schema_version")
                    .map_err(PostgresStorage::core_sqlx)?,
            )
            .map_err(|_| Self::blob_error("stored blob schema version is invalid"))?,
        };
        if &registered != confirmed_reference {
            return Err(Self::blob_error(
                "uploaded blob metadata does not match its registration",
            ));
        }
        if state == "available" {
            tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
            return Ok(());
        }
        let current_token = row
            .try_get::<Option<i64>, _>("delivery_token")
            .map_err(PostgresStorage::core_sqlx)?
            .ok_or(CoreError::InvalidFencing)?;
        let lease_expires_at = row
            .try_get::<Option<DateTime<chrono::Utc>>, _>("lease_expires_at")
            .map_err(PostgresStorage::core_sqlx)?
            .ok_or(CoreError::InvalidFencing)?;
        if u64::try_from(current_token).ok() != Some(delivery_token.0) || lease_expires_at <= now {
            return Err(CoreError::InvalidFencing);
        }
        sqlx::query(
            "UPDATE flektor_blob_refs SET state = 'available', updated_at = $1
             WHERE digest = $2 AND state = 'upload_pending'",
        )
        .bind(now)
        .bind(digest)
        .execute(&mut *tx)
        .await
        .map_err(PostgresStorage::core_sqlx)?;
        sqlx::query("DELETE FROM flektor_blob_upload_outbox WHERE digest = $1")
            .bind(digest)
            .execute(&mut *tx)
            .await
            .map_err(PostgresStorage::core_sqlx)?;
        tx.commit().await.map_err(PostgresStorage::core_sqlx)?;
        Ok(())
    }
}
