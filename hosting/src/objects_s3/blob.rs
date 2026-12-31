use std::collections::BTreeSet;
use std::time::Duration;

use crate::storage_postgres_implementation::{BlobUploadLease, PostgresBlobReferenceRegistry};
use async_trait::async_trait;
use bytes::Bytes;
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{BlobInput, BlobRef, BlobStorePort};
use flektor_contracts::telemetry::names;
use metrics::gauge;
use uuid::Uuid;

use crate::objects_s3::S3Client;

const UPLOAD_LEASE: Duration = Duration::from_secs(60);
const SWEEP_BATCH: usize = 256;

#[derive(Clone)]
pub struct S3BlobStore {
    client: S3Client,
    references: PostgresBlobReferenceRegistry,
}

pub struct BlobUploadRelay {
    store: S3BlobStore,
    consumer_id: String,
    batch_size: usize,
}

impl BlobUploadRelay {
    pub fn new(
        store: S3BlobStore,
        consumer_id: impl Into<String>,
        batch_size: usize,
    ) -> Result<Self, CoreError> {
        let consumer_id = consumer_id.into();
        if consumer_id.trim().is_empty() || batch_size == 0 || batch_size > SWEEP_BATCH {
            return Err(CoreError::Blob {
                reason: "S3 upload relay options are invalid".into(),
            });
        }
        Ok(Self {
            store,
            consumer_id,
            batch_size,
        })
    }

    /// Creates a relay whose leases no other Host shares.
    pub fn with_unique_consumer(store: S3BlobStore, batch_size: usize) -> Result<Self, CoreError> {
        Self::new(store, Uuid::new_v4().to_string(), batch_size)
    }

    pub async fn run_once(&self, context: &NodeContext) -> Result<usize, CoreError> {
        self.store
            .reconcile_uploads(context, &self.consumer_id, self.batch_size)
            .await
    }
}

impl S3BlobStore {
    #[must_use]
    pub fn new(client: S3Client, references: PostgresBlobReferenceRegistry) -> Self {
        Self { client, references }
    }

    pub async fn reconcile_uploads(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        limit: usize,
    ) -> Result<usize, CoreError> {
        self.record_pending_upload_metric().await;
        let leases = self
            .references
            .lease_uploads(context, consumer_id, UPLOAD_LEASE, limit)
            .await?;
        self.upload_leases(context, leases).await
    }

    async fn upload_digest(
        &self,
        context: &NodeContext,
        consumer_id: &str,
        digest: &str,
    ) -> Result<usize, CoreError> {
        let leases = self
            .references
            .lease_upload_by_digest(context, consumer_id, UPLOAD_LEASE, digest)
            .await?;
        self.upload_leases(context, leases).await
    }

    async fn upload_leases(
        &self,
        context: &NodeContext,
        leases: Vec<BlobUploadLease>,
    ) -> Result<usize, CoreError> {
        let result = self.upload_leases_inner(context, leases).await;
        self.record_pending_upload_metric().await;
        result
    }

    async fn upload_leases_inner(
        &self,
        context: &NodeContext,
        leases: Vec<BlobUploadLease>,
    ) -> Result<usize, CoreError> {
        let mut completed = 0usize;
        for lease in leases {
            let Some(payload) = lease.payload else {
                continue;
            };
            let key = self.key_for(&lease.reference)?;
            self.client
                .put_object(
                    context,
                    &key,
                    Bytes::from(payload),
                    &lease.reference.content_type,
                )
                .await?;
            let expected_size =
                usize::try_from(lease.reference.size).map_err(|_| CoreError::Blob {
                    reason: "blob size exceeds the S3 client range".into(),
                })?;
            let persisted = self.client.get_object(context, &key, expected_size).await?;
            if persisted.len() != expected_size
                || BlobRef::content_hash(&persisted) != lease.reference.hash
            {
                return Err(CoreError::Blob {
                    reason: "S3 object failed blob integrity verification".into(),
                });
            }
            self.references
                .complete_upload(
                    context,
                    &lease.reference.hash,
                    &lease.delivery_token,
                    &lease.reference,
                )
                .await?;
            completed = completed.saturating_add(1);
        }
        Ok(completed)
    }

    async fn record_pending_upload_metric(&self) {
        if let Ok(pending) = self.references.pending_upload_count().await {
            gauge!(names::S3_UPLOAD_OBLIGATIONS_PENDING).set(pending as f64);
        }
    }

    fn key_for(&self, reference: &BlobRef) -> Result<String, CoreError> {
        let hash = reference
            .hash
            .strip_prefix("sha256:")
            .ok_or_else(|| CoreError::Blob {
                reason: "blob hash is invalid".into(),
            })?;
        self.client.object_key(&format!("blobs/{hash}"))
    }

    fn location_for(&self, key: &str) -> String {
        format!("s3://{}/{}", self.client.options().bucket, key)
    }

    fn validate_location(&self, reference: &BlobRef, key: &str) -> Result<(), CoreError> {
        if reference.location != self.location_for(key) {
            return Err(CoreError::Blob {
                reason: "blob reference does not belong to this S3 store".into(),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl BlobStorePort for S3BlobStore {
    async fn put_if_absent(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError> {
        if blob.bytes.len() > self.client.options().max_blob_bytes {
            return Err(CoreError::Blob {
                reason: "blob exceeds the configured S3 limit".into(),
            });
        }
        let reference = BlobRef {
            hash: BlobRef::content_hash(&blob.bytes),
            size: blob.bytes.len() as u64,
            location: String::new(),
            content_type: blob.content_type,
            schema_version: blob.schema_version,
        };
        let key = self.key_for(&reference)?;
        let reference = BlobRef {
            location: self.location_for(&key),
            ..reference
        };
        reference.validate()?;
        if let Some(available) = self
            .references
            .lookup_available(context, &reference.hash)
            .await?
        {
            if available != reference {
                return Err(CoreError::Blob {
                    reason: "blob digest is registered with different metadata".into(),
                });
            }
            return Ok(available);
        }
        self.references
            .register_pending_with_payload(context, &reference, Some(&blob.bytes))
            .await?;
        self.record_pending_upload_metric().await;
        let consumer_id = Uuid::new_v4().to_string();
        let completed = self
            .upload_digest(context, &consumer_id, &reference.hash)
            .await?;
        if completed == 0 {
            return self
                .references
                .lookup_available(context, &reference.hash)
                .await?
                .ok_or_else(|| CoreError::Blob {
                    reason: "blob upload is pending".into(),
                });
        }
        self.references
            .lookup_available(context, &reference.hash)
            .await?
            .ok_or_else(|| CoreError::Blob {
                reason: "uploaded blob was not made available".into(),
            })
    }

    async fn get(&self, context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError> {
        reference.validate()?;
        if reference.size > self.client.options().max_blob_bytes as u64 {
            return Err(CoreError::Blob {
                reason: "blob exceeds the configured S3 limit".into(),
            });
        }
        let key = self.key_for(reference)?;
        self.validate_location(reference, &key)?;
        let available = self
            .references
            .lookup_available(context, &reference.hash)
            .await?
            .ok_or_else(|| CoreError::Blob {
                reason: "blob reference is not available".into(),
            })?;
        if available != *reference {
            return Err(CoreError::Blob {
                reason: "blob reference metadata is inconsistent".into(),
            });
        }
        let bytes = self
            .client
            .get_object(context, &key, self.client.options().max_blob_bytes)
            .await?;
        if bytes.len() as u64 != reference.size || BlobRef::content_hash(&bytes) != reference.hash {
            return Err(CoreError::Blob {
                reason: "S3 object failed blob integrity verification".into(),
            });
        }
        Ok(bytes)
    }

    async fn delete(&self, context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError> {
        reference.validate()?;
        let key = self.key_for(reference)?;
        self.validate_location(reference, &key)?;
        self.client.delete_object(context, &key).await?;
        self.references
            .delete_available(context, &reference.hash)
            .await?;
        Ok(())
    }

    async fn sweep_unreferenced(
        &self,
        context: &NodeContext,
        live_hashes: &BTreeSet<String>,
        minimum_age: Duration,
    ) -> Result<usize, CoreError> {
        let candidates = self
            .references
            .unreferenced_before(context, live_hashes, minimum_age, SWEEP_BATCH)
            .await?;
        let mut deleted = 0usize;
        for reference in candidates {
            let key = self.key_for(&reference)?;
            self.validate_location(&reference, &key)?;
            self.client.delete_object(context, &key).await?;
            if self
                .references
                .delete_available(context, &reference.hash)
                .await?
            {
                deleted = deleted.saturating_add(1);
            }
        }
        Ok(deleted)
    }
}
