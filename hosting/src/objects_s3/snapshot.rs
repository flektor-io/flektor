use crate::storage_postgres_implementation::{PostgresStorage, PostgresStorageError};
use chrono::{DateTime, Utc};
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{
    ARTIFACT_MAX_BYTES, ARTIFACT_MAX_PARTS, ARTIFACT_SCHEMA_VERSION, ArtifactAvailability,
    ArtifactManifest, ArtifactOwner, ArtifactPartition, ArtifactProducer, ArtifactRef,
    ArtifactRetention, ArtifactScope, ArtifactStorePort, ArtifactWriteMetadata, ImportPolicy,
    ImportReport, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT, SnapshotFilter,
    SnapshotManifest, SnapshotReference,
};
use futures::StreamExt;
use serde_json::Value;
use sqlx::{Row, types::Json};
use std::sync::Arc;

use crate::objects_s3::{S3ArtifactStore, S3Client};

const MAX_SNAPSHOT_LIST: usize = 1_000;

#[derive(Clone)]
pub struct S3SnapshotStore {
    artifacts: Arc<S3ArtifactStore>,
    storage: PostgresStorage,
    part_size: usize,
}

struct SnapshotIndexRecord {
    artifact_id: String,
    checksum: String,
    created_at: DateTime<Utc>,
    artifact_reference: ArtifactRef,
}

impl S3SnapshotStore {
    /// Creates a snapshot store. It requires the `artifacts` module.
    pub fn new(client: S3Client, storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        let part_size = client.options().part_size;
        Ok(Self {
            artifacts: Arc::new(S3ArtifactStore::new(client, storage.clone())?),
            storage,
            part_size,
        })
    }

    pub async fn save(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
    ) -> Result<(), CoreError> {
        Self::validate_snapshot(reference)?;
        let checksum = SnapshotManifest::manifest_checksum(&reference.manifest)?;
        let existing = self.index(&reference.manifest.snapshot_id).await?;
        if let Some(existing) = &existing {
            if existing.checksum == checksum {
                return Ok(());
            }
            if existing.created_at >= reference.manifest.created_at {
                return Err(CoreError::SnapshotInvalid {
                    reason: "snapshot revision is not newer than the stored revision".into(),
                });
            }
        }
        let bytes = serde_json::to_vec(reference).map_err(|_| CoreError::SnapshotInvalid {
            reason: "snapshot serialization failed".into(),
        })?;
        let byte_size = u64::try_from(bytes.len()).map_err(|_| CoreError::SnapshotInvalid {
            reason: "snapshot size is outside the supported range".into(),
        })?;
        if byte_size == 0 || byte_size > ARTIFACT_MAX_BYTES {
            return Err(CoreError::PayloadTooLarge {
                limit: "snapshot artifact".into(),
                measured: bytes.len(),
                max: usize::try_from(ARTIFACT_MAX_BYTES).unwrap_or(usize::MAX),
                offloadable: false,
            });
        }
        let scope = ArtifactScope::new(
            reference.manifest.origin.namespace.clone(),
            reference.manifest.origin.environment.clone(),
        )?;
        let schema_fingerprint = ArtifactScope::content_hash(
            format!(
                "flektor-snapshot-schema:{}",
                reference.manifest.schema_version
            )
            .as_bytes(),
        );
        let chunks = bytes.chunks(self.part_size).collect::<Vec<_>>();
        if chunks.is_empty() || chunks.len() > ARTIFACT_MAX_PARTS {
            return Err(CoreError::SnapshotInvalid {
                reason: "snapshot has an unsupported number of storage parts".into(),
            });
        }
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: schema_fingerprint.clone(),
            partitions: chunks
                .iter()
                .map(|chunk| ArtifactPartition {
                    digest: ArtifactScope::content_hash(chunk),
                    byte_size: chunk.len() as u64,
                    format: SNAPSHOT_JSON_FORMAT.into(),
                    statistics: Default::default(),
                })
                .collect(),
        };
        let metadata = ArtifactWriteMetadata {
            scope,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint,
            producer: ArtifactProducer {
                workflow_id: "snapshot.repository".into(),
                version: "1".into(),
                execution_id: reference.manifest.snapshot_id.clone(),
                node_id: "export".into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "snapshot".into(),
                expires_at: None,
            },
            idempotency_key: format!("{}:{checksum}", reference.manifest.snapshot_id),
            max_bytes: ARTIFACT_MAX_BYTES,
            max_parts: ARTIFACT_MAX_PARTS as u32,
        };
        let handle = self.artifacts.begin_write(context, metadata).await?;
        for chunk in chunks {
            if let Err(error) = self
                .artifacts
                .write_part(context, &handle, chunk.to_vec())
                .await
            {
                let _ = self.artifacts.cancel_write(context, &handle).await;
                return Err(error);
            }
        }
        let artifact_reference = self
            .artifacts
            .finish_write(context, &handle, manifest)
            .await?;
        let owner = ArtifactOwner::new("snapshot", reference.manifest.snapshot_id.clone())?;
        self.artifacts
            .pin(context, &artifact_reference, owner.clone())
            .await?;
        let artifact_reference_json =
            serde_json::to_value(&artifact_reference).map_err(|_| CoreError::SnapshotInvalid {
                reason: "snapshot artifact index serialization failed".into(),
            })?;
        let updated = sqlx::query(
            "INSERT INTO flektor_s3_snapshots
             (snapshot_id, artifact_id, manifest_checksum, created_at,
              artifact_reference_json, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (snapshot_id) DO UPDATE
             SET artifact_id = EXCLUDED.artifact_id,
                 manifest_checksum = EXCLUDED.manifest_checksum,
                 created_at = EXCLUDED.created_at,
                 artifact_reference_json = EXCLUDED.artifact_reference_json,
                 updated_at = EXCLUDED.updated_at
             WHERE flektor_s3_snapshots.created_at < EXCLUDED.created_at",
        )
        .bind(&reference.manifest.snapshot_id)
        .bind(&artifact_reference.artifact_id)
        .bind(&checksum)
        .bind(reference.manifest.created_at)
        .bind(Json(artifact_reference_json))
        .bind(context.authority_now())
        .execute(self.storage.pool())
        .await
        .map_err(|_| CoreError::SnapshotIncomplete {
            reason: "snapshot metadata could not be committed".into(),
        })?;
        if updated.rows_affected() != 1 {
            let _ = self
                .artifacts
                .release(context, &artifact_reference, owner)
                .await;
            return Err(CoreError::SnapshotInvalid {
                reason: "snapshot revision conflicts with the stored revision".into(),
            });
        }
        if let Some(previous) = existing
            && previous.artifact_id != artifact_reference.artifact_id
        {
            let owner = ArtifactOwner::new("snapshot", reference.manifest.snapshot_id.clone())?;
            let _ = self
                .artifacts
                .release(context, &previous.artifact_reference, owner)
                .await;
        }
        Ok(())
    }

    pub async fn load(
        &self,
        context: &NodeContext,
        snapshot_id: &str,
    ) -> Result<Option<SnapshotReference>, CoreError> {
        let Some(record) = self.index(snapshot_id).await? else {
            return Ok(None);
        };
        let mut stream = self
            .artifacts
            .open_read(context, &record.artifact_reference)
            .await
            .map_err(|_| CoreError::SnapshotIncomplete {
                reason: "snapshot object is missing or corrupt".into(),
            })?;
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| CoreError::SnapshotIncomplete {
                reason: "snapshot object is missing or corrupt".into(),
            })?;
            let next_size = bytes.len().saturating_add(chunk.len());
            if next_size > usize::try_from(ARTIFACT_MAX_BYTES).unwrap_or(usize::MAX) {
                return Err(CoreError::SnapshotIncomplete {
                    reason: "snapshot object exceeds its configured limit".into(),
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        let reference: SnapshotReference =
            serde_json::from_slice(&bytes).map_err(|_| CoreError::SnapshotIncomplete {
                reason: "snapshot object is missing or corrupt".into(),
            })?;
        Self::validate_snapshot(&reference)?;
        if reference.manifest.snapshot_id != snapshot_id
            || SnapshotManifest::manifest_checksum(&reference.manifest)? != record.checksum
        {
            return Err(CoreError::SnapshotIncomplete {
                reason: "snapshot manifest checksum does not match its index".into(),
            });
        }
        Ok(Some(reference))
    }

    pub async fn list(
        &self,
        context: &NodeContext,
        filter: &SnapshotFilter,
    ) -> Result<Vec<SnapshotReference>, CoreError> {
        let rows = if let Some(snapshot_id) = &filter.snapshot_id {
            sqlx::query(
                "SELECT snapshot_id FROM flektor_s3_snapshots WHERE snapshot_id = $1 LIMIT 1",
            )
            .bind(snapshot_id)
            .fetch_all(self.storage.pool())
            .await
        } else {
            sqlx::query(
                "SELECT snapshot_id FROM flektor_s3_snapshots
                 ORDER BY created_at DESC, snapshot_id LIMIT $1",
            )
            .bind(i64::try_from(MAX_SNAPSHOT_LIST + 1).unwrap_or(i64::MAX))
            .fetch_all(self.storage.pool())
            .await
        }
        .map_err(|_| CoreError::SnapshotIncomplete {
            reason: "snapshot index is unavailable".into(),
        })?;
        if rows.len() > MAX_SNAPSHOT_LIST {
            return Err(CoreError::SnapshotIncomplete {
                reason: "snapshot list exceeds its configured limit".into(),
            });
        }
        let mut references = Vec::with_capacity(rows.len());
        for row in rows {
            let snapshot_id = row.try_get::<String, _>("snapshot_id").map_err(|_| {
                CoreError::SnapshotIncomplete {
                    reason: "snapshot index is corrupt".into(),
                }
            })?;
            if let Some(reference) = self.load(context, &snapshot_id).await? {
                references.push(reference);
            }
        }
        Ok(references)
    }

    pub async fn contains(
        &self,
        context: &NodeContext,
        snapshot_id: &str,
    ) -> Result<bool, CoreError> {
        let Some(record) = self.index(snapshot_id).await? else {
            return Ok(false);
        };
        let resolution = self
            .artifacts
            .resolve(context, &record.artifact_reference)
            .await?;
        Ok(resolution.availability == ArtifactAvailability::Available)
    }

    pub async fn import_snapshot(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError> {
        let count = reference.payloads.len();
        let existing = self.index(&reference.manifest.snapshot_id).await?;
        let should_import = existing.as_ref().is_none_or(|existing| {
            matches!(policy, ImportPolicy::OverwriteIfNewer)
                && reference.manifest.created_at > existing.created_at
        });
        if should_import {
            self.save(context, reference).await?;
            Ok(ImportReport {
                imported: count,
                ..ImportReport::default()
            })
        } else {
            Ok(ImportReport {
                skipped: count,
                ..ImportReport::default()
            })
        }
    }

    async fn index(&self, snapshot_id: &str) -> Result<Option<SnapshotIndexRecord>, CoreError> {
        let row = sqlx::query(
            "SELECT artifact_id, manifest_checksum, created_at, artifact_reference_json
             FROM flektor_s3_snapshots WHERE snapshot_id = $1",
        )
        .bind(snapshot_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| CoreError::SnapshotIncomplete {
            reason: "snapshot index is unavailable".into(),
        })?;
        row.map(|row| {
            Ok(SnapshotIndexRecord {
                artifact_id: row.try_get("artifact_id").map_err(|_| {
                    CoreError::SnapshotIncomplete {
                        reason: "snapshot index is corrupt".into(),
                    }
                })?,
                checksum: row.try_get("manifest_checksum").map_err(|_| {
                    CoreError::SnapshotIncomplete {
                        reason: "snapshot index is corrupt".into(),
                    }
                })?,
                created_at: row.try_get("created_at").map_err(|_| {
                    CoreError::SnapshotIncomplete {
                        reason: "snapshot index is corrupt".into(),
                    }
                })?,
                artifact_reference: serde_json::from_value(
                    row.try_get::<Json<Value>, _>("artifact_reference_json")
                        .map_err(|_| CoreError::SnapshotIncomplete {
                            reason: "snapshot index is corrupt".into(),
                        })?
                        .0,
                )
                .map_err(|_| CoreError::SnapshotIncomplete {
                    reason: "snapshot index is corrupt".into(),
                })?,
            })
        })
        .transpose()
    }

    fn validate_snapshot(reference: &SnapshotReference) -> Result<(), CoreError> {
        if reference.manifest.entries.len() != reference.payloads.len()
            || reference.manifest.entries.len() != reference.manifest.selection.executions.len()
            || SnapshotManifest::manifest_checksum(&reference.manifest)?
                != reference.manifest.checksum
        {
            return Err(CoreError::SnapshotInvalid {
                reason: "snapshot manifest or payload count is invalid".into(),
            });
        }
        for (entry, payload) in reference.manifest.entries.iter().zip(&reference.payloads) {
            if entry.execution != payload.execution
                || entry.bytes != payload.bytes.len() as u64
                || ArtifactScope::content_hash(&payload.bytes) != entry.checksum
            {
                return Err(CoreError::SnapshotInvalid {
                    reason: "snapshot payload failed integrity validation".into(),
                });
            }
        }
        Ok(())
    }
}
