use std::mem::take as MemTake;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

use crate::storage_postgres_implementation::{
    PostgresModule, PostgresStorage, PostgresStorageError,
};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{
    ARTIFACT_MAX_BYTES, ARTIFACT_MAX_PARTS, ARTIFACT_SCHEMA_VERSION, ArtifactAvailability,
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartitions, ArtifactRef,
    ArtifactResolution, ArtifactScope, ArtifactStorePort, ArtifactStream, ArtifactWriteHandle,
    ArtifactWriteMetadata,
};
use futures::{StreamExt, stream};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Row, types::Json};
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::objects_s3::MIN_S3_PART_SIZE;
use crate::objects_s3::{S3Client, S3UploadedPart};

const MAX_ARTIFACT_WRITE_SESSIONS: usize = 256;
const ARTIFACT_GC_BATCH: usize = 256;
const ARTIFACT_CLEANUP_BATCH: usize = 256;

#[derive(Clone)]
pub struct S3ArtifactStore {
    client: S3Client,
    registry: S3ArtifactRegistry,
    sessions: Arc<RwLock<BTreeMap<String, Arc<Mutex<ArtifactWriteSession>>>>>,
}

pub struct S3ArtifactCleanupRelay {
    store: S3ArtifactStore,
    session_max_age: Duration,
    batch_size: usize,
}

struct ArtifactWriteSession {
    metadata: ArtifactWriteMetadata,
    object_key: String,
    upload_id: String,
    logical_parts: Vec<ArtifactPart>,
    uploaded_parts: Vec<S3UploadedPart>,
    pending_bytes: Vec<u8>,
    total_bytes: u64,
}

#[derive(Clone)]
struct S3ArtifactRegistry {
    storage: PostgresStorage,
}

struct ExpiredArtifact {
    artifact_id: String,
    object_key: String,
}

struct StaleArtifactUpload {
    handle_id: String,
    object_key: String,
    upload_id: String,
}

impl S3ArtifactStore {
    /// Creates an artifact store. It requires the `artifacts` module.
    pub fn new(client: S3Client, storage: PostgresStorage) -> Result<Self, PostgresStorageError> {
        storage.require_module(PostgresModule::Artifacts)?;
        Ok(Self {
            client,
            registry: S3ArtifactRegistry { storage },
            sessions: Arc::default(),
        })
    }

    #[doc(hidden)]
    pub fn supports_server_side_encryption(&self) -> bool {
        self.client.options().server_side_encryption.is_some()
    }

    async fn session(
        &self,
        handle: &ArtifactWriteHandle,
    ) -> Result<Arc<Mutex<ArtifactWriteSession>>, CoreError> {
        let sessions = self.sessions.read().await;
        let session = sessions
            .get(&handle.handle_id)
            .cloned()
            .ok_or_else(Self::artifact_unavailable)?;
        if session.lock().await.metadata.scope != handle.scope {
            return Err(Self::artifact_unavailable());
        }
        Ok(session)
    }

    async fn remove_session(&self, handle_id: &str) {
        self.sessions.write().await.remove(handle_id);
    }

    async fn abort_session(&self, handle: &ArtifactWriteHandle) -> Result<(), CoreError> {
        let session = self.sessions.read().await.get(&handle.handle_id).cloned();
        let upload = if let Some(session) = session {
            let session = session.lock().await;
            if session.metadata.scope != handle.scope {
                return Err(Self::artifact_unavailable());
            }
            Some((session.object_key.clone(), session.upload_id.clone()))
        } else {
            self.registry.upload(handle).await?
        };
        let Some((object_key, upload_id)) = upload else {
            return Ok(());
        };
        self.client
            .abort_multipart_upload(&NodeContext::new(), &object_key, &upload_id)
            .await?;
        self.registry.remove_upload(&handle.handle_id).await?;
        self.remove_session(&handle.handle_id).await;
        Ok(())
    }

    fn staging_key(&self, scope: &ArtifactScope, handle_id: &str) -> Result<String, CoreError> {
        let digest = Sha256::digest(scope.canonical().as_bytes());
        self.client.object_key(&format!(
            "artifacts/{}/staging/{handle_id}",
            hex::encode(digest)
        ))
    }

    fn validate_manifest(
        session: &ArtifactWriteSession,
        manifest: &ArtifactManifest,
    ) -> Result<(), CoreError> {
        manifest.validate()?;
        if manifest.content_type != session.metadata.content_type
            || manifest.format != session.metadata.format
            || manifest.schema_fingerprint != session.metadata.schema_fingerprint
            || manifest.partitions.len() != session.logical_parts.len()
            || manifest.partitions.len() > session.metadata.max_parts as usize
        {
            return Err(Self::invalid_artifact());
        }
        let declared_bytes = manifest
            .partitions
            .iter()
            .try_fold(0_u64, |total, partition| {
                total.checked_add(partition.byte_size)
            })
            .ok_or_else(Self::invalid_artifact)?;
        if declared_bytes != session.total_bytes
            || declared_bytes > session.metadata.max_bytes
            || declared_bytes > ARTIFACT_MAX_BYTES
        {
            return Err(Self::invalid_artifact());
        }
        for (partition, part) in manifest.partitions.iter().zip(&session.logical_parts) {
            if partition.digest != part.digest || partition.byte_size != part.byte_size {
                return Err(Self::invalid_artifact());
            }
        }
        Ok(())
    }

    fn verified_stream(
        source: ArtifactStream,
        manifest: ArtifactManifest,
        maximum_partition_bytes: usize,
    ) -> ArtifactStream {
        Box::pin(stream::unfold(
            (source, manifest.partitions, 0_usize, Vec::new(), false),
            move |(mut source, partitions, index, carry, finished)| async move {
                if finished || index >= partitions.len() {
                    return None;
                }
                let partition = &partitions[index];
                let result: Result<(Vec<u8>, Vec<u8>), CoreError> = async {
                    let expected_size = usize::try_from(partition.byte_size)
                        .map_err(|_| S3ArtifactStore::invalid_artifact())?;
                    if expected_size == 0 || expected_size > maximum_partition_bytes {
                        return Err(S3ArtifactStore::invalid_artifact());
                    }
                    let mut bytes = Vec::with_capacity(expected_size);
                    let mut pending = carry;
                    while bytes.len() < expected_size {
                        if !pending.is_empty() {
                            let remaining = expected_size - bytes.len();
                            if pending.len() > remaining {
                                let remainder = pending.split_off(remaining);
                                bytes.extend_from_slice(&pending);
                                pending = remainder;
                                break;
                            }
                            bytes.append(&mut pending);
                        } else {
                            let Some(chunk) = source.next().await else {
                                return Err(S3ArtifactStore::invalid_artifact());
                            };
                            let mut chunk = chunk?;
                            let remaining = expected_size - bytes.len();
                            if chunk.len() > remaining {
                                let remainder = chunk.split_off(remaining);
                                bytes.extend_from_slice(&chunk);
                                pending = remainder;
                                break;
                            }
                            bytes.append(&mut chunk);
                        }
                    }
                    if ArtifactScope::content_hash(&bytes) != partition.digest {
                        return Err(CoreError::Blob {
                            reason: "artifact partition failed integrity verification".into(),
                        });
                    }
                    if index + 1 == partitions.len() {
                        if !pending.is_empty() {
                            return Err(S3ArtifactStore::invalid_artifact());
                        }
                        while let Some(chunk) = source.next().await {
                            if !chunk?.is_empty() {
                                return Err(S3ArtifactStore::invalid_artifact());
                            }
                        }
                    }
                    Ok((bytes, pending))
                }
                .await;
                match result {
                    Ok((bytes, carry)) => {
                        Some((Ok(bytes), (source, partitions, index + 1, carry, false)))
                    }
                    Err(error) => Some((Err(error), (source, partitions, index, Vec::new(), true))),
                }
            },
        ))
    }

    async fn push_pending_parts(
        &self,
        context: &NodeContext,
        session: &mut ArtifactWriteSession,
        final_part: bool,
    ) -> Result<(), CoreError> {
        if session.pending_bytes.is_empty() {
            return Ok(());
        }
        if !final_part && session.pending_bytes.len() < MIN_S3_PART_SIZE {
            return Ok(());
        }
        let part_number = u16::try_from(session.uploaded_parts.len() + 1)
            .map_err(|_| Self::invalid_artifact())?;
        if usize::from(part_number) > ARTIFACT_MAX_PARTS {
            return Err(Self::invalid_artifact());
        }
        let bytes = MemTake(&mut session.pending_bytes);
        let uploaded = self
            .client
            .upload_part(
                context,
                &session.object_key,
                &session.upload_id,
                part_number,
                Bytes::from(bytes),
                final_part,
            )
            .await?;
        session.uploaded_parts.push(uploaded);
        Ok(())
    }

    fn invalid_artifact() -> CoreError {
        CoreError::Blob {
            reason: "artifact metadata or content is invalid".into(),
        }
    }

    fn artifact_unavailable() -> CoreError {
        CoreError::Blob {
            reason: "artifact is unavailable".into(),
        }
    }
}

impl S3ArtifactCleanupRelay {
    pub fn new(
        store: S3ArtifactStore,
        session_max_age: Duration,
        batch_size: usize,
    ) -> Result<Self, CoreError> {
        if session_max_age.is_zero() || batch_size == 0 || batch_size > ARTIFACT_CLEANUP_BATCH {
            return Err(S3ArtifactStore::invalid_artifact());
        }
        Ok(Self {
            store,
            session_max_age,
            batch_size,
        })
    }

    pub async fn run_once(&self, context: &NodeContext) -> Result<usize, CoreError> {
        let stale = self
            .store
            .registry
            .stale_uploads(context, self.session_max_age, self.batch_size)
            .await?;
        let mut removed = 0;
        for upload in stale {
            if self
                .store
                .sessions
                .read()
                .await
                .contains_key(&upload.handle_id)
            {
                continue;
            }
            self.store
                .client
                .abort_multipart_upload(context, &upload.object_key, &upload.upload_id)
                .await?;
            if !self
                .store
                .registry
                .object_is_referenced(&upload.object_key)
                .await?
            {
                self.store
                    .client
                    .delete_object(context, &upload.object_key)
                    .await?;
            }
            self.store.registry.remove_upload(&upload.handle_id).await?;
            self.store.remove_session(&upload.handle_id).await;
            removed += 1;
        }
        Ok(removed)
    }
}

#[async_trait]
impl ArtifactStorePort for S3ArtifactStore {
    async fn begin_write(
        &self,
        context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        metadata.validate()?;
        if metadata.content_type.trim().is_empty() {
            return Err(Self::invalid_artifact());
        }
        {
            let sessions = self.sessions.read().await;
            if sessions.len() >= MAX_ARTIFACT_WRITE_SESSIONS {
                return Err(Self::invalid_artifact());
            }
        }
        let handle = ArtifactWriteHandle {
            handle_id: Uuid::new_v4().to_string(),
            scope: metadata.scope.clone(),
        };
        let object_key = self.staging_key(&metadata.scope, &handle.handle_id)?;
        let upload_id = self
            .client
            .create_multipart_upload(context, &object_key, &metadata.content_type)
            .await?;
        if let Err(error) = self
            .registry
            .register_upload(context, &handle, &object_key, &upload_id)
            .await
        {
            let _ = self
                .client
                .abort_multipart_upload(&NodeContext::new(), &object_key, &upload_id)
                .await;
            return Err(error);
        }
        let session = ArtifactWriteSession {
            metadata,
            object_key: object_key.clone(),
            upload_id: upload_id.clone(),
            logical_parts: Vec::new(),
            uploaded_parts: Vec::new(),
            pending_bytes: Vec::new(),
            total_bytes: 0,
        };
        let mut sessions = self.sessions.write().await;
        if sessions.len() >= MAX_ARTIFACT_WRITE_SESSIONS {
            drop(sessions);
            self.client
                .abort_multipart_upload(&NodeContext::new(), &object_key, &upload_id)
                .await?;
            self.registry.remove_upload(&handle.handle_id).await?;
            return Err(Self::invalid_artifact());
        }
        sessions.insert(handle.handle_id.clone(), Arc::new(Mutex::new(session)));
        Ok(handle)
    }

    async fn write_part(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        if bytes.is_empty() || bytes.len() > self.client.options().part_size {
            let _ = self.abort_session(handle).await;
            return Err(Self::invalid_artifact());
        }
        let session = self.session(handle).await?;
        let result = {
            let mut session = session.lock().await;
            let size = u64::try_from(bytes.len()).map_err(|_| Self::invalid_artifact())?;
            let total_bytes = session
                .total_bytes
                .checked_add(size)
                .ok_or_else(Self::invalid_artifact)?;
            if session.logical_parts.len() >= session.metadata.max_parts as usize
                || session.logical_parts.len() >= ARTIFACT_MAX_PARTS
                || total_bytes > session.metadata.max_bytes
                || total_bytes > ARTIFACT_MAX_BYTES
            {
                Err(Self::invalid_artifact())
            } else {
                let part = ArtifactPart {
                    digest: ArtifactScope::content_hash(&bytes),
                    byte_size: size,
                    ordinal: u32::try_from(session.logical_parts.len())
                        .map_err(|_| Self::invalid_artifact())?,
                };
                session.pending_bytes.extend_from_slice(&bytes);
                let part_size = self.client.options().part_size;
                let mut upload_result = Ok(());
                while session.pending_bytes.len() >= part_size {
                    let physical = session.pending_bytes.drain(..part_size).collect::<Vec<_>>();
                    let part_number = match u16::try_from(session.uploaded_parts.len() + 1) {
                        Ok(number) if usize::from(number) <= ARTIFACT_MAX_PARTS => number,
                        _ => {
                            upload_result = Err(Self::invalid_artifact());
                            break;
                        }
                    };
                    match self
                        .client
                        .upload_part(
                            context,
                            &session.object_key,
                            &session.upload_id,
                            part_number,
                            Bytes::from(physical),
                            false,
                        )
                        .await
                    {
                        Ok(uploaded) => session.uploaded_parts.push(uploaded),
                        Err(error) => {
                            upload_result = Err(error);
                            break;
                        }
                    }
                }
                match upload_result {
                    Ok(()) => {
                        session.total_bytes = total_bytes;
                        session.logical_parts.push(part.clone());
                        Ok(part)
                    }
                    Err(error) => Err(error),
                }
            }
        };
        match result {
            Ok(part) => {
                if let Err(error) = self.registry.touch_upload(context, &handle.handle_id).await {
                    let _ = self.abort_session(handle).await;
                    return Err(error);
                }
                Ok(part)
            }
            Err(error) => {
                let _ = self.abort_session(handle).await;
                Err(error)
            }
        }
    }

    async fn finish_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        let result = async {
            let session_ref = self.session(handle).await?;
            let (reference, object_key, idempotency_key) = {
                let mut session = session_ref.lock().await;
                Self::validate_manifest(&session, &manifest)?;
                self.push_pending_parts(context, &mut session, true).await?;
                self.client
                    .complete_multipart_upload(
                        context,
                        &session.object_key,
                        &session.upload_id,
                        &session.uploaded_parts,
                    )
                    .await?;
                let manifest_digest = manifest.digest()?;
                let artifact_id = ArtifactScope::stable_artifact_id(
                    &session.metadata.scope,
                    &manifest_digest,
                    &session.metadata.idempotency_key,
                )?;
                let reference = ArtifactRef {
                    schema_version: ARTIFACT_SCHEMA_VERSION,
                    artifact_id,
                    scope: session.metadata.scope.clone(),
                    digest: manifest_digest.clone(),
                    byte_size: session.total_bytes,
                    content_type: session.metadata.content_type.clone(),
                    format: session.metadata.format.clone(),
                    schema_fingerprint: session.metadata.schema_fingerprint.clone(),
                    partitions: ArtifactPartitions {
                        count: u32::try_from(manifest.partitions.len())
                            .map_err(|_| Self::invalid_artifact())?,
                        manifest_digest,
                    },
                    producer: session.metadata.producer.clone(),
                    retention: session.metadata.retention.clone(),
                };
                reference.validate()?;
                (
                    reference,
                    session.object_key.clone(),
                    session.metadata.idempotency_key.clone(),
                )
            };
            let stored = self
                .registry
                .record(
                    context,
                    &reference,
                    &manifest,
                    &object_key,
                    &idempotency_key,
                )
                .await;
            let reference = match stored {
                Ok((stored, stored_key)) => {
                    if stored_key != object_key {
                        self.client
                            .delete_object(&NodeContext::new(), &object_key)
                            .await?;
                    }
                    stored
                }
                Err(error) => {
                    let cleanup_context = NodeContext::new();
                    let _ = self
                        .client
                        .delete_object(&cleanup_context, &object_key)
                        .await;
                    let _ = self.abort_session(handle).await;
                    return Err(error);
                }
            };
            self.registry.remove_upload(&handle.handle_id).await?;
            self.remove_session(&handle.handle_id).await;
            Ok(reference)
        }
        .await;
        if result.is_err() {
            let _ = self.abort_session(handle).await;
        }
        result
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        self.abort_session(handle).await
    }

    async fn open_read(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        reference.validate()?;
        let Some((stored, object_key)) = self.registry.find(&reference.artifact_id).await? else {
            return Err(Self::artifact_unavailable());
        };
        if stored != *reference {
            return Err(Self::invalid_artifact());
        }
        let manifest = self
            .registry
            .manifest(&reference.artifact_id)
            .await?
            .ok_or_else(Self::artifact_unavailable)?;
        if manifest.digest()? != reference.digest {
            return Err(Self::invalid_artifact());
        }
        let source = self
            .client
            .get_object_stream(context, &object_key, reference.byte_size)
            .await?;
        Ok(Self::verified_stream(
            source,
            manifest,
            self.client.options().part_size,
        ))
    }

    fn supports_bounded_stream_ranges(&self) -> bool {
        true
    }

    async fn open_read_range(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        offset: u64,
        byte_count: u64,
        max_chunk_bytes: usize,
    ) -> Result<ArtifactStream, CoreError> {
        reference.validate()?;
        let end = offset
            .checked_add(byte_count)
            .filter(|end| byte_count > 0 && max_chunk_bytes > 0 && *end <= reference.byte_size)
            .ok_or_else(Self::invalid_artifact)?;
        let Some((stored, object_key)) = self.registry.find(&reference.artifact_id).await? else {
            return Err(Self::artifact_unavailable());
        };
        if stored != *reference {
            return Err(Self::invalid_artifact());
        }
        let manifest = self
            .registry
            .manifest(&reference.artifact_id)
            .await?
            .ok_or_else(Self::artifact_unavailable)?;
        if manifest.digest()? != reference.digest {
            return Err(Self::invalid_artifact());
        }
        // Each partition that the range touches is read whole, so that its digest is verified.
        let mut start = 0_u64;
        let mut selected = Vec::new();
        for partition in manifest.partitions {
            let next = start.saturating_add(partition.byte_size);
            if next > offset && start < end {
                selected.push((start, partition));
            }
            start = next;
        }
        let client = self.client.clone();
        let context = context.clone();
        let verified = stream::iter(selected).then(move |(start, partition)| {
            let client = client.clone();
            let context = context.clone();
            let object_key = object_key.clone();
            async move {
                let bytes = client
                    .get_object_range(&context, &object_key, start, partition.byte_size)
                    .await?;
                if ArtifactScope::content_hash(&bytes) != partition.digest {
                    return Err(CoreError::Blob {
                        reason: "artifact partition failed integrity verification".into(),
                    });
                }
                let skip = usize::try_from(offset.saturating_sub(start))
                    .map_err(|_| Self::invalid_artifact())?;
                let take = usize::try_from(end.saturating_sub(start))
                    .map_err(|_| Self::invalid_artifact())?
                    .min(bytes.len());
                Ok(bytes[skip..take].to_vec())
            }
        });
        let chunks = verified.flat_map(move |result: Result<Vec<u8>, CoreError>| {
            stream::iter(match result {
                Ok(bytes) => bytes
                    .chunks(max_chunk_bytes)
                    .map(|chunk| Ok(chunk.to_vec()))
                    .collect::<Vec<_>>(),
                Err(error) => vec![Err(error)],
            })
        });
        Ok(Box::pin(chunks))
    }

    async fn describe(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        reference.validate()?;
        let Some((stored, object_key)) = self.registry.find(&reference.artifact_id).await? else {
            return Err(Self::artifact_unavailable());
        };
        if stored != *reference || !self.client.head_object(context, &object_key).await? {
            return Err(Self::artifact_unavailable());
        }
        Ok(stored)
    }

    async fn resolve(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactResolution, CoreError> {
        reference.validate()?;
        let Some((stored, object_key)) = self.registry.find(&reference.artifact_id).await? else {
            return Ok(ArtifactResolution {
                reference: reference.clone(),
                availability: ArtifactAvailability::Missing,
            });
        };
        if stored != *reference {
            return Err(Self::invalid_artifact());
        }
        let availability = if self.client.head_object(context, &object_key).await? {
            ArtifactAvailability::Available
        } else {
            ArtifactAvailability::Missing
        };
        Ok(ArtifactResolution {
            reference: stored,
            availability,
        })
    }

    async fn pin(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        reference.validate()?;
        if self
            .registry
            .find(&reference.artifact_id)
            .await?
            .is_none_or(|(stored, _)| stored != *reference)
        {
            return Err(Self::invalid_artifact());
        }
        self.registry.pin(reference, &owner).await
    }

    async fn release(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
        owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        reference.validate()?;
        if self
            .registry
            .find(&reference.artifact_id)
            .await?
            .is_none_or(|(stored, _)| stored != *reference)
        {
            return Err(Self::invalid_artifact());
        }
        self.registry.release(reference, &owner).await
    }

    async fn collect_garbage(&self, context: &NodeContext, now: &str) -> Result<usize, CoreError> {
        let now = DateTime::parse_from_rfc3339(now)
            .map_err(|_| Self::invalid_artifact())?
            .with_timezone(&Utc);
        let mut deleted = 0;
        for candidate in self.registry.claim_expired(now, ARTIFACT_GC_BATCH).await? {
            match self
                .client
                .delete_object(context, &candidate.object_key)
                .await
            {
                Ok(()) => {
                    self.registry.delete_claimed(&candidate.artifact_id).await?;
                    deleted += 1;
                }
                Err(error) => {
                    self.registry.release_claim(&candidate.artifact_id).await?;
                    return Err(error);
                }
            }
        }
        Ok(deleted)
    }
}

impl S3ArtifactRegistry {
    async fn upload(
        &self,
        handle: &ArtifactWriteHandle,
    ) -> Result<Option<(String, String)>, CoreError> {
        sqlx::query(
            "SELECT object_key, upload_id FROM flektor_s3_artifact_uploads
             WHERE handle_id = $1 AND scope_tenant = $2 AND scope_namespace = $3",
        )
        .bind(&handle.handle_id)
        .bind(&handle.scope.tenant)
        .bind(&handle.scope.namespace)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?
        .map(|row| {
            Ok((
                row.try_get("object_key")
                    .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                row.try_get("upload_id")
                    .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
            ))
        })
        .transpose()
    }

    async fn register_upload(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        object_key: &str,
        upload_id: &str,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "INSERT INTO flektor_s3_artifact_uploads
             (handle_id, scope_tenant, scope_namespace, object_key, upload_id, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $6)",
        )
        .bind(&handle.handle_id)
        .bind(&handle.scope.tenant)
        .bind(&handle.scope.namespace)
        .bind(object_key)
        .bind(upload_id)
        .bind(context.authority_now())
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok(())
    }

    async fn touch_upload(&self, context: &NodeContext, handle_id: &str) -> Result<(), CoreError> {
        let updated = sqlx::query(
            "UPDATE flektor_s3_artifact_uploads SET updated_at = $2 WHERE handle_id = $1",
        )
        .bind(handle_id)
        .bind(context.authority_now())
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        if updated.rows_affected() != 1 {
            return Err(S3ArtifactStore::artifact_unavailable());
        }
        Ok(())
    }

    async fn remove_upload(&self, handle_id: &str) -> Result<(), CoreError> {
        sqlx::query("DELETE FROM flektor_s3_artifact_uploads WHERE handle_id = $1")
            .bind(handle_id)
            .execute(self.storage.pool())
            .await
            .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok(())
    }

    async fn object_is_referenced(&self, object_key: &str) -> Result<bool, CoreError> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM flektor_s3_artifacts
             WHERE object_key = $1 AND state = 'available')",
        )
        .bind(object_key)
        .fetch_one(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())
    }

    async fn stale_uploads(
        &self,
        context: &NodeContext,
        session_max_age: Duration,
        limit: usize,
    ) -> Result<Vec<StaleArtifactUpload>, CoreError> {
        let age = ChronoDuration::from_std(session_max_age)
            .map_err(|_| S3ArtifactStore::invalid_artifact())?;
        let cutoff = context.authority_now() - age;
        let rows = sqlx::query(
            "SELECT handle_id, object_key, upload_id FROM flektor_s3_artifact_uploads
             WHERE updated_at <= $1 ORDER BY updated_at, handle_id LIMIT $2",
        )
        .bind(cutoff)
        .bind(i64::try_from(limit.min(ARTIFACT_CLEANUP_BATCH)).unwrap_or(i64::MAX))
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        rows.into_iter()
            .map(|row| {
                Ok(StaleArtifactUpload {
                    handle_id: row
                        .try_get("handle_id")
                        .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                    object_key: row
                        .try_get("object_key")
                        .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                    upload_id: row
                        .try_get("upload_id")
                        .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                })
            })
            .collect()
    }

    async fn record(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
        manifest: &ArtifactManifest,
        object_key: &str,
        idempotency_key: &str,
    ) -> Result<(ArtifactRef, String), CoreError> {
        let key_hash = ArtifactScope::content_hash(idempotency_key.as_bytes());
        let expires_at = reference
            .retention
            .expires_at
            .as_deref()
            .map(DateTime::parse_from_rfc3339)
            .transpose()
            .map_err(|_| S3ArtifactStore::invalid_artifact())?
            .map(|value| value.with_timezone(&Utc));
        let value = serde_json::to_value(reference).map_err(|_| CoreError::Store {
            reason: "artifact metadata serialization failed".into(),
        })?;
        let manifest_value = serde_json::to_value(manifest).map_err(|_| CoreError::Store {
            reason: "artifact manifest serialization failed".into(),
        })?;
        let inserted = sqlx::query(
            "INSERT INTO flektor_s3_artifacts
             (artifact_id, scope_tenant, scope_namespace, idempotency_key_hash,
              manifest_digest, object_key, reference_json, manifest_json, created_at, expires_at, state)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'available')
             ON CONFLICT (scope_tenant, scope_namespace, idempotency_key_hash) DO NOTHING",
        )
        .bind(&reference.artifact_id)
        .bind(&reference.scope.tenant)
        .bind(&reference.scope.namespace)
        .bind(key_hash)
        .bind(&reference.digest)
        .bind(object_key)
        .bind(Json(value))
        .bind(Json(manifest_value))
        .bind(context.authority_now())
        .bind(expires_at)
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        if inserted.rows_affected() == 1 {
            return Ok((reference.clone(), object_key.to_owned()));
        }
        let row = sqlx::query(
            "SELECT reference_json, manifest_json, object_key FROM flektor_s3_artifacts
             WHERE scope_tenant = $1 AND scope_namespace = $2 AND idempotency_key_hash = $3
               AND state = 'available'",
        )
        .bind(&reference.scope.tenant)
        .bind(&reference.scope.namespace)
        .bind(ArtifactScope::content_hash(idempotency_key.as_bytes()))
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?
        .ok_or_else(S3ArtifactStore::artifact_unavailable)?;
        let stored: ArtifactRef = serde_json::from_value(
            row.try_get::<Json<Value>, _>("reference_json")
                .map_err(|_| S3ArtifactStore::artifact_unavailable())?
                .0,
        )
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        if stored.digest != reference.digest
            || stored.byte_size != reference.byte_size
            || stored.content_type != reference.content_type
            || stored.format != reference.format
            || stored.schema_fingerprint != reference.schema_fingerprint
        {
            return Err(CoreError::Blob {
                reason: "artifact idempotency key is already bound to different content".into(),
            });
        }
        let stored_manifest: ArtifactManifest = serde_json::from_value(
            row.try_get::<Json<Value>, _>("manifest_json")
                .map_err(|_| S3ArtifactStore::artifact_unavailable())?
                .0,
        )
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        if stored_manifest != *manifest {
            return Err(CoreError::Blob {
                reason: "artifact idempotency key is already bound to a different manifest".into(),
            });
        }
        let object_key = row
            .try_get("object_key")
            .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok((stored, object_key))
    }

    async fn find(&self, artifact_id: &str) -> Result<Option<(ArtifactRef, String)>, CoreError> {
        let row = sqlx::query(
            "SELECT reference_json, object_key FROM flektor_s3_artifacts
             WHERE artifact_id = $1 AND state = 'available'",
        )
        .bind(artifact_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        row.map(|row| {
            let reference = serde_json::from_value(
                row.try_get::<Json<Value>, _>("reference_json")
                    .map_err(|_| S3ArtifactStore::artifact_unavailable())?
                    .0,
            )
            .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
            let object_key = row
                .try_get("object_key")
                .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
            Ok((reference, object_key))
        })
        .transpose()
    }

    async fn manifest(&self, artifact_id: &str) -> Result<Option<ArtifactManifest>, CoreError> {
        let row = sqlx::query(
            "SELECT manifest_json FROM flektor_s3_artifacts
             WHERE artifact_id = $1 AND state = 'available'",
        )
        .bind(artifact_id)
        .fetch_optional(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        row.map(|row| {
            serde_json::from_value(
                row.try_get::<Json<Value>, _>("manifest_json")
                    .map_err(|_| S3ArtifactStore::artifact_unavailable())?
                    .0,
            )
            .map_err(|_| S3ArtifactStore::artifact_unavailable())
        })
        .transpose()
    }

    async fn pin(&self, reference: &ArtifactRef, owner: &ArtifactOwner) -> Result<(), CoreError> {
        let result = sqlx::query(
            "INSERT INTO flektor_s3_artifact_pins (artifact_id, owner_kind, owner_id, created_at)
             SELECT artifact_id, $2, $3, now() FROM flektor_s3_artifacts
             WHERE artifact_id = $1 AND state = 'available'
             ON CONFLICT (artifact_id, owner_kind, owner_id) DO NOTHING",
        )
        .bind(&reference.artifact_id)
        .bind(&owner.kind)
        .bind(&owner.id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        if result.rows_affected() == 0 && self.find(&reference.artifact_id).await?.is_none() {
            return Err(S3ArtifactStore::artifact_unavailable());
        }
        Ok(())
    }

    async fn release(
        &self,
        reference: &ArtifactRef,
        owner: &ArtifactOwner,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "DELETE FROM flektor_s3_artifact_pins
             WHERE artifact_id = $1 AND owner_kind = $2 AND owner_id = $3",
        )
        .bind(&reference.artifact_id)
        .bind(&owner.kind)
        .bind(&owner.id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok(())
    }

    async fn claim_expired(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ExpiredArtifact>, CoreError> {
        let rows = sqlx::query(
            "WITH candidates AS (
                 SELECT artifact_id FROM flektor_s3_artifacts
                 WHERE state = 'available' AND expires_at <= $1
                   AND NOT EXISTS (
                       SELECT 1 FROM flektor_s3_artifact_pins
                       WHERE flektor_s3_artifact_pins.artifact_id = flektor_s3_artifacts.artifact_id
                   )
                 ORDER BY expires_at, artifact_id
                 LIMIT $2 FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_s3_artifacts AS artifacts SET state = 'deleting'
             FROM candidates WHERE artifacts.artifact_id = candidates.artifact_id
             RETURNING artifacts.artifact_id, artifacts.object_key",
        )
        .bind(now)
        .bind(i64::try_from(limit.min(ARTIFACT_GC_BATCH)).unwrap_or(i64::MAX))
        .fetch_all(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        rows.into_iter()
            .map(|row| {
                Ok(ExpiredArtifact {
                    artifact_id: row
                        .try_get("artifact_id")
                        .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                    object_key: row
                        .try_get("object_key")
                        .map_err(|_| S3ArtifactStore::artifact_unavailable())?,
                })
            })
            .collect()
    }

    async fn delete_claimed(&self, artifact_id: &str) -> Result<(), CoreError> {
        sqlx::query(
            "DELETE FROM flektor_s3_artifacts WHERE artifact_id = $1 AND state = 'deleting'",
        )
        .bind(artifact_id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok(())
    }

    async fn release_claim(&self, artifact_id: &str) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_s3_artifacts SET state = 'available'
             WHERE artifact_id = $1 AND state = 'deleting'",
        )
        .bind(artifact_id)
        .execute(self.storage.pool())
        .await
        .map_err(|_| S3ArtifactStore::artifact_unavailable())?;
        Ok(())
    }
}
