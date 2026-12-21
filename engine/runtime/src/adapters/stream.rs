//! ArtifactStore-backed reference providers for finite stream workflows.

use crate::contracts::ports::{
    ARTIFACT_MAX_BYTES, ARTIFACT_SCHEMA_VERSION, ARTIFACT_STREAM_PROVIDER_ID, ArtifactManifest,
    ArtifactPartition, ArtifactProducer, ArtifactRef, ArtifactScope, ArtifactStorePort,
    ArtifactWriteMetadata, EffectiveStreamLimits, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
    STREAM_CONTRACT_VERSION, STREAM_MAX_CURSOR_BYTES, STREAM_MAX_DELIVERY_ID_BYTES,
    STREAM_MAX_PAYLOAD_REFERENCE_BYTES, STREAM_MAX_WINDOW_BYTES, StreamAckRequest,
    StreamDestinationCapabilities, StreamDestinationPort, StreamFinalReceipt, StreamFinishRequest,
    StreamMode, StreamPartitionControlRequest, StreamPauseRequest, StreamProviderError,
    StreamProviderErrorClass, StreamReadRequest, StreamReadResult, StreamReceipt,
    StreamSourceCapabilities, StreamSourceCapabilitiesRequest, StreamSourcePort, StreamWindow,
    StreamWriteRequest,
};
use crate::domain::{context::NodeContext, error::CoreError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const ARTIFACT_REF_CONFIG_KEY: &str = "artifactRef";
const STREAM_MANIFEST_SCHEMA: &str = "flektor.stream.manifest.v1";

/// Reads an immutable ArtifactStore reference as replayable byte-range windows.
///
/// This provider is finite-only. Each range is identified by an artifact reference, byte offset,
/// size, and digest; the runtime journals only that bounded metadata. A Host must use a store
/// implementing bounded range reads, otherwise preflight rejects the source.
pub struct ArtifactStreamSource {
    store: Arc<dyn ArtifactStorePort>,
}

impl ArtifactStreamSource {
    /// Creates an artifact stream source backed by the supplied artifact store.
    pub fn new(store: Arc<dyn ArtifactStorePort>) -> Self {
        Self { store }
    }
}

/// Commits immutable ArtifactStore byte-range references and writes a compact run manifest.
pub struct ArtifactStreamDestination {
    store: Arc<dyn ArtifactStorePort>,
}

impl ArtifactStreamDestination {
    /// Creates an artifact stream destination backed by the supplied artifact store.
    pub fn new(store: Arc<dyn ArtifactStorePort>) -> Self {
        Self { store }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ArtifactWindowReference {
    schema_version: u16,
    artifact: ArtifactRef,
    offset: u64,
    byte_count: u64,
    digest: String,
}

#[async_trait]
impl StreamSourcePort for ArtifactStreamSource {
    async fn preflight(
        &self,
        context: &NodeContext,
        request: StreamSourceCapabilitiesRequest,
    ) -> Result<StreamSourceCapabilities, StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_REQUEST"))?;
        if request.endpoint.provider != ARTIFACT_STREAM_PROVIDER_ID {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_PROVIDER"));
        }
        if request.mode != StreamMode::Finite {
            return Err(permanent_error("ARTIFACT_STREAM_MODE_UNSUPPORTED"));
        }
        if !self.store.supports_bounded_stream_reads()
            || !self.store.supports_bounded_stream_ranges()
        {
            return Err(permanent_error("BOUNDED_ARTIFACT_READ_UNAVAILABLE"));
        }
        let artifact = artifact_reference(&request.endpoint.configuration)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_ENDPOINT"))?;
        artifact
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_REFERENCE"))?;
        let described = self
            .store
            .describe(context, &artifact)
            .await
            .map_err(|_| transient_error("ARTIFACT_STORE_UNAVAILABLE"))?;
        if described != artifact
            || artifact.byte_size == 0
            || artifact.byte_size > ARTIFACT_MAX_BYTES
        {
            return Err(permanent_error("INVALID_ARTIFACT_REFERENCE"));
        }
        self.store
            .content_digest(context, &artifact)
            .await
            .map_err(|_| permanent_error("ARTIFACT_CONTENT_INVALID"))?;
        Ok(StreamSourceCapabilities {
            schema_version: STREAM_CONTRACT_VERSION,
            durable: true,
            replayable: true,
            supports_finite: true,
            supports_continuous: false,
            supports_pause: false,
            supports_ack: true,
            max_window_bytes: request.limits.max_window_bytes,
            max_records_per_window: request.limits.max_records_per_window,
        })
    }

    async fn read_window(
        &self,
        context: &NodeContext,
        request: StreamReadRequest,
    ) -> Result<StreamReadResult, StreamProviderError> {
        if request.endpoint.provider != ARTIFACT_STREAM_PROVIDER_ID {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_PROVIDER"));
        }
        let artifact = artifact_reference(&request.endpoint.configuration)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_ENDPOINT"))?;
        artifact
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_REFERENCE"))?;
        let offset = request
            .cursor
            .as_deref()
            .unwrap_or("0")
            .parse::<u64>()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_CURSOR"))?;
        if request.schema_version != STREAM_CONTRACT_VERSION
            || request.request_id.is_empty()
            || request.request_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || request.max_bytes == 0
            || request.max_bytes > STREAM_MAX_WINDOW_BYTES
            || offset > artifact.byte_size
        {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_REQUEST"));
        }
        if offset == artifact.byte_size {
            return Ok(StreamReadResult::EndOfStream);
        }
        let byte_count = request.max_bytes.min(artifact.byte_size - offset);
        let mut stream = self
            .store
            .open_read_range(
                context,
                &artifact,
                offset,
                byte_count,
                usize::try_from(request.max_bytes).unwrap_or(usize::MAX),
            )
            .await
            .map_err(|_| transient_error("ARTIFACT_RANGE_READ_FAILED"))?;
        let mut hasher = Sha256::new();
        let mut observed = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| transient_error("ARTIFACT_RANGE_READ_FAILED"))?;
            if chunk.is_empty() || chunk.len() as u64 > request.max_bytes.saturating_sub(observed) {
                return Err(permanent_error("INVALID_ARTIFACT_RANGE"));
            }
            observed = observed
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| permanent_error("INVALID_ARTIFACT_RANGE"))?;
            hasher.update(&chunk);
        }
        if observed != byte_count {
            return Err(transient_error("ARTIFACT_RANGE_TRUNCATED"));
        }
        let end = offset
            .checked_add(byte_count)
            .ok_or_else(|| permanent_error("INVALID_ARTIFACT_RANGE"))?;
        let digest = format!("sha256:{}", encode_hex(&hasher.finalize()));
        let window_reference = ArtifactWindowReference {
            schema_version: STREAM_CONTRACT_VERSION,
            artifact: artifact.clone(),
            offset,
            byte_count,
            digest,
        };
        let payload_reference = serde_json::to_string(&window_reference)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_RANGE"))?;
        if payload_reference.len() > STREAM_MAX_PAYLOAD_REFERENCE_BYTES {
            return Err(permanent_error("ARTIFACT_WINDOW_REFERENCE_TOO_LARGE"));
        }
        let sequence = offset / request.max_bytes;
        let window = StreamWindow {
            schema_version: STREAM_CONTRACT_VERSION,
            delivery_id: stable_delivery_id(&artifact.artifact_id, offset, end),
            partition_id: artifact.artifact_id.clone(),
            sequence,
            cursor_before: offset.to_string(),
            cursor_after: end.to_string(),
            payload_reference,
            byte_count,
            record_count: None,
        };
        window
            .validate(&EffectiveStreamLimits {
                max_window_bytes: request.max_bytes,
                max_records_per_window: request.max_records,
                max_partitions: 1,
                max_in_flight_bytes: request.max_bytes,
                max_in_flight_windows: 1,
                max_concurrency: 1,
                max_source_rate_per_second: 1,
                max_destination_rate_per_second: 1,
                max_retries: 0,
                deadline_ms: None,
            })
            .map_err(|_| permanent_error("INVALID_ARTIFACT_WINDOW"))?;
        if end.to_string().len() > STREAM_MAX_CURSOR_BYTES
            || window.delivery_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
        {
            return Err(permanent_error("INVALID_ARTIFACT_WINDOW"));
        }
        Ok(StreamReadResult::Window {
            window,
            source_cursor_after: end.to_string(),
        })
    }

    async fn acknowledge(
        &self,
        _context: &NodeContext,
        request: StreamAckRequest,
    ) -> Result<(), StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_ACK"))?;
        Ok(())
    }

    async fn set_paused(
        &self,
        _context: &NodeContext,
        request: StreamPauseRequest,
    ) -> Result<(), StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_PAUSE"))?;
        Ok(())
    }

    async fn control_partition(
        &self,
        _context: &NodeContext,
        request: StreamPartitionControlRequest,
    ) -> Result<(), StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_PARTITION_CONTROL"))?;
        Ok(())
    }
}

#[async_trait]
impl StreamDestinationPort for ArtifactStreamDestination {
    async fn preflight(
        &self,
        context: &NodeContext,
        request: StreamSourceCapabilitiesRequest,
    ) -> Result<StreamDestinationCapabilities, StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_REQUEST"))?;
        if request.endpoint.provider != ARTIFACT_STREAM_PROVIDER_ID {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_PROVIDER"));
        }
        if !self.store.supports_bounded_stream_reads()
            || !self.store.supports_bounded_stream_ranges()
        {
            return Err(permanent_error("BOUNDED_ARTIFACT_READ_UNAVAILABLE"));
        }
        let artifact = artifact_reference(&request.endpoint.configuration)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_ENDPOINT"))?;
        artifact
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_REFERENCE"))?;
        let described = self
            .store
            .describe(context, &artifact)
            .await
            .map_err(|_| transient_error("ARTIFACT_STORE_UNAVAILABLE"))?;
        if described != artifact {
            return Err(permanent_error("INVALID_ARTIFACT_REFERENCE"));
        }
        Ok(StreamDestinationCapabilities {
            schema_version: STREAM_CONTRACT_VERSION,
            durable: true,
            idempotent_commit: true,
            supports_finite: true,
            supports_continuous: true,
            max_window_bytes: request.limits.max_window_bytes,
            max_records_per_window: request.limits.max_records_per_window,
        })
    }

    async fn commit_window(
        &self,
        context: &NodeContext,
        request: StreamWriteRequest,
    ) -> Result<StreamReceipt, StreamProviderError> {
        request
            .endpoint
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_WRITE_REQUEST"))?;
        if request.endpoint.provider != ARTIFACT_STREAM_PROVIDER_ID {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_PROVIDER"));
        }
        if request.schema_version != STREAM_CONTRACT_VERSION
            || request.delivery_id.trim().is_empty()
            || request.delivery_id.len() > STREAM_MAX_DELIVERY_ID_BYTES
            || request.idempotency_key.trim().is_empty()
            || request.idempotency_key.len() > STREAM_MAX_DELIVERY_ID_BYTES
        {
            return Err(permanent_error("INVALID_ARTIFACT_WRITE_REQUEST"));
        }
        let window: ArtifactWindowReference = serde_json::from_str(&request.output_reference)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_WINDOW_REFERENCE"))?;
        if window.schema_version != STREAM_CONTRACT_VERSION
            || window.byte_count != request.byte_count
            || window.byte_count == 0
            || window.byte_count > STREAM_MAX_WINDOW_BYTES
        {
            return Err(permanent_error("INVALID_ARTIFACT_WINDOW_REFERENCE"));
        }
        window
            .artifact
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_REFERENCE"))?;
        let mut stream = self
            .store
            .open_read_range(
                context,
                &window.artifact,
                window.offset,
                window.byte_count,
                usize::try_from(window.byte_count).unwrap_or(usize::MAX),
            )
            .await
            .map_err(|_| transient_error("ARTIFACT_RANGE_READ_FAILED"))?;
        let mut hasher = Sha256::new();
        let mut observed = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| transient_error("ARTIFACT_RANGE_READ_FAILED"))?;
            if chunk.is_empty() || chunk.len() as u64 > window.byte_count.saturating_sub(observed) {
                return Err(permanent_error("INVALID_ARTIFACT_RANGE"));
            }
            observed = observed
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| permanent_error("INVALID_ARTIFACT_RANGE"))?;
            hasher.update(&chunk);
        }
        if observed != window.byte_count
            || format!("sha256:{}", encode_hex(&hasher.finalize())) != window.digest
        {
            return Err(permanent_error("ARTIFACT_WINDOW_DIGEST_MISMATCH"));
        }
        Ok(StreamReceipt {
            schema_version: STREAM_CONTRACT_VERSION,
            delivery_id: request.delivery_id.clone(),
            idempotency_key: request.idempotency_key.clone(),
            receipt_id: stable_receipt_id(&request.idempotency_key),
            output_reference: Some(request.output_reference),
            committed_at: context
                .execution
                .started_at
                .unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
        })
    }

    async fn finish(
        &self,
        context: &NodeContext,
        request: StreamFinishRequest,
    ) -> Result<StreamFinalReceipt, StreamProviderError> {
        request
            .validate()
            .map_err(|_| permanent_error("INVALID_ARTIFACT_FINISH_REQUEST"))?;
        if request.endpoint.provider != ARTIFACT_STREAM_PROVIDER_ID {
            return Err(permanent_error("INVALID_ARTIFACT_STREAM_PROVIDER"));
        }
        let template = artifact_reference(&request.endpoint.configuration)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_STREAM_ENDPOINT"))?;
        let manifest_value = json!({
            "schemaVersion": 1,
            "kind": STREAM_MANIFEST_SCHEMA,
            "idempotencyKey": request.idempotency_key.clone(),
            "totalWindows": request.total_windows,
            "totalBytes": request.total_bytes,
            "totalRecords": request.total_records,
            "previousManifestReference": request.manifest_reference,
        });
        let bytes = serde_json::to_vec(&manifest_value)
            .map_err(|_| permanent_error("STREAM_MANIFEST_SERIALIZATION_FAILED"))?;
        let fingerprint = ArtifactScope::content_hash(STREAM_MANIFEST_SCHEMA.as_bytes());
        let attempt = u32::try_from(context.execution.attempt)
            .map_err(|_| permanent_error("INVALID_ARTIFACT_PRODUCER"))?;
        let metadata = ArtifactWriteMetadata {
            scope: template.scope.clone(),
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: fingerprint.clone(),
            producer: ArtifactProducer {
                workflow_id: context.execution.workflow_id.clone(),
                version: context.execution.version.clone(),
                execution_id: context.execution.execution.execution_id.to_string(),
                node_id: "stream-manifest".into(),
                attempt,
            },
            retention: template.retention.clone(),
            idempotency_key: request.idempotency_key.clone(),
            max_bytes: bytes.len() as u64,
            max_parts: 1,
        };
        let handle = self
            .store
            .begin_write(context, metadata)
            .await
            .map_err(|_| transient_error("ARTIFACT_MANIFEST_WRITE_FAILED"))?;
        let part = match self.store.write_part(context, &handle, bytes.clone()).await {
            Ok(part) => part,
            Err(_) => {
                let _ = self.store.cancel_write(context, &handle).await;
                return Err(transient_error("ARTIFACT_MANIFEST_WRITE_FAILED"));
            }
        };
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: fingerprint,
            partitions: vec![ArtifactPartition {
                digest: part.digest,
                byte_size: part.byte_size,
                format: SNAPSHOT_JSON_FORMAT.into(),
                statistics: Default::default(),
            }],
        };
        let reference = match self.store.finish_write(context, &handle, manifest).await {
            Ok(reference) => reference,
            Err(_) => {
                let _ = self.store.cancel_write(context, &handle).await;
                return Err(transient_error("ARTIFACT_MANIFEST_WRITE_FAILED"));
            }
        };
        let manifest_reference = serde_json::to_string(&reference)
            .map_err(|_| permanent_error("STREAM_MANIFEST_SERIALIZATION_FAILED"))?;
        Ok(StreamFinalReceipt {
            schema_version: STREAM_CONTRACT_VERSION,
            receipt_id: stable_receipt_id(&request.idempotency_key),
            manifest_reference: Some(manifest_reference),
        })
    }
}

fn artifact_reference(
    configuration: &serde_json::Map<String, Value>,
) -> Result<ArtifactRef, CoreError> {
    configuration
        .get(ARTIFACT_REF_CONFIG_KEY)
        .cloned()
        .ok_or_else(|| CoreError::InvalidCommand {
            reason: "artifact reference is required".into(),
        })
        .and_then(|value| {
            serde_json::from_value(value).map_err(|_| CoreError::InvalidCommand {
                reason: "artifact reference is invalid".into(),
            })
        })
}

fn stable_delivery_id(artifact_id: &str, offset: u64, end: u64) -> String {
    let mut hasher = Sha256::new();
    hasher.update(artifact_id.as_bytes());
    hasher.update(offset.to_be_bytes());
    hasher.update(end.to_be_bytes());
    format!("artifact:{}", encode_hex(&hasher.finalize()))
}

fn stable_receipt_id(idempotency_key: &str) -> String {
    let digest = Sha256::digest(idempotency_key.as_bytes());
    format!("artifact:{}", encode_hex(&digest))
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn permanent_error(code: &str) -> StreamProviderError {
    provider_error(code, StreamProviderErrorClass::Permanent)
}

fn transient_error(code: &str) -> StreamProviderError {
    provider_error(code, StreamProviderErrorClass::Transient)
}

fn provider_error(code: &str, class: StreamProviderErrorClass) -> StreamProviderError {
    StreamProviderError {
        schema_version: STREAM_CONTRACT_VERSION,
        code: code.into(),
        class,
        retry_after_ms: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{ArtifactStreamDestination, ArtifactStreamSource};
    use crate::contracts::ports::{
        ARTIFACT_SCHEMA_VERSION, ArtifactOwner, ArtifactPart, ArtifactPartitions, ArtifactStream,
        ArtifactWriteHandle, STREAM_MAX_WINDOW_BYTES, StreamEndpoint, StreamLimits, StreamMode,
        StreamReadRequest, StreamSourceCapabilitiesRequest, StreamWriteRequest,
    };
    use crate::contracts::ports::{
        ArtifactManifest, ArtifactPartition, ArtifactProducer, ArtifactRef, ArtifactRetention,
        ArtifactScope, ArtifactStorePort, ArtifactWriteMetadata, STREAM_CONTRACT_VERSION,
        StreamDestinationPort, StreamFinishRequest, StreamReadResult, StreamSourcePort,
    };
    use crate::domain::{context::NodeContext, error::CoreError};
    use async_trait::async_trait;
    use futures::stream;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct MemoryArtifactStore {
        reference: Mutex<Option<ArtifactRef>>,
        content: Mutex<Vec<u8>>,
        write_metadata: Mutex<Option<ArtifactWriteMetadata>>,
    }

    impl MemoryArtifactStore {
        fn with_content(content: Vec<u8>) -> Self {
            let digest = ArtifactScope::content_hash(&content);
            let fingerprint = ArtifactScope::content_hash(b"schema");
            let reference = ArtifactRef {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                artifact_id: "art_source_1".into(),
                scope: ArtifactScope::new("tenant", "streams").expect("scope"),
                digest: ArtifactScope::content_hash(b"manifest"),
                byte_size: content.len() as u64,
                content_type: "application/vnd.flektor.snapshot+json".into(),
                format: "snapshot_json".into(),
                schema_fingerprint: fingerprint,
                partitions: ArtifactPartitions {
                    count: 1,
                    manifest_digest: ArtifactScope::content_hash(b"manifest"),
                },
                producer: ArtifactProducer {
                    workflow_id: "workflow".into(),
                    version: "1.0.0".into(),
                    execution_id: "execution".into(),
                    node_id: "source".into(),
                    attempt: 1,
                },
                retention: ArtifactRetention {
                    class: "test".into(),
                    expires_at: None,
                },
            };
            let _partition = ArtifactPartition {
                digest,
                byte_size: content.len() as u64,
                format: "snapshot_json".into(),
                statistics: Default::default(),
            };
            Self {
                reference: Mutex::new(Some(reference)),
                content: Mutex::new(content),
                write_metadata: Mutex::new(None),
            }
        }

        fn source_reference(&self) -> ArtifactRef {
            self.reference
                .lock()
                .expect("reference lock")
                .clone()
                .expect("source reference")
        }

        fn endpoint(&self, provider: &str) -> StreamEndpoint {
            StreamEndpoint {
                schema_version: STREAM_CONTRACT_VERSION,
                provider: provider.into(),
                configuration: serde_json::from_value(json!({
                    "artifactRef": self.source_reference()
                }))
                .expect("endpoint configuration"),
            }
        }
    }

    #[async_trait]
    impl ArtifactStorePort for MemoryArtifactStore {
        fn supports_bounded_stream_reads(&self) -> bool {
            true
        }

        fn supports_bounded_stream_ranges(&self) -> bool {
            true
        }

        async fn begin_write(
            &self,
            _context: &NodeContext,
            metadata: ArtifactWriteMetadata,
        ) -> Result<ArtifactWriteHandle, CoreError> {
            metadata.validate()?;
            *self.write_metadata.lock().expect("metadata lock") = Some(metadata.clone());
            *self.content.lock().expect("content lock") = Vec::new();
            Ok(ArtifactWriteHandle {
                handle_id: metadata.idempotency_key,
                scope: metadata.scope,
            })
        }

        async fn write_part(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
            bytes: Vec<u8>,
        ) -> Result<ArtifactPart, CoreError> {
            let mut content = self.content.lock().expect("content lock");
            let ordinal = if content.is_empty() { 0 } else { 1 };
            content.extend_from_slice(&bytes);
            Ok(ArtifactPart {
                digest: ArtifactScope::content_hash(&bytes),
                byte_size: bytes.len() as u64,
                ordinal,
            })
        }

        async fn finish_write(
            &self,
            _context: &NodeContext,
            handle: &ArtifactWriteHandle,
            manifest: ArtifactManifest,
        ) -> Result<ArtifactRef, CoreError> {
            manifest.validate()?;
            let metadata = self
                .write_metadata
                .lock()
                .expect("metadata lock")
                .clone()
                .ok_or_else(|| CoreError::Message {
                    message: "missing metadata".into(),
                })?;
            let content = self.content.lock().expect("content lock");
            let reference = ArtifactRef {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                artifact_id: format!("art_manifest_{}", handle.handle_id),
                scope: metadata.scope,
                digest: manifest.digest()?,
                byte_size: content.len() as u64,
                content_type: manifest.content_type,
                format: manifest.format,
                schema_fingerprint: manifest.schema_fingerprint,
                partitions: ArtifactPartitions {
                    count: manifest.partitions.len() as u32,
                    manifest_digest: ArtifactScope::content_hash(b"manifest"),
                },
                producer: metadata.producer,
                retention: metadata.retention,
            };
            *self.reference.lock().expect("reference lock") = Some(reference.clone());
            Ok(reference)
        }

        async fn cancel_write(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn open_read(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
        ) -> Result<ArtifactStream, CoreError> {
            let bytes = self.content.lock().expect("content lock").clone();
            Ok(Box::pin(stream::iter([Ok(bytes)])))
        }

        #[expect(
            clippy::needless_collect,
            reason = "The returned stream must own chunks after the local byte buffer is dropped"
        )]
        async fn open_read_bounded(
            &self,
            _context: &NodeContext,
            reference: &ArtifactRef,
            max_chunk_bytes: usize,
        ) -> Result<ArtifactStream, CoreError> {
            let bytes = self.content.lock().expect("content lock").clone();
            if max_chunk_bytes == 0 || bytes.len() as u64 != reference.byte_size {
                return Err(CoreError::Message {
                    message: "invalid bounded read".into(),
                });
            }
            Ok(Box::pin(stream::iter(
                bytes
                    .chunks(max_chunk_bytes)
                    .map(|chunk| Ok(chunk.to_vec()))
                    .collect::<Vec<_>>(),
            )))
        }

        #[expect(
            clippy::needless_collect,
            reason = "The returned stream must own chunks after the local byte buffer is dropped"
        )]
        async fn open_read_range(
            &self,
            _context: &NodeContext,
            reference: &ArtifactRef,
            offset: u64,
            byte_count: u64,
            max_chunk_bytes: usize,
        ) -> Result<ArtifactStream, CoreError> {
            let bytes = self.content.lock().expect("content lock").clone();
            let start = usize::try_from(offset).map_err(|_| CoreError::Message {
                message: "invalid offset".into(),
            })?;
            let end = usize::try_from(offset + byte_count).map_err(|_| CoreError::Message {
                message: "invalid range".into(),
            })?;
            if max_chunk_bytes == 0
                || bytes.len() as u64 != reference.byte_size
                || end > bytes.len()
            {
                return Err(CoreError::Message {
                    message: "invalid range".into(),
                });
            }
            Ok(Box::pin(stream::iter(
                bytes[start..end]
                    .chunks(max_chunk_bytes)
                    .map(|chunk| Ok(chunk.to_vec()))
                    .collect::<Vec<_>>(),
            )))
        }

        async fn describe(
            &self,
            _context: &NodeContext,
            reference: &ArtifactRef,
        ) -> Result<ArtifactRef, CoreError> {
            if &self.source_reference() == reference {
                Ok(reference.clone())
            } else {
                Err(CoreError::Message {
                    message: "reference missing".into(),
                })
            }
        }

        async fn pin(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
            _owner: ArtifactOwner,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn release(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
            _owner: ArtifactOwner,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn collect_garbage(
            &self,
            _context: &NodeContext,
            _now: &str,
        ) -> Result<usize, CoreError> {
            Ok(0)
        }
    }

    fn source_limits() -> StreamLimits {
        StreamLimits {
            max_window_bytes: 4,
            max_in_flight_bytes: 16,
            ..StreamLimits::default()
        }
    }

    #[tokio::test]
    async fn artifact_source_replays_bounded_reference_windows_and_destination_verifies_digest() {
        // Arrange
        let store = Arc::new(MemoryArtifactStore::with_content(b"abcdefghij".to_vec()));
        let source = ArtifactStreamSource::new(store.clone());
        let destination = ArtifactStreamDestination::new(store.clone());
        let context = NodeContext::new();
        let source_endpoint = store.endpoint("artifact");
        let destination_endpoint = store.endpoint("artifact");
        let preflight = StreamSourceCapabilitiesRequest {
            schema_version: STREAM_CONTRACT_VERSION,
            endpoint: source_endpoint.clone(),
            mode: StreamMode::Finite,
            limits: source_limits(),
        };
        let read_request = StreamReadRequest {
            schema_version: STREAM_CONTRACT_VERSION,
            endpoint: source_endpoint,
            cursor: None,
            request_id: "read-1".into(),
            max_bytes: 4,
            max_records: 10,
        };

        // Act
        let capabilities = source
            .preflight(&context, preflight.clone())
            .await
            .expect("preflight");
        let first = source
            .read_window(&context, read_request.clone())
            .await
            .expect("read first window");
        let replay = source
            .read_window(&context, read_request)
            .await
            .expect("replay first window");
        let StreamReadResult::Window { window, .. } = first else {
            panic!("expected a bounded window");
        };
        let write = StreamWriteRequest {
            schema_version: STREAM_CONTRACT_VERSION,
            endpoint: destination_endpoint,
            delivery_id: window.delivery_id.clone(),
            idempotency_key: "stream-write-1".into(),
            output_reference: window.payload_reference.clone(),
            byte_count: window.byte_count,
            record_count: None,
        };
        let committed = destination
            .commit_window(&context, write.clone())
            .await
            .expect("commit window");
        let duplicate = destination
            .commit_window(&context, write)
            .await
            .expect("idempotent replay");

        // Assert
        assert!(capabilities.durable && capabilities.replayable);
        assert_eq!(window.byte_count, 4);
        assert!(!window.payload_reference.contains("abcdefghij"));
        assert_eq!(
            replay,
            StreamReadResult::Window {
                window: window.clone(),
                source_cursor_after: "4".into(),
            }
        );
        assert_eq!(committed, duplicate);
    }

    #[tokio::test]
    async fn artifact_destination_rejects_a_range_changed_after_read() {
        // Arrange
        let store = Arc::new(MemoryArtifactStore::with_content(b"abcdefgh".to_vec()));
        let source = ArtifactStreamSource::new(store.clone());
        let destination = ArtifactStreamDestination::new(store.clone());
        let context = NodeContext::new();
        let endpoint = store.endpoint("artifact");
        let read = source
            .read_window(
                &context,
                StreamReadRequest {
                    schema_version: STREAM_CONTRACT_VERSION,
                    endpoint: endpoint.clone(),
                    cursor: None,
                    request_id: "read-1".into(),
                    max_bytes: 4,
                    max_records: 10,
                },
            )
            .await
            .expect("read window");
        let StreamReadResult::Window { window, .. } = read else {
            panic!("expected a bounded window");
        };
        store.content.lock().expect("content lock")[0] = b'z';

        // Act
        let result = destination
            .commit_window(
                &context,
                StreamWriteRequest {
                    schema_version: STREAM_CONTRACT_VERSION,
                    endpoint,
                    delivery_id: window.delivery_id,
                    idempotency_key: "stream-write-1".into(),
                    output_reference: window.payload_reference,
                    byte_count: window.byte_count,
                    record_count: None,
                },
            )
            .await;

        // Assert
        assert_eq!(
            result.expect_err("changed range must fail").code,
            "ARTIFACT_WINDOW_DIGEST_MISMATCH"
        );
    }

    #[tokio::test]
    async fn artifact_destination_writes_a_bounded_final_manifest() {
        // Arrange
        let store = Arc::new(MemoryArtifactStore::with_content(b"abcdefgh".to_vec()));
        let destination = ArtifactStreamDestination::new(store.clone());
        let context = NodeContext::new();

        // Act
        let receipt = destination
            .finish(
                &context,
                StreamFinishRequest {
                    schema_version: STREAM_CONTRACT_VERSION,
                    endpoint: store.endpoint("artifact"),
                    idempotency_key: "finish-1".into(),
                    total_windows: 2,
                    total_bytes: 8,
                    total_records: None,
                    manifest_reference: Some("{\"artifactId\":\"prior-manifest\"}".into()),
                },
            )
            .await
            .expect("finish stream");
        let reference: ArtifactRef = serde_json::from_str(
            receipt
                .manifest_reference
                .as_deref()
                .expect("manifest reference"),
        )
        .expect("manifest reference encoding");

        // Assert
        assert_eq!(receipt.schema_version, STREAM_CONTRACT_VERSION);
        assert!(reference.byte_size < STREAM_MAX_WINDOW_BYTES);
        let manifest_bytes = store.content.lock().expect("content lock").clone();
        let manifest: serde_json::Value =
            serde_json::from_slice(&manifest_bytes).expect("manifest JSON");
        assert_eq!(
            manifest["previousManifestReference"],
            "{\"artifactId\":\"prior-manifest\"}"
        );
        assert!(
            store
                .write_metadata
                .lock()
                .expect("metadata lock")
                .is_some()
        );
    }
}
