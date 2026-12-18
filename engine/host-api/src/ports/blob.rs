use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::state::ExecutionView;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
pub const BLOB_SCHEMA_VERSION: u16 = 1;
pub const BLOB_MARKER: &str = "__flektor_blob__";
pub const DEFAULT_BLOB_OFFLOAD_THRESHOLD_BYTES: usize = 100 * 1024;
pub const DEFAULT_BLOB_MAX_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_BLOB_MAX_DEPTH: usize = 64;
pub const DEFAULT_BLOB_MAX_OUTPUTS: usize = 1024;
pub const DEFAULT_BLOB_GC_RETENTION: Duration = Duration::from_secs(60 * 60);
pub const BLOB_REFERENCE_CAPABILITY: &str = "blob.reference.v1";
pub const BLOB_TRANSFER_STREAM_CAPABILITY: &str = "blob.transfer.stream.v1";
pub const BLOB_TRANSFER_UNARY_CAPABILITY: &str = "blob.transfer.unary.v1";
pub const BLOB_TRANSFER_RESUME_CAPABILITY: &str = "blob.transfer.resume.v1";
pub const MIN_BLOB_TRANSFER_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_BLOB_TRANSFER_CHUNK_BYTES: usize = 1024 * 1024;
pub const DEFAULT_BLOB_TRANSFER_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_BLOB_TRANSFER_IN_FLIGHT_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BLOB_TRANSFER_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_BLOB_TRANSFER_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_BLOB_TRANSFER_PARTIAL_BYTES: usize = 1024 * 1024 * 1024;
pub const DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_BLOB_TRANSFER_SESSIONS: usize = 256;
pub const DEFAULT_BLOB_TRANSFER_SESSIONS: usize = 64;
pub const MIN_BLOB_TRANSFER_TIMEOUT: Duration = Duration::from_secs(1);
pub const MAX_BLOB_TRANSFER_TIMEOUT: Duration = Duration::from_secs(60 * 60);
pub const DEFAULT_BLOB_TRANSFER_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub const MIN_BLOB_TRANSFER_PARTIAL_TTL: Duration = Duration::from_secs(60);
pub const MAX_BLOB_TRANSFER_PARTIAL_TTL: Duration = Duration::from_secs(24 * 60 * 60);
pub const DEFAULT_BLOB_TRANSFER_PARTIAL_TTL: Duration = Duration::from_secs(60 * 60);
pub const MAX_BLOB_TRANSFER_RESUMPTIONS: u8 = 3;
pub const DEFAULT_BLOB_TRANSFER_RESUMPTIONS: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct BlobRef {
    pub hash: String,
    pub size: u64,
    pub location: String,
    pub content_type: String,
    pub schema_version: u16,
}

impl BlobRef {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != BLOB_SCHEMA_VERSION {
            return Err(CoreError::Blob {
                reason: format!(
                    "unsupported blob schema_version {}; expected {}",
                    self.schema_version, BLOB_SCHEMA_VERSION
                ),
            });
        }
        if !self.hash.starts_with("sha256:") || self.hash.len() != "sha256:".len() + 64 {
            return Err(CoreError::Blob {
                reason: "blob hash must be sha256:<64 hex chars>".into(),
            });
        }
        if !self.hash["sha256:".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(CoreError::Blob {
                reason: "blob hash contains non-hex characters".into(),
            });
        }
        if self.location.trim().is_empty() {
            return Err(CoreError::Blob {
                reason: "blob location must not be empty".into(),
            });
        }
        if self.content_type.trim().is_empty() {
            return Err(CoreError::Blob {
                reason: "blob content_type must not be empty".into(),
            });
        }
        Ok(())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: blob references are serializable."
    )]
    pub fn to_value(&self) -> Result<Value, CoreError> {
        self.validate()?;
        let mut object = serde_json::to_value(self)
            .expect("blob references are serializable")
            .as_object()
            .cloned()
            .expect("a blob reference serializes to an object");
        object.insert(BLOB_MARKER.into(), Value::Bool(true));
        Ok(Value::Object(object))
    }

    pub fn from_value(value: &Value) -> Result<Option<Self>, CoreError> {
        let Some(object) = value.as_object() else {
            return Ok(None);
        };
        match object.get(BLOB_MARKER) {
            None => Ok(None),
            Some(Value::Bool(false)) => Ok(None),
            Some(Value::Bool(true)) => {
                let mut encoded = object.clone();
                encoded.remove(BLOB_MARKER);
                let reference: Self =
                    serde_json::from_value(Value::Object(encoded)).map_err(|_error| {
                        CoreError::Blob {
                            reason: format!(
                                "invalid blob reference: {error}",
                                error = "<redacted>"
                            ),
                        }
                    })?;
                reference.validate()?;
                Ok(Some(reference))
            }
            Some(_) => Err(CoreError::Blob {
                reason: format!("{BLOB_MARKER} must be a boolean"),
            }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobInput {
    pub bytes: Vec<u8>,
    pub content_type: String,
    pub schema_version: u16,
}

impl BlobInput {
    pub fn json(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            content_type: "application/json".into(),
            schema_version: BLOB_SCHEMA_VERSION,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlobTransferConfig {
    #[serde(default = "default_transfer_chunk_bytes")]
    pub chunk_bytes: usize,
    #[serde(default = "default_transfer_in_flight_bytes")]
    pub in_flight_bytes: usize,
    #[serde(default = "default_transfer_bytes")]
    pub max_transfer_bytes: usize,
    #[serde(default = "default_transfer_partial_bytes")]
    pub max_partial_bytes: usize,
    #[serde(default = "default_transfer_sessions")]
    pub max_sessions: usize,
    #[serde(default = "default_transfer_timeout", with = "duration_millis")]
    pub timeout: Duration,
    #[serde(default = "default_transfer_partial_ttl", with = "duration_millis")]
    pub partial_ttl: Duration,
    #[serde(default = "default_transfer_resumptions")]
    pub max_resumptions: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobTransferChunkDisposition {
    Accepted,
    Duplicate,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BlobTransferChunkError {
    #[error("blob transfer chunk must not be empty")]
    Empty,
    #[error("blob transfer chunk hash does not match its payload")]
    HashMismatch,
    #[error(
        "blob transfer chunk sequence {sequence} is ahead of the next sequence {next_sequence}"
    )]
    FutureSequence { sequence: u64, next_sequence: u64 },
    #[error("blob transfer chunk sequence {sequence} conflicts with the acknowledged chunk")]
    DuplicateConflict { sequence: u64 },
    #[error("blob transfer chunk offset {offset} does not match received bytes {received_bytes}")]
    OffsetMismatch { offset: u64, received_bytes: u64 },
    #[error("blob transfer chunk is larger than the configured chunk size")]
    ChunkTooLarge,
    #[error("blob transfer exceeds the configured transfer limit")]
    TransferLimit,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlobTransferProgress {
    chunk_bytes: usize,
    max_transfer_bytes: usize,
    next_sequence: u64,
    received_bytes: u64,
    chunks: CollectionsBTreeMap<u64, (u64, usize, String)>,
}

impl BlobTransferProgress {
    pub fn new(config: &BlobTransferConfig) -> Result<Self, CoreError> {
        config.validate(config.max_transfer_bytes)?;
        Ok(Self {
            chunk_bytes: config.chunk_bytes,
            max_transfer_bytes: config.max_transfer_bytes,
            next_sequence: 0,
            received_bytes: 0,
            chunks: CollectionsBTreeMap::new(),
        })
    }

    pub fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    pub fn received_bytes(&self) -> u64 {
        self.received_bytes
    }

    pub fn accept(
        &mut self,
        sequence: u64,
        offset: u64,
        payload: &[u8],
        chunk_hash: &str,
    ) -> Result<BlobTransferChunkDisposition, BlobTransferChunkError> {
        if payload.is_empty() {
            return Err(BlobTransferChunkError::Empty);
        }
        if payload.len() > self.chunk_bytes {
            return Err(BlobTransferChunkError::ChunkTooLarge);
        }
        if BlobRef::content_hash(payload) != chunk_hash {
            return Err(BlobTransferChunkError::HashMismatch);
        }
        if sequence < self.next_sequence {
            let Some((known_offset, known_length, known_hash)) = self.chunks.get(&sequence) else {
                return Err(BlobTransferChunkError::DuplicateConflict { sequence });
            };
            if *known_offset == offset && *known_length == payload.len() && known_hash == chunk_hash
            {
                return Ok(BlobTransferChunkDisposition::Duplicate);
            }
            return Err(BlobTransferChunkError::DuplicateConflict { sequence });
        }
        if sequence > self.next_sequence {
            return Err(BlobTransferChunkError::FutureSequence {
                sequence,
                next_sequence: self.next_sequence,
            });
        }
        if offset != self.received_bytes {
            return Err(BlobTransferChunkError::OffsetMismatch {
                offset,
                received_bytes: self.received_bytes,
            });
        }
        let next_bytes = self
            .received_bytes
            .checked_add(payload.len() as u64)
            .ok_or(BlobTransferChunkError::TransferLimit)?;
        if next_bytes > self.max_transfer_bytes as u64 {
            return Err(BlobTransferChunkError::TransferLimit);
        }
        self.chunks
            .insert(sequence, (offset, payload.len(), chunk_hash.to_owned()));
        self.next_sequence += 1;
        self.received_bytes = next_bytes;
        Ok(BlobTransferChunkDisposition::Accepted)
    }
}

impl Default for BlobTransferConfig {
    fn default() -> Self {
        Self {
            chunk_bytes: DEFAULT_BLOB_TRANSFER_CHUNK_BYTES,
            in_flight_bytes: DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES,
            max_transfer_bytes: DEFAULT_BLOB_TRANSFER_BYTES,
            max_partial_bytes: DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES,
            max_sessions: DEFAULT_BLOB_TRANSFER_SESSIONS,
            timeout: DEFAULT_BLOB_TRANSFER_TIMEOUT,
            partial_ttl: DEFAULT_BLOB_TRANSFER_PARTIAL_TTL,
            max_resumptions: DEFAULT_BLOB_TRANSFER_RESUMPTIONS,
        }
    }
}

impl BlobTransferConfig {
    pub fn validate(&self, max_blob_bytes: usize) -> Result<(), CoreError> {
        if !(MIN_BLOB_TRANSFER_CHUNK_BYTES..=MAX_BLOB_TRANSFER_CHUNK_BYTES)
            .contains(&self.chunk_bytes)
        {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer chunk_bytes must be between {MIN_BLOB_TRANSFER_CHUNK_BYTES} and {MAX_BLOB_TRANSFER_CHUNK_BYTES}"
                ),
            });
        }
        if self.in_flight_bytes < self.chunk_bytes
            || self.in_flight_bytes > MAX_BLOB_TRANSFER_IN_FLIGHT_BYTES
        {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer in_flight_bytes must be between one chunk and {MAX_BLOB_TRANSFER_IN_FLIGHT_BYTES}"
                ),
            });
        }
        if self.max_transfer_bytes == 0
            || self.max_transfer_bytes > MAX_BLOB_TRANSFER_BYTES
            || self.max_transfer_bytes > max_blob_bytes
        {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer max_transfer_bytes must be positive, at most {MAX_BLOB_TRANSFER_BYTES}, and at most the blob maximum"
                ),
            });
        }
        if self.max_partial_bytes == 0 || self.max_partial_bytes > MAX_BLOB_TRANSFER_PARTIAL_BYTES {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer max_partial_bytes must be between one byte and {MAX_BLOB_TRANSFER_PARTIAL_BYTES}"
                ),
            });
        }
        if self.max_sessions == 0 || self.max_sessions > MAX_BLOB_TRANSFER_SESSIONS {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer max_sessions must be between one and {MAX_BLOB_TRANSFER_SESSIONS}"
                ),
            });
        }
        if !(MIN_BLOB_TRANSFER_TIMEOUT..=MAX_BLOB_TRANSFER_TIMEOUT).contains(&self.timeout) {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer timeout must be between {MIN_BLOB_TRANSFER_TIMEOUT:?} and {MAX_BLOB_TRANSFER_TIMEOUT:?}"
                ),
            });
        }
        if !(MIN_BLOB_TRANSFER_PARTIAL_TTL..=MAX_BLOB_TRANSFER_PARTIAL_TTL)
            .contains(&self.partial_ttl)
        {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer partial_ttl must be between {MIN_BLOB_TRANSFER_PARTIAL_TTL:?} and {MAX_BLOB_TRANSFER_PARTIAL_TTL:?}"
                ),
            });
        }
        if self.max_resumptions > MAX_BLOB_TRANSFER_RESUMPTIONS {
            return Err(CoreError::Blob {
                reason: format!(
                    "blob transfer max_resumptions must be at most {MAX_BLOB_TRANSFER_RESUMPTIONS}"
                ),
            });
        }
        Ok(())
    }
}

fn default_transfer_chunk_bytes() -> usize {
    DEFAULT_BLOB_TRANSFER_CHUNK_BYTES
}

fn default_transfer_in_flight_bytes() -> usize {
    DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES
}

fn default_transfer_bytes() -> usize {
    DEFAULT_BLOB_TRANSFER_BYTES
}

fn default_transfer_partial_bytes() -> usize {
    DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES
}

fn default_transfer_sessions() -> usize {
    DEFAULT_BLOB_TRANSFER_SESSIONS
}

fn default_transfer_timeout() -> Duration {
    DEFAULT_BLOB_TRANSFER_TIMEOUT
}

fn default_transfer_partial_ttl() -> Duration {
    DEFAULT_BLOB_TRANSFER_PARTIAL_TTL
}

fn default_transfer_resumptions() -> u8 {
    DEFAULT_BLOB_TRANSFER_RESUMPTIONS
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlobHydrationMode {
    #[default]
    Eager,
    Bounded,
    KeysOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlobOffloadConfig {
    pub enabled: bool,
    pub threshold_bytes: usize,
    pub max_bytes: usize,
    pub max_depth: usize,
    #[serde(default)]
    pub hydration_mode: BlobHydrationMode,
    #[serde(default = "default_max_outputs")]
    pub max_outputs: usize,
    #[serde(default)]
    pub transfer: BlobTransferConfig,
}

fn default_max_outputs() -> usize {
    DEFAULT_BLOB_MAX_OUTPUTS
}

mod duration_millis {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis() as u64)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let milliseconds = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(milliseconds))
    }
}

impl Default for BlobOffloadConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            threshold_bytes: DEFAULT_BLOB_OFFLOAD_THRESHOLD_BYTES,
            max_bytes: DEFAULT_BLOB_MAX_BYTES,
            max_depth: DEFAULT_BLOB_MAX_DEPTH,
            hydration_mode: BlobHydrationMode::default(),
            max_outputs: DEFAULT_BLOB_MAX_OUTPUTS,
            transfer: BlobTransferConfig::default(),
        }
    }
}

impl BlobOffloadConfig {
    pub fn enabled_with_threshold(threshold_bytes: usize) -> Self {
        Self {
            enabled: true,
            threshold_bytes,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.threshold_bytes == 0 {
            return Err(CoreError::Blob {
                reason: "blob threshold_bytes must be positive".into(),
            });
        }
        if self.max_bytes < self.threshold_bytes {
            return Err(CoreError::Blob {
                reason: "blob max_bytes must be at least threshold_bytes".into(),
            });
        }
        if self.max_depth == 0 {
            return Err(CoreError::Blob {
                reason: "blob max_depth must be positive".into(),
            });
        }
        if self.max_outputs == 0 {
            return Err(CoreError::Blob {
                reason: "blob max_outputs must be positive".into(),
            });
        }
        self.transfer.validate(self.max_bytes)?;
        Ok(())
    }
}

#[async_trait]
pub trait BlobStorePort: Send + Sync {
    async fn put_if_absent(
        &self,
        context: &NodeContext,
        blob: BlobInput,
    ) -> Result<BlobRef, CoreError>;

    async fn get(&self, context: &NodeContext, reference: &BlobRef) -> Result<Vec<u8>, CoreError>;

    async fn delete(&self, context: &NodeContext, reference: &BlobRef) -> Result<(), CoreError>;

    async fn sweep_unreferenced(
        &self,
        _context: &NodeContext,
        _live_hashes: &BTreeSet<String>,
        _minimum_age: Duration,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }
}

pub type SharedBlobStore = Arc<dyn BlobStorePort>;

impl BlobRef {
    pub fn serialize_json(value: &Value) -> Result<Vec<u8>, CoreError> {
        serde_json::to_vec(value).map_err(|_error| CoreError::Blob {
            reason: format!("serialize blob payload: {error}", error = "<redacted>"),
        })
    }

    pub fn json_object(value: &Value) -> Result<Map<String, Value>, CoreError> {
        value.as_object().cloned().ok_or_else(|| CoreError::Blob {
            reason: "offloaded JSON payload must be an object".into(),
        })
    }

    pub fn collect_blob_hashes(value: &Value) -> Result<BTreeSet<String>, CoreError> {
        fn walk(value: &Value, hashes: &mut BTreeSet<String>) -> Result<(), CoreError> {
            if let Some(reference) = BlobRef::from_value(value)? {
                hashes.insert(reference.hash);
                return Ok(());
            }
            match value {
                Value::Array(items) => {
                    for item in items {
                        walk(item, hashes)?;
                    }
                }
                Value::Object(object) => {
                    for item in object.values() {
                        walk(item, hashes)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }

        let mut hashes = BTreeSet::new();
        walk(value, &mut hashes)?;
        Ok(hashes)
    }

    pub fn collect_view_blob_hashes(view: &ExecutionView) -> Result<BTreeSet<String>, CoreError> {
        let mut hashes = BTreeSet::new();
        for node in view.nodes.values() {
            hashes.extend(BlobRef::collect_blob_hashes(&Value::Object(
                node.output.as_ref().clone(),
            ))?);
        }
        Ok(hashes)
    }

    pub fn content_hash(bytes: &[u8]) -> String {
        let digest = Sha256::digest(bytes);
        format!("sha256:{}", hex::encode(digest))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot};
    use crate::ports::blob::{
        BLOB_MARKER, BLOB_SCHEMA_VERSION, BTreeSet, BlobHydrationMode, BlobInput,
        BlobOffloadConfig, BlobRef, BlobStorePort, BlobTransferChunkDisposition,
        BlobTransferChunkError, BlobTransferConfig, BlobTransferProgress, CoreError,
        DEFAULT_BLOB_MAX_BYTES, DEFAULT_BLOB_MAX_OUTPUTS, DEFAULT_BLOB_TRANSFER_BYTES,
        DEFAULT_BLOB_TRANSFER_CHUNK_BYTES, DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES,
        DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES, DEFAULT_BLOB_TRANSFER_PARTIAL_TTL,
        DEFAULT_BLOB_TRANSFER_RESUMPTIONS, DEFAULT_BLOB_TRANSFER_SESSIONS,
        DEFAULT_BLOB_TRANSFER_TIMEOUT, Duration, ExecutionView, MAX_BLOB_TRANSFER_BYTES,
        MAX_BLOB_TRANSFER_CHUNK_BYTES, MAX_BLOB_TRANSFER_IN_FLIGHT_BYTES,
        MAX_BLOB_TRANSFER_PARTIAL_BYTES, MAX_BLOB_TRANSFER_RESUMPTIONS, MAX_BLOB_TRANSFER_SESSIONS,
        MAX_BLOB_TRANSFER_TIMEOUT, MIN_BLOB_TRANSFER_CHUNK_BYTES, MIN_BLOB_TRANSFER_PARTIAL_TTL,
        NodeContext, Value, async_trait,
    };

    fn reference() -> BlobRef {
        BlobRef {
            hash: format!("sha256:{}", "a".repeat(64)),
            size: 12,
            location: "memory://blob".into(),
            content_type: "application/json".into(),
            schema_version: BLOB_SCHEMA_VERSION,
        }
    }

    #[derive(Default)]
    struct MemoryStore;

    #[async_trait]
    impl BlobStorePort for MemoryStore {
        async fn put_if_absent(
            &self,
            _context: &NodeContext,
            blob: BlobInput,
        ) -> Result<BlobRef, CoreError> {
            Ok(BlobRef {
                hash: BlobRef::content_hash(&blob.bytes),
                size: blob.bytes.len() as u64,
                location: "memory://blob".into(),
                content_type: blob.content_type,
                schema_version: blob.schema_version,
            })
        }

        async fn get(
            &self,
            _context: &NodeContext,
            _reference: &BlobRef,
        ) -> Result<Vec<u8>, CoreError> {
            Ok(b"{}".to_vec())
        }

        async fn delete(
            &self,
            _context: &NodeContext,
            _reference: &BlobRef,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_default_sweep_collects_nothing() {
        // Arrange
        let store = MemoryStore;
        let context = NodeContext::new();

        // Act
        let stored = store
            .put_if_absent(&context, BlobInput::json(b"{}".to_vec()))
            .await
            .expect("stores");
        let bytes = store.get(&context, &stored).await.expect("reads");
        let deleted = store.delete(&context, &stored).await;
        let swept = store
            .sweep_unreferenced(&context, &BTreeSet::new(), Duration::from_secs(60))
            .await
            .expect("sweeps");

        // Assert
        assert_eq!(stored.size, 2);
        assert_eq!(bytes, b"{}".to_vec());
        assert!(deleted.is_ok());
        assert_eq!(swept, 0);
    }

    #[test]
    fn the_hashes_of_a_view_come_from_every_node_output() {
        // Arrange
        let reference = reference().to_value().expect("encodes");
        let view: ExecutionView = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "execution": {"executionId": "exec-1", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "orders", "entry": ["load"]},
                "nodes": [{"id": "load", "operation": "mapping"}]
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(
                FeatureDecisionSnapshot::empty(),
            )
            .expect("feature decision snapshot"),
            "metadata": {
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": serde_json::to_value(
                    FeatureDecisionSnapshot::empty(),
                )
                .expect("feature decision snapshot")
            },
            "state": {"statuses": {}, "outputs": {}},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {"load": {
                "name": "load",
                "status": "succeeded",
                "output": {"payload": reference},
                "error": "",
                "attempts": 1,
                "started_at": "1970-01-01T00:00:00Z",
                "finished_at": "1970-01-01T00:00:00Z"
            }}
        }))
        .expect("view");

        // Act
        let hashes = BlobRef::collect_view_blob_hashes(&view).expect("hashes");

        // Assert
        assert_eq!(hashes.len(), 1);
        assert!(hashes.contains(&format!("sha256:{}", "a".repeat(64))));
    }

    #[test]
    fn a_reference_rejects_every_malformed_field() {
        // Arrange
        let cases = [
            BlobRef {
                hash: "md5:abc".into(),
                ..reference()
            },
            BlobRef {
                hash: format!("sha256:{}", "a".repeat(63)),
                ..reference()
            },
            BlobRef {
                hash: format!("sha256:{}", "z".repeat(64)),
                ..reference()
            },
            BlobRef {
                location: "  ".into(),
                ..reference()
            },
            BlobRef {
                content_type: " ".into(),
                ..reference()
            },
        ];

        // Act
        let accepted = reference().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 5]);
    }

    #[test]
    fn a_reference_round_trips_through_its_marked_json_form() {
        // Arrange
        let reference = reference();

        // Act
        let encoded = reference.to_value().expect("encodes");
        let decoded = BlobRef::from_value(&encoded).expect("decodes");
        let refused = BlobRef {
            location: String::new(),
            ..reference.clone()
        }
        .to_value();

        // Assert
        assert_eq!(encoded[BLOB_MARKER], Value::Bool(true));
        assert_eq!(decoded, Some(reference));
        assert!(refused.is_err());
    }

    #[test]
    fn only_a_marked_object_is_read_back_as_a_reference() {
        // Arrange
        let marked = reference().to_value().expect("encodes");
        let unmarked = serde_json::json!({"hash": "sha256:x"});
        let disabled = serde_json::json!({BLOB_MARKER: false});
        let not_an_object = serde_json::json!(["blob"]);
        let bad_marker = serde_json::json!({BLOB_MARKER: "yes"});
        let broken = serde_json::json!({BLOB_MARKER: true, "hash": "md5:abc"});

        // Act
        let found = BlobRef::from_value(&marked).expect("decodes");
        let plain = BlobRef::from_value(&unmarked).expect("decodes");
        let off = BlobRef::from_value(&disabled).expect("decodes");
        let scalar = BlobRef::from_value(&not_an_object).expect("decodes");
        let invalid_marker = BlobRef::from_value(&bad_marker);
        let invalid_payload = BlobRef::from_value(&broken);

        // Assert
        assert!(found.is_some());
        assert!(plain.is_none());
        assert!(off.is_none());
        assert!(scalar.is_none());
        assert!(invalid_marker.is_err());
        assert!(invalid_payload.is_err());
    }

    #[test]
    fn a_json_input_carries_the_current_schema_and_content_type() {
        // Arrange
        let bytes = b"{}".to_vec();

        // Act
        let input = BlobInput::json(bytes.clone());

        // Assert
        assert_eq!(input.bytes, bytes);
        assert_eq!(input.content_type, "application/json");
        assert_eq!(input.schema_version, BLOB_SCHEMA_VERSION);
    }

    #[test]
    fn an_enabled_config_keeps_the_defaults_it_does_not_override() {
        // Arrange
        let threshold = 4_096;

        // Act
        let config = BlobOffloadConfig::enabled_with_threshold(threshold);

        // Assert
        assert!(config.enabled);
        assert_eq!(config.threshold_bytes, threshold);
        assert_eq!(config.max_bytes, DEFAULT_BLOB_MAX_BYTES);
        assert_eq!(config.max_outputs, DEFAULT_BLOB_MAX_OUTPUTS);
    }

    #[test]
    fn every_inconsistent_offload_budget_is_rejected() {
        // Arrange
        let cases = [
            BlobOffloadConfig {
                threshold_bytes: 0,
                ..BlobOffloadConfig::default()
            },
            BlobOffloadConfig {
                threshold_bytes: 10,
                max_bytes: 5,
                ..BlobOffloadConfig::default()
            },
            BlobOffloadConfig {
                max_depth: 0,
                ..BlobOffloadConfig::default()
            },
            BlobOffloadConfig {
                max_outputs: 0,
                ..BlobOffloadConfig::default()
            },
        ];

        // Act
        let accepted = BlobOffloadConfig::default().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 4]);
    }

    #[test]
    fn a_missing_max_outputs_falls_back_to_the_declared_default() {
        // Arrange
        let wire = serde_json::json!({
            "enabled": true,
            "thresholdBytes": 1,
            "maxBytes": 2,
            "maxDepth": 3
        });

        // Act
        let config: BlobOffloadConfig = serde_json::from_value(wire).expect("decodes");

        // Assert
        assert_eq!(config.max_outputs, DEFAULT_BLOB_MAX_OUTPUTS);
    }

    #[test]
    fn a_payload_is_serialized_and_read_back_as_an_object() {
        // Arrange
        let object = serde_json::json!({"id": 1});
        let scalar = serde_json::json!("plain");

        // Act
        let bytes = BlobRef::serialize_json(&object).expect("serializes");
        let map = BlobRef::json_object(&object).expect("object");
        let refused = BlobRef::json_object(&scalar);
        let hash = BlobRef::content_hash(&bytes);

        // Assert
        assert_eq!(bytes, br#"{"id":1}"#.to_vec());
        assert_eq!(map["id"], serde_json::json!(1));
        assert!(refused.is_err());
        assert!(hash.starts_with("sha256:"));
    }

    #[test]
    fn every_nested_reference_is_collected_once() {
        // Arrange
        let reference = reference().to_value().expect("encodes");
        let payload = serde_json::json!({
            "direct": reference,
            "list": [reference, {"plain": 1}],
            "scalar": 7
        });
        let broken = serde_json::json!({"list": [{BLOB_MARKER: true, "hash": "md5:x"}]});

        // Act
        let hashes = BlobRef::collect_blob_hashes(&payload).expect("hashes");
        let refused = BlobRef::collect_blob_hashes(&broken);

        // Assert
        assert_eq!(hashes.len(), 1);
        assert!(hashes.contains(&format!("sha256:{}", "a".repeat(64))));
        assert!(refused.is_err());
    }

    #[test]
    fn a_reference_from_an_unknown_schema_version_is_rejected() {
        // Arrange
        let reference = BlobRef {
            hash: format!("sha256:{}", "a".repeat(64)),
            size: 1,
            location: "memory://blob".into(),
            content_type: "application/json".into(),
            schema_version: BLOB_SCHEMA_VERSION + 1,
        };

        // Act
        let result = reference.validate();

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::Blob { reason: message }) if message.contains("unsupported blob schema_version")
        ));
    }

    #[test]
    fn the_default_hydration_policy_is_eager_and_valid() {
        // Arrange
        let config = BlobOffloadConfig::default();

        // Act
        let result = config.validate();

        // Assert
        assert_eq!(config.hydration_mode, BlobHydrationMode::Eager);
        assert_eq!(config.max_outputs, DEFAULT_BLOB_MAX_OUTPUTS);
        assert!(result.is_ok());
    }

    #[test]
    fn a_hydration_mode_keeps_its_wire_name() {
        // Arrange
        let config = BlobOffloadConfig {
            hydration_mode: BlobHydrationMode::KeysOnly,
            ..BlobOffloadConfig::default()
        };

        // Act
        let encoded = serde_json::to_value(config).expect("serialize hydration config");

        // Assert
        assert_eq!(encoded["hydrationMode"], "keys_only");
    }

    #[test]
    fn transfer_defaults_are_bounded_and_round_trip_in_milliseconds() {
        // Arrange
        let config = BlobOffloadConfig::default();

        // Act
        let encoded = serde_json::to_value(&config).expect("serialize transfer config");
        let decoded: BlobOffloadConfig = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert!(config.validate().is_ok());
        assert_eq!(
            decoded.transfer.chunk_bytes,
            DEFAULT_BLOB_TRANSFER_CHUNK_BYTES
        );
        assert_eq!(
            decoded.transfer.in_flight_bytes,
            DEFAULT_BLOB_TRANSFER_IN_FLIGHT_BYTES
        );
        assert_eq!(
            decoded.transfer.max_transfer_bytes,
            DEFAULT_BLOB_TRANSFER_BYTES
        );
        assert_eq!(
            decoded.transfer.max_partial_bytes,
            DEFAULT_BLOB_TRANSFER_PARTIAL_BYTES
        );
        assert_eq!(
            decoded.transfer.max_sessions,
            DEFAULT_BLOB_TRANSFER_SESSIONS
        );
        assert_eq!(decoded.transfer.timeout, DEFAULT_BLOB_TRANSFER_TIMEOUT);
        assert_eq!(
            decoded.transfer.partial_ttl,
            DEFAULT_BLOB_TRANSFER_PARTIAL_TTL
        );
        assert_eq!(
            decoded.transfer.max_resumptions,
            DEFAULT_BLOB_TRANSFER_RESUMPTIONS
        );
        assert_eq!(
            encoded["transfer"]["timeout"],
            serde_json::json!(DEFAULT_BLOB_TRANSFER_TIMEOUT.as_millis())
        );
    }

    #[test]
    fn transfer_limits_reject_each_out_of_range_boundary() {
        // Arrange
        let defaults = BlobOffloadConfig::default();
        let cases = [
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    chunk_bytes: MIN_BLOB_TRANSFER_CHUNK_BYTES - 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    chunk_bytes: MAX_BLOB_TRANSFER_CHUNK_BYTES + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    in_flight_bytes: defaults.transfer.chunk_bytes - 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    in_flight_bytes: MAX_BLOB_TRANSFER_IN_FLIGHT_BYTES + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    max_transfer_bytes: MAX_BLOB_TRANSFER_BYTES + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    max_partial_bytes: MAX_BLOB_TRANSFER_PARTIAL_BYTES + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    max_sessions: MAX_BLOB_TRANSFER_SESSIONS + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    timeout: MAX_BLOB_TRANSFER_TIMEOUT + Duration::from_millis(1),
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    partial_ttl: MIN_BLOB_TRANSFER_PARTIAL_TTL - Duration::from_millis(1),
                    ..defaults.transfer.clone()
                },
                ..defaults.clone()
            },
            BlobOffloadConfig {
                transfer: BlobTransferConfig {
                    max_resumptions: MAX_BLOB_TRANSFER_RESUMPTIONS + 1,
                    ..defaults.transfer.clone()
                },
                ..defaults
            },
        ];

        // Act
        let results = cases.each_ref().map(|config| config.validate().is_err());

        // Assert
        assert_eq!(results, [true; 10]);
    }

    #[test]
    fn transfer_maximum_is_checked_against_the_blob_limit() {
        // Arrange
        let config = BlobOffloadConfig {
            max_bytes: DEFAULT_BLOB_MAX_BYTES,
            transfer: BlobTransferConfig {
                max_transfer_bytes: DEFAULT_BLOB_MAX_BYTES + 1,
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let result = config.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn transfer_progress_accepts_contiguous_chunks_and_idempotent_duplicates() {
        // Arrange
        let config = BlobTransferConfig::default();
        let first = b"first";
        let first_hash = BlobRef::content_hash(first);
        let mut progress = BlobTransferProgress::new(&config).expect("progress");

        // Act
        let accepted = progress.accept(0, 0, first, &first_hash);
        let duplicate = progress.accept(0, 0, first, &first_hash);

        // Assert
        assert_eq!(accepted, Ok(BlobTransferChunkDisposition::Accepted));
        assert_eq!(duplicate, Ok(BlobTransferChunkDisposition::Duplicate));
        assert_eq!(progress.next_sequence(), 1);
        assert_eq!(progress.received_bytes(), first.len() as u64);
    }

    #[test]
    fn transfer_progress_rejects_reordering_offsets_and_corruption() {
        // Arrange
        let config = BlobTransferConfig::default();
        let payload = b"payload";
        let hash = BlobRef::content_hash(payload);
        let mut progress = BlobTransferProgress::new(&config).expect("progress");

        // Act
        let future = progress.accept(1, 0, payload, &hash);
        let wrong_hash = progress.accept(0, 0, payload, "sha256:wrong");
        let wrong_offset = progress.accept(0, 2, payload, &hash);

        // Assert
        assert!(matches!(
            future,
            Err(BlobTransferChunkError::FutureSequence { .. })
        ));
        assert_eq!(wrong_hash, Err(BlobTransferChunkError::HashMismatch));
        assert!(matches!(
            wrong_offset,
            Err(BlobTransferChunkError::OffsetMismatch { .. })
        ));
    }

    #[test]
    fn transfer_progress_rejects_conflicting_duplicates_and_transfer_overflow() {
        // Arrange
        let config = BlobTransferConfig {
            max_transfer_bytes: 64 * 1024,
            ..Default::default()
        };
        let payload = b"payload";
        let hash = BlobRef::content_hash(payload);
        let mut progress = BlobTransferProgress::new(&config).expect("progress");
        progress.accept(0, 0, payload, &hash).expect("first chunk");

        // Act
        let conflict = progress.accept(0, 0, b"changed", &BlobRef::content_hash(b"changed"));
        let overflow_config = BlobTransferConfig {
            max_transfer_bytes: 1,
            ..Default::default()
        };
        let mut overflow = BlobTransferProgress::new(&overflow_config).expect("progress");
        let too_large = overflow.accept(0, 0, payload, &hash);

        // Assert
        assert_eq!(
            conflict,
            Err(BlobTransferChunkError::DuplicateConflict { sequence: 0 })
        );
        assert_eq!(too_large, Err(BlobTransferChunkError::TransferLimit));
    }
}
