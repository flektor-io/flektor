//! Contracts for scoped, content-addressed artifacts.
//!
//! The data types in this module describe artifact identity and lifecycle;
//! [`ArtifactStorePort`] defines the asynchronous storage boundary.

use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::workflow::DefinitionProvenance;
#[cfg(test)]
use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::pin::Pin;

mod store;
pub use store::{ArtifactStorePort, SharedArtifactStore};
pub const ARTIFACT_SCHEMA_VERSION: u16 = 1;
pub const ARTIFACT_CAPABILITY_ID: &str = "flektor.capability.artifact.v1";
pub const PARQUET_CONTENT_TYPE: &str = "application/vnd.apache.parquet";
pub const PARQUET_FORMAT: &str = "parquet";
pub const ARROW_IPC_FORMAT: &str = "arrow_ipc";
pub const SNAPSHOT_JSON_CONTENT_TYPE: &str = "application/vnd.flektor.snapshot+json";
pub const SNAPSHOT_JSON_FORMAT: &str = "snapshot_json";
pub const ARTIFACT_MAX_SCOPE_COMPONENT_BYTES: usize = 128;
pub const ARTIFACT_MAX_PARTS: usize = 10_000;
pub const ARTIFACT_MAX_BYTES: u64 = 1_073_741_824;

pub type ArtifactStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, CoreError>> + Send>>;

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Tenant and namespace boundary for artifact operations.
///
/// Values are serialized as supplied; [`ArtifactScope::new`] and
/// [`ArtifactScope::validate`] enforce non-empty, bounded components without
/// normalizing their spelling.
///
/// # Errors
///
/// Construction returns [`CoreError`] for blank or oversized components.
///
/// # Examples
///
/// ```
/// use flektor_contracts::ports::ArtifactScope;
///
/// let scope = ArtifactScope::new("acme", "analytics")?;
/// assert_eq!(scope.canonical(), "acme:analytics");
/// # Ok::<(), flektor_contracts::domain::error::CoreError>(())
/// ```
pub struct ArtifactScope {
    pub tenant: String,
    pub namespace: String,
}

impl ArtifactScope {
    pub fn new(tenant: impl Into<String>, namespace: impl Into<String>) -> Result<Self, CoreError> {
        let scope = Self {
            tenant: tenant.into(),
            namespace: namespace.into(),
        };
        if scope.tenant.trim().is_empty() || scope.namespace.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact tenant and namespace are required".into(),
            });
        }
        if scope.tenant.len() > ARTIFACT_MAX_SCOPE_COMPONENT_BYTES
            || scope.namespace.len() > ARTIFACT_MAX_SCOPE_COMPONENT_BYTES
        {
            return Err(CoreError::Message {
                message: "artifact scope components exceed 128 bytes".into(),
            });
        }
        Ok(scope)
    }

    pub fn canonical(&self) -> String {
        format!("{}:{}", self.tenant, self.namespace)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.tenant.trim().is_empty() || self.namespace.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact tenant and namespace are required".into(),
            });
        }
        if self.tenant.len() > ARTIFACT_MAX_SCOPE_COMPONENT_BYTES
            || self.namespace.len() > ARTIFACT_MAX_SCOPE_COMPONENT_BYTES
        {
            return Err(CoreError::Message {
                message: "artifact scope components exceed 128 bytes".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactProducer {
    pub workflow_id: String,
    pub version: String,
    pub execution_id: String,
    pub node_id: String,
    pub attempt: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactRetention {
    pub class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactPartition {
    pub digest: String,
    pub byte_size: u64,
    pub format: String,
    #[serde(default)]
    pub statistics: BTreeMap<String, String>,
}

impl ArtifactPartition {
    pub fn validate(&self) -> Result<(), CoreError> {
        ArtifactScope::validate_digest(&self.digest, "artifact partition")?;
        if self.byte_size == 0 {
            return Err(CoreError::Message {
                message: "artifact partition byte_size must be positive".into(),
            });
        }
        if self.format.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact partition format is required".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactManifest {
    pub schema_version: u16,
    pub content_type: String,
    pub format: String,
    pub schema_fingerprint: String,
    pub partitions: Vec<ArtifactPartition>,
}

impl ArtifactManifest {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != ARTIFACT_SCHEMA_VERSION {
            return Err(CoreError::Message {
                message: format!(
                    "unsupported artifact manifest schema_version {}; expected {}",
                    self.schema_version, ARTIFACT_SCHEMA_VERSION
                ),
            });
        }
        if self.content_type.trim().is_empty() || self.format.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact content_type and format are required".into(),
            });
        }
        if !matches!(
            self.format.as_str(),
            PARQUET_FORMAT | ARROW_IPC_FORMAT | SNAPSHOT_JSON_FORMAT
        ) {
            return Err(CoreError::Message {
                message: "artifact format is unsupported".into(),
            });
        }
        if self.format == PARQUET_FORMAT && self.content_type != PARQUET_CONTENT_TYPE {
            return Err(CoreError::Message {
                message: "parquet artifacts require the parquet content type".into(),
            });
        }
        if self.format == SNAPSHOT_JSON_FORMAT && self.content_type != SNAPSHOT_JSON_CONTENT_TYPE {
            return Err(CoreError::Message {
                message: "snapshot artifacts require the snapshot JSON content type".into(),
            });
        }
        ArtifactScope::validate_digest(&self.schema_fingerprint, "artifact schema fingerprint")?;
        if self.partitions.is_empty() || self.partitions.len() > ARTIFACT_MAX_PARTS {
            return Err(CoreError::Message {
                message: "artifact manifest requires at least one partition".into(),
            });
        }
        for partition in &self.partitions {
            partition.validate()?;
            if partition.format != self.format {
                return Err(CoreError::Message {
                    message: "artifact partition format does not match manifest format".into(),
                });
            }
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<String, CoreError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|_error| CoreError::Message {
            message: format!("serialize artifact manifest: {error}", error = "<redacted>"),
        })?;
        Ok(ArtifactScope::content_hash(&bytes))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactRef {
    pub schema_version: u16,
    pub artifact_id: String,
    pub scope: ArtifactScope,
    pub digest: String,
    pub byte_size: u64,
    pub content_type: String,
    pub format: String,
    pub schema_fingerprint: String,
    pub partitions: ArtifactPartitions,
    pub producer: ArtifactProducer,
    pub retention: ArtifactRetention,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActivityRef {
    pub execution: ExecutionRef,
    pub node_id: String,
    pub attempt: u32,
}

impl ActivityRef {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.node_id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact activity node_id is required".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionArtifactProvenance {
    pub artifact_ref: ArtifactRef,
    pub digest: String,
    pub activity: ActivityRef,
    pub definition_provenance: DefinitionProvenance,
}

impl ExecutionArtifactProvenance {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.artifact_ref.validate()?;
        ArtifactScope::validate_digest(&self.digest, "artifact content digest")?;
        self.activity.validate()?;
        if self.definition_provenance.source.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact definition provenance source is required".into(),
            });
        }
        Ok(())
    }

    pub async fn verify(
        &self,
        store: &dyn ArtifactStorePort,
        context: &NodeContext,
    ) -> Result<(), CoreError> {
        self.validate()?;
        store
            .verify_content_digest(context, &self.artifact_ref, &self.digest)
            .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactAvailability {
    Available,
    Expired,
    Missing,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactResolution {
    pub reference: ArtifactRef,
    pub availability: ArtifactAvailability,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactPartitions {
    pub count: u32,
    pub manifest_digest: String,
}

impl ArtifactRef {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.schema_version != ARTIFACT_SCHEMA_VERSION {
            return Err(CoreError::Message {
                message: format!(
                    "unsupported artifact schema_version {}; expected {}",
                    self.schema_version, ARTIFACT_SCHEMA_VERSION
                ),
            });
        }
        self.scope.validate()?;
        if self.artifact_id.trim().is_empty() || !self.artifact_id.starts_with("art_") {
            return Err(CoreError::Message {
                message: "artifact_id must be an opaque art_ identifier".into(),
            });
        }
        ArtifactScope::validate_digest(&self.digest, "artifact manifest")?;
        ArtifactScope::validate_digest(&self.schema_fingerprint, "artifact schema fingerprint")?;
        ArtifactScope::validate_digest(&self.partitions.manifest_digest, "artifact manifest")?;
        if self.partitions.count == 0
            || self.partitions.count as usize > ARTIFACT_MAX_PARTS
            || self.byte_size == 0
            || self.byte_size > ARTIFACT_MAX_BYTES
        {
            return Err(CoreError::Message {
                message: "artifact partitions and byte_size must be positive".into(),
            });
        }
        if self.content_type.trim().is_empty() || self.format.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact content_type and format are required".into(),
            });
        }
        if !matches!(
            self.format.as_str(),
            PARQUET_FORMAT | ARROW_IPC_FORMAT | SNAPSHOT_JSON_FORMAT
        ) {
            return Err(CoreError::Message {
                message: "artifact format is unsupported".into(),
            });
        }
        if self.format == PARQUET_FORMAT && self.content_type != PARQUET_CONTENT_TYPE
            || self.format == SNAPSHOT_JSON_FORMAT
                && self.content_type != SNAPSHOT_JSON_CONTENT_TYPE
        {
            return Err(CoreError::Message {
                message: "artifact content_type does not match its format".into(),
            });
        }
        if self.format == PARQUET_FORMAT && self.content_type != PARQUET_CONTENT_TYPE {
            return Err(CoreError::Message {
                message: "parquet artifacts require the parquet content type".into(),
            });
        }
        Ok(())
    }

    pub fn is_parquet(&self) -> bool {
        self.format == "parquet" && self.content_type == PARQUET_CONTENT_TYPE
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactWriteMetadata {
    pub scope: ArtifactScope,
    pub content_type: String,
    pub format: String,
    pub schema_fingerprint: String,
    pub producer: ArtifactProducer,
    pub retention: ArtifactRetention,
    pub idempotency_key: String,
    pub max_bytes: u64,
    pub max_parts: u32,
}

impl ArtifactWriteMetadata {
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        if self.idempotency_key.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact idempotency_key is required".into(),
            });
        }
        if self.max_bytes == 0
            || self.max_bytes > ARTIFACT_MAX_BYTES
            || self.max_parts == 0
            || self.max_parts as usize > ARTIFACT_MAX_PARTS
        {
            return Err(CoreError::Message {
                message: "artifact max_bytes and max_parts must be positive".into(),
            });
        }
        if !matches!(
            self.format.as_str(),
            PARQUET_FORMAT | ARROW_IPC_FORMAT | SNAPSHOT_JSON_FORMAT
        ) {
            return Err(CoreError::Message {
                message: "artifact format is unsupported".into(),
            });
        }
        if self.format == PARQUET_FORMAT && self.content_type != PARQUET_CONTENT_TYPE
            || self.format == SNAPSHOT_JSON_FORMAT
                && self.content_type != SNAPSHOT_JSON_CONTENT_TYPE
        {
            return Err(CoreError::Message {
                message: "artifact content_type does not match its format".into(),
            });
        }
        ArtifactScope::validate_digest(&self.schema_fingerprint, "artifact schema fingerprint")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactWriteHandle {
    pub handle_id: String,
    pub scope: ArtifactScope,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactPart {
    pub digest: String,
    pub byte_size: u64,
    pub ordinal: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArtifactOwner {
    pub kind: String,
    pub id: String,
}

impl ArtifactOwner {
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Result<Self, CoreError> {
        let owner = Self {
            kind: kind.into(),
            id: id.into(),
        };
        if owner.kind.trim().is_empty() || owner.id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact owner kind and id are required".into(),
            });
        }
        Ok(owner)
    }
}

impl ArtifactScope {
    pub fn content_hash(bytes: &[u8]) -> String {
        let digest = Sha256::digest(bytes);
        format!("sha256:{}", hex::encode(digest))
    }

    pub fn stable_artifact_id(
        scope: &ArtifactScope,
        manifest_digest: &str,
        idempotency_key: &str,
    ) -> Result<String, CoreError> {
        if idempotency_key.trim().is_empty() {
            return Err(CoreError::Message {
                message: "artifact idempotency_key is required".into(),
            });
        }
        let canonical = format!(
            "{}\n{}\n{}",
            scope.canonical(),
            manifest_digest,
            idempotency_key
        );
        let digest = Sha256::digest(canonical.as_bytes());
        Ok(format!("art_{}", hex::encode(digest)))
    }

    fn validate_digest(value: &str, label: &str) -> Result<(), CoreError> {
        if !value.starts_with("sha256:")
            || value.len() != "sha256:".len() + 64
            || !value["sha256:".len()..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(CoreError::Message {
                message: format!("{label} must be sha256:<64 hex chars>"),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures::stream::iter as StreamIter;
    use std::sync::Mutex;

    use crate::domain::context::ExecutionRef;
    use crate::domain::workflow::DefinitionProvenance;
    use crate::ports::artifact::{
        ARROW_IPC_FORMAT, ARTIFACT_MAX_BYTES, ARTIFACT_MAX_PARTS,
        ARTIFACT_MAX_SCOPE_COMPONENT_BYTES, ARTIFACT_SCHEMA_VERSION, ActivityRef,
        ArtifactAvailability, ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartition,
        ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactResolution, ArtifactRetention,
        ArtifactScope, ArtifactStorePort, ArtifactStream, ArtifactWriteHandle,
        ArtifactWriteMetadata, BTreeMap, CoreError, ExecutionArtifactProvenance, NodeContext,
        PARQUET_CONTENT_TYPE, PARQUET_FORMAT, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
        async_trait,
    };

    #[derive(Default)]
    struct RecordingStore {
        content: Mutex<Vec<u8>>,
        pinned: Mutex<Vec<String>>,
        released: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl ArtifactStorePort for RecordingStore {
        async fn begin_write(
            &self,
            _context: &NodeContext,
            metadata: ArtifactWriteMetadata,
        ) -> Result<ArtifactWriteHandle, CoreError> {
            metadata.validate()?;
            Ok(ArtifactWriteHandle {
                handle_id: "handle-1".into(),
                scope: metadata.scope,
            })
        }

        async fn write_part(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
            bytes: Vec<u8>,
        ) -> Result<ArtifactPart, CoreError> {
            *self.content.lock().expect("content") = bytes.clone();
            Ok(ArtifactPart {
                digest: ArtifactScope::content_hash(&bytes),
                byte_size: bytes.len() as u64,
                ordinal: 0,
            })
        }

        async fn finish_write(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
            manifest: ArtifactManifest,
        ) -> Result<ArtifactRef, CoreError> {
            manifest.validate()?;
            Ok(reference())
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
            let content = self.content.lock().expect("content").clone();
            Ok(Box::pin(StreamIter([Ok(content)])))
        }

        async fn describe(
            &self,
            _context: &NodeContext,
            reference: &ArtifactRef,
        ) -> Result<ArtifactRef, CoreError> {
            Ok(reference.clone())
        }

        async fn pin(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
            owner: ArtifactOwner,
        ) -> Result<(), CoreError> {
            self.pinned.lock().expect("pinned").push(owner.id);
            Ok(())
        }

        async fn release(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
            owner: ArtifactOwner,
        ) -> Result<(), CoreError> {
            self.released.lock().expect("released").push(owner.id);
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

    fn digest(seed: &str) -> String {
        ArtifactScope::content_hash(seed.as_bytes())
    }

    fn scope() -> ArtifactScope {
        ArtifactScope::new("acme", "orders").expect("scope")
    }

    fn partition() -> ArtifactPartition {
        ArtifactPartition {
            digest: digest("partition"),
            byte_size: 128,
            format: PARQUET_FORMAT.into(),
            statistics: BTreeMap::from([("rows".to_string(), "10".to_string())]),
        }
    }

    fn manifest() -> ArtifactManifest {
        ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: PARQUET_CONTENT_TYPE.into(),
            format: PARQUET_FORMAT.into(),
            schema_fingerprint: digest("schema"),
            partitions: vec![partition()],
        }
    }

    fn reference() -> ArtifactRef {
        ArtifactRef {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            artifact_id: "art_1".into(),
            scope: scope(),
            digest: digest("manifest"),
            byte_size: 128,
            content_type: PARQUET_CONTENT_TYPE.into(),
            format: PARQUET_FORMAT.into(),
            schema_fingerprint: digest("schema"),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: digest("manifest"),
            },
            producer: ArtifactProducer::default(),
            retention: ArtifactRetention {
                class: "standard".into(),
                expires_at: None,
            },
        }
    }

    fn write_metadata() -> ArtifactWriteMetadata {
        ArtifactWriteMetadata {
            scope: scope(),
            content_type: PARQUET_CONTENT_TYPE.into(),
            format: PARQUET_FORMAT.into(),
            schema_fingerprint: digest("schema"),
            producer: ArtifactProducer::default(),
            retention: ArtifactRetention {
                class: "standard".into(),
                expires_at: None,
            },
            idempotency_key: "key-1".into(),
            max_bytes: 1_024,
            max_parts: 4,
        }
    }

    #[tokio::test]
    async fn the_default_resolve_reports_the_described_reference_as_available() {
        // Arrange
        let store = RecordingStore::default();
        let context = NodeContext::new();

        // Act
        let resolution = store
            .resolve(&context, &reference())
            .await
            .expect("resolution");

        // Assert
        assert_eq!(resolution.availability, ArtifactAvailability::Available);
        assert_eq!(resolution.reference.artifact_id, "art_1");
    }

    #[tokio::test]
    async fn the_default_promote_pin_pins_the_execution_before_releasing_the_writer() {
        // Arrange
        let store = RecordingStore::default();
        let context = NodeContext::new();
        let writer = ArtifactOwner::new("write", "handle-1").expect("owner");
        let execution = ArtifactOwner::new("execution", "exec-1").expect("owner");

        // Act
        store
            .promote_pin(&context, &reference(), writer, execution)
            .await
            .expect("promotes");

        // Assert
        assert_eq!(
            *store.pinned.lock().expect("pinned"),
            vec!["exec-1".to_string()]
        );
        assert_eq!(
            *store.released.lock().expect("released"),
            vec!["handle-1".to_string()]
        );
    }

    #[tokio::test]
    async fn the_store_round_trips_a_write_through_its_handle() {
        // Arrange
        let store = RecordingStore::default();
        let context = NodeContext::new();

        // Act
        let handle = store
            .begin_write(&context, write_metadata())
            .await
            .expect("handle");
        let part = store
            .write_part(&context, &handle, b"payload".to_vec())
            .await
            .expect("part");
        let written = store
            .finish_write(&context, &handle, manifest())
            .await
            .expect("reference");
        let cancelled = store.cancel_write(&context, &handle).await;
        let collected = store.collect_garbage(&context, "now").await.expect("gc");

        // Assert
        assert_eq!(handle.handle_id, "handle-1");
        assert_eq!(part.byte_size, 7);
        assert_eq!(written.artifact_id, "art_1");
        assert!(cancelled.is_ok());
        assert_eq!(collected, 0);
    }

    #[tokio::test]
    async fn content_digest_verifies_exact_stored_bytes_and_detects_tampering() {
        let store = RecordingStore::default();
        let context = NodeContext::new();
        let mut reference = reference();
        reference.byte_size = 7;
        *store.content.lock().expect("content") = b"payload".to_vec();
        let provenance = ExecutionArtifactProvenance {
            artifact_ref: reference.clone(),
            digest: ArtifactScope::content_hash(b"payload"),
            activity: ActivityRef {
                execution: ExecutionRef::new("execution", "run-0").expect("execution"),
                node_id: "load".into(),
                attempt: 1,
            },
            definition_provenance: DefinitionProvenance::local(),
        };

        let digest = store
            .content_digest(&context, &reference)
            .await
            .expect("digest");
        let verified = provenance.verify(&store, &context).await;
        *store.content.lock().expect("content") = b"payloAd".to_vec();
        let tampered = provenance.verify(&store, &context).await;

        assert_eq!(digest, ArtifactScope::content_hash(b"payload"));
        assert!(verified.is_ok());
        assert!(tampered.is_err());
    }

    #[tokio::test]
    async fn content_digest_rejects_a_missing_object() {
        let store = RecordingStore::default();
        let context = NodeContext::new();
        let reference = reference();

        let result = store.content_digest(&context, &reference).await;

        assert!(result.is_err());
    }

    #[test]
    fn a_scope_needs_both_components_within_their_byte_budget() {
        // Arrange
        let oversized = "x".repeat(ARTIFACT_MAX_SCOPE_COMPONENT_BYTES + 1);

        // Act
        let valid = ArtifactScope::new("acme", "orders");
        let blank_tenant = ArtifactScope::new("  ", "orders");
        let blank_namespace = ArtifactScope::new("acme", " ");
        let long_tenant = ArtifactScope::new(oversized.clone(), "orders");
        let long_namespace = ArtifactScope::new("acme", oversized);

        // Assert
        assert_eq!(valid.expect("scope").canonical(), "acme:orders");
        assert!(blank_tenant.is_err());
        assert!(blank_namespace.is_err());
        assert!(long_tenant.is_err());
        assert!(long_namespace.is_err());
    }

    #[test]
    fn a_scope_revalidates_the_same_rules_after_deserialization() {
        // Arrange
        let blank = ArtifactScope {
            tenant: " ".into(),
            namespace: "orders".into(),
        };
        let long = ArtifactScope {
            tenant: "acme".into(),
            namespace: "x".repeat(ARTIFACT_MAX_SCOPE_COMPONENT_BYTES + 1),
        };

        // Act
        let accepted = scope().validate();
        let blank_result = blank.validate();
        let long_result = long.validate();

        // Assert
        assert!(accepted.is_ok());
        assert!(blank_result.is_err());
        assert!(long_result.is_err());
    }

    #[test]
    fn a_partition_needs_a_digest_a_size_and_a_format() {
        // Arrange
        let bad_digest = ArtifactPartition {
            digest: "sha1:abc".into(),
            ..partition()
        };
        let empty = ArtifactPartition {
            byte_size: 0,
            ..partition()
        };
        let formatless = ArtifactPartition {
            format: "  ".into(),
            ..partition()
        };

        // Act
        let results = [
            partition().validate(),
            bad_digest.validate(),
            empty.validate(),
            formatless.validate(),
        ];

        // Assert
        assert!(results[0].is_ok());
        assert!(results[1..].iter().all(Result::is_err));
    }

    #[test]
    fn a_manifest_rejects_every_shape_the_contract_forbids() {
        // Arrange
        let cases = [
            ArtifactManifest {
                schema_version: ARTIFACT_SCHEMA_VERSION + 1,
                ..manifest()
            },
            ArtifactManifest {
                content_type: "  ".into(),
                ..manifest()
            },
            ArtifactManifest {
                format: "csv".into(),
                ..manifest()
            },
            ArtifactManifest {
                content_type: "application/json".into(),
                ..manifest()
            },
            ArtifactManifest {
                schema_fingerprint: "nope".into(),
                ..manifest()
            },
            ArtifactManifest {
                partitions: Vec::new(),
                ..manifest()
            },
            ArtifactManifest {
                partitions: vec![ArtifactPartition {
                    format: ARROW_IPC_FORMAT.into(),
                    ..partition()
                }],
                ..manifest()
            },
        ];

        // Act
        let accepted = manifest().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 7]);
    }

    #[test]
    fn an_arrow_manifest_does_not_need_the_parquet_content_type() {
        // Arrange
        let arrow = ArtifactManifest {
            content_type: "application/vnd.apache.arrow.stream".into(),
            format: ARROW_IPC_FORMAT.into(),
            partitions: vec![ArtifactPartition {
                format: ARROW_IPC_FORMAT.into(),
                ..partition()
            }],
            ..manifest()
        };

        // Act
        let result = arrow.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_manifest_digest_is_stable_and_refuses_an_invalid_manifest() {
        // Arrange
        let valid = manifest();
        let invalid = ArtifactManifest {
            partitions: Vec::new(),
            ..manifest()
        };

        // Act
        let first = valid.digest().expect("digest");
        let again = valid.digest().expect("digest");
        let refused = invalid.digest();

        // Assert
        assert_eq!(first, again);
        assert!(first.starts_with("sha256:"));
        assert!(refused.is_err());
    }

    #[test]
    fn a_reference_rejects_every_shape_the_contract_forbids() {
        // Arrange
        let cases = [
            ArtifactRef {
                schema_version: ARTIFACT_SCHEMA_VERSION + 1,
                ..reference()
            },
            ArtifactRef {
                scope: ArtifactScope::default(),
                ..reference()
            },
            ArtifactRef {
                artifact_id: "blob_1".into(),
                ..reference()
            },
            ArtifactRef {
                digest: "nope".into(),
                ..reference()
            },
            ArtifactRef {
                schema_fingerprint: "nope".into(),
                ..reference()
            },
            ArtifactRef {
                partitions: ArtifactPartitions {
                    count: 1,
                    manifest_digest: "nope".into(),
                },
                ..reference()
            },
            ArtifactRef {
                partitions: ArtifactPartitions {
                    count: 0,
                    manifest_digest: digest("manifest"),
                },
                ..reference()
            },
            ArtifactRef {
                byte_size: 0,
                ..reference()
            },
            ArtifactRef {
                byte_size: ARTIFACT_MAX_BYTES + 1,
                ..reference()
            },
            ArtifactRef {
                content_type: "  ".into(),
                ..reference()
            },
            ArtifactRef {
                format: "csv".into(),
                ..reference()
            },
            ArtifactRef {
                content_type: "application/json".into(),
                ..reference()
            },
        ];

        // Act
        let accepted = reference().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 12]);
    }

    #[test]
    fn only_a_parquet_reference_reports_itself_as_parquet() {
        // Arrange
        let parquet = reference();
        let arrow = ArtifactRef {
            content_type: "application/vnd.apache.arrow.stream".into(),
            format: ARROW_IPC_FORMAT.into(),
            ..reference()
        };

        // Act
        let is_parquet = parquet.is_parquet();
        let is_arrow = arrow.is_parquet();

        // Assert
        assert!(is_parquet);
        assert!(!is_arrow);
    }

    #[test]
    fn a_snapshot_json_artifact_uses_its_additive_contract_format() {
        // Arrange
        let snapshot_manifest = ArtifactManifest {
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            partitions: vec![ArtifactPartition {
                format: SNAPSHOT_JSON_FORMAT.into(),
                ..partition()
            }],
            ..manifest()
        };
        let snapshot_reference = ArtifactRef {
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            ..reference()
        };
        let snapshot_metadata = ArtifactWriteMetadata {
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            ..write_metadata()
        };

        // Act
        let manifest_valid = snapshot_manifest.validate();
        let reference_valid = snapshot_reference.validate();
        let metadata_valid = snapshot_metadata.validate();

        // Assert
        assert!(manifest_valid.is_ok());
        assert!(reference_valid.is_ok());
        assert!(metadata_valid.is_ok());
    }

    #[test]
    fn write_metadata_bounds_its_budget_and_its_format() {
        // Arrange
        let cases = [
            ArtifactWriteMetadata {
                scope: ArtifactScope::default(),
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                idempotency_key: "  ".into(),
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                max_bytes: 0,
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                max_bytes: ARTIFACT_MAX_BYTES + 1,
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                max_parts: 0,
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                max_parts: ARTIFACT_MAX_PARTS as u32 + 1,
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                format: "csv".into(),
                ..write_metadata()
            },
            ArtifactWriteMetadata {
                schema_fingerprint: "nope".into(),
                ..write_metadata()
            },
        ];

        // Act
        let accepted = write_metadata().validate();
        let rejected = cases.each_ref().map(|case| case.validate().is_err());

        // Assert
        assert!(accepted.is_ok());
        assert_eq!(rejected, [true; 8]);
    }

    #[test]
    fn an_owner_needs_a_kind_and_an_id() {
        // Arrange
        let pairs = [("node", "charge"), ("  ", "charge"), ("node", " ")];

        // Act
        let results = pairs.map(|(kind, id)| ArtifactOwner::new(kind, id).is_ok());

        // Assert
        assert_eq!(results, [true, false, false]);
    }

    #[test]
    fn a_stable_artifact_id_is_deterministic_and_needs_an_idempotency_key() {
        // Arrange
        let scope = scope();
        let manifest_digest = digest("manifest");

        // Act
        let first = ArtifactScope::stable_artifact_id(&scope, &manifest_digest, "key-1")
            .expect("artifact id");
        let again = ArtifactScope::stable_artifact_id(&scope, &manifest_digest, "key-1")
            .expect("artifact id");
        let other = ArtifactScope::stable_artifact_id(&scope, &manifest_digest, "key-2")
            .expect("artifact id");
        let without_key = ArtifactScope::stable_artifact_id(&scope, &manifest_digest, "  ");

        // Assert
        assert_eq!(first, again);
        assert_ne!(first, other);
        assert!(first.starts_with("art_"));
        assert!(without_key.is_err());
    }

    #[test]
    fn a_digest_must_be_sha256_with_sixty_four_hex_characters() {
        // Arrange
        let values = [
            digest("ok"),
            "md5:abc".to_string(),
            format!("sha256:{}", "a".repeat(63)),
            format!("sha256:{}", "z".repeat(64)),
        ];

        // Act
        let results = values
            .each_ref()
            .map(|value| ArtifactScope::validate_digest(value, "digest").is_ok());

        // Assert
        assert_eq!(results, [true, false, false, false]);
    }

    #[test]
    fn the_wire_form_of_a_resolution_names_its_availability() {
        // Arrange
        let resolution = ArtifactResolution {
            reference: reference(),
            availability: ArtifactAvailability::Expired,
        };

        // Act
        let encoded = serde_json::to_value(&resolution).expect("serializes");
        let decoded: ArtifactResolution = serde_json::from_value(encoded.clone()).expect("decodes");

        // Assert
        assert_eq!(encoded["availability"], "expired");
        assert_eq!(decoded.availability, ArtifactAvailability::Expired);
        assert_eq!(decoded.reference.artifact_id, "art_1");
    }

    #[test]
    fn a_write_handle_and_a_part_round_trip_through_their_camel_case_wire() {
        // Arrange
        let handle = ArtifactWriteHandle {
            handle_id: "handle-1".into(),
            scope: scope(),
        };
        let part = ArtifactPart {
            digest: digest("part"),
            byte_size: 64,
            ordinal: 2,
        };

        // Act
        let handle_wire = serde_json::to_value(&handle).expect("serializes");
        let part_wire = serde_json::to_value(&part).expect("serializes");
        let decoded: ArtifactPart = serde_json::from_value(part_wire.clone()).expect("decodes");

        // Assert
        assert_eq!(handle_wire["handleId"], "handle-1");
        assert_eq!(part_wire["byteSize"], 64);
        assert_eq!(decoded.ordinal, 2);
    }
}
