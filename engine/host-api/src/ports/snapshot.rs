use crate::domain::context::{ExecutionRef, NodeContext, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowStatus;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::error::Error as ErrorError;
use std::fmt::Display as FmtDisplay;
use std::fmt::Formatter as FmtFormatter;
use std::fmt::Result as FmtResult;

use crate::ports::{ArtifactRef, BlobRef};
pub const SNAPSHOT_FORMAT_VERSION: i32 = 1;
pub const ARCHIVE_MANIFEST_VERSION: u32 = 1;
pub const ARCHIVE_MANIFEST_FORMAT: &str = "flektor.archive/v1";
pub const ARCHIVE_OBJECT_MAX_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotOrigin {
    pub namespace: String,
    pub environment: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotEntry {
    pub execution: ExecutionRef,
    pub status: WorkflowStatus,
    pub min_revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_sequence: Option<u64>,
    pub checksum: String,
    pub bytes: u64,
    #[serde(default)]
    pub blob_refs: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotManifest {
    pub snapshot_id: String,
    pub format_version: i32,
    pub schema_version: i32,
    pub engine_version: Version,
    pub engine_semantics: Version,
    pub origin: SnapshotOrigin,
    pub created_at: DateTime<Utc>,
    pub selection: SnapshotSelection,
    pub entries: Vec<SnapshotEntry>,
    pub checksum: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveObject {
    pub ordinal: u32,
    pub artifact: ArtifactRef,
    pub bytes: u64,
    pub sha256: String,
    pub first_sequence: u64,
    pub last_sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArchiveManifest {
    pub format: String,
    pub version: u32,
    pub archive_id: String,
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub terminal_status: WorkflowStatus,
    pub definition_id: String,
    pub definition_version: String,
    pub definition_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redaction_version: Option<u16>,
    pub journal_start: u64,
    pub journal_end: u64,
    pub schema_version: i32,
    pub engine_version: Version,
    pub engine_semantics: Version,
    pub created_at: DateTime<Utc>,
    pub objects: Vec<ArchiveObject>,
    pub checksum: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ArchiveManifestError {
    UnsupportedVersion { found: u32, supported: u32 },
    InvalidManifest,
    ChecksumMismatch,
}

impl FmtDisplay for ArchiveManifestError {
    fn fmt(&self, formatter: &mut FmtFormatter<'_>) -> FmtResult {
        match self {
            Self::UnsupportedVersion { found, supported } => write!(
                formatter,
                "archive manifest version {found} is unsupported; supported version is {supported}"
            ),
            Self::InvalidManifest => formatter.write_str("archive manifest is invalid"),
            Self::ChecksumMismatch => formatter.write_str("archive manifest checksum is invalid"),
        }
    }
}

impl ErrorError for ArchiveManifestError {}

impl ArchiveManifest {
    pub fn seal(&mut self) -> Result<(), ArchiveManifestError> {
        self.checksum = self.calculate_checksum()?;
        Ok(())
    }

    pub fn calculate_checksum(&self) -> Result<String, ArchiveManifestError> {
        let bytes = serde_json::to_vec(&ArchiveManifestChecksum::from(self))
            .map_err(|_| ArchiveManifestError::InvalidManifest)?;
        let digest = sha2::Sha256::digest(bytes);
        Ok(format!("sha256:{}", hex::encode(digest)))
    }

    pub fn validate(&self) -> Result<(), ArchiveManifestError> {
        if self.version != ARCHIVE_MANIFEST_VERSION {
            return Err(ArchiveManifestError::UnsupportedVersion {
                found: self.version,
                supported: ARCHIVE_MANIFEST_VERSION,
            });
        }
        if self.format != ARCHIVE_MANIFEST_FORMAT {
            return Err(ArchiveManifestError::InvalidManifest);
        }
        self.scope
            .validate()
            .map_err(|_| ArchiveManifestError::InvalidManifest)?;
        self.execution
            .validate()
            .map_err(|_| ArchiveManifestError::InvalidManifest)?;
        if self.archive_id.trim().is_empty()
            || self.definition_id.trim().is_empty()
            || self.definition_version.trim().is_empty()
            || self.schema_version <= 0
            || !self.terminal_status.is_terminal()
            || self.journal_start > self.journal_end
            || self.objects.is_empty()
            || self.objects.len() > 10_000
            || !Self::valid_digest(&self.definition_digest)
        {
            return Err(ArchiveManifestError::InvalidManifest);
        }
        let mut next_sequence = self.journal_start;
        for (index, object) in self.objects.iter().enumerate() {
            object
                .artifact
                .validate()
                .map_err(|_| ArchiveManifestError::InvalidManifest)?;
            if usize::try_from(object.ordinal).ok() != Some(index)
                || object.bytes == 0
                || object.bytes > ARCHIVE_OBJECT_MAX_BYTES
                || object.bytes != object.artifact.byte_size
                || object.first_sequence != next_sequence
                || object.first_sequence > object.last_sequence
                || object.first_sequence < self.journal_start
                || object.last_sequence > self.journal_end
                || !Self::valid_digest(&object.sha256)
            {
                return Err(ArchiveManifestError::InvalidManifest);
            }
            next_sequence = object
                .last_sequence
                .checked_add(1)
                .ok_or(ArchiveManifestError::InvalidManifest)?;
        }
        if next_sequence != self.journal_end.saturating_add(1) {
            return Err(ArchiveManifestError::InvalidManifest);
        }
        if self.checksum != self.calculate_checksum()? {
            return Err(ArchiveManifestError::ChecksumMismatch);
        }
        Ok(())
    }

    fn valid_digest(value: &str) -> bool {
        value.starts_with("sha256:")
            && value.len() == "sha256:".len() + 64
            && value["sha256:".len()..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ArchiveManifestChecksum<'a> {
    format: &'a str,
    version: u32,
    archive_id: &'a str,
    scope: &'a ProductScope,
    execution: &'a ExecutionRef,
    terminal_status: WorkflowStatus,
    definition_id: &'a str,
    definition_version: &'a str,
    definition_digest: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    redaction_version: Option<u16>,
    journal_start: u64,
    journal_end: u64,
    schema_version: i32,
    engine_version: &'a Version,
    engine_semantics: &'a Version,
    created_at: DateTime<Utc>,
    objects: &'a [ArchiveObject],
}

impl<'a> From<&'a ArchiveManifest> for ArchiveManifestChecksum<'a> {
    fn from(manifest: &'a ArchiveManifest) -> Self {
        Self {
            format: &manifest.format,
            version: manifest.version,
            archive_id: &manifest.archive_id,
            scope: &manifest.scope,
            execution: &manifest.execution,
            terminal_status: manifest.terminal_status,
            definition_id: &manifest.definition_id,
            definition_version: &manifest.definition_version,
            definition_digest: &manifest.definition_digest,
            redaction_version: manifest.redaction_version,
            journal_start: manifest.journal_start,
            journal_end: manifest.journal_end,
            schema_version: manifest.schema_version,
            engine_version: &manifest.engine_version,
            engine_semantics: &manifest.engine_semantics,
            created_at: manifest.created_at,
            objects: &manifest.objects,
        }
    }
}

impl SnapshotManifest {
    pub fn total_bytes(&self) -> u64 {
        self.entries.iter().map(|entry| entry.bytes).sum()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotSelection {
    pub executions: Vec<ExecutionRef>,
}

impl SnapshotSelection {
    pub fn executions(executions: Vec<ExecutionRef>) -> Self {
        Self { executions }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotPayload {
    pub execution: ExecutionRef,
    pub bytes: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotReference {
    pub manifest: SnapshotManifest,
    pub payloads: Vec<SnapshotPayload>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ValidationVerdict {
    Valid,
    ValidWithWarnings,
    Invalid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum ValidationIssue {
    ChecksumMismatch {
        execution: ExecutionRef,
        expected: String,
        actual: String,
    },
    SchemaTooNew {
        found: i32,
        supported: i32,
    },
    SchemaMigratable {
        found: i32,
        target: i32,
    },
    OriginMismatch {
        expected: String,
        found: String,
    },
    MissingBlob {
        hash: String,
    },
    JournalGap {
        execution: ExecutionRef,
        from: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationReport {
    pub verdict: ValidationVerdict,
    pub checked_entries: usize,
    pub issues: Vec<ValidationIssue>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ImportPolicy {
    SkipExisting,
    OverwriteIfNewer,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportFailure {
    pub execution: ExecutionRef,
    pub reason: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportReport {
    pub imported: usize,
    pub skipped: usize,
    pub failed: Vec<ImportFailure>,
}

#[async_trait]
pub trait SnapshotRepositoryPort: Send + Sync {
    async fn export(
        &self,
        context: &NodeContext,
        selection: SnapshotSelection,
    ) -> Result<SnapshotReference, CoreError>;

    async fn list(
        &self,
        context: &NodeContext,
        filter: SnapshotFilter,
    ) -> Result<Vec<SnapshotReference>, CoreError>;

    async fn validate(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
    ) -> Result<ValidationReport, CoreError>;

    async fn import(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError>;
}

impl SnapshotManifest {
    pub fn manifest_checksum(manifest: &SnapshotManifest) -> Result<String, CoreError> {
        let mut value = serde_json::to_value(manifest).map_err(|_error| CoreError::Store {
            reason: format!("serialize snapshot manifest: {error}", error = "<redacted>"),
        })?;
        value["checksum"] = serde_json::Value::Null;
        let bytes = serde_json::to_vec(&value).map_err(|_error| CoreError::Store {
            reason: format!("serialize snapshot checksum: {error}", error = "<redacted>"),
        })?;
        Ok(BlobRef::content_hash(&bytes))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::ports::snapshot::{
        ARCHIVE_MANIFEST_FORMAT, ARCHIVE_MANIFEST_VERSION, ArchiveManifest, ArchiveManifestError,
        ArchiveObject, ExecutionRef, SNAPSHOT_FORMAT_VERSION, SnapshotEntry, SnapshotFilter,
        SnapshotManifest, SnapshotOrigin, SnapshotSelection, Utc, Version, WorkflowStatus,
    };
    use crate::ports::{
        ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope,
        SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT,
    };

    fn execution() -> ExecutionRef {
        ExecutionRef::new("execution", "run").expect("execution")
    }

    fn manifest() -> SnapshotManifest {
        SnapshotManifest {
            snapshot_id: "snapshot".into(),
            format_version: SNAPSHOT_FORMAT_VERSION,
            schema_version: 1,
            engine_version: Version::new(1, 0, 0),
            engine_semantics: Version::new(1, 0, 0),
            origin: SnapshotOrigin {
                namespace: "acme".into(),
                environment: "test".into(),
                fingerprint: Some("fp".into()),
            },
            created_at: Utc::now(),
            selection: SnapshotSelection::executions(vec![execution()]),
            entries: vec![SnapshotEntry {
                execution: execution(),
                status: WorkflowStatus::Running,
                min_revision: 1,
                last_event_sequence: Some(2),
                checksum: "checksum".into(),
                bytes: 10,
                blob_refs: vec!["blob".into()],
            }],
            checksum: "ignored".into(),
        }
    }

    fn archive_manifest() -> ArchiveManifest {
        let scope = ArtifactScope::new("acme", "workflow").expect("artifact scope");
        let checksum = "sha256:".to_owned() + &"a".repeat(64);
        let mut manifest = ArchiveManifest {
            format: ARCHIVE_MANIFEST_FORMAT.into(),
            version: ARCHIVE_MANIFEST_VERSION,
            archive_id: "arc_opaque".into(),
            scope: ProductScope::default(),
            execution: execution(),
            terminal_status: WorkflowStatus::Succeeded,
            definition_id: "workflow".into(),
            definition_version: "1.0.0".into(),
            definition_digest: checksum.clone(),
            redaction_version: None,
            journal_start: 1,
            journal_end: 1,
            schema_version: 1,
            engine_version: Version::new(1, 0, 0),
            engine_semantics: Version::new(1, 0, 0),
            created_at: Utc::now(),
            objects: vec![ArchiveObject {
                ordinal: 0,
                artifact: ArtifactRef {
                    schema_version: 1,
                    artifact_id: "art_opaque".into(),
                    scope,
                    digest: checksum.clone(),
                    byte_size: 10,
                    content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
                    format: SNAPSHOT_JSON_FORMAT.into(),
                    schema_fingerprint: checksum.clone(),
                    partitions: ArtifactPartitions {
                        count: 1,
                        manifest_digest: checksum.clone(),
                    },
                    producer: ArtifactProducer::default(),
                    retention: ArtifactRetention::default(),
                },
                bytes: 10,
                sha256: checksum,
                first_sequence: 1,
                last_sequence: 1,
            }],
            checksum: String::new(),
        };
        manifest.seal().expect("seal archive manifest");
        manifest
    }

    #[test]
    fn snapshot_manifest_counts_bytes_and_hashes_without_its_checksum() {
        // Arrange
        let manifest = manifest();

        // Act
        let bytes = manifest.total_bytes();
        let checksum = SnapshotManifest::manifest_checksum(&manifest).expect("checksum");

        // Assert
        assert_eq!(bytes, 10);
        assert!(checksum.starts_with("sha256:"));
        assert_eq!(checksum.len(), 71);
    }

    #[test]
    fn snapshot_selection_and_filter_use_the_expected_defaults() {
        // Arrange
        let selection = SnapshotSelection::executions(vec![execution()]);
        let filter = SnapshotFilter::default();

        // Act
        let encoded = serde_json::to_value(&selection).expect("serialize");
        let filter_wire = serde_json::to_value(filter).expect("serialize");

        // Assert
        assert_eq!(selection.executions.len(), 1);
        assert_eq!(encoded["executions"].as_array().map(Vec::len), Some(1));
        assert_eq!(filter_wire, serde_json::json!({}));
    }

    #[test]
    fn archive_manifest_is_verifiable_without_host_state() {
        // Arrange
        let manifest = archive_manifest();
        let encoded = serde_json::to_vec(&manifest).expect("serialize archive manifest");

        // Act
        let decoded: ArchiveManifest = serde_json::from_slice(&encoded).expect("decode manifest");
        let result = decoded.validate();

        // Assert
        assert!(result.is_ok());
        assert_eq!(
            decoded.calculate_checksum().expect("checksum"),
            decoded.checksum
        );
    }

    #[test]
    fn unsupported_archive_manifest_version_returns_a_typed_error() {
        // Arrange
        let mut manifest = archive_manifest();
        manifest.version = ARCHIVE_MANIFEST_VERSION + 1;

        // Act
        let result = manifest.validate();

        // Assert
        assert_eq!(
            result,
            Err(ArchiveManifestError::UnsupportedVersion {
                found: ARCHIVE_MANIFEST_VERSION + 1,
                supported: ARCHIVE_MANIFEST_VERSION,
            })
        );
    }

    #[test]
    fn unsupported_legacy_archive_manifest_fixture_is_rejected_with_a_typed_error() {
        // Arrange
        let manifest: ArchiveManifest = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/fixtures/archive-manifest-v0-unsupported.json"
        ))
        .expect("decode legacy archive manifest fixture");

        // Act
        let result = manifest.validate();

        // Assert
        assert_eq!(
            result,
            Err(ArchiveManifestError::UnsupportedVersion {
                found: 0,
                supported: ARCHIVE_MANIFEST_VERSION,
            })
        );
    }
}
