use async_trait::async_trait;
use clap::{Args, Subcommand, ValueEnum};
use flektor_contracts::ports::{
    ImportPolicy, ImportReport, SnapshotFilter, SnapshotReference, SnapshotRepositoryPort,
};
use flektor_runtime::composition::internal::{
    CoreError, ExecutionRef, ExecutionReplay, NodeContext, SnapshotArtifactStore,
    SnapshotRepository, SnapshotSource, SnapshotSourceRecord,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::create_dir_all as FsCreateDirAll;
use std::fs::read as FsRead;
use std::fs::read_dir as FsReadDir;
use std::fs::remove_file as FsRemoveFile;
use std::fs::rename as FsRename;
use std::fs::write as FsWrite;
use std::io::ErrorKind as IoErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

use crate::context::{ResolvedContext, TargetKind};
use crate::operation_error::OperationError;

#[derive(Clone, Debug, Subcommand)]
pub enum SnapshotCommand {
    /// Export the history of an execution
    Export {
        /// Execution identifier, or @latest
        execution_id: String,
        /// File to write [default: standard output]
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Check a snapshot or an exported history
    Verify {
        /// File to check
        path: PathBuf,
    },
    /// Copy a snapshot into the local data directory
    Import(SnapshotImportArgs),
}

impl SnapshotCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Export { .. } => "snapshot export",
            Self::Verify { .. } => "snapshot verify",
            Self::Import(_) => "snapshot import",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct SnapshotImportArgs {
    /// Snapshot file
    pub path: PathBuf,
    /// What to do when the snapshot already exists
    #[arg(long, value_enum, default_value_t = SnapshotImportPolicy::SkipExisting)]
    pub policy: SnapshotImportPolicy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SnapshotImportPolicy {
    SkipExisting,
    OverwriteIfNewer,
}

struct EmptySnapshotSource;

#[async_trait]
impl SnapshotSource for EmptySnapshotSource {
    async fn load(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
    ) -> Result<Option<SnapshotSourceRecord>, CoreError> {
        Err(CoreError::Store {
            reason: "snapshot export source is not configured".into(),
        })
    }
}

struct FileSnapshotArtifactStore {
    root: PathBuf,
}

impl FileSnapshotArtifactStore {
    fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn path_for(&self, snapshot_id: &str) -> Result<PathBuf, CoreError> {
        if snapshot_id.is_empty()
            || !snapshot_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(CoreError::Store {
                reason: "snapshot id is not a safe file name".into(),
            });
        }
        Ok(self.root.join(format!("{snapshot_id}.json")))
    }

    fn read(&self, path: &Path) -> Result<SnapshotReference, CoreError> {
        let bytes = FsRead(path).map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        serde_json::from_slice(&bytes).map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })
    }

    fn write(&self, reference: &SnapshotReference) -> Result<(), CoreError> {
        FsCreateDirAll(&self.root).map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        let path = self.path_for(&reference.manifest.snapshot_id)?;
        let temporary = self.root.join(format!(
            ".{}.{}.tmp",
            reference.manifest.snapshot_id,
            Uuid::new_v4()
        ));
        let bytes = serde_json::to_vec_pretty(reference).map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        let result = (|| {
            FsWrite(&temporary, bytes).map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
            FsRename(&temporary, &path).map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
        })();
        if result.is_err() {
            let _ = FsRemoveFile(&temporary);
        }
        result
    }
}

#[async_trait]
impl SnapshotArtifactStore for FileSnapshotArtifactStore {
    async fn save(&self, reference: SnapshotReference) -> Result<(), CoreError> {
        self.write(&reference)
    }

    async fn list(&self, filter: &SnapshotFilter) -> Result<Vec<SnapshotReference>, CoreError> {
        let entries = match FsReadDir(&self.root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == IoErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => {
                return Err(CoreError::Store {
                    reason: error.to_string(),
                });
            }
        };
        let mut snapshots = BTreeMap::new();
        for entry in entries {
            let entry = entry.map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
            let path = entry.path();
            if path.extension().and_then(|value| value.to_str()) != Some("json") {
                continue;
            }
            let reference = self.read(&path)?;
            if filter
                .snapshot_id
                .as_ref()
                .is_none_or(|id| id == &reference.manifest.snapshot_id)
            {
                snapshots.insert(reference.manifest.snapshot_id.clone(), reference);
            }
        }
        Ok(snapshots.into_values().collect())
    }

    async fn contains(&self, snapshot_id: &str) -> Result<bool, CoreError> {
        Ok(self.path_for(snapshot_id)?.is_file())
    }

    async fn import_snapshot(
        &self,
        _context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError> {
        let count = reference.payloads.len();
        let path = self.path_for(&reference.manifest.snapshot_id)?;
        let should_write = if !path.is_file() {
            true
        } else {
            let existing = self.read(&path)?;
            matches!(policy, ImportPolicy::OverwriteIfNewer)
                && reference.manifest.created_at > existing.manifest.created_at
        };
        if should_write {
            self.write(reference)?;
            return Ok(ImportReport {
                imported: count,
                ..Default::default()
            });
        }
        Ok(ImportReport {
            skipped: count,
            ..Default::default()
        })
    }
}

fn repository(root: PathBuf) -> SnapshotRepository {
    SnapshotRepository::new(
        Arc::new(EmptySnapshotSource),
        Arc::new(FileSnapshotArtifactStore::new(root)),
    )
}

pub fn load_reference(path: &Path) -> Result<SnapshotReference, OperationError> {
    let value = load_json(path)?;
    serde_json::from_value(value).map_err(|source| OperationError::Json {
        path: path.to_path_buf(),
        source,
    })
}

pub async fn verify(path: &Path) -> Result<Value, OperationError> {
    let value = load_json(path)?;
    if let Some(replay_value) = value.get("replay") {
        let replay: ExecutionReplay =
            serde_json::from_value(replay_value.clone()).map_err(|source| {
                OperationError::Json {
                    path: path.to_path_buf(),
                    source,
                }
            })?;
        return Ok(match replay.validate() {
            Ok(()) => json!({
                "kind": "replay",
                "valid": true,
                "historyComplete": value.get("historyComplete").cloned().unwrap_or(Value::Null),
            }),
            Err(error) => json!({
                "kind": "replay",
                "valid": false,
                "error": error.to_string(),
            }),
        });
    }
    let reference: SnapshotReference =
        serde_json::from_value(value).map_err(|source| OperationError::Json {
            path: path.to_path_buf(),
            source,
        })?;
    let report = repository(PathBuf::from(".flektor/snapshots"))
        .validate(&NodeContext::new(), &reference)
        .await
        .map_err(|_error| OperationError::Usage("snapshot verification failed"))?;
    serde_json::to_value(json!({
        "kind": "snapshot",
        "report": report,
    }))
    .map_err(|_error| OperationError::Usage("serialize snapshot report"))
}

pub async fn import(
    context: &ResolvedContext,
    args: SnapshotImportArgs,
) -> Result<Value, OperationError> {
    if context.kind == TargetKind::Grpc {
        return Err(OperationError::Usage(
            "snapshot import requires a local context",
        ));
    }
    let reference = load_reference(&args.path)?;
    let root = context
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(".flektor"))
        .join("snapshots");
    let policy = match args.policy {
        SnapshotImportPolicy::SkipExisting => ImportPolicy::SkipExisting,
        SnapshotImportPolicy::OverwriteIfNewer => ImportPolicy::OverwriteIfNewer,
    };
    let report = repository(root)
        .import(&NodeContext::new(), &reference, policy)
        .await
        .map_err(|_error| OperationError::Usage("snapshot import failed"))?;
    serde_json::to_value(json!({
        "snapshotId": reference.manifest.snapshot_id,
        "report": report,
    }))
    .map_err(|_error| OperationError::Usage("serialize import report"))
}

fn load_json(path: &Path) -> Result<Value, OperationError> {
    let bytes = FsRead(path).map_err(|source| OperationError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use crate::commands::snapshot::{SnapshotImportArgs, SnapshotImportPolicy, import};
    use crate::context::{ResolvedContext, TargetKind};
    use std::env::temp_dir as EnvTempDir;
    use std::fs::create_dir_all as FsCreateDirAll;
    use std::fs::remove_dir_all as FsRemoveDirAll;
    use std::fs::write as FsWrite;

    use flektor_contracts::ports::SnapshotReference;
    use flektor_contracts::ports::{
        BlobRef, SNAPSHOT_FORMAT_VERSION, SnapshotEntry, SnapshotManifest, SnapshotOrigin,
        SnapshotPayload, SnapshotSelection,
    };
    use flektor_runtime::composition::internal::{
        ExecutionRef, ExecutionReplay, FeatureDecisionCatalogDigest,
    };
    use flektor_runtime::composition::internal::{
        FeatureDecisionSnapshot, ReplayExecutionRef, ReplayHeader, ReplayState, Version,
        WorkflowStatus,
    };

    use std::path::PathBuf;

    use uuid::Uuid;

    fn context(data_dir: PathBuf) -> ResolvedContext {
        ResolvedContext {
            name: None,
            kind: TargetKind::Local,
            endpoint: "http://127.0.0.1:50051".into(),
            token: None,
            admin_endpoint: None,
            admin_token: None,
            organization: Some("test-org".into()),
            project: "default".into(),
            environment: "default".into(),
            run_id: "run-0".into(),
            data_dir: Some(data_dir),
            endpoint_was_explicit: false,
        }
    }

    fn reference() -> SnapshotReference {
        let execution = ExecutionRef::new("execution-1", "run-0").expect("execution");
        let replay = ExecutionReplay::from_snapshot(
            ReplayHeader {
                schema_version: 1,
                engine_semantics: "1.0.0".into(),
                execution: ReplayExecutionRef {
                    execution_id: execution.execution_id.to_string(),
                    run_id: execution.run_id.to_string(),
                },
                generation: 0,
                feature_decision_catalog_digest: FeatureDecisionCatalogDigest::current(),
                feature_decision_snapshot: FeatureDecisionSnapshot::empty(),
                random_seed: None,
                definition_hash: "sha256:definition".into(),
                runtime_profile: None,
                source: "fixture".into(),
            },
            ReplayState {
                status: "running".into(),
                ..Default::default()
            },
        )
        .expect("replay");
        let bytes = serde_json::to_vec(&replay).expect("payload");
        let checksum = BlobRef::content_hash(&bytes);
        let mut manifest = SnapshotManifest {
            snapshot_id: "snapshot-fixture".into(),
            format_version: SNAPSHOT_FORMAT_VERSION,
            schema_version: SNAPSHOT_FORMAT_VERSION,
            engine_version: Version::new(1, 0, 0),
            engine_semantics: Version::new(1, 0, 0),
            origin: SnapshotOrigin {
                namespace: "fixture".into(),
                environment: "test".into(),
                fingerprint: None,
            },
            created_at: chrono::Utc::now(),
            selection: SnapshotSelection::executions(vec![execution.clone()]),
            entries: vec![SnapshotEntry {
                execution: execution.clone(),
                status: WorkflowStatus::Running,
                min_revision: 0,
                last_event_sequence: None,
                checksum,
                bytes: bytes.len() as u64,
                blob_refs: Vec::new(),
            }],
            checksum: String::new(),
        };
        manifest.checksum = SnapshotManifest::manifest_checksum(&manifest).expect("manifest");
        SnapshotReference {
            manifest,
            payloads: vec![SnapshotPayload { execution, bytes }],
        }
    }

    #[tokio::test]
    async fn import_applies_validated_snapshot_and_is_idempotent() {
        // Arrange
        let root = EnvTempDir().join(format!("flektorctl-snapshot-{}", Uuid::new_v4()));
        let input = root.join("input.json");
        FsCreateDirAll(&root).expect("temporary root");
        FsWrite(
            &input,
            serde_json::to_vec(&reference()).expect("reference JSON"),
        )
        .expect("write reference");
        let resolved = context(root.join("data"));
        let args = SnapshotImportArgs {
            path: input.clone(),
            policy: SnapshotImportPolicy::SkipExisting,
        };

        // Act
        let first = import(&resolved, args.clone()).await.expect("first import");
        let second = import(&resolved, args).await.expect("second import");

        // Assert
        assert_eq!(first["report"]["imported"], 1);
        assert_eq!(second["report"]["skipped"], 1);
        assert!(root.join("data/snapshots/snapshot-fixture.json").is_file());
        FsRemoveDirAll(root).expect("remove temporary root");
    }
}
