use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::contracts::ports::{
    BlobRef, ExecutionStore, ImportPolicy, ImportReport, SNAPSHOT_FORMAT_VERSION, SnapshotEntry,
    SnapshotFilter, SnapshotManifest, SnapshotOrigin, SnapshotPayload, SnapshotReference,
    SnapshotRepositoryPort, SnapshotSelection, ValidationIssue, ValidationReport,
    ValidationVerdict,
};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::state::{ExecutionView, STATE_CLAIMS};
use crate::domain::workflow::DocumentHash;
use async_trait::async_trait;
use serde_json::Value;
use tokio::sync::RwLock;

use crate::adapters::replay::{
    ExecutionReplay, REPLAY_SCHEMA_VERSION, ReplayError, ReplayExecutionRef, ReplayHeader,
    ReplayRedactionPolicy, ReplayState,
};
use crate::domain::utils::Version;

#[derive(Clone)]
pub struct SnapshotSourceRecord {
    pub view: ExecutionView,
    pub last_event_sequence: Option<u64>,
}

#[async_trait]
pub trait SnapshotSource: Send + Sync {
    async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<SnapshotSourceRecord>, CoreError>;
}

pub struct ExecutionStoreSnapshotSource {
    store: Arc<dyn ExecutionStore>,
}

impl ExecutionStoreSnapshotSource {
    pub fn new(store: Arc<dyn ExecutionStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl SnapshotSource for ExecutionStoreSnapshotSource {
    async fn load(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Option<SnapshotSourceRecord>, CoreError> {
        let Some(view) = self.store.load(context, execution).await? else {
            return Ok(None);
        };
        let last_event_sequence = self
            .store
            .replay_events(context, execution)
            .await?
            .last()
            .map(|event| event.sequence);
        Ok(Some(SnapshotSourceRecord {
            view,
            last_event_sequence,
        }))
    }
}

#[async_trait]
pub trait SnapshotArtifactStore: Send + Sync {
    async fn save(&self, reference: SnapshotReference) -> Result<(), CoreError>;

    async fn list(&self, filter: &SnapshotFilter) -> Result<Vec<SnapshotReference>, CoreError>;

    async fn contains(&self, snapshot_id: &str) -> Result<bool, CoreError>;

    async fn import_snapshot(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError>;

    async fn verify_snapshot(
        &self,
        _context: &NodeContext,
        _reference: &SnapshotReference,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Exports, validates, and imports snapshots through injected source and artifact ports.
///
/// Replay export applies the configured redaction policy. Import validation
/// checks replay metadata and integrity before the artifact store applies its
/// import conflict policy; this repository does not mutate source execution
/// state.
///
/// # Errors
///
/// Operations return [`CoreError`] for unavailable source data, invalid
/// replay records, artifact failures, or import validation errors.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use flektor_sdk::adapters::snapshot::{SnapshotArtifactStore, SnapshotRepository};
/// use flektor_contracts::ports::ExecutionStore;
///
/// fn compose(
///     executions: Arc<dyn ExecutionStore>,
///     artifacts: Arc<dyn SnapshotArtifactStore>,
/// ) -> SnapshotRepository {
///     SnapshotRepository::from_execution_store(executions, artifacts)
/// }
/// ```
pub struct SnapshotRepository {
    source: Arc<dyn SnapshotSource>,
    artifacts: Arc<dyn SnapshotArtifactStore>,
    redaction: ReplayRedactionPolicy,
}

impl SnapshotRepository {
    pub fn new(source: Arc<dyn SnapshotSource>, artifacts: Arc<dyn SnapshotArtifactStore>) -> Self {
        Self {
            source,
            artifacts,
            redaction: ReplayRedactionPolicy::default(),
        }
    }

    pub fn from_execution_store(
        store: Arc<dyn ExecutionStore>,
        artifacts: Arc<dyn SnapshotArtifactStore>,
    ) -> Self {
        Self::new(
            Arc::new(ExecutionStoreSnapshotSource::new(store)),
            artifacts,
        )
    }

    pub fn with_redaction_policy(mut self, redaction: ReplayRedactionPolicy) -> Self {
        self.redaction = redaction;
        self
    }

    pub async fn restore_point(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
    ) -> Result<RestorePoint, CoreError> {
        let validation = self.validate(context, reference).await?;
        let available = self
            .artifacts
            .contains(&reference.manifest.snapshot_id)
            .await?;
        let ready = available && validation_is_acceptable(&validation);
        Ok(RestorePoint {
            snapshot_id: reference.manifest.snapshot_id.clone(),
            validation,
            ready,
        })
    }

    fn replay_for_view(&self, view: &ExecutionView) -> Result<ExecutionReplay, CoreError> {
        let definition_hash = if view.definition_hash.is_empty() {
            DocumentHash::definition_hash(&view.definition).map_err(|_error| CoreError::Store {
                reason: format!("definition hash: {error}", error = "<redacted>"),
            })?
        } else {
            view.definition_hash.to_string()
        };
        let mut state = (*view.state).clone();
        state.remove(STATE_CLAIMS);
        let nodes = view
            .nodes
            .iter()
            .map(|(name, node)| {
                (
                    name.clone(),
                    serde_json::to_value(node).unwrap_or(Value::Null),
                )
            })
            .collect();
        let mut metadata = serde_json::to_value(&view.metadata)
            .ok()
            .and_then(|value| value.as_object().cloned())
            .unwrap_or_default();
        metadata.insert(
            "executionId".into(),
            Value::String(view.execution.execution_id.to_string()),
        );
        metadata.insert(
            "runId".into(),
            Value::String(view.execution.run_id.to_string()),
        );
        metadata.insert("generation".into(), view.generation.into());
        metadata.insert("revision".into(), view.revision.into());
        metadata.insert("definitionHash".into(), definition_hash.clone().into());
        if let Some(error) = &view.termination_error {
            metadata.insert("terminationError".into(), error.clone().into());
        }
        let state = self.redaction.redact_state(&ReplayState {
            status: view.status.to_string(),
            variables: (*view.variables).clone(),
            state,
            nodes,
            metadata,
        });
        ExecutionReplay::from_snapshot(
            ReplayHeader {
                schema_version: REPLAY_SCHEMA_VERSION,
                engine_semantics: view.engine_semantics.to_string(),
                execution: ReplayExecutionRef {
                    execution_id: view.execution.execution_id.to_string(),
                    run_id: view.execution.run_id.to_string(),
                },
                generation: view.generation,
                feature_decision_catalog_digest: view.feature_decision_catalog_digest.clone(),
                feature_decision_snapshot: view.feature_decision_snapshot.clone(),
                random_seed: view.random_seed,
                definition_hash,
                runtime_profile: None,
                source: "execution_store.snapshot".into(),
            },
            state,
        )
        .map_err(|_error| CoreError::Store {
            reason: format!("snapshot replay: {error}", error = "<redacted>"),
        })
    }
}

#[async_trait]
impl SnapshotRepositoryPort for SnapshotRepository {
    async fn export(
        &self,
        context: &NodeContext,
        selection: SnapshotSelection,
    ) -> Result<SnapshotReference, CoreError> {
        let mut seen = BTreeSet::new();
        let mut entries = Vec::with_capacity(selection.executions.len());
        let mut payloads = Vec::with_capacity(selection.executions.len());
        for execution in &selection.executions {
            if !seen.insert(execution.canonical()) {
                return Err(CoreError::Store {
                    reason: format!(
                        "snapshot selection contains duplicate execution {}",
                        execution.canonical()
                    ),
                });
            }
            let Some(record) = self.source.load(context, execution).await? else {
                return Err(CoreError::Store {
                    reason: format!("execution {} was not found", execution.canonical()),
                });
            };
            let replay = self.replay_for_view(&record.view)?;
            let bytes = serde_json::to_vec(&replay).map_err(|_error| CoreError::Store {
                reason: format!("serialize snapshot payload: {error}", error = "<redacted>"),
            })?;
            let checksum = BlobRef::content_hash(&bytes);
            let blob_refs = BlobRef::collect_view_blob_hashes(&record.view)?
                .into_iter()
                .collect();
            entries.push(SnapshotEntry {
                execution: execution.clone(),
                status: record.view.status,
                min_revision: record.view.revision,
                last_event_sequence: record.last_event_sequence,
                checksum,
                bytes: bytes.len() as u64,
                blob_refs,
            });
            payloads.push(SnapshotPayload {
                execution: execution.clone(),
                bytes,
            });
        }
        let snapshot_hash =
            BlobRef::content_hash(&serde_json::to_vec(&payloads).map_err(|_error| {
                CoreError::Store {
                    reason: format!("snapshot identity: {error}", error = "<redacted>"),
                }
            })?);
        let snapshot_id = format!("snapshot-{}", &snapshot_hash["sha256:".len()..]);
        let origin = selection_origin(&payloads, &entries);
        let mut manifest = SnapshotManifest {
            snapshot_id,
            format_version: SNAPSHOT_FORMAT_VERSION,
            schema_version: SNAPSHOT_FORMAT_VERSION,
            engine_version: Version::new(1, 0, 0),
            engine_semantics: Version::new(1, 0, 0),
            origin,
            created_at: context.now(),
            selection,
            entries,
            checksum: String::new(),
        };
        manifest.checksum = SnapshotManifest::manifest_checksum(&manifest)?;
        let reference = SnapshotReference { manifest, payloads };
        self.artifacts.save(reference.clone()).await?;
        Ok(reference)
    }

    async fn list(
        &self,
        _context: &NodeContext,
        filter: SnapshotFilter,
    ) -> Result<Vec<SnapshotReference>, CoreError> {
        self.artifacts.list(&filter).await
    }

    async fn validate(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
    ) -> Result<ValidationReport, CoreError> {
        self.artifacts.verify_snapshot(context, reference).await?;
        validate_reference(reference)
    }

    async fn import(
        &self,
        context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError> {
        let validation = validate_reference(reference)?;
        if !validation_is_acceptable(&validation) {
            return Err(CoreError::Store {
                reason: format!("snapshot validation failed: {}", "<redacted>"),
            });
        }
        self.artifacts
            .import_snapshot(context, reference, policy)
            .await
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RestorePoint {
    pub snapshot_id: String,
    pub validation: ValidationReport,
    pub ready: bool,
}

pub struct InMemorySnapshotArtifactStore {
    snapshots: RwLock<BTreeMap<String, SnapshotReference>>,
}

impl InMemorySnapshotArtifactStore {
    pub fn new() -> Self {
        Self {
            snapshots: RwLock::new(BTreeMap::new()),
        }
    }

    pub async fn clear(&self) {
        self.snapshots.write().await.clear();
    }
}

impl Default for InMemorySnapshotArtifactStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SnapshotArtifactStore for InMemorySnapshotArtifactStore {
    async fn save(&self, reference: SnapshotReference) -> Result<(), CoreError> {
        self.snapshots
            .write()
            .await
            .insert(reference.manifest.snapshot_id.clone(), reference);
        Ok(())
    }

    async fn list(&self, filter: &SnapshotFilter) -> Result<Vec<SnapshotReference>, CoreError> {
        Ok(self
            .snapshots
            .read()
            .await
            .values()
            .filter(|reference| {
                filter
                    .snapshot_id
                    .as_ref()
                    .is_none_or(|snapshot_id| snapshot_id == &reference.manifest.snapshot_id)
            })
            .cloned()
            .collect())
    }

    async fn contains(&self, snapshot_id: &str) -> Result<bool, CoreError> {
        Ok(self.snapshots.read().await.contains_key(snapshot_id))
    }

    async fn import_snapshot(
        &self,
        _context: &NodeContext,
        reference: &SnapshotReference,
        policy: ImportPolicy,
    ) -> Result<ImportReport, CoreError> {
        let mut snapshots = self.snapshots.write().await;
        let count = reference.payloads.len();
        let Some(existing) = snapshots.get(&reference.manifest.snapshot_id) else {
            snapshots.insert(reference.manifest.snapshot_id.clone(), reference.clone());
            return Ok(ImportReport {
                imported: count,
                ..ImportReport::default()
            });
        };
        let should_overwrite = matches!(policy, ImportPolicy::OverwriteIfNewer)
            && reference.manifest.created_at > existing.manifest.created_at;
        if should_overwrite {
            snapshots.insert(reference.manifest.snapshot_id.clone(), reference.clone());
            return Ok(ImportReport {
                imported: count,
                ..ImportReport::default()
            });
        }
        Ok(ImportReport {
            skipped: count,
            ..ImportReport::default()
        })
    }
}

fn selection_origin(payloads: &[SnapshotPayload], entries: &[SnapshotEntry]) -> SnapshotOrigin {
    let fingerprint = BlobRef::content_hash(
        &serde_json::to_vec(
            &payloads
                .iter()
                .zip(entries)
                .map(|(payload, entry)| (&payload.execution, &entry.checksum))
                .collect::<Vec<_>>(),
        )
        .unwrap_or_default(),
    );
    SnapshotOrigin {
        namespace: "snapshot".into(),
        environment: "export".into(),
        fingerprint: Some(fingerprint),
    }
}

fn validate_reference(reference: &SnapshotReference) -> Result<ValidationReport, CoreError> {
    if reference.manifest.format_version != SNAPSHOT_FORMAT_VERSION {
        return Ok(schema_report(
            reference.manifest.format_version,
            SNAPSHOT_FORMAT_VERSION,
        ));
    }
    if reference.manifest.schema_version != SNAPSHOT_FORMAT_VERSION {
        return Ok(schema_report(
            reference.manifest.schema_version,
            SNAPSHOT_FORMAT_VERSION,
        ));
    }
    if reference.manifest.entries.len() != reference.payloads.len()
        || reference.manifest.entries.len() != reference.manifest.selection.executions.len()
    {
        return Err(CoreError::Store {
            reason: "snapshot manifest and payload selection lengths differ".into(),
        });
    }
    let manifest_checksum = SnapshotManifest::manifest_checksum(&reference.manifest)?;
    let mut issues = Vec::new();
    if manifest_checksum != reference.manifest.checksum {
        if let Some(entry) = reference.manifest.entries.first() {
            issues.push(ValidationIssue::ChecksumMismatch {
                execution: entry.execution.clone(),
                expected: reference.manifest.checksum.clone(),
                actual: manifest_checksum,
            });
        } else {
            return Err(CoreError::Store {
                reason: "empty snapshot has an invalid manifest checksum".into(),
            });
        }
    }
    for (entry, payload) in reference.manifest.entries.iter().zip(&reference.payloads) {
        if entry.execution != payload.execution {
            return Err(CoreError::Store {
                reason: format!(
                    "snapshot payload execution {} does not match manifest entry {}",
                    "<redacted>",
                    entry.execution.canonical()
                ),
            });
        }
        if entry.bytes != payload.bytes.len() as u64 {
            issues.push(ValidationIssue::ChecksumMismatch {
                execution: entry.execution.clone(),
                expected: entry.checksum.clone(),
                actual: format!("size:{}", payload.bytes.len()),
            });
            continue;
        }
        let checksum = BlobRef::content_hash(&payload.bytes);
        if checksum != entry.checksum {
            issues.push(ValidationIssue::ChecksumMismatch {
                execution: entry.execution.clone(),
                expected: entry.checksum.clone(),
                actual: checksum,
            });
        }
        let replay: ExecutionReplay =
            serde_json::from_slice(&payload.bytes).map_err(|_error| CoreError::Store {
                reason: format!(
                    "snapshot payload {} is not a replay artifact: {error}",
                    entry.execution.canonical(),
                    error = "<redacted>"
                ),
            })?;
        match replay.validate() {
            Ok(()) => {}
            Err(ReplayError::UnsupportedSchema(found)) if found > REPLAY_SCHEMA_VERSION => {
                issues.push(ValidationIssue::SchemaTooNew {
                    found: found as i32,
                    supported: REPLAY_SCHEMA_VERSION as i32,
                });
            }
            Err(ReplayError::UnsupportedSchema(found)) => {
                issues.push(ValidationIssue::SchemaMigratable {
                    found: found as i32,
                    target: REPLAY_SCHEMA_VERSION as i32,
                });
            }
            Err(_error) => {
                return Err(CoreError::Store {
                    reason: format!(
                        "snapshot replay {} is invalid: {error}",
                        entry.execution.canonical(),
                        error = "<redacted>"
                    ),
                });
            }
        }
    }
    Ok(ValidationReport {
        verdict: if issues.is_empty() {
            ValidationVerdict::Valid
        } else {
            ValidationVerdict::Invalid
        },
        checked_entries: reference.manifest.entries.len(),
        issues,
    })
}

fn schema_report(found: i32, target: i32) -> ValidationReport {
    let issue = if found > target {
        ValidationIssue::SchemaTooNew {
            found,
            supported: target,
        }
    } else {
        ValidationIssue::SchemaMigratable { found, target }
    };
    ValidationReport {
        verdict: ValidationVerdict::Invalid,
        checked_entries: 0,
        issues: vec![issue],
    }
}

fn validation_is_acceptable(report: &ValidationReport) -> bool {
    matches!(
        report.verdict,
        ValidationVerdict::Valid | ValidationVerdict::ValidWithWarnings
    )
}

#[cfg(test)]
mod tests {
    use crate::adapters::snapshot::{
        InMemorySnapshotArtifactStore, SnapshotArtifactStore, SnapshotRepository, SnapshotSource,
        SnapshotSourceRecord,
    };

    use crate::contracts::ports::SnapshotRepositoryPort;
    use crate::contracts::ports::{
        ImportPolicy, SnapshotFilter, SnapshotSelection, ValidationIssue, ValidationVerdict,
    };
    use crate::domain::context::ExecutionRef;
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::state::ExecutionView;
    use async_trait::async_trait;

    use std::sync::Arc;

    fn view() -> ExecutionView {
        serde_json::from_str(include_str!("tests/fixtures/snapshot-view.json")).expect("view")
    }

    struct FixtureSource {
        view: ExecutionView,
        last_event_sequence: Option<u64>,
    }

    #[async_trait]
    impl SnapshotSource for FixtureSource {
        async fn load(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Option<SnapshotSourceRecord>, CoreError> {
            Ok(Some(SnapshotSourceRecord {
                view: self.view.clone(),
                last_event_sequence: self.last_event_sequence,
            }))
        }
    }

    fn repository(artifacts: Arc<InMemorySnapshotArtifactStore>) -> SnapshotRepository {
        SnapshotRepository::new(
            Arc::new(FixtureSource {
                view: view(),
                last_event_sequence: Some(4),
            }),
            artifacts,
        )
    }

    fn selection() -> SnapshotSelection {
        SnapshotSelection::executions(vec![
            ExecutionRef::new("snapshot-1", "run-0").expect("execution"),
        ])
    }

    #[tokio::test]
    async fn export_validate_and_import_form_a_redacted_round_trip() {
        let artifacts = Arc::new(InMemorySnapshotArtifactStore::new());
        let repository = repository(artifacts.clone());

        let reference = repository
            .export(&NodeContext::new(), selection())
            .await
            .expect("export");
        let encoded = serde_json::to_vec(&reference).expect("encoded");
        let validation = repository
            .validate(&NodeContext::new(), &reference)
            .await
            .expect("validate");
        artifacts.clear().await;
        let imported = repository
            .import(&NodeContext::new(), &reference, ImportPolicy::SkipExisting)
            .await
            .expect("import");
        let listed = repository
            .list(&NodeContext::new(), SnapshotFilter::default())
            .await
            .expect("list");
        let restore = repository
            .restore_point(&NodeContext::new(), &reference)
            .await
            .expect("restore point");

        assert!(validation.issues.is_empty());
        assert_eq!(validation.verdict, ValidationVerdict::Valid);
        assert_eq!(imported.imported, 1);
        assert_eq!(listed.len(), 1);
        assert!(restore.ready);
        assert!(!String::from_utf8_lossy(&encoded).contains("top-secret"));
    }

    #[tokio::test]
    async fn validate_rejects_tampering_and_import_does_not_apply_it() {
        let artifacts = Arc::new(InMemorySnapshotArtifactStore::new());
        let repository = repository(artifacts.clone());
        let mut reference = repository
            .export(&NodeContext::new(), selection())
            .await
            .expect("export");
        artifacts.clear().await;
        reference.payloads[0].bytes.push(0);

        let validation = repository
            .validate(&NodeContext::new(), &reference)
            .await
            .expect("validate");
        let imported = repository
            .import(&NodeContext::new(), &reference, ImportPolicy::SkipExisting)
            .await;

        assert_eq!(validation.verdict, ValidationVerdict::Invalid);
        assert!(
            validation
                .issues
                .iter()
                .any(|issue| matches!(issue, ValidationIssue::ChecksumMismatch { .. }))
        );
        assert!(imported.is_err());
        assert!(
            !artifacts
                .contains(&reference.manifest.snapshot_id)
                .await
                .expect("contains")
        );
    }

    #[tokio::test]
    async fn schema_mismatch_is_typed_and_restore_point_is_not_ready() {
        let artifacts = Arc::new(InMemorySnapshotArtifactStore::new());
        let repository = repository(artifacts.clone());
        let mut reference = repository
            .export(&NodeContext::new(), selection())
            .await
            .expect("export");
        artifacts.clear().await;
        reference.manifest.schema_version = 2;

        let validation = repository
            .validate(&NodeContext::new(), &reference)
            .await
            .expect("validate");
        let restore = repository
            .restore_point(&NodeContext::new(), &reference)
            .await
            .expect("restore point");

        assert_eq!(validation.verdict, ValidationVerdict::Invalid);
        assert!(matches!(
            validation.issues.first(),
            Some(ValidationIssue::SchemaTooNew { .. })
        ));
        assert!(!restore.ready);
    }

    #[tokio::test]
    async fn import_policy_skips_existing_and_preserves_other_snapshots() {
        let artifacts = Arc::new(InMemorySnapshotArtifactStore::new());
        let repository = repository(artifacts.clone());
        let reference = repository
            .export(&NodeContext::new(), selection())
            .await
            .expect("export");
        let first = repository
            .import(&NodeContext::new(), &reference, ImportPolicy::SkipExisting)
            .await
            .expect("first import");
        let second = repository
            .import(
                &NodeContext::new(),
                &reference,
                ImportPolicy::OverwriteIfNewer,
            )
            .await
            .expect("second import");
        let listed = repository
            .list(
                &NodeContext::new(),
                SnapshotFilter {
                    snapshot_id: Some(reference.manifest.snapshot_id.clone()),
                },
            )
            .await
            .expect("list");

        assert_eq!(first.imported, 0);
        assert_eq!(first.skipped, 1);
        assert_eq!(second.imported, 0);
        assert_eq!(second.skipped, 1);
        assert_eq!(listed.len(), 1);
        assert_eq!(
            listed[0].manifest.snapshot_id,
            reference.manifest.snapshot_id
        );
    }
}
