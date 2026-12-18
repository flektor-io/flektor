//! Bounded process-local workflow-definition registry.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use tokio::sync::Mutex as SyncMutex;

use crate::contracts::telemetry::Metrics;
use crate::domain::context::ProductScope;
use crate::domain::error::{CoreError, StructuredError};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, DocumentHash, WorkflowDocument,
    WorkflowProgram, WorkflowRegistration,
};
use async_trait::async_trait;
use tokio::sync::OnceCell;

const DEFAULT_REGISTERED_WORKFLOW_VERSIONS: usize = 4_096;
const DEFAULT_REGISTERED_DEFINITION_BYTES: u64 = 256 * 1024 * 1024;
const MIN_REGISTERED_DEFINITION_BYTES: u64 = 1024 * 1024;
const MAX_REGISTERED_DEFINITION_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_REGISTERED_WORKFLOW_VERSIONS: usize = 1_000_000;

pub(crate) type WorkflowRegistryKey = (ProductScope, String, String);
pub(crate) type EvictedRegistryEntry = (WorkflowRegistryKey, WorkflowDocument);

/// Result returned by an application-owned on-demand workflow definition loader.
#[derive(Clone, Debug)]
pub struct LoadedWorkflowDefinition {
    /// Authoring document to validate and register for this Host process.
    pub document: WorkflowDocument,
    /// Expected definition hash produced by `DocumentHash::definition_hash`.
    pub expected_digest: String,
}

/// Broad failure behavior supplied by an on-demand workflow definition loader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefinitionLoadClassification {
    /// The loader failure can be retried by the caller.
    Retryable,
    /// The requested definition cannot be loaded successfully.
    Terminal,
    /// The caller should pause while the definition source recovers.
    Pausable,
}

/// Failure result returned by an application-owned definition loader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DefinitionLoadError {
    /// Loader-supplied failure classification preserved in the error envelope.
    pub classification: DefinitionLoadClassification,
}

/// Loads a missing workflow definition for one exact scope, identifier, and version.
#[async_trait]
pub trait DefinitionLoader: Send + Sync {
    /// Loads a document and the definition digest expected by the application.
    async fn load(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        version: &Version,
    ) -> Result<LoadedWorkflowDefinition, DefinitionLoadError>;
}

#[derive(Clone, Debug)]
pub(crate) struct WorkflowLoadFailure {
    code: &'static str,
    classification: Option<DefinitionLoadClassification>,
}

impl WorkflowLoadFailure {
    pub(crate) fn loader(classification: DefinitionLoadClassification) -> Self {
        Self {
            code: "FLEKTOR.HOST.WORKFLOW_LOAD_FAILED",
            classification: Some(classification),
        }
    }

    pub(crate) fn digest_mismatch() -> Self {
        Self {
            code: "FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH",
            classification: Some(DefinitionLoadClassification::Terminal),
        }
    }

    pub(crate) fn invalid_definition() -> Self {
        Self {
            code: "FLEKTOR.HOST.WORKFLOW_LOAD_FAILED",
            classification: Some(DefinitionLoadClassification::Terminal),
        }
    }

    pub(crate) fn registry_full() -> Self {
        Self {
            code: "FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL",
            classification: None,
        }
    }

    pub(crate) fn into_core_error(self) -> CoreError {
        let code = self.code.rsplit('.').next().unwrap_or(self.code);
        let mut error = StructuredError::new(self.code, "workflow definition could not be loaded")
            .with_origin("FLEKTOR.HOST", code);
        if let Some(classification) = self.classification {
            let (retryable, terminal, name) = match classification {
                DefinitionLoadClassification::Retryable => (true, false, "retryable"),
                DefinitionLoadClassification::Terminal => (false, true, "terminal"),
                DefinitionLoadClassification::Pausable => (false, false, "pausable"),
            };
            error.retryable = Some(retryable);
            error.terminal = Some(terminal);
            error
                .details
                .push(serde_json::json!({"classification": name}));
        }
        error.into_error()
    }
}

pub(crate) type WorkflowDefinitionLoadMap = Arc<
    SyncMutex<
        BTreeMap<
            WorkflowRegistryKey,
            Weak<OnceCell<Result<WorkflowDocument, WorkflowLoadFailure>>>,
        >,
    >,
>;

pub(crate) fn registration_from_loaded_definition(
    scope: &ProductScope,
    workflow_id: &str,
    version: Version,
    document: WorkflowDocument,
) -> WorkflowRegistration {
    WorkflowRegistration {
        scope: scope.clone(),
        definition_id: workflow_id.to_owned(),
        version,
        version_tag: None,
        source_ref: None,
        artifact: DefinitionArtifact::from_workflow_document(
            &document,
            DefinitionProvenance::local(),
        ),
        lifecycle: DefinitionLifecycle::default(),
        program: WorkflowProgram::Graph {
            document: document.clone(),
        },
        invocation_triggers: document.workflow.invocation_triggers.clone(),
        migration_map: None,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
/// Eviction policy for dynamic process-local workflow definitions.
pub enum RegistryEviction {
    /// Preserve registrations and reject additions that exceed a configured limit.
    #[default]
    None,
    /// Evict the least recently started eligible dynamic definition.
    Lru,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Count, canonical byte, and eviction limits for a Host workflow registry.
pub struct RegistryLimits {
    /// Maximum number of registered workflow versions.
    pub registered_workflow_versions: usize,
    /// Maximum total canonical JSON bytes for registered definitions.
    pub registered_definition_bytes: u64,
    /// Policy used when a dynamic registration exceeds either limit.
    pub registry_eviction: RegistryEviction,
}

impl Default for RegistryLimits {
    fn default() -> Self {
        Self {
            registered_workflow_versions: DEFAULT_REGISTERED_WORKFLOW_VERSIONS,
            registered_definition_bytes: DEFAULT_REGISTERED_DEFINITION_BYTES,
            registry_eviction: RegistryEviction::None,
        }
    }
}

impl RegistryLimits {
    /// Validates the supported Host registry ranges.
    pub fn validate(self) -> Result<Self, CoreError> {
        if !(1..=MAX_REGISTERED_WORKFLOW_VERSIONS).contains(&self.registered_workflow_versions) {
            return Err(CoreError::InvalidCommand {
                reason: "limits.registeredWorkflowVersions is outside its supported range".into(),
            });
        }
        if !(MIN_REGISTERED_DEFINITION_BYTES..=MAX_REGISTERED_DEFINITION_BYTES)
            .contains(&self.registered_definition_bytes)
        {
            return Err(CoreError::InvalidCommand {
                reason: "limits.registeredDefinitionBytes is outside its supported range".into(),
            });
        }
        Ok(self)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RegistryEntry {
    pub(crate) document: WorkflowDocument,
    canonical_bytes: u64,
    dynamic: bool,
    last_started: u64,
    pub(crate) in_flight: u32,
}

#[derive(Debug)]
pub(crate) struct WorkflowRegistryLedger {
    limits: RegistryLimits,
    entries: BTreeMap<WorkflowRegistryKey, RegistryEntry>,
    total_bytes: u64,
    start_sequence: u64,
    evictions: u64,
    active_idempotency: BTreeSet<(WorkflowRegistryKey, String)>,
}

impl Default for WorkflowRegistryLedger {
    fn default() -> Self {
        Self::new(RegistryLimits::default())
    }
}

impl WorkflowRegistryLedger {
    pub(crate) fn new(limits: RegistryLimits) -> Self {
        Self {
            limits,
            entries: BTreeMap::new(),
            total_bytes: 0,
            start_sequence: 0,
            evictions: 0,
            active_idempotency: BTreeSet::new(),
        }
    }

    pub(crate) fn limits(&self) -> RegistryLimits {
        self.limits
    }

    pub(crate) fn set_limits(&mut self, limits: RegistryLimits) {
        self.limits = limits;
        self.observe();
    }

    pub(crate) fn record_static(
        &mut self,
        key: WorkflowRegistryKey,
        document: WorkflowDocument,
    ) -> Result<(), CoreError> {
        let canonical_bytes = Self::canonical_bytes(&document)?;
        if let Some(existing) = self.entries.get_mut(&key) {
            if DocumentHash::definition_hash(&existing.document)
                .ok()
                .zip(DocumentHash::definition_hash(&document).ok())
                .is_some_and(|(existing, next)| existing == next)
            {
                existing.dynamic = false;
                return Ok(());
            }
            return Err(CoreError::WorkflowRegistrationConflict);
        }
        self.total_bytes = self.total_bytes.saturating_add(canonical_bytes);
        self.entries.insert(
            key,
            RegistryEntry {
                document,
                canonical_bytes,
                dynamic: false,
                last_started: 0,
                in_flight: 0,
            },
        );
        self.observe();
        Ok(())
    }

    pub(crate) fn record_dynamic(
        &mut self,
        key: WorkflowRegistryKey,
        document: WorkflowDocument,
    ) -> Result<Vec<EvictedRegistryEntry>, CoreError> {
        let canonical_bytes = Self::canonical_bytes(&document)?;
        if let Some(existing) = self.entries.get(&key) {
            if DocumentHash::definition_hash(&existing.document)
                .ok()
                .zip(DocumentHash::definition_hash(&document).ok())
                .is_some_and(|(existing, next)| existing == next)
            {
                return Ok(Vec::new());
            }
            if !existing.dynamic {
                return Err(Self::registry_error(
                    "FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL",
                    "static workflow definitions cannot be replaced",
                ));
            }
            return Err(CoreError::WorkflowRegistrationConflict);
        }

        let mut evicted = Vec::new();
        if !self.fits(canonical_bytes) {
            if self.limits.registry_eviction == RegistryEviction::None {
                return Err(Self::registry_full());
            }
            let mut remaining_count = self.entries.len();
            let mut remaining_bytes = self.total_bytes;
            let mut selected = Vec::new();
            let mut selected_keys = BTreeSet::new();
            while remaining_count >= self.limits.registered_workflow_versions
                || remaining_bytes.saturating_add(canonical_bytes)
                    > self.limits.registered_definition_bytes
            {
                let candidate = self
                    .entries
                    .iter()
                    .filter(|(key, entry)| {
                        entry.dynamic && entry.in_flight == 0 && !selected_keys.contains(*key)
                    })
                    .min_by_key(|(_, entry)| entry.last_started)
                    .map(|(key, entry)| (key.clone(), entry.canonical_bytes));
                let Some((key, bytes)) = candidate else {
                    return Err(Self::registry_full());
                };
                remaining_count = remaining_count.saturating_sub(1);
                remaining_bytes = remaining_bytes.saturating_sub(bytes);
                selected_keys.insert(key.clone());
                selected.push(key);
            }
            for candidate in selected {
                if let Some(entry) = self.entries.remove(&candidate) {
                    self.total_bytes = self.total_bytes.saturating_sub(entry.canonical_bytes);
                    self.evictions = self.evictions.saturating_add(1);
                    Metrics::host_workflow_eviction();
                    evicted.push((candidate, entry.document));
                }
            }
        }

        self.total_bytes = self.total_bytes.saturating_add(canonical_bytes);
        self.entries.insert(
            key,
            RegistryEntry {
                document,
                canonical_bytes,
                dynamic: true,
                last_started: self.start_sequence,
                in_flight: 0,
            },
        );
        self.observe();
        Ok(evicted)
    }

    pub(crate) fn get(&self, key: &WorkflowRegistryKey) -> Option<&RegistryEntry> {
        self.entries.get(key)
    }

    pub(crate) fn start(
        &mut self,
        key: &WorkflowRegistryKey,
        idempotency_key: Option<&str>,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        self.start_sequence = self.start_sequence.saturating_add(1);
        entry.last_started = self.start_sequence;
        if let Some(idempotency_key) = idempotency_key.filter(|key| !key.is_empty())
            && !self
                .active_idempotency
                .insert((key.clone(), idempotency_key.to_owned()))
        {
            self.observe();
            return false;
        }
        entry.in_flight = entry.in_flight.saturating_add(1);
        self.observe();
        true
    }

    pub(crate) fn finish(&mut self, key: &WorkflowRegistryKey, idempotency_key: Option<&str>) {
        if let Some(idempotency_key) = idempotency_key.filter(|key| !key.is_empty())
            && !self
                .active_idempotency
                .remove(&(key.clone(), idempotency_key.to_owned()))
        {
            return;
        }
        if let Some(entry) = self.entries.get_mut(key) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
            self.observe();
        }
    }

    pub(crate) fn unregister(
        &mut self,
        key: &WorkflowRegistryKey,
    ) -> Result<Option<WorkflowDocument>, CoreError> {
        let Some(entry) = self.entries.get(key) else {
            return Ok(None);
        };
        if !entry.dynamic {
            return Ok(None);
        }
        if entry.in_flight > 0 {
            return Err(Self::registry_error(
                "FLEKTOR.HOST.WORKFLOW_IN_USE",
                "workflow version has executions in flight",
            ));
        }
        let Some(entry) = self.entries.remove(key) else {
            return Ok(None);
        };
        self.total_bytes = self.total_bytes.saturating_sub(entry.canonical_bytes);
        self.observe();
        Ok(Some(entry.document))
    }

    pub(crate) fn validate_static_limits(&self) -> Result<(), CoreError> {
        if self.entries.len() > self.limits.registered_workflow_versions
            || self.total_bytes > self.limits.registered_definition_bytes
        {
            return Err(Self::registry_full());
        }
        Ok(())
    }

    pub(crate) fn metrics_snapshot(&self) -> (usize, u64, u64) {
        (self.entries.len(), self.total_bytes, self.evictions)
    }

    fn fits(&self, incoming_bytes: u64) -> bool {
        self.entries.len() < self.limits.registered_workflow_versions
            && self.total_bytes.saturating_add(incoming_bytes)
                <= self.limits.registered_definition_bytes
    }

    fn canonical_bytes(document: &WorkflowDocument) -> Result<u64, CoreError> {
        let bytes = DocumentHash::canonical_definition_bytes(document).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "workflow definition cannot be canonicalized".into(),
            }
        })?;
        u64::try_from(bytes.len()).map_err(|_| CoreError::InvalidCommand {
            reason: "workflow definition exceeds the supported byte range".into(),
        })
    }

    fn registry_full() -> CoreError {
        Self::registry_error(
            "FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL",
            "workflow definition registry reached its configured limit",
        )
    }

    fn registry_error(code: &str, message: &str) -> CoreError {
        StructuredError::new(code, message).into_error()
    }

    fn observe(&self) {
        let (count, bytes, _) = self.metrics_snapshot();
        Metrics::host_registered_workflow_versions(count);
        Metrics::host_registered_definition_bytes(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::{RegistryEviction, RegistryLimits, WorkflowRegistryLedger};
    use crate::domain::context::ProductScope;
    use crate::domain::workflow::WorkflowDocument;

    fn key(version: &str) -> (ProductScope, String, String) {
        (ProductScope::default(), "workflow".into(), version.into())
    }

    fn limits(eviction: RegistryEviction) -> RegistryLimits {
        RegistryLimits {
            registered_workflow_versions: 2,
            registered_definition_bytes: 1024 * 1024,
            registry_eviction: eviction,
        }
    }

    fn document(id: &str) -> WorkflowDocument {
        let mut document = WorkflowDocument::default();
        document.workflow.id = id.into();
        document
    }

    #[test]
    fn static_entries_count_toward_both_limits() {
        let mut ledger = WorkflowRegistryLedger::new(limits(RegistryEviction::None));
        ledger
            .record_static(key("1.0.0"), document("one"))
            .expect("static registration");
        ledger
            .record_static(key("2.0.0"), document("two"))
            .expect("static registration");
        assert_eq!(ledger.metrics_snapshot().0, 2);
        assert!(ledger.validate_static_limits().is_ok());
        assert!(
            ledger
                .record_dynamic(key("3.0.0"), document("three"))
                .is_err()
        );
    }

    #[test]
    fn lru_evicts_only_dynamic_entries_without_in_flight_work() {
        let mut configured = limits(RegistryEviction::Lru);
        configured.registered_workflow_versions = 3;
        let mut ledger = WorkflowRegistryLedger::new(configured);
        ledger
            .record_static(key("1.0.0"), document("static"))
            .expect("static registration");
        ledger
            .record_dynamic(key("2.0.0"), document("dynamic-two"))
            .expect("dynamic registration");
        ledger.start(&key("2.0.0"), None);
        let evicted = ledger
            .record_dynamic(key("3.0.0"), document("dynamic-three"))
            .expect("second dynamic registration");
        assert!(evicted.is_empty());
        let evicted = ledger
            .record_dynamic(key("4.0.0"), document("dynamic-four"))
            .expect("LRU registration");
        assert_eq!(evicted.len(), 1);
        assert_eq!(evicted[0].0, key("3.0.0"));
        assert!(ledger.get(&key("1.0.0")).is_some());
        assert!(ledger.get(&key("2.0.0")).is_some());
        assert!(ledger.get(&key("3.0.0")).is_none());
        assert!(ledger.get(&key("4.0.0")).is_some());
    }

    #[test]
    fn unregister_rejects_in_flight_entries_and_keeps_static_entries() {
        let mut ledger = WorkflowRegistryLedger::new(limits(RegistryEviction::None));
        ledger
            .record_static(key("1.0.0"), document("static"))
            .expect("static registration");
        ledger
            .record_dynamic(key("2.0.0"), document("dynamic"))
            .expect("dynamic registration");
        ledger.start(&key("2.0.0"), None);
        assert!(ledger.unregister(&key("2.0.0")).is_err());
        ledger.finish(&key("2.0.0"), None);
        assert!(
            ledger
                .unregister(&key("2.0.0"))
                .expect("unregister")
                .is_some()
        );
        assert!(
            ledger
                .unregister(&key("1.0.0"))
                .expect("static no-op")
                .is_none()
        );
    }

    #[test]
    fn static_registration_promotes_an_identical_dynamic_entry() {
        let mut configured = limits(RegistryEviction::Lru);
        configured.registered_workflow_versions = 1;
        let mut ledger = WorkflowRegistryLedger::new(configured);
        ledger
            .record_dynamic(key("1.0.0"), document("shared"))
            .expect("dynamic registration");
        ledger
            .record_static(key("1.0.0"), document("shared"))
            .expect("static registration");

        let error = ledger
            .record_dynamic(key("2.0.0"), document("second"))
            .expect_err("static definitions are not evicted");

        assert_eq!(
            error,
            WorkflowRegistryLedger::registry_full(),
            "static promotion keeps the configured count bound"
        );
        assert!(ledger.get(&key("1.0.0")).is_some());
        assert_eq!(ledger.metrics_snapshot().2, 0);
    }

    #[test]
    fn failed_lru_registration_does_not_evict_entries() {
        let mut ledger = WorkflowRegistryLedger::new(limits(RegistryEviction::Lru));
        ledger
            .record_dynamic(key("1.0.0"), document("first"))
            .expect("dynamic registration");
        let mut oversized = document("oversized");
        oversized.workflow.name = "x".repeat(1024 * 1024);

        assert!(ledger.record_dynamic(key("2.0.0"), oversized).is_err());
        assert!(ledger.get(&key("1.0.0")).is_some());
        assert_eq!(ledger.metrics_snapshot().2, 0);
    }

    #[test]
    fn repeated_idempotent_starts_hold_one_in_flight_count() {
        let mut ledger = WorkflowRegistryLedger::new(limits(RegistryEviction::None));
        ledger
            .record_dynamic(key("1.0.0"), document("dynamic"))
            .expect("dynamic registration");

        assert!(ledger.start(&key("1.0.0"), Some("request-1")));
        assert!(!ledger.start(&key("1.0.0"), Some("request-1")));
        assert_eq!(
            ledger.get(&key("1.0.0")).map(|entry| entry.in_flight),
            Some(1)
        );
        ledger.finish(&key("1.0.0"), Some("request-1"));
        ledger.finish(&key("1.0.0"), Some("request-1"));
        assert_eq!(
            ledger.get(&key("1.0.0")).map(|entry| entry.in_flight),
            Some(0)
        );
    }
}
