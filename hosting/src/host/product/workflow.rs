//! Workflow normalization, registration, and registry operations.

use crate::application::plan::WorkflowCompiler;
use crate::application::validate::ValidatedDocumentCache;
use crate::contracts::telemetry::Metrics;
use crate::domain::context::ProductScope;
use crate::domain::error::{CoreError, StructuredError, ValidationIssue, ValidationReport};
use crate::domain::utils::Version;
use crate::domain::workflow::{
    DefinitionLifecycle, DocumentHash, RegistrationDecision, WorkflowDocument, WorkflowProgram,
    WorkflowRegistration, WorkflowRegistryError, WorkflowRegistryPort,
};
use crate::engine_core::host::diagnostics::{HostDiagnostic, HostDiagnosticCode};
use crate::engine_core::host::host_state::HostLifecycleState;
use crate::engine_core::host::product::FlektorRuntime;
use crate::engine_core::host::product::registry::{
    DefinitionLoadClassification, WorkflowLoadFailure, WorkflowRegistryKey,
    registration_from_loaded_definition,
};
use crate::engine_core::host::product::source::WorkflowSource;
use chrono::{DateTime, Utc};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::timeout;

const DEFAULT_DEFINITION_LOAD_TIMEOUT: Duration = Duration::from_secs(30);

impl FlektorRuntime {
    /// Confirms a staged registration is valid for promotion by the live Host.
    pub fn validate_workflow_promotion(
        &mut self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        registration.validate()?;
        if registration.lifecycle == DefinitionLifecycle::Staged {
            return Err(CoreError::PolicyRejected {
                reason: "workflow version must be validated before promotion".into(),
            });
        }
        match &registration.program {
            WorkflowProgram::Graph { document } => {
                self.validate_node_cache_provider(document)?;
                self.validate_and_compile_graph(document)?;
                if let Some(diagnostic) = self.host.check(document).into_iter().next() {
                    if diagnostic.code == HostDiagnosticCode::UnknownOperation {
                        return Err(CoreError::OperatorUnavailable {
                            kind: diagnostic.selector,
                        });
                    }
                    return Err(CoreError::PolicyRejected {
                        reason: "workflow version does not match the live operator catalog".into(),
                    });
                }
            }
            WorkflowProgram::Extension { .. } => self
                .workflow_extensions
                .validate_if_mounted(registration)
                .map_err(|_| CoreError::PolicyRejected {
                    reason: "workflow version does not match the live extension catalog".into(),
                })?,
        }
        Ok(())
    }

    /// Returns the optional workflow registry configured for this runtime.
    pub fn workflow_registry(&self) -> Option<Arc<dyn WorkflowRegistryPort>> {
        self.workflow_registry
            .as_ref()
            .map(|registry| Arc::clone(registry) as Arc<dyn WorkflowRegistryPort>)
    }

    pub(crate) async fn load_workflow_definition(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        version: Version,
        timeout_ms: Option<u64>,
        deadline_at: Option<DateTime<Utc>>,
    ) -> Result<Option<WorkflowDocument>, CoreError> {
        let Some(loader) = self.definition_loader.clone() else {
            return Ok(None);
        };
        let key = (scope.clone(), workflow_id.to_owned(), version.to_string());
        let cell = {
            let mut flights = self.definition_loads.lock().await;
            flights.retain(|_, flight| flight.strong_count() > 0);
            let existing = self
                .workflow_registry_ledger
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "workflow registry ledger is poisoned".into(),
                })?
                .get(&key)
                .map(|entry| entry.document.clone());
            if let Some(document) = existing {
                return Ok(Some(document));
            }
            if let Some(flight) = flights.get(&key).and_then(Weak::upgrade) {
                flight
            } else {
                let flight = Arc::new(OnceCell::new());
                flights.insert(key.clone(), Arc::downgrade(&flight));
                flight
            }
        };
        let scope = scope.clone();
        let workflow_id = workflow_id.to_owned();
        let result = cell
            .get_or_init(|| async {
                let mut load_timeout = Some(
                    timeout_ms
                        .map(Duration::from_millis)
                        .unwrap_or(DEFAULT_DEFINITION_LOAD_TIMEOUT),
                );
                if let Some(deadline_at) = deadline_at {
                    let remaining = (deadline_at - Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO);
                    load_timeout = Some(load_timeout.map_or(remaining, |limit| limit.min(remaining)));
                }
                let loaded = if let Some(load_timeout) = load_timeout {
                    match timeout(
                        load_timeout,
                        loader.load(&scope, &workflow_id, &version),
                    )
                    .await
                    {
                        Ok(result) => result,
                        Err(_) => {
                            Metrics::host_workflow_load("timeout");
                            return Err(WorkflowLoadFailure::loader(
                                DefinitionLoadClassification::Retryable,
                            ));
                        }
                    }
                } else {
                    loader.load(&scope, &workflow_id, &version).await
                };
                let loaded = match loaded {
                    Ok(loaded) => loaded,
                    Err(error) => {
                        Metrics::host_workflow_load("failed");
                        return Err(WorkflowLoadFailure::loader(error.classification));
                    }
                };
                if loaded.document.workflow.id != workflow_id {
                    Metrics::host_workflow_load("failed");
                    return Err(WorkflowLoadFailure::invalid_definition());
                }
                let actual_digest = match DocumentHash::definition_hash(&loaded.document) {
                    Ok(digest) => digest,
                    Err(_) => {
                        Metrics::host_workflow_load("failed");
                        return Err(WorkflowLoadFailure::invalid_definition());
                    }
                };
                if loaded
                    .expected_digest
                    .strip_prefix("sha256:")
                    .unwrap_or(&loaded.expected_digest)
                    != actual_digest
                {
                    Metrics::host_workflow_load("digest_mismatch");
                    return Err(WorkflowLoadFailure::digest_mismatch());
                }
                if self
                    .validate_and_compile_graph(&loaded.document)
                    .and_then(|()| self.validate_node_cache_provider(&loaded.document))
                    .is_err()
                {
                    Metrics::host_workflow_load("failed");
                    return Err(WorkflowLoadFailure::invalid_definition());
                }
                let document = loaded.document;
                let registration = registration_from_loaded_definition(
                    &scope,
                    &workflow_id,
                    version,
                    document.clone(),
                );
                if registration.validate().is_err() {
                    Metrics::host_workflow_load("failed");
                    return Err(WorkflowLoadFailure::invalid_definition());
                }
                if let Some(registry) = &self.workflow_registry
                    && let Err(error) = registry.register(registration.clone()).await
                {
                    Metrics::host_workflow_load("failed");
                    let classification = match error {
                        WorkflowRegistryError::RegistrationConflict
                        | WorkflowRegistryError::RegistrationRejected
                        | WorkflowRegistryError::DefinitionValidation(_) => {
                            DefinitionLoadClassification::Terminal
                        }
                        _ => DefinitionLoadClassification::Retryable,
                    };
                    return Err(WorkflowLoadFailure::loader(classification));
                }
                if let Err(error) = self.install_registration(&registration) {
                    Metrics::host_workflow_load("failed");
                    if matches!(&error, CoreError::Structured(structured) if structured.code == "FLEKTOR.HOST.WORKFLOW_REGISTRY_FULL") {
                        return Err(WorkflowLoadFailure::registry_full());
                    }
                    return Err(WorkflowLoadFailure::invalid_definition());
                }
                Metrics::host_workflow_load("success");
                Ok(document)
            })
            .await
            .clone();
        result
            .map(Some)
            .map_err(WorkflowLoadFailure::into_core_error)
    }

    /// Validates and persists a workflow registration in the configured registry.
    pub async fn register_workflow(
        &mut self,
        registration: WorkflowRegistration,
    ) -> Result<RegistrationDecision, WorkflowRegistryError> {
        if let Some(authorization) = &self.host.ports().tenant_operator_authorization {
            authorization
                .authorize_registration(&registration, self.host.registry().as_operator_registry())
                .await
                .map_err(WorkflowRegistryError::from_core_error)?;
        }
        self.workflow_extensions
            .validate_if_mounted(&registration)
            .map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        if let WorkflowProgram::Graph { document } = &registration.program {
            self.validate_node_cache_provider(document)
                .map_err(WorkflowRegistryError::from_core_error)?;
            self.validate_and_compile_graph(document)
                .map_err(WorkflowRegistryError::from_core_error)?;
            self.validate_workflow_call_candidates(&registration, document)
                .await
                .map_err(WorkflowRegistryError::from_core_error)?;
        }
        let registry = self
            .workflow_registry
            .as_ref()
            .ok_or_else(|| WorkflowRegistryError::Persistence("ExecutionStore is required".into()))?
            .clone();
        let decision = registry.register(registration).await?;
        self.install_registration(&decision.registration)
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        Ok(decision)
    }

    async fn validate_workflow_call_candidates(
        &self,
        registration: &WorkflowRegistration,
        document: &WorkflowDocument,
    ) -> Result<(), CoreError> {
        let Some(registry) = self.workflow_registry.as_ref() else {
            return Ok(());
        };
        let mut issues = Vec::new();
        for (node_index, node) in document.nodes.iter().enumerate() {
            let Some(choices) = node
                .input
                .get("version")
                .and_then(serde_json::Value::as_object)
                .filter(|version| version.len() == 1)
                .and_then(|version| version.get("$weightedPick"))
                .and_then(serde_json::Value::as_object)
                .and_then(|weighted_pick| weighted_pick.get("choices"))
                .and_then(serde_json::Value::as_array)
            else {
                continue;
            };
            let Some(workflow_id) = node
                .input
                .get("workflowId")
                .and_then(serde_json::Value::as_str)
            else {
                continue;
            };
            for (choice_index, choice) in choices.iter().enumerate() {
                let Some(version_text) = choice
                    .as_array()
                    .and_then(|pair| pair.first())
                    .and_then(serde_json::Value::as_str)
                else {
                    continue;
                };
                let version = match Version::parse(version_text) {
                    Ok(version) => version,
                    Err(_) => {
                        issues.push(ValidationIssue::error(
                            format!(
                                "nodes[{node_index}].input.version.$weightedPick.choices[{choice_index}][0]"
                            ),
                            "WORKFLOW_CALL_VERSION_UNKNOWN",
                            "candidate workflow version does not exist in this scope",
                        ));
                        continue;
                    }
                };
                let registered = registry
                    .lookup(&registration.scope, workflow_id, &version)
                    .await
                    .map_err(WorkflowRegistryError::into_core_error)?;
                if registered.is_some() {
                    continue;
                }
                if self
                    .load_workflow_definition(&registration.scope, workflow_id, version, None, None)
                    .await?
                    .is_some()
                {
                    continue;
                }
                issues.push(ValidationIssue::error(
                    format!(
                        "nodes[{node_index}].input.version.$weightedPick.choices[{choice_index}][0]"
                    ),
                    "WORKFLOW_CALL_VERSION_UNKNOWN",
                    "candidate workflow version does not exist in this scope",
                ));
            }
        }
        if issues.is_empty() {
            Ok(())
        } else {
            Err(CoreError::Validation(Box::new(ValidationReport::new(
                issues,
            ))))
        }
    }

    fn validate_and_compile_graph(&self, document: &WorkflowDocument) -> Result<(), CoreError> {
        self.host.validate_expression_functions(document)?;
        let registry = self.host.registry().as_operator_registry();
        let validated = ValidatedDocumentCache::global()
            .get_or_validate_with_decimal_policy(
                document,
                registry,
                self.decimal_expressions_enabled,
            )
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        WorkflowCompiler::global().get_or_compile(&validated)?;
        Ok(())
    }

    fn validate_node_cache_provider(&self, document: &WorkflowDocument) -> Result<(), CoreError> {
        if !self.host.ports().node_cache_policy_disabled
            && self.host.ports().cache.is_none()
            && document
                .nodes
                .iter()
                .any(|node| node.policies.cache.is_some())
        {
            return Err(CoreError::CapabilityUnavailable {
                capability: "node cache provider".into(),
            });
        }
        Ok(())
    }

    /// Looks up a scoped workflow version and caches its document for local execution.
    pub async fn lookup_workflow(
        &mut self,
        scope: &ProductScope,
        workflow_id: &str,
        version: &str,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let version = version
            .parse::<Version>()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let registry = self
            .workflow_registry
            .as_ref()
            .ok_or_else(|| WorkflowRegistryError::Persistence("ExecutionStore is required".into()))?
            .clone();
        let registration = registry.lookup(scope, workflow_id, &version).await?;
        if let Some(registration) = &registration {
            self.install_registration(registration)
                .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        }
        Ok(registration)
    }

    /// Reports whether a workflow version is already cached in this runtime.
    pub fn has_registered_workflow(&self, workflow_id: &str, version: &str) -> bool {
        self.has_registered_workflow_in_scope(&ProductScope::default(), workflow_id, version)
    }

    /// Reports whether a scoped workflow version is already cached in this runtime.
    pub fn has_registered_workflow_in_scope(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        version: &str,
    ) -> bool {
        self.versioned_workflows
            .contains_key(&(scope.clone(), workflow_id.into(), version.into()))
            || (scope == &ProductScope::default() && self.workflows.contains_key(workflow_id))
            || self.workflow_registry_ledger.lock().is_ok_and(|ledger| {
                ledger
                    .get(&(scope.clone(), workflow_id.into(), version.into()))
                    .is_some()
            })
    }

    pub(crate) fn install_registration(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        let WorkflowProgram::Graph { document } = &registration.program else {
            return Ok(());
        };
        let key = (
            registration.scope.clone(),
            document.workflow.id.clone(),
            registration.version.to_string(),
        );
        let evicted = self
            .workflow_registry_ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?
            .record_dynamic(key.clone(), document.clone())?;
        for (evicted_key, evicted_document) in evicted {
            self.remove_registry_maps(&evicted_key, &evicted_document)?;
        }
        self.source_workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .insert(
                (
                    registration.scope.clone(),
                    document.workflow.id.clone(),
                    registration.version.to_string(),
                ),
                document.clone(),
            );
        Ok(())
    }

    /// Removes a dynamic workflow version that has no executions in flight.
    pub fn unregister_workflow(
        &mut self,
        workflow_id: &str,
        version: &str,
        scope: &ProductScope,
    ) -> Result<bool, CoreError> {
        let version = version
            .parse::<Version>()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?
            .to_string();
        let key = (scope.clone(), workflow_id.to_owned(), version);
        let removed = self
            .workflow_registry_ledger
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "workflow registry ledger is poisoned".into(),
            })?
            .unregister(&key)?;
        let Some(document) = removed else {
            if self
                .workflow_registry_ledger
                .lock()
                .is_ok_and(|ledger| ledger.get(&key).is_some())
            {
                return Err(CoreError::Structured(Box::new(StructuredError::new(
                    "FLEKTOR.HOST.WORKFLOW_IN_USE",
                    "static workflow definitions cannot be removed",
                ))));
            }
            return Ok(false);
        };
        self.remove_registry_maps(&key, &document)?;
        Ok(true)
    }

    fn remove_registry_maps(
        &self,
        key: &WorkflowRegistryKey,
        document: &WorkflowDocument,
    ) -> Result<(), CoreError> {
        if let Some(registry) = &self.workflow_registry {
            let version = key.2.parse::<Version>().map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
            registry
                .remove_cached_registration(&key.0, &key.1, version)
                .map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?;
        }
        self.source_workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .remove(&(key.0.clone(), key.1.clone(), key.2.clone()));
        if let Ok(digest) = DocumentHash::definition_hash(document) {
            WorkflowCompiler::global().remove_definition(&digest);
            ValidatedDocumentCache::global().remove_definition(&digest);
        }
        Ok(())
    }

    /// Adds a previously validated registration to the local workflow cache.
    pub fn cache_workflow_registration(
        &self,
        registration: &WorkflowRegistration,
    ) -> Result<(), CoreError> {
        self.install_registration(registration)
    }

    /// Registers a workflow source before the runtime starts serving.
    pub fn register(&mut self, source: WorkflowSource) -> Result<String, CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Built {
            return Err(CoreError::Message {
                message: "workflows can only be registered before the runtime is serving".into(),
            });
        }
        self.register_normalized_versioned(source, "1.0.0", false)
    }

    /// Registers or replaces a workflow source while the runtime is active.
    pub fn register_dynamic(&mut self, source: WorkflowSource) -> Result<String, CoreError> {
        self.register_dynamic_versioned(source, "1.0.0")
    }

    /// Registers or replaces a workflow source at an explicit version.
    pub fn register_dynamic_versioned(
        &mut self,
        source: WorkflowSource,
        version: &str,
    ) -> Result<String, CoreError> {
        match self.host.lifecycle_state() {
            HostLifecycleState::Built | HostLifecycleState::Started => {}
            _state => {
                return Err(CoreError::Message {
                    message: format!(
                        "workflows cannot be registered while runtime is in {state:?} state",
                        state = "<redacted>"
                    ),
                });
            }
        }
        self.register_normalized_versioned(source, version, true)
    }

    /// Normalizes and validates a workflow source without registering it.
    pub fn validate_source(
        &mut self,
        source: WorkflowSource,
    ) -> Result<Vec<HostDiagnostic>, CoreError> {
        let document = source.normalize()?;
        Ok(self.host.check(&document))
    }

    fn register_normalized_versioned(
        &mut self,
        source: WorkflowSource,
        version: &str,
        dynamic: bool,
    ) -> Result<String, CoreError> {
        let version = version.trim();
        if version.is_empty() {
            return Err(CoreError::Message {
                message: "workflow version must not be empty".into(),
            });
        }
        let document = source.normalize()?;
        let workflow_id = document.workflow.id.clone();
        if workflow_id.trim().is_empty() {
            return Err(CoreError::Message {
                message: "workflow id must not be empty".into(),
            });
        }
        self.validate_and_compile_graph(&document)?;
        self.validate_node_cache_provider(&document)?;
        let diagnostics = self.host.check(&document);
        if !diagnostics.is_empty() {
            return Err(CoreError::Message {
                message: format!("workflow registration failed: {}", "<redacted>"),
            });
        }
        let key = (
            ProductScope::default(),
            workflow_id.clone(),
            version.to_string(),
        );
        if self.versioned_workflows.contains_key(&key) {
            return Err(CoreError::Message {
                message: format!("workflow \"{workflow_id}@{version}\" is already registered"),
            });
        }
        let evicted = {
            let mut ledger =
                self.workflow_registry_ledger
                    .lock()
                    .map_err(|_| CoreError::Store {
                        reason: "workflow registry ledger is poisoned".into(),
                    })?;
            if dynamic {
                ledger.record_dynamic(key.clone(), document.clone())?
            } else {
                ledger.record_static(key.clone(), document.clone())?;
                Vec::new()
            }
        };
        for (evicted_key, evicted_document) in evicted {
            self.remove_registry_maps(&evicted_key, &evicted_document)?;
        }
        if !dynamic {
            Arc::make_mut(&mut self.versioned_workflows).insert(key, document.clone());
            Arc::make_mut(&mut self.workflows).insert(workflow_id.clone(), document.clone());
        }
        self.source_workflows
            .lock()
            .map_err(|_| CoreError::Store {
                reason: "source workflow map is poisoned".into(),
            })?
            .insert(
                (
                    ProductScope::default(),
                    workflow_id.clone(),
                    version.to_string(),
                ),
                document.clone(),
            );
        if let Some(store) = self.host.store() {
            store.register_definition(Arc::new(document), version);
        }
        Ok(workflow_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::workflow::WorkflowDocument;
    use crate::engine_core::host::product::{
        DefinitionLoadError, DefinitionLoader, LoadedWorkflowDefinition,
    };
    use async_trait::async_trait;
    use serde_json::json;
    use std::future::pending as FuturePending;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::task::yield_now as TaskYieldNow;

    struct TestDefinitionLoader {
        document: WorkflowDocument,
        expected_digest: String,
        stalls: bool,
        failure: Option<DefinitionLoadClassification>,
        calls: AtomicUsize,
    }

    impl TestDefinitionLoader {
        fn success(document: WorkflowDocument) -> Self {
            Self {
                expected_digest: DocumentHash::definition_hash(&document)
                    .expect("test definition digest"),
                document,
                stalls: false,
                failure: None,
                calls: AtomicUsize::new(0),
            }
        }

        fn failing(
            document: WorkflowDocument,
            classification: DefinitionLoadClassification,
        ) -> Self {
            let mut loader = Self::success(document);
            loader.failure = Some(classification);
            loader
        }

        fn stalled(document: WorkflowDocument) -> Self {
            let mut loader = Self::success(document);
            loader.stalls = true;
            loader
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl DefinitionLoader for TestDefinitionLoader {
        async fn load(
            &self,
            _scope: &ProductScope,
            _workflow_id: &str,
            _version: &Version,
        ) -> Result<LoadedWorkflowDefinition, DefinitionLoadError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.stalls {
                FuturePending::<()>().await;
            }
            TaskYieldNow().await;
            if let Some(classification) = self.failure {
                return Err(DefinitionLoadError { classification });
            }
            Ok(LoadedWorkflowDefinition {
                document: self.document.clone(),
                expected_digest: self.expected_digest.clone(),
            })
        }
    }

    fn document(id: &str) -> WorkflowDocument {
        WorkflowDocument::from_test_value(json!({
            "workflow": {
                "id": id,
                "entry": ["start"],
                "event_schema": {"type": "object"}
            },
            "nodes": [{"id": "start", "operation": "mapping"}]
        }))
    }

    fn load_error_code(error: &CoreError) -> Option<&str> {
        match error {
            CoreError::Structured(error) => Some(error.code.as_str()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn definition_loader_validates_and_caches_the_expected_version() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let document = document("loaded");
        let loader = Arc::new(TestDefinitionLoader::success(document.clone()));
        runtime
            .set_definition_loader(loader.clone())
            .expect("configure loader");

        let loaded = runtime
            .load_workflow_definition(
                &ProductScope::default(),
                "loaded",
                Version::parse("2.0.0").expect("version"),
                None,
                None,
            )
            .await
            .expect("load definition");

        assert_eq!(loaded, Some(document));
        assert!(runtime.has_registered_workflow_in_scope(
            &ProductScope::default(),
            "loaded",
            "2.0.0"
        ));
        let persisted = runtime
            .workflow_registry
            .as_ref()
            .expect("durable registry")
            .lookup(
                &ProductScope::default(),
                "loaded",
                &Version::parse("2.0.0").expect("version"),
            )
            .await
            .expect("durable registry lookup")
            .expect("loaded version persisted");
        assert_eq!(persisted.definition_id, "loaded");
        assert_eq!(loader.calls(), 1);
    }

    #[tokio::test]
    async fn definition_loader_preserves_loader_failure_classification() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let loader = Arc::new(TestDefinitionLoader::failing(
            document("loaded"),
            DefinitionLoadClassification::Pausable,
        ));
        runtime
            .set_definition_loader(loader)
            .expect("configure loader");

        let error = runtime
            .load_workflow_definition(
                &ProductScope::default(),
                "loaded",
                Version::parse("2.0.0").expect("version"),
                None,
                None,
            )
            .await
            .expect_err("loader failure");

        assert_eq!(
            load_error_code(&error),
            Some("FLEKTOR.HOST.WORKFLOW_LOAD_FAILED")
        );
        let CoreError::Structured(error) = error else {
            panic!("loader error should be structured");
        };
        assert_eq!(error.details, vec![json!({"classification": "pausable"})]);
    }

    #[tokio::test]
    async fn definition_loader_rejects_digest_mismatch_before_registration() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let mut loader = TestDefinitionLoader::success(document("loaded"));
        loader.expected_digest = "sha256:deadbeef".into();
        runtime
            .set_definition_loader(Arc::new(loader))
            .expect("configure loader");

        let error = runtime
            .load_workflow_definition(
                &ProductScope::default(),
                "loaded",
                Version::parse("2.0.0").expect("version"),
                None,
                None,
            )
            .await
            .expect_err("digest mismatch");

        assert_eq!(
            load_error_code(&error),
            Some("FLEKTOR.HOST.WORKFLOW_DIGEST_MISMATCH")
        );
        assert!(!runtime.has_registered_workflow_in_scope(
            &ProductScope::default(),
            "loaded",
            "2.0.0"
        ));
    }

    #[tokio::test]
    async fn definition_loader_obeys_the_start_timeout() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let loader = Arc::new(TestDefinitionLoader::stalled(document("loaded")));
        runtime
            .set_definition_loader(loader.clone())
            .expect("configure loader");

        let error = runtime
            .load_workflow_definition(
                &ProductScope::default(),
                "loaded",
                Version::parse("2.0.0").expect("version"),
                Some(1),
                None,
            )
            .await
            .expect_err("loader timeout");

        assert_eq!(
            load_error_code(&error),
            Some("FLEKTOR.HOST.WORKFLOW_LOAD_FAILED")
        );
        assert_eq!(loader.calls(), 1);
    }

    #[tokio::test]
    async fn concurrent_definition_requests_share_one_loader_call() {
        let mut runtime = FlektorRuntime::in_memory().expect("runtime");
        let loader = Arc::new(TestDefinitionLoader::success(document("loaded")));
        runtime
            .set_definition_loader(loader.clone())
            .expect("configure loader");
        let runtime = Arc::new(runtime);
        let scope = ProductScope::default();
        let version = Version::parse("2.0.0").expect("version");
        let mut requests = Vec::with_capacity(100);
        for _ in 0..100 {
            let runtime = Arc::clone(&runtime);
            let scope = scope.clone();
            requests.push(tokio::spawn(async move {
                runtime
                    .load_workflow_definition(&scope, "loaded", version, None, None)
                    .await
            }));
        }
        for request in requests {
            assert!(request.await.expect("join request").is_ok());
        }

        assert_eq!(loader.calls(), 1);
    }
}
