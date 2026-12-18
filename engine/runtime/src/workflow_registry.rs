use crate::contracts::ports::ExecutionStore;
use crate::domain::context::{InvocationTarget, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::runtime::IdempotencyKey;
use crate::domain::utils::{Component, Version};
use crate::domain::workflow::registry::WorkflowTagBinding;
use crate::domain::workflow::{
    ExecutionProgramRef, ReceiptOutcome, RegistrationDecision, RegistryState, TagHistoryEntry,
    TagUpdate, VersionDisableUpdate, VersionSelector, WorkflowReceipt, WorkflowRegistration,
    WorkflowRegistryError, WorkflowRegistryPort, WorkflowRegistryRecord, WorkflowTagMutation,
    WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionsQuery,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const DEFAULT_REGISTRY_CACHE_CAPACITY: usize = 4_096;

type RegistrationCacheKey = (ProductScope, String, Version);

/// Coordinates durable workflow registration and selector-based lookup.
///
/// Records are validated and written to [`ExecutionStore`] before entering
/// the process cache. Cache hits are an optimization; persisted records remain
/// the source of truth across restarts and for selector resolution.
///
/// # Errors
///
/// Lookup and registration return [`WorkflowRegistryError`] for invalid
/// records, store failures, missing workflows, or poisoned cache locks.
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use flektor_contracts::ports::ExecutionStore;
/// use flektor_runtime::internal::DurableWorkflowRegistry;
///
/// fn make_registry(
///     store: Arc<dyn ExecutionStore>,
/// ) -> Arc<DurableWorkflowRegistry> {
///     DurableWorkflowRegistry::new(store)
/// }
/// ```
pub struct DurableWorkflowRegistry {
    store: Arc<dyn ExecutionStore>,
    cache: Mutex<CachedRegistry>,
}

struct CachedRegistry {
    state: RegistryState,
    tags_observed_at: DateTime<Utc>,
    capacity: usize,
    access_sequence: u64,
    registration_access: BTreeMap<RegistrationCacheKey, u64>,
}

impl Default for CachedRegistry {
    fn default() -> Self {
        Self {
            state: RegistryState::default(),
            tags_observed_at: Utc::now(),
            capacity: DEFAULT_REGISTRY_CACHE_CAPACITY,
            access_sequence: 0,
            registration_access: BTreeMap::new(),
        }
    }
}

impl CachedRegistry {
    fn mark_tags_observed(&mut self) {
        self.tags_observed_at = Utc::now();
    }

    fn restore(&mut self, registration: WorkflowRegistration) -> Result<(), WorkflowRegistryError> {
        let key = (
            registration.scope.clone(),
            registration.definition_id.clone(),
            registration.version,
        );
        self.state.restore(registration)?;
        self.access_sequence = self.access_sequence.saturating_add(1);
        self.registration_access.insert(key, self.access_sequence);
        self.evict_to_capacity();
        self.mark_tags_observed();
        Ok(())
    }

    fn touch(&mut self, key: RegistrationCacheKey) {
        if !self.registration_access.contains_key(&key) {
            return;
        }
        self.access_sequence = self.access_sequence.saturating_add(1);
        self.registration_access.insert(key, self.access_sequence);
    }

    fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity.max(1);
        self.evict_to_capacity();
    }

    fn evict_to_capacity(&mut self) {
        while self.registration_access.len() > self.capacity {
            let candidate = self
                .registration_access
                .iter()
                .min_by_key(|(_, sequence)| **sequence)
                .map(|(key, _)| key.clone());
            let Some((scope, definition_id, version)) = candidate else {
                return;
            };
            self.registration_access
                .remove(&(scope.clone(), definition_id.clone(), version));
            self.state
                .remove_cached_registration(&scope, &definition_id, version);
        }
    }
}

impl DurableWorkflowRegistry {
    pub fn new(store: Arc<dyn ExecutionStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            cache: Mutex::new(CachedRegistry::default()),
        })
    }

    /// Sets the process cache capacity and evicts least recently used definition bodies.
    pub fn set_cache_capacity(&self, capacity: usize) -> Result<(), WorkflowRegistryError> {
        self.cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?
            .set_capacity(capacity);
        Ok(())
    }

    /// Removes one registration body from the process cache while preserving its durable record.
    pub fn remove_cached_registration(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: Version,
    ) -> Result<bool, WorkflowRegistryError> {
        let key = (scope.clone(), definition_id.to_owned(), version);
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?;
        cache.registration_access.remove(&key);
        let removed = cache
            .state
            .remove_cached_registration(scope, definition_id, version);
        if removed {
            cache.mark_tags_observed();
        }
        Ok(removed)
    }

    pub fn cached_lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?;
        let registration = cache.state.lookup(scope, definition_id, selector.clone())?;
        if let (Some(registration), VersionSelector::Version(version)) =
            (registration.as_ref(), selector)
        {
            cache.touch((scope.clone(), definition_id.into(), version));
            debug_assert_eq!(registration.version, version);
        }
        Ok(registration)
    }

    pub fn cached_tag_bindings(
        &self,
        limit: usize,
    ) -> Result<(Vec<WorkflowTagBinding>, bool), WorkflowRegistryError> {
        let (bindings, truncated, _) = self.cached_tag_bindings_with_observation(limit)?;
        Ok((bindings, truncated))
    }

    pub fn cached_tag_bindings_with_observation(
        &self,
        limit: usize,
    ) -> Result<(Vec<WorkflowTagBinding>, bool, DateTime<Utc>), WorkflowRegistryError> {
        self.cache
            .lock()
            .map(|cache| {
                let (bindings, truncated) = cache.state.tag_bindings(limit);
                (bindings, truncated, cache.tags_observed_at)
            })
            .map_err(|_| WorkflowRegistryError::LockPoisoned)
    }

    pub async fn ensure_cached(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        if matches!(&selector, VersionSelector::Version(_))
            && let Some(registration) =
                self.cached_lookup(scope, definition_id, selector.clone())?
        {
            return Ok(Some(registration));
        }
        let record = self
            .store
            .lookup_workflow(scope, definition_id, selector)
            .await
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let Some(record) = record else {
            return Ok(None);
        };
        record
            .validate()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let registration = record.registration;
        self.cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?
            .restore(registration.clone())?;
        Ok(Some(registration))
    }

    pub async fn register_record(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, WorkflowRegistryError> {
        record
            .validate()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let decision = self
            .store
            .register_workflow(record)
            .await
            .map_err(WorkflowRegistryError::from_core_error)?;
        self.cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?
            .restore(decision.registration.clone())?;
        Ok(decision)
    }

    pub async fn submit_scoped(
        &self,
        scope: &ProductScope,
        target: InvocationTarget,
        input: Value,
        idempotency_key: String,
    ) -> Result<WorkflowReceipt, WorkflowRegistryError> {
        target.ensure_invokable().map_err(|error| match error {
            CoreError::UnsupportedTarget { target } => {
                WorkflowRegistryError::UnsupportedTarget(target)
            }
            other => WorkflowRegistryError::Persistence(other.to_string()),
        })?;
        let (definition_id, version) = match &target {
            InvocationTarget::WorkflowRun {
                workflow_id,
                version,
                ..
            }
            | InvocationTarget::WorkflowHandler {
                workflow_id,
                version,
                ..
            }
            | InvocationTarget::WorkflowInstance {
                workflow_id,
                version,
                ..
            } => (workflow_id.as_str(), *version),
            _ => {
                return Err(WorkflowRegistryError::UnsupportedTarget(target.canonical()));
            }
        };
        let registration = self
            .ensure_cached(scope, definition_id, VersionSelector::Version(version))
            .await?
            .ok_or(WorkflowRegistryError::NotFound)?;
        let key = IdempotencyKey::new(idempotency_key)
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let execution = target
            .derive_execution(&key)
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let binding = registration
            .binding()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let fingerprint = Component::fingerprint(&input)
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        Ok(WorkflowReceipt {
            execution,
            fingerprint,
            program: ExecutionProgramRef::from_registration(&registration, None),
            binding,
            outcome: ReceiptOutcome::Created,
            version_tag: registration.version_tag,
        })
    }
}

#[async_trait]
impl WorkflowRegistryPort for DurableWorkflowRegistry {
    async fn register(
        &self,
        registration: WorkflowRegistration,
    ) -> Result<RegistrationDecision, WorkflowRegistryError> {
        self.register_record(WorkflowRegistryRecord::new(registration))
            .await
    }

    async fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: &Version,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        self.ensure_cached(scope, definition_id, VersionSelector::Version(*version))
            .await
    }

    async fn lookup_selector(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        self.ensure_cached(scope, definition_id, selector).await
    }

    async fn lookup_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let record = self
            .store
            .lookup_workflow_for_start(scope, definition_id, selector)
            .await
            .map_err(WorkflowRegistryError::from_core_error)?;
        let Some(record) = record else {
            return Ok(None);
        };
        record
            .validate()
            .map_err(|error| WorkflowRegistryError::Persistence(error.to_string()))?;
        let registration = record.registration;
        self.cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)?
            .restore(registration.clone())?;
        Ok(Some(registration))
    }

    async fn update_tag(
        &self,
        scope: &ProductScope,
        mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, WorkflowRegistryError> {
        let result = self
            .store
            .update_workflow_tag(scope, mutation)
            .await
            .map_err(WorkflowRegistryError::from_core_error)?;
        *self
            .cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)? = CachedRegistry::default();
        Ok(result)
    }

    async fn set_version_disabled(
        &self,
        scope: &ProductScope,
        mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, WorkflowRegistryError> {
        let result = self
            .store
            .set_workflow_version_disabled(scope, mutation)
            .await
            .map_err(WorkflowRegistryError::from_core_error)?;
        *self
            .cache
            .lock()
            .map_err(|_| WorkflowRegistryError::LockPoisoned)? = CachedRegistry::default();
        Ok(result)
    }

    async fn tag_history(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, WorkflowRegistryError> {
        self.store
            .workflow_tag_history(scope, definition_id, tag)
            .await
            .map_err(WorkflowRegistryError::from_core_error)
    }

    async fn list_versions(
        &self,
        scope: &ProductScope,
        query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, WorkflowRegistryError> {
        self.store
            .list_workflow_versions(scope, query)
            .await
            .map_err(WorkflowRegistryError::from_core_error)
    }

    async fn submit(
        &self,
        _target: InvocationTarget,
        _input: Value,
        _idempotency_key: String,
    ) -> Result<WorkflowReceipt, WorkflowRegistryError> {
        Err(WorkflowRegistryError::UnsupportedTarget(
            "workflow submission requires an explicit product scope".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, ReceiptOutcome, VersionSelector,
        WorkflowDocument, WorkflowProgram, WorkflowRegistration, WorkflowRegistryError,
        WorkflowRegistryPort,
    };
    use crate::local::volatile::VolatileExecutionStore;
    use crate::workflow_registry::DurableWorkflowRegistry;
    use serde_json::json;
    use std::sync::Arc;

    fn scope(environment: &str) -> ProductScope {
        ProductScope::new("org", "project", environment).expect("scope")
    }

    fn registration(environment: &str, value: i64) -> WorkflowRegistration {
        let document = WorkflowDocument::from_json_str(
            &json!({
                "api_version": "1.0.0",
                "workflow": { "id": "orders", "entry": ["start"] },
                "nodes": [{ "id": "start", "operation": "core.mapping", "input": { "value": value } }]
            })
            .to_string(),
        )
        .expect("document");
        WorkflowRegistration {
            scope: scope(environment),
            definition_id: "orders".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    #[tokio::test]
    async fn durable_registration_preserves_the_workflow_conflict_error() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(store);
        registry
            .register(registration("prod", 1))
            .await
            .expect("first workflow version registers");

        let error = registry
            .register(registration("prod", 2))
            .await
            .expect_err("different content cannot replace a registered version");

        assert!(matches!(error, WorkflowRegistryError::RegistrationConflict));
    }

    #[tokio::test]
    async fn cached_tag_observation_advances_when_registry_state_is_restored() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(store);
        let (_, _, before) = registry
            .cached_tag_bindings_with_observation(10)
            .expect("initial cache observation");

        registry
            .register(registration("prod", 1))
            .await
            .expect("registration");
        let (_, _, after) = registry
            .cached_tag_bindings_with_observation(10)
            .expect("updated cache observation");

        assert!(after >= before);
    }

    #[tokio::test]
    async fn registration_is_available_to_a_new_registry_instance_after_restart() {
        let store = VolatileExecutionStore::new(None);
        let first = DurableWorkflowRegistry::new(store.clone());
        let registration = registration("prod", 1);

        let created = first
            .register(registration.clone())
            .await
            .expect("registration");
        let restarted = DurableWorkflowRegistry::new(store);
        let restored = restarted
            .lookup(&registration.scope, "orders", &Version::init())
            .await
            .expect("lookup")
            .expect("restored registration");

        assert_eq!(created.outcome, ReceiptOutcome::Created);
        assert_eq!(restored, registration);
    }

    #[tokio::test]
    async fn identical_registration_is_deduplicated_and_scope_isolation_is_preserved() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(Arc::clone(&store) as Arc<_>);
        let registration = registration("prod", 1);
        let first = registry
            .register(registration.clone())
            .await
            .expect("first registration");
        let duplicate = registry
            .register(WorkflowRegistration {
                version_tag: Some("production".into()),
                ..registration.clone()
            })
            .await
            .expect("duplicate registration");
        let other_scope = registry
            .lookup(&scope("staging"), "orders", &Version::init())
            .await
            .expect("scoped lookup");

        assert_eq!(first.outcome, ReceiptOutcome::Created);
        assert_eq!(duplicate.outcome, ReceiptOutcome::Deduplicated);
        assert_eq!(duplicate.registration.version, Version::init());
        assert!(other_scope.is_none());
    }

    #[tokio::test]
    async fn explicit_cache_removal_preserves_durable_reload() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(store);
        let registration = registration("prod", 1);
        registry
            .register(registration.clone())
            .await
            .expect("persist registration");

        assert!(
            registry
                .remove_cached_registration(
                    &registration.scope,
                    &registration.definition_id,
                    registration.version,
                )
                .expect("remove process cache entry")
        );
        assert!(
            registry
                .cached_lookup(
                    &registration.scope,
                    &registration.definition_id,
                    VersionSelector::Version(registration.version),
                )
                .expect("cache lookup")
                .is_none()
        );

        let reloaded = registry
            .lookup(
                &registration.scope,
                &registration.definition_id,
                &registration.version,
            )
            .await
            .expect("reload from durable store")
            .expect("durable definition remains registered");
        assert_eq!(reloaded, registration);
    }

    #[tokio::test]
    async fn durable_definition_cache_evicts_lru_and_reloads_from_the_store() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(store);
        registry
            .set_cache_capacity(2)
            .expect("cache capacity is configurable");

        let first = registration("prod", 1);
        registry
            .register(first.clone())
            .await
            .expect("first version");
        let second = WorkflowRegistration {
            version: Version::new(1, 0, 1),
            ..registration("prod", 2)
        };
        registry
            .register(second.clone())
            .await
            .expect("second version");

        assert!(
            registry
                .cached_lookup(
                    &first.scope,
                    "orders",
                    VersionSelector::Version(first.version),
                )
                .expect("first cache lookup")
                .is_some()
        );

        let third = WorkflowRegistration {
            version: Version::new(1, 0, 2),
            ..registration("prod", 3)
        };
        registry
            .register(third.clone())
            .await
            .expect("third version");

        assert!(
            registry
                .cached_lookup(
                    &second.scope,
                    "orders",
                    VersionSelector::Version(second.version),
                )
                .expect("evicted version cache lookup")
                .is_none()
        );
        let reloaded = registry
            .lookup(&second.scope, "orders", &second.version)
            .await
            .expect("store reload")
            .expect("persisted workflow is still available");

        assert_eq!(reloaded, second);
        assert!(
            registry
                .cached_lookup(
                    &second.scope,
                    "orders",
                    VersionSelector::Version(second.version),
                )
                .expect("reloaded cache lookup")
                .is_some()
        );
    }

    #[tokio::test]
    async fn selector_lookup_reads_latest_from_durable_storage() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableWorkflowRegistry::new(store);
        let first = registration("prod", 1);
        registry.register(first.clone()).await.expect("first");
        let second = WorkflowRegistration {
            version: Version::new(1, 0, 1),
            ..registration("prod", 2)
        };
        registry.register(second.clone()).await.expect("second");

        let latest = registry
            .lookup_selector(&scope("prod"), "orders", VersionSelector::Latest)
            .await
            .expect("latest")
            .expect("latest registration");

        assert_eq!(latest.version, second.version);
        assert_ne!(latest.artifact.digest, first.artifact.digest);
    }

    #[tokio::test]
    async fn latest_lookup_refreshes_after_an_external_registration() {
        let store = VolatileExecutionStore::new(None);
        let first_registry = DurableWorkflowRegistry::new(Arc::clone(&store) as Arc<_>);
        let second_registry = DurableWorkflowRegistry::new(Arc::clone(&store) as Arc<_>);
        let first = registration("prod", 1);
        first_registry.register(first.clone()).await.expect("first");
        let cached = first_registry
            .lookup_selector(&scope("prod"), "orders", VersionSelector::Latest)
            .await
            .expect("cached latest")
            .expect("first latest");
        let second = WorkflowRegistration {
            version: Version::new(1, 0, 1),
            ..registration("prod", 2)
        };
        second_registry
            .register(second.clone())
            .await
            .expect("second");

        let latest = first_registry
            .lookup_selector(&scope("prod"), "orders", VersionSelector::Latest)
            .await
            .expect("refreshed latest")
            .expect("latest registration");

        assert_eq!(cached.version, first.version);
        assert_eq!(latest.version, second.version);
    }
}
