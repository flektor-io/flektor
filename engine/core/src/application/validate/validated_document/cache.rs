use crate::contracts::telemetry::Metrics;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{ValidationIssue, ValidationReport};
use crate::domain::workflow::{DocumentHash, WorkflowDocument};
use hashlink::LruCache;

use crate::validate::validated_document::{ValidatedDocument, WorkflowDocumentIntoValidatedExt};

/// Counters describing the validated-document cache activity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ValidationCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
}

struct ValidationCacheState {
    capacity: usize,
    entries: LruCache<String, Arc<ValidatedDocument>>,
    validating: HashMap<String, Arc<ValidationWaiters>>,
    stats: ValidationCacheStats,
}

impl ValidationCacheState {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: LruCache::new(capacity.max(1)),
            validating: HashMap::new(),
            stats: ValidationCacheStats::default(),
        }
    }
}

#[derive(Default)]
struct ValidationWaiters {
    result: Mutex<Option<Result<Arc<ValidatedDocument>, ValidationReport>>>,
    notified: Condvar,
}

impl ValidationWaiters {
    fn wait(&self) -> Result<Arc<ValidatedDocument>, ValidationReport> {
        let mut result = self.result.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(result) = result.as_ref() {
                return result.clone();
            }
            result = self
                .notified
                .wait(result)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn publish(&self, result: Result<Arc<ValidatedDocument>, ValidationReport>) {
        let mut slot = self.result.lock().unwrap_or_else(PoisonError::into_inner);
        *slot = Some(result);
        self.notified.notify_all();
    }
}

/// Caches validated documents and coalesces concurrent validation requests.
///
/// The cache key combines the raw definition hash and operator catalog
/// fingerprint. Concurrent requests for that key wait for one owner to publish
/// either the validated value or its validation report.
///
/// # Invariants
///
/// - Cache hits are valid only for the same document hash and catalog
///   fingerprint.
/// - Failed validation is shared with current waiters but is not cached.
/// - Capacity is always at least one.
/// - Clearing entries does not change the validation semantics.
///
/// # Examples
///
/// ```no_run
/// use flektor_core::application::validate::{
///     ValidatedDocumentCache, WorkflowDocumentIntoValidatedExt,
/// };
/// use flektor_contracts::ports::{BuiltinRegistry, OperatorRegistry};
/// use flektor_contracts::domain::workflow::WorkflowDocument;
///
/// let registry = BuiltinRegistry::default();
/// let cache = ValidatedDocumentCache::new(64);
/// let document = WorkflowDocument::default();
/// let validated = cache.get_or_validate(&document, &registry)?;
/// assert!(!validated.definition_hash().is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct ValidatedDocumentCache {
    state: Mutex<ValidationCacheState>,
}

impl ValidatedDocumentCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(ValidationCacheState::new(capacity)),
        }
    }

    pub fn get_or_validate(
        &self,
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
    ) -> Result<Arc<ValidatedDocument>, ValidationReport> {
        let definition_hash = DocumentHash::definition_hash(document).unwrap_or_default();
        self.get_or_validate_with_hash(document, &definition_hash, registry)
    }

    /// Validates a workflow with the decimal-expression capability selected by its Host profile.
    ///
    /// The policy is checked before the shared cache so a document validated by a service Host
    /// cannot bypass the runtime or testing Host's capability check.
    #[doc(hidden)]
    pub fn get_or_validate_with_decimal_policy(
        &self,
        document: &WorkflowDocument,
        registry: &dyn OperatorRegistry,
        decimal_enabled: bool,
    ) -> Result<Arc<ValidatedDocument>, ValidationReport> {
        validate_decimal_policy(document, decimal_enabled)?;
        self.get_or_validate(document, registry)
    }

    /// Uses a definition hash already verified by the caller to avoid rehashing
    /// the document before a cache lookup.
    #[expect(
        clippy::expect_used,
        reason = "The cache owner removes the validation marker it inserted before notifying waiters."
    )]
    #[doc(hidden)]
    pub fn get_or_validate_with_hash(
        &self,
        document: &WorkflowDocument,
        definition_hash: &str,
        registry: &dyn OperatorRegistry,
    ) -> Result<Arc<ValidatedDocument>, ValidationReport> {
        let key = format!("{definition_hash}:{}", registry.catalog_fingerprint());
        let waiter = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(document) = state.entries.get(&key).cloned() {
                state.stats.hits += 1;
                Metrics::validation_cache_hit();
                return Ok(document);
            }
            if let Some(waiter) = state.validating.get(&key) {
                Some(Arc::clone(waiter))
            } else {
                state.stats.misses += 1;
                Metrics::validation_cache_miss();
                let waiter = Arc::new(ValidationWaiters::default());
                state.validating.insert(key.clone(), Arc::clone(&waiter));
                None
            }
        };

        if let Some(waiter) = waiter {
            let result = waiter.wait();
            if result.is_ok() {
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.stats.hits += 1;
                Metrics::validation_cache_hit();
            }
            return result;
        }

        let result = document.clone().into_validated(registry).map(Arc::new);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let waiter = state
            .validating
            .remove(&key)
            .expect("validation marker exists for the owner");
        if let Ok(validated) = &result {
            if state.entries.len() == state.capacity {
                state.stats.evictions += 1;
                Metrics::validation_cache_eviction();
            }
            state.entries.insert(key, Arc::clone(validated));
            state.stats.entries = state.entries.len();
            Metrics::validation_cache_entries(state.stats.entries);
        }
        waiter.publish(result.as_ref().map(Arc::clone).map_err(Clone::clone));
        result
    }

    pub fn stats(&self) -> ValidationCacheStats {
        self.state
            .lock()
            .map(|state| ValidationCacheStats {
                entries: state.entries.len(),
                ..state.stats
            })
            .unwrap_or_default()
    }

    pub fn clear(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.entries.clear();
            state.stats.entries = 0;
            Metrics::validation_cache_entries(0);
        }
    }

    /// Removes validated entries derived from the supplied canonical definition hash.
    pub fn remove_definition(&self, definition_hash: &str) {
        if let Ok(mut state) = self.state.lock() {
            let prefix = format!("{definition_hash}:");
            let keys = state
                .entries
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            for key in keys {
                state.entries.remove(&key);
            }
            state.stats.entries = state.entries.len();
            Metrics::validation_cache_entries(state.stats.entries);
        }
    }

    pub fn set_capacity(&self, capacity: usize) {
        if let Ok(mut state) = self.state.lock() {
            let capacity = capacity.max(1);
            let before = state.entries.len();
            state.entries.set_capacity(capacity);
            state.capacity = capacity;
            let evictions = before - state.entries.len();
            state.stats.evictions += evictions as u64;
            for _ in 0..evictions {
                Metrics::validation_cache_eviction();
            }
            state.stats.entries = state.entries.len();
            Metrics::validation_cache_entries(state.stats.entries);
        }
    }
}

fn validate_decimal_policy(
    document: &WorkflowDocument,
    decimal_enabled: bool,
) -> Result<(), ValidationReport> {
    if decimal_enabled {
        return Ok(());
    }
    for (node_index, node) in document.nodes.iter().enumerate() {
        let mut path = format!("document.nodes[{node_index}].input");
        for (key, value) in &node.input {
            let original_len = path.len();
            path.push('.');
            path.push_str(key);
            if key.eq_ignore_ascii_case("$decimal") || find_decimal_expression(value, &mut path) {
                return Err(ValidationReport::new(vec![ValidationIssue::error(
                    path,
                    "expression_feature_unavailable",
                    "$decimal expressions require the service profile",
                )]));
            }
            path.truncate(original_len);
        }
    }
    Ok(())
}

fn find_decimal_expression(value: &serde_json::Value, path: &mut String) -> bool {
    match value {
        serde_json::Value::Object(object) => {
            for (key, nested) in object {
                let original_len = path.len();
                path.push('.');
                path.push_str(key);
                if key.eq_ignore_ascii_case("$decimal") || find_decimal_expression(nested, path) {
                    return true;
                }
                path.truncate(original_len);
            }
        }
        serde_json::Value::Array(items) => {
            for (index, nested) in items.iter().enumerate() {
                let original_len = path.len();
                path.push_str(&format!("[{index}]"));
                if find_decimal_expression(nested, path) {
                    return true;
                }
                path.truncate(original_len);
            }
        }
        _ => {}
    }
    false
}

static GLOBAL_VALIDATED_DOCUMENT_CACHE: OnceLock<ValidatedDocumentCache> = OnceLock::new();

impl ValidatedDocumentCache {
    pub fn global() -> &'static Self {
        GLOBAL_VALIDATED_DOCUMENT_CACHE.get_or_init(|| Self::new(64))
    }
}

#[cfg(test)]
mod tests {
    use super::ValidatedDocumentCache;
    use crate::contracts::ports::OperatorRegistry;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::operators::BuiltinOperators;
    use serde_json::json;

    #[test]
    fn decimal_validation_is_scoped_to_the_selected_profile() {
        let registry = BuiltinOperators::with_builtins().expect("built-in registry");
        let document = WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: "decimal-policy".into(),
                event_schema: Some(json!({ "type": "object" }).as_object().unwrap().clone()),
                entry: vec!["mapping".into()],
                ..Workflow::default()
            },
            vec![NodeDefinition {
                id: "mapping".into(),
                operation: Operation::Mapping,
                input: serde_json::Map::from_iter([(
                    "value".into(),
                    json!({ "$decimal": { "formula": "1 + 2" } }),
                )]),
                ..NodeDefinition::default()
            }],
        );
        let registry: &dyn OperatorRegistry = &registry;
        let cache = ValidatedDocumentCache::new(4);

        let rejected = cache
            .get_or_validate_with_decimal_policy(&document, registry, false)
            .expect_err("runtime profile rejects decimal expressions");
        assert_eq!(rejected.issues[0].code, "expression_feature_unavailable");
        assert!(
            cache
                .get_or_validate_with_decimal_policy(&document, registry, true)
                .is_ok(),
            "service profile accepts decimal expressions"
        );
        assert!(
            cache
                .get_or_validate_with_decimal_policy(&document, registry, false)
                .is_err(),
            "service cache entry cannot satisfy the runtime policy"
        );
    }
}
