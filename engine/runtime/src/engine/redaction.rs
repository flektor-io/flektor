use std::sync::{Arc, Mutex, OnceLock};

use crate::domain::state::ExecutionView;
use crate::domain::utils::JsonMap;
use crate::policy::redaction::{RedactionPlan, definition_map};
use hashlink::LruCache;

pub(crate) const REDACTION_PLAN_CACHE_CAPACITY: usize = 256;

static REDACTION_PLANS: DefinitionCache<JsonMap> = DefinitionCache::new();
static COMPILED_REDACTION_PLANS: DefinitionCache<RedactionPlan> = DefinitionCache::new();

pub(crate) fn redaction_plan_for(view: &ExecutionView) -> Arc<JsonMap> {
    REDACTION_PLANS.get_or_build(view, || definition_map(&view.definition))
}

/// Redaction plans compiled once per workflow definition.
///
/// Compiling a plan serializes the definition and walks it for sensitive keys, which costs
/// O(definition size). Node runs, completions, and events redact on every activation, so they
/// share the compiled plan for the view's definition instead of compiling it per call. The plan
/// depends only on the definition, so redacted values are identical to a plan compiled per call.
pub(crate) struct CompiledRedaction;

impl CompiledRedaction {
    pub(crate) fn for_view(view: &ExecutionView) -> Arc<RedactionPlan> {
        COMPILED_REDACTION_PLANS.get_or_build(view, || {
            RedactionPlan::for_definition(&redaction_plan_for(view))
        })
    }
}

/// Least-recently-used values derived from a workflow definition, keyed by its digest.
struct DefinitionCache<T> {
    entries: OnceLock<Mutex<LruCache<String, Arc<T>>>>,
}

impl<T> DefinitionCache<T> {
    const fn new() -> Self {
        Self {
            entries: OnceLock::new(),
        }
    }

    fn get_or_build(&self, view: &ExecutionView, build: impl FnOnce() -> T) -> Arc<T> {
        let entries = self
            .entries
            .get_or_init(|| Mutex::new(LruCache::new(REDACTION_PLAN_CACHE_CAPACITY)));
        // Prefer the canonical definition digest; legacy snapshots fall back to their serialized definition.
        let legacy_key = view
            .definition_hash
            .is_empty()
            .then(|| serde_json::to_string(&view.definition).unwrap_or_default());
        let key = legacy_key.as_deref().unwrap_or(&view.definition_hash);
        if let Ok(mut entries) = entries.lock()
            && let Some(entry) = entries.get(key).cloned()
        {
            return entry;
        }
        let entry = Arc::new(build());
        if let Ok(mut entries) = entries.lock() {
            // Another caller may have populated the key while this entry was computed.
            if let Some(existing) = entries.get(key).cloned() {
                return existing;
            }
            entries.insert(key.to_owned(), Arc::clone(&entry));
        }
        entry
    }

    #[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
    fn entry_count(&self) -> usize {
        self.entries
            .get()
            .and_then(|entries| entries.lock().ok().map(|entries| entries.len()))
            .unwrap_or_default()
    }
}

#[cfg(any(feature = "testing", feature = "memory-diagnostics"))]
pub(crate) fn cache_entry_counts() -> (usize, usize) {
    (
        REDACTION_PLANS.entry_count(),
        COMPILED_REDACTION_PLANS.entry_count(),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::domain::context::{DefinitionHash, ExecutionContext};
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use crate::domain::utils::{JsonMap, Version};
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::engine::redaction::{CompiledRedaction, redaction_plan_for};
    use crate::policy::redaction::redact_for_persistence;
    use serde_json::{Value, json};

    fn view(definition_hash: &str, sensitive: &[&str], secret_key: &str) -> ExecutionView {
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "compiled-redaction", "runId": "run-0"},
            "definition": {},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
            "state": {},
            "status": "running",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("redaction view");
        view.definition_hash = if definition_hash.is_empty() {
            DefinitionHash::legacy_empty()
        } else {
            DefinitionHash::new(definition_hash).expect("definition hash")
        };
        view.definition = Arc::new(WorkflowDocument::new(
            Version::new(1, 0, 0),
            Workflow {
                id: format!("compiled-redaction-{secret_key}"),
                entry: vec!["call".into()],
                sensitive_data: sensitive.iter().map(ToString::to_string).collect(),
                ..Default::default()
            },
            vec![NodeDefinition {
                id: "call".into(),
                operation: Operation::Mapping,
                input: JsonMap::from_iter([(secret_key.into(), json!("@secret.vault"))]),
                ..Default::default()
            }],
        ));
        view
    }

    fn probe() -> Value {
        json!({
            "password": "hunter2",
            "Authorization": "Bearer token",
            "income": 1200,
            "partnerKey": "partner",
            "bureauKey": "bureau",
            "customer": {"ssn": "123", "name": "Ada", "document": {"number": "42"}},
            "items": [{"token": "a"}, {"safe": true}],
            "safe": "kept"
        })
    }

    #[test]
    fn compiled_plan_is_shared_per_definition_digest() {
        // Arrange
        let view = view("sha256:compiled-shared", &["customer.ssn"], "partnerKey");

        // Act
        let first = CompiledRedaction::for_view(&view);
        let second = CompiledRedaction::for_view(&view);

        // Assert
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn compiled_plan_redacts_exactly_like_a_plan_built_per_call() {
        // Arrange
        let views = [
            view(
                "sha256:compiled-a",
                &["customer.ssn", "income"],
                "partnerKey",
            ),
            view(
                "sha256:compiled-b",
                &["customer.document.number", "Income"],
                "bureauKey",
            ),
            view("", &["Customer.Name"], "partnerKey"),
            view("", &[], "bureauKey"),
        ];
        let probe = probe();

        // Act
        let outcomes: Vec<(Value, Value)> = views
            .iter()
            .map(|view| {
                let compiled = CompiledRedaction::for_view(view).redact(&probe);
                let per_call = redact_for_persistence(&probe, &redaction_plan_for(view));
                (compiled, per_call)
            })
            .collect();

        // Assert
        for (compiled, per_call) in &outcomes {
            assert_eq!(compiled, per_call);
        }
        assert_eq!(outcomes[0].0["customer"]["ssn"], "••••");
        assert_eq!(outcomes[0].0["partnerKey"], "••••");
        assert_eq!(outcomes[0].0["bureauKey"], "bureau");
        assert_eq!(outcomes[1].0["customer"]["document"]["number"], "••••");
        assert_eq!(outcomes[1].0["bureauKey"], "••••");
        assert_eq!(outcomes[1].0["partnerKey"], "partner");
        assert_eq!(outcomes[1].0["income"], "••••");
        assert_eq!(outcomes[3].0["safe"], "kept");
    }
}
