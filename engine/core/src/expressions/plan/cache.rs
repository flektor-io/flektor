use std::sync::{Arc, Mutex, OnceLock};

use flektor_contracts::domain::utils::{ENGINE_SEMANTICS_VERSION, Version};
use hashlink::LruCache;
use serde_json::Value;

use crate::{ExprError, ExprPlan};

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct PlanCacheKey {
    definition_hash: String,
    expression_slot: String,
    semantics: Version,
}

pub(crate) struct PlanCacheState {
    entries: LruCache<PlanCacheKey, Arc<ExprPlan>>,
}

impl PlanCacheState {
    fn new(capacity: usize) -> Self {
        Self {
            entries: LruCache::new(capacity),
        }
    }
}

/// Bounded cache for compiled expression plans.
pub struct ExprPlanCache {
    pub(crate) state: Mutex<PlanCacheState>,
}

impl ExprPlanCache {
    /// Creates an LRU cache with at least one expression plan slot.
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(PlanCacheState::new(capacity.max(1))),
        }
    }

    /// Returns a cached compiled plan or compiles and stores the expression.
    pub fn get_or_compile(
        &self,
        definition_hash: &str,
        expression_slot: &str,
        value: &Value,
    ) -> Result<Arc<ExprPlan>, ExprError> {
        let key = PlanCacheKey {
            definition_hash: definition_hash.to_owned(),
            expression_slot: expression_slot.to_owned(),
            semantics: ENGINE_SEMANTICS_VERSION,
        };
        let Ok(mut state) = self.state.lock() else {
            return Ok(Arc::new(ExprPlan::compile(value)?));
        };
        if let Some(plan) = state.entries.get(&key).cloned() {
            return Ok(plan);
        }

        let plan = Arc::new(ExprPlan::compile(value)?);
        state.entries.insert(key, Arc::clone(&plan));
        Ok(plan)
    }

    /// Returns the number of plans currently held in the cache.
    pub fn len(&self) -> usize {
        self.state.lock().map_or(0, |state| state.entries.len())
    }

    /// Reports whether the cache contains no plans.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the process-wide expression plan cache.
    pub fn global_plan_cache() -> &'static Self {
        GLOBAL_PLAN_CACHE.get_or_init(|| Self::new(256))
    }
}

static GLOBAL_PLAN_CACHE: OnceLock<ExprPlanCache> = OnceLock::new();
