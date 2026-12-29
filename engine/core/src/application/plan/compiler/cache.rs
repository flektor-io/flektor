use crate::contracts::telemetry::metrics::Metrics;
use crate::domain::error::CoreError;
use crate::domain::utils::ENGINE_SEMANTICS_VERSION;
use crate::validate::ValidatedDocument;
use flektor_contracts::platform::MonotonicInstant;
use hashlink::LruCache;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};

use crate::plan::types::{CompiledWorkflow, CompiledWorkflowKey, WorkflowCompilerStats};
pub(super) struct WorkflowCompilerState {
    capacity: usize,
    entries: LruCache<CompiledWorkflowKey, Arc<CompiledWorkflow>>,
    pub(super) compiling: HashMap<CompiledWorkflowKey, Arc<CompilationWaiters>>,
    stats: WorkflowCompilerStats,
}

impl WorkflowCompilerState {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: LruCache::new(capacity),
            compiling: HashMap::new(),
            stats: WorkflowCompilerStats::default(),
        }
    }
}

#[derive(Default)]
pub(super) struct CompilationWaiters {
    result: Mutex<Option<Result<Arc<CompiledWorkflow>, String>>>,
    notified: Condvar,
}

impl CompilationWaiters {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: waiter result is set."
    )]
    pub(super) fn wait(&self) -> Result<Arc<CompiledWorkflow>, CoreError> {
        let mut result = self.result.lock().map_err(|_| CoreError::Message {
            message: "workflow compiler waiter poisoned".into(),
        })?;
        while result.is_none() {
            result = self.notified.wait(result).map_err(|_| CoreError::Message {
                message: "workflow compiler waiter poisoned".into(),
            })?;
        }
        match result.as_ref().expect("waiter result is set") {
            Ok(compiled) => Ok(Arc::clone(compiled)),
            Err(error) => Err(CoreError::Message {
                message: error.clone(),
            }),
        }
    }

    pub(super) fn publish(&self, result: Result<Arc<CompiledWorkflow>, String>) {
        let mut slot = self.result.lock().unwrap_or_else(PoisonError::into_inner);
        *slot = Some(result);
        self.notified.notify_all();
    }
}

/// Compiles canonical validated workflows into reusable deterministic plans.
///
/// The cache key includes the definition hash, engine semantics version, and
/// operator catalog fingerprint. Concurrent requests for the same key share a
/// single compilation result.
///
/// # Invariants
///
/// - A plan is never reused across different definition or catalog hashes.
/// - Failed compilation does not publish a partial cache entry.
/// - Cache eviction and capacity changes do not change plan semantics.
/// - Waiters observe the owner compilation's result for the same cache key.
///
/// # Errors
///
/// [`WorkflowCompiler::get_or_compile`] returns [`CoreError`] when graph,
/// expression, or flow-control compilation fails, or when cache synchronization
/// is poisoned.
///
/// # Panics
///
/// Invalid workflow input is returned as an error. Internal panics are limited
/// to violated single-flight bookkeeping invariants.
///
/// # Examples
///
/// ```no_run
/// use flektor_core::application::plan::WorkflowCompiler;
/// use flektor_core::application::validate::ValidatedDocument;
///
/// fn compile(
///     compiler: &WorkflowCompiler,
///     document: &ValidatedDocument,
/// ) -> Result<(), Box<dyn std::error::Error>> {
///     let plan = compiler.get_or_compile(document)?;
///     let _reusable_plan = plan;
///     Ok(())
/// }
/// ```
pub struct WorkflowCompiler {
    pub(super) state: Mutex<WorkflowCompilerState>,
}

impl WorkflowCompiler {
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(WorkflowCompilerState::new(capacity.max(1))),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: compilation marker exists for the owner."
    )]
    pub fn get_or_compile(
        &self,
        document: &ValidatedDocument,
    ) -> Result<Arc<CompiledWorkflow>, CoreError> {
        let started = MonotonicInstant::now();
        let key = Self::compiled_workflow_key(document);
        let waiter = {
            let mut state = self.state.lock().map_err(|_| CoreError::Message {
                message: "workflow compiler cache poisoned".into(),
            })?;
            if let Some(compiled) = state.entries.get(&key).cloned() {
                state.stats.hits += 1;
                Metrics::workflow_compiler_hit();
                Metrics::compile_hit_observed(started.elapsed());
                return Ok(compiled);
            }
            if let Some(waiter) = state.compiling.get(&key) {
                Some(Arc::clone(waiter))
            } else {
                state.stats.misses += 1;
                Metrics::workflow_compiler_miss();
                let waiter = Arc::new(CompilationWaiters::default());
                state.compiling.insert(key.clone(), Arc::clone(&waiter));
                None
            }
        };

        if let Some(waiter) = waiter {
            // Followers wait without holding the cache lock; the first caller owns compilation.
            let compiled = waiter.wait()?;
            let mut state = self.state.lock().map_err(|_| CoreError::Message {
                message: "workflow compiler cache poisoned".into(),
            })?;
            state.stats.hits += 1;
            Metrics::workflow_compiler_hit();
            Metrics::compile_wait_observed(started.elapsed());
            return Ok(compiled);
        }

        let build_started = MonotonicInstant::now();
        let compiled = (|| {
            Ok(Arc::new(CompiledWorkflow {
                key: key.clone(),
                document: Arc::new(document.clone()),
                graph: Arc::new(Self::build_plan_graph(document)?),
            }))
        })();
        Metrics::compile_cold_observed(build_started.elapsed());

        let mut state = self.state.lock().map_err(|_| CoreError::Message {
            message: "workflow compiler cache poisoned".into(),
        })?;
        let waiter = state
            .compiling
            .remove(&key)
            .expect("compilation marker exists for the owner");
        if let Ok(compiled) = &compiled {
            if state.entries.len() == state.capacity {
                state.stats.evictions += 1;
                Metrics::workflow_compiler_eviction();
            }
            state.entries.insert(key, Arc::clone(compiled));
            state.stats.entries = state.entries.len();
            Metrics::workflow_compiler_entries(state.stats.entries);
        }
        waiter.publish(
            compiled
                .as_ref()
                .map(Arc::clone)
                .map_err(ToString::to_string),
        );
        compiled
    }

    pub fn stats(&self) -> WorkflowCompilerStats {
        self.state
            .lock()
            .map(|state| WorkflowCompilerStats {
                entries: state.entries.len(),
                ..state.stats
            })
            .unwrap_or_default()
    }

    pub fn clear(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.entries.clear();
            state.stats.entries = 0;
            Metrics::workflow_compiler_entries(0);
        }
    }

    /// Removes cached plans derived from the supplied canonical definition hash.
    pub fn remove_definition(&self, definition_hash: &str) {
        if let Ok(mut state) = self.state.lock() {
            let keys = state
                .entries
                .iter()
                .filter(|(key, _)| key.definition_hash == definition_hash)
                .map(|(key, _)| key.clone())
                .collect::<Vec<_>>();
            for key in keys {
                state.entries.remove(&key);
            }
            state.stats.entries = state.entries.len();
            Metrics::workflow_compiler_entries(state.stats.entries);
        }
    }

    pub fn set_capacity(&self, capacity: usize) {
        let capacity = capacity.max(1);
        if let Ok(mut state) = self.state.lock() {
            let before = state.entries.len();
            state.entries.set_capacity(capacity);
            state.capacity = capacity;
            let evictions = before - state.entries.len();
            state.stats.evictions += evictions as u64;
            state.stats.entries = state.entries.len();
            Metrics::workflow_compiler_entries(state.stats.entries);
            for _ in 0..evictions {
                Metrics::workflow_compiler_eviction();
            }
        }
    }

    pub fn global() -> &'static Self {
        GLOBAL_WORKFLOW_COMPILER.get_or_init(|| Self::new(64))
    }

    pub(super) fn compiled_workflow_key(document: &ValidatedDocument) -> CompiledWorkflowKey {
        CompiledWorkflowKey {
            definition_hash: document.definition_hash().to_owned(),
            semantics_version: ENGINE_SEMANTICS_VERSION.to_string(),
            catalog_fingerprint: document.catalog_fingerprint().to_owned(),
        }
    }
}

static GLOBAL_WORKFLOW_COMPILER: OnceLock<WorkflowCompiler> = OnceLock::new();
