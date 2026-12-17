use std::sync::Arc;

use crate::contracts::ports::{ExecutionStore, StateStorePort};

/// Durable storage adapters supplied when constructing a Host.
pub struct PersistenceBundle {
    /// Execution journal and workflow persistence adapter.
    pub execution_store: Arc<dyn ExecutionStore>,
    /// Optional shared state persistence adapter.
    pub state_store: Option<Arc<dyn StateStorePort>>,
}

impl PersistenceBundle {
    /// Creates a persistence bundle with its required execution store.
    pub fn new(execution_store: Arc<dyn ExecutionStore>) -> Self {
        Self {
            execution_store,
            state_store: None,
        }
    }

    /// Adds the optional shared state persistence adapter.
    pub fn with_state_store(mut self, state_store: Arc<dyn StateStorePort>) -> Self {
        self.state_store = Some(state_store);
        self
    }
}
