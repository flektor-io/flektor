use std::sync::Arc;

use crate::domain::state::ExecutionView;
use crate::domain::utils::JsonMap;

use crate::engine::{LaneRegistry, redaction_plan_for};

pub fn redaction_plan(view: &ExecutionView) -> Arc<JsonMap> {
    redaction_plan_for(view)
}

pub struct LaneBenchmark {
    registry: LaneRegistry,
}

impl LaneBenchmark {
    pub fn new() -> Self {
        Self {
            registry: LaneRegistry::new(),
        }
    }

    pub async fn roundtrip(&self, execution_id: &str) {
        let guard = self.registry.acquire(execution_id).await.expect("lane");
        drop(guard);
    }
}

impl Default for LaneBenchmark {
    fn default() -> Self {
        Self::new()
    }
}
