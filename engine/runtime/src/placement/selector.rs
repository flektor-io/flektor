use crate::domain::error::CoreError;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[cfg(test)]
#[path = "selector_tests.rs"]
mod tests;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PlacementEnforcement {
    #[default]
    Off,
    Enforce,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PlacementConfig {
    #[serde(default)]
    pub enforcement: PlacementEnforcement,
    #[serde(default = "default_stale_after_ms")]
    pub stale_after_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_worker_slots: Option<u32>,
}

impl Default for PlacementConfig {
    fn default() -> Self {
        Self {
            enforcement: PlacementEnforcement::Off,
            stale_after_ms: default_stale_after_ms(),
            max_worker_slots: None,
        }
    }
}

impl PlacementConfig {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.stale_after_ms == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "placement.staleAfterMs must be positive".into(),
            });
        }
        if self.max_worker_slots == Some(0) {
            return Err(CoreError::InvalidCommand {
                reason: "placement.maxWorkerSlots must be positive".into(),
            });
        }
        Ok(())
    }

    pub fn effective_worker_slots(&self, host_concurrency: usize) -> u32 {
        self.max_worker_slots
            .unwrap_or_else(|| u32::try_from(host_concurrency).unwrap_or(u32::MAX))
    }

    pub fn stale_after(&self) -> Duration {
        Duration::from_millis(self.stale_after_ms)
    }
}

fn default_stale_after_ms() -> u64 {
    60_000
}
