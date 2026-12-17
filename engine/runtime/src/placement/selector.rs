use crate::contracts::queue::VQueueId;
use crate::domain::context::{Scope, WorkerSelector};
use crate::domain::error::CoreError;
use crate::domain::utils::Component;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[cfg(test)]
#[path = "selector_tests.rs"]
mod tests;

pub const MAX_NAMED_QUEUE_ID_BYTES: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NamedQueue {
    pub queue_id: String,
    pub concurrency_limit: u32,
    #[serde(default)]
    pub selector: Option<WorkerSelector>,
    #[serde(default)]
    pub default_priority: Option<u32>,
    #[serde(default)]
    pub scope: Option<Scope>,
    pub version: u64,
}

impl NamedQueue {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.queue_id, "queue_id", MAX_NAMED_QUEUE_ID_BYTES)?;
        if self.concurrency_limit == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "named queue concurrency_limit must be positive".into(),
            });
        }
        if let Some(selector) = &self.selector {
            selector.validate()?;
        }
        Ok(())
    }

    pub fn vqueue_id(&self) -> VQueueId {
        VQueueId::named(&self.queue_id)
    }

    pub fn accepts_workflow_queue(&self, queue_id: Option<&str>) -> bool {
        queue_id.is_some_and(|queue_id| queue_id == self.queue_id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LimitSource {
    Queue,
    RuleBook,
    Equal,
    None,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueLimitDecision {
    pub concurrency_limit: u32,
    pub source: LimitSource,
}

pub fn combine_concurrency(queued: u32, rule_book: Option<u32>) -> QueueLimitDecision {
    match rule_book {
        Some(rule) if rule < queued => QueueLimitDecision {
            concurrency_limit: rule,
            source: LimitSource::RuleBook,
        },
        Some(rule) if rule > queued => QueueLimitDecision {
            concurrency_limit: queued,
            source: LimitSource::Queue,
        },
        Some(_) => QueueLimitDecision {
            concurrency_limit: queued,
            source: LimitSource::Equal,
        },
        None => QueueLimitDecision {
            concurrency_limit: queued,
            source: LimitSource::Queue,
        },
    }
}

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
