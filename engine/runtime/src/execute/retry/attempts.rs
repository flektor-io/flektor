use chrono::{DateTime, Utc};

use crate::domain::error::{FailureBehavior, NodeFailure};
use crate::domain::state::AttemptRecord;

#[derive(Clone, Debug, Default)]
pub struct AttemptResult {
    pub attempt: i32,
    pub max_attempts: i32,
    pub history: Vec<AttemptRecord>,
    pub failure: Option<FailureResolution>,
    pub finished_at: Option<DateTime<Utc>>,
    pub retry_deadline_at: Option<DateTime<Utc>>,
    pub retry_scheduled: bool,
    pub debug_suspension: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureResolution {
    pub failure: NodeFailure,
    pub requested: FailureBehavior,
    pub applied: FailureBehavior,
}

impl FailureResolution {
    pub fn persisted_failure(&self) -> NodeFailure {
        let mut failure = self.failure.clone();
        failure.behavior = self.applied.clone();
        failure
    }

    pub fn is_pause(&self) -> bool {
        matches!(self.applied, FailureBehavior::Pause { .. })
    }

    pub fn is_terminate(&self) -> bool {
        matches!(self.applied, FailureBehavior::Terminate { .. })
    }

    pub fn pause_reason(&self) -> Option<&str> {
        match &self.applied {
            FailureBehavior::Pause { reason } => Some(reason),
            _ => None,
        }
    }
}
