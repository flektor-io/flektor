use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::mem::take as MemTake;

use crate::domain::state::{PrincipalRef, Waiter};

/// Durable state of a human task and the waiters owned by its awaiting phase.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub enum HumanTaskState {
    Awaiting {
        #[serde(default)]
        waiters: Vec<Waiter>,
    },
    Succeeded {
        input: Value,
        digest: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completed_by: Option<PrincipalRef>,
        completed_at: DateTime<Utc>,
    },
    Rejected {
        #[serde(default)]
        input: Value,
        digest: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rejected_by: Option<PrincipalRef>,
        rejected_at: DateTime<Utc>,
    },
    Expired {
        expired_at: DateTime<Utc>,
    },
    Cancelled {
        reason: String,
        cancelled_at: DateTime<Utc>,
    },
}

impl HumanTaskState {
    pub fn awaiting() -> Self {
        Self::Awaiting {
            waiters: Vec::new(),
        }
    }

    pub const fn is_awaiting(&self) -> bool {
        matches!(self, Self::Awaiting { .. })
    }

    pub const fn is_terminal(&self) -> bool {
        !self.is_awaiting()
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Awaiting { .. } => "awaiting",
            Self::Succeeded { .. } => "succeeded",
            Self::Rejected { .. } => "rejected",
            Self::Expired { .. } => "expired",
            Self::Cancelled { .. } => "cancelled",
        }
    }

    pub fn waiters(&self) -> &[Waiter] {
        match self {
            Self::Awaiting { waiters } => waiters,
            _ => &[],
        }
    }

    pub(crate) fn take_waiters(&mut self) -> Vec<Waiter> {
        match self {
            Self::Awaiting { waiters } => MemTake(waiters),
            _ => Vec::new(),
        }
    }
}
