use chrono::{DateTime, Utc};

use crate::domain::state::{
    DurablePromise, HumanTaskReceipt, HumanTaskRef, PromiseReceipt, PromiseState,
};
use crate::telemetry::Metrics;

impl Metrics {
    /// Records a newly committed promise settlement and its elapsed wait.
    pub fn promise_settled(promise: &DurablePromise, receipt: &PromiseReceipt, now: DateTime<Utc>) {
        if receipt.duplicate {
            return;
        }
        let outcome = match promise.state {
            PromiseState::Resolved { .. } => "resolved",
            PromiseState::Rejected { .. } => "rejected",
            PromiseState::Expired { .. } => "expired",
            PromiseState::Cancelled { .. } => return,
            PromiseState::Pending { .. } => return,
        };
        Metrics::promise_finished(outcome);
        Metrics::promise_wait_seconds(
            (now - promise.created_at).num_milliseconds().max(0) as f64 / 1000.0,
        );
    }

    /// Records a newly committed human task decision and its elapsed wait.
    pub fn human_task_settled(task: &HumanTaskRef, receipt: &HumanTaskReceipt, now: DateTime<Utc>) {
        if receipt.duplicate {
            return;
        }
        let outcome = match receipt.state.as_str() {
            "succeeded" => "completed",
            "rejected" | "expired" | "cancelled" => receipt.state.as_str(),
            _ => return,
        };
        Metrics::human_task_finished(outcome);
        Metrics::human_task_wait_seconds(
            (now - task.created_at).num_milliseconds().max(0) as f64 / 1000.0,
        );
    }
}
