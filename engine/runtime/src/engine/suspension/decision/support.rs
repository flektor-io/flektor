use crate::domain::state::STATE_BUDGET_CANCELLED_AT;

use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::domain::state::ExecutionView;

pub(super) struct EventWaitKey<'a> {
    pub(super) resource: Option<&'a str>,
    pub(super) event_name: &'a str,
    pub(super) correlation_key: &'a str,
}

pub(super) fn cancel_budget(next: &mut ExecutionView, now: DateTime<Utc>) {
    if next.metadata.deadline_at.take().is_none() {
        return;
    }
    next.metadata.budget_reserve_ms = None;
    next.state.insert(
        STATE_BUDGET_CANCELLED_AT.into(),
        Value::String(now.to_rfc3339()),
    );
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{
        FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, STATE_BUDGET_CANCELLED_AT,
    };

    use crate::domain::context::ExecutionContext;
    use crate::engine::suspension::decision::support::{ExecutionView, Utc, Value, cancel_budget};
    use chrono::TimeZone;
    use serde_json::json;

    fn view() -> ExecutionView {
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "support", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {"id": "support", "event_schema": {"type": "object"}},
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty()).expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default()).expect("execution metadata"),
            "state": {},
            "status": "running",
            "revision": 0,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("support view")
    }

    #[test]
    fn cancel_budget_clears_an_active_deadline_and_is_idempotent() {
        let now = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
        let mut active = view();
        active.metadata.deadline_at = Some(now + chrono::Duration::seconds(1));
        active.metadata.budget_reserve_ms = Some(10);
        cancel_budget(&mut active, now);
        assert!(active.metadata.deadline_at.is_none());
        assert!(active.metadata.budget_reserve_ms.is_none());
        assert_eq!(
            active
                .state
                .get(STATE_BUDGET_CANCELLED_AT)
                .and_then(Value::as_str),
            Some("2026-01-01T00:00:00+00:00")
        );

        let mut inactive = view();
        cancel_budget(&mut inactive, now);
        assert!(inactive.state.is_empty());
    }
}
