use crate::domain::state::{SagaStack, StepState};
use crate::domain::utils::JsonMap;
use crate::domain::workflow::WorkflowStatus;
use serde_json::Value;

pub const IDEMPOTENCY_HEADER: &str = "Idempotency-Key";

pub fn compensation_idempotency_key(execution_id: &str, node: &str) -> String {
    format!("comp-{}-{}", execution_id.trim(), node.trim())
}

pub fn with_idempotency_key(input: &JsonMap, execution_id: &str, node: &str) -> JsonMap {
    let mut out = input.clone();
    let headers = out
        .get("headers")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    let already_set = headers.iter().any(|(key, value)| {
        key.eq_ignore_ascii_case(IDEMPOTENCY_HEADER)
            && !value.as_str().unwrap_or_default().trim().is_empty()
    });
    if already_set {
        return out;
    }

    let mut headers = headers;
    headers.insert(
        IDEMPOTENCY_HEADER.into(),
        Value::String(compensation_idempotency_key(execution_id, node)),
    );
    out.insert("headers".into(), Value::Object(headers));
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SagaAction {
    Compensate { node: String },
    Settle { status: WorkflowStatus },
    None,
}

pub fn next_action(stack: &SagaStack, status: WorkflowStatus, blocked: bool) -> SagaAction {
    let compensating = status == WorkflowStatus::Compensating;
    if !compensating && (!blocked || stack.is_empty()) {
        return SagaAction::None;
    }

    if let Some(step) = stack.next_pending() {
        return SagaAction::Compensate {
            node: step.node.clone(),
        };
    }

    if stack
        .steps()
        .iter()
        .any(|step| step.state == StepState::Compensating)
    {
        return SagaAction::None;
    }
    SagaAction::Settle {
        status: terminal_status(stack, status),
    }
}

pub fn terminal_status(stack: &SagaStack, fallback: WorkflowStatus) -> WorkflowStatus {
    if stack.any_failed() {
        return WorkflowStatus::Failed;
    }
    if stack.is_fully_compensated() {
        return WorkflowStatus::Compensated;
    }
    fallback
}

#[cfg(test)]
mod tests {
    use crate::domain::state::SagaOp;
    use crate::kernel::saga::{
        IDEMPOTENCY_HEADER, JsonMap, SagaAction, SagaStack, StepState, WorkflowStatus,
        compensation_idempotency_key, next_action, with_idempotency_key,
    };
    use chrono::{DateTime, TimeZone, Utc};
    use proptest::prelude::{Just, prop_assert, prop_assert_eq, prop_oneof, proptest};
    use proptest::strategy::Strategy;
    use proptest::test_runner::Config as ProptestConfig;
    use serde_json::json;
    use std::collections::BTreeSet;

    fn at(seconds: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(seconds, 0).single().expect("timestamp")
    }

    fn stack_of(count: usize) -> SagaStack {
        let mut stack = SagaStack::default();
        for i in 1..=count {
            stack.push(
                format!("step{i}"),
                format!("undo{i}"),
                Utc.timestamp_opt(i as i64, 0).single().expect("timestamp"),
            );
        }
        stack
    }

    fn map(value: serde_json::Value) -> JsonMap {
        match value {
            serde_json::Value::Object(value) => value,
            _ => JsonMap::new(),
        }
    }

    #[test]
    fn the_idempotency_key_is_stable_across_redeliveries() {
        let first = compensation_idempotency_key("exec-1", "charge");
        let second = compensation_idempotency_key("exec-1", "charge");
        assert_eq!(first, second);
        assert_ne!(first, compensation_idempotency_key("exec-2", "charge"));
        assert_ne!(first, compensation_idempotency_key("exec-1", "reserve"));
    }

    #[test]
    fn the_idempotency_key_is_injected_but_never_overwritten() {
        let injected = with_idempotency_key(&map(json!({"url": "u"})), "exec-1", "charge");
        assert_eq!(
            injected["headers"][IDEMPOTENCY_HEADER],
            json!("comp-exec-1-charge")
        );
        assert_eq!(injected["url"], json!("u"));

        let declared = with_idempotency_key(
            &map(json!({"headers": {"idempotency-key": "mine"}})),
            "exec-1",
            "charge",
        );
        assert_eq!(declared["headers"]["idempotency-key"], json!("mine"));
        assert!(declared["headers"].get(IDEMPOTENCY_HEADER).is_none());

        let blank = with_idempotency_key(
            &map(json!({"headers": {"Idempotency-Key": "  "}})),
            "exec-1",
            "charge",
        );
        assert_eq!(
            blank["headers"][IDEMPOTENCY_HEADER],
            json!("comp-exec-1-charge")
        );
    }

    #[test]
    fn a_blocking_failure_with_steps_starts_the_unwind() {
        let stack = stack_of(3);
        assert_eq!(
            next_action(&stack, WorkflowStatus::Failed, true),
            SagaAction::Compensate {
                node: "step3".into()
            }
        );
    }

    #[test]
    fn a_blocking_failure_without_steps_does_not_start_a_saga() {
        assert_eq!(
            next_action(&SagaStack::default(), WorkflowStatus::Failed, true),
            SagaAction::None
        );
    }

    #[test]
    fn an_unwound_stack_settles_as_compensated() {
        let mut stack = stack_of(2);
        for name in ["step2", "step1"] {
            stack.apply(&[SagaOp::MarkCompensated { node: name.into() }], Utc::now());
        }
        assert_eq!(
            next_action(&stack, WorkflowStatus::Compensating, false),
            SagaAction::Settle {
                status: WorkflowStatus::Compensated
            }
        );
    }

    #[test]
    fn a_failed_step_settles_as_failed_and_leaves_the_rest_pending() {
        let mut stack = stack_of(3);
        stack.apply(
            &[SagaOp::MarkFailed {
                node: "step3".into(),
                error: "boom".into(),
            }],
            Utc::now(),
        );
        assert_eq!(
            next_action(&stack, WorkflowStatus::Compensating, false),
            SagaAction::Settle {
                status: WorkflowStatus::Failed
            }
        );
        assert_eq!(
            stack.step("step1").map(|s| s.state),
            Some(StepState::Pending)
        );
    }

    #[test]
    fn a_step_in_flight_yields_no_action() {
        let mut stack = stack_of(3);
        stack.apply(
            &[SagaOp::MarkCompensating {
                node: "step3".into(),
            }],
            Utc::now(),
        );
        assert_eq!(
            next_action(&stack, WorkflowStatus::Compensating, false),
            SagaAction::None
        );
    }

    #[test]
    fn a_healthy_workflow_never_touches_the_saga() {
        assert_eq!(
            next_action(&stack_of(2), WorkflowStatus::Running, false),
            SagaAction::None
        );
        assert_eq!(
            next_action(&stack_of(2), WorkflowStatus::Succeeded, false),
            SagaAction::None
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 48, ..ProptestConfig::default() })]

        #[test]
        fn saga_failures_settle_once_without_compensating_a_node_twice(
            (count, failed_node) in (1usize..=16).prop_flat_map(|count| {
                (
                    Just(count),
                    prop_oneof![Just(None), (1usize..=count).prop_map(Some)],
                )
            }),
        ) {
            let mut stack = SagaStack::default();
            for index in 1..=count {
                stack.push(format!("step{index}"), format!("undo{index}"), at(index as i64));
            }

            let mut compensated = BTreeSet::new();
            let mut action = next_action(&stack, WorkflowStatus::Failed, true);
            while let SagaAction::Compensate { node } = action {
                prop_assert!(compensated.insert(node.clone()), "{node} compensated twice");
                let index = node
                    .strip_prefix("step")
                    .and_then(|value| value.parse::<usize>().ok())
                    .expect("generated saga node");
                if Some(index) == failed_node {
                    stack.apply(
                        &[SagaOp::MarkFailed { node, error: "generated compensation failure".into() }],
                        at(100),
                    );
                    action = next_action(&stack, WorkflowStatus::Failed, true);
                } else {
                    stack.apply(&[SagaOp::MarkCompensated { node }], at(100));
                    action = next_action(&stack, WorkflowStatus::Compensating, true);
                }
            }

            let settled = match action {
                SagaAction::Settle { status } => status,
                SagaAction::None | SagaAction::Compensate { .. } => {
                    prop_assert!(false, "saga did not settle");
                    WorkflowStatus::Running
                }
            };
            prop_assert_eq!(
                settled,
                if stack.any_failed() { WorkflowStatus::Failed } else { WorkflowStatus::Compensated }
            );
            prop_assert_eq!(
                compensated.len(),
                failed_node.map_or(count, |failed_index| count - failed_index + 1)
            );
        }
    }
}
