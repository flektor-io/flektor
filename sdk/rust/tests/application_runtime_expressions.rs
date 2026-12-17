use flektor_contracts::domain::context::InvocationTarget;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::node::{ConcurrencyControl, ConcurrencyScope, FlowControl};
use flektor_contracts::domain::workflow::{
    BatchControl, CLOSED_BATCH_EVENT, InvocationTrigger, TriggerSource, ValueExpression,
};
use flektor_core::application::domain_expressions::InvocationTriggerExpressionValidation;
use flektor_sdk::expressions::{
    Environment, FlowControlKeyEvaluation, InvocationTriggerEvaluation,
};
use serde_json::json;

fn event_trigger() -> InvocationTrigger {
    InvocationTrigger {
        id: "on-order".into(),
        source: TriggerSource::Event {
            name: "order.created".into(),
            predicate: json!({"$eq": ["@event.payload.kind", "new"]})
                .as_object()
                .cloned(),
        },
        target: InvocationTarget::default(),
        key: Some(ValueExpression::Path("$.payload.id".into())),
        input: ValueExpression::Path("$.payload".into()),
        idempotency: ValueExpression::Path("$.request_id".into()),
        cancel_on: None,
        cancel_previous: None,
        flow_control: None,
        batch: None,
    }
}

#[test]
fn event_trigger_evaluation_matches_predicates_and_resolves_values() {
    // Arrange
    let trigger = event_trigger();
    let event = json!({
        "event": "order.created",
        "request_id": "req-1",
        "payload": {"id": "order-1", "kind": "new", "amount": 3}
    });

    // Act
    trigger.validate().expect("trigger validates");
    let invocation = trigger
        .evaluate(&event)
        .expect("evaluation succeeds")
        .expect("event matches");
    let mismatch = trigger
        .evaluate(&json!({"event": "order.updated", "request_id": "req-2"}))
        .expect("mismatch succeeds");
    let invalid_path = ValueExpression::Path("$.payload.missing".into()).evaluate(&event);

    // Assert
    assert_eq!(invocation.key.as_deref(), Some("order-1"));
    assert_eq!(invocation.idempotency, "req-1");
    assert_eq!(invocation.trigger_id, "on-order");
    assert_eq!(invocation.input, event["payload"]);
    assert_eq!(mismatch, None);
    assert!(invalid_path.is_err());
}

#[test]
fn batched_triggers_accept_only_their_closed_batch_event() {
    // Arrange
    let mut trigger = event_trigger();
    trigger.key = None;
    trigger.batch = Some(BatchControl {
        max_size: 2,
        timeout_ms: 1_000,
        key: None,
        predicate: None,
    });
    let source_event = json!({
        "event": "order.created",
        "request_id": "req-1",
        "payload": {"id": "order-1", "kind": "new"}
    });
    let batch_event = json!({
        "event": CLOSED_BATCH_EVENT,
        "trigger_id": "on-order",
        "request_id": "batch-1",
        "payload": {"batch_id": "batch-1", "key": "order-1", "events": []}
    });

    // Act
    let source_invocation = trigger.evaluate(&source_event).expect("source event");
    let invocation = trigger
        .evaluate(&batch_event)
        .expect("batch evaluation")
        .expect("matching batch");

    // Assert
    assert_eq!(source_invocation, None);
    assert_eq!(invocation.idempotency, "batch-1");
    assert_eq!(invocation.input, batch_event["payload"]);
}

#[test]
fn scheduled_triggers_evaluate_and_non_string_keys_fail_explicitly() {
    // Arrange
    let schedule = InvocationTrigger {
        id: "schedule".into(),
        source: TriggerSource::Schedule {
            schedule_id: "nightly".into(),
        },
        target: InvocationTarget::default(),
        key: None,
        input: ValueExpression::Literal(json!({"run": true})),
        idempotency: ValueExpression::Literal(json!("run-1")),
        cancel_on: None,
        cancel_previous: None,
        flow_control: None,
        batch: None,
    };
    // Act
    let scheduled = schedule
        .evaluate(&json!({}))
        .expect("schedule evaluation")
        .expect("schedule always matches");
    let numeric_key = InvocationTrigger {
        key: Some(ValueExpression::Path("$.payload.id".into())),
        ..event_trigger()
    }
    .evaluate(&json!({"event": "order.created", "payload": {"kind": "new", "id": 7}}))
    .expect_err("numeric keys are rejected");

    // Assert
    assert_eq!(scheduled.input, json!({"run": true}));
    assert_eq!(scheduled.idempotency, "run-1");
    assert!(
        matches!(&numeric_key, CoreError::InvalidCommand { reason: message }
        if message.contains("must produce a string"))
    );
    assert_eq!(
        numeric_key.to_string(),
        "invalid durable command: <redacted>"
    );
}

#[test]
fn flow_control_keys_resolve_deterministically_against_the_event() {
    // Arrange
    let control = FlowControl {
        concurrency: Some(ConcurrencyControl {
            key: json!("@event.userId"),
            limit: 1,
            scope: ConcurrencyScope::Trigger,
        }),
        ..FlowControl::default()
    };
    let environment = Environment {
        event: json!({"userId": "user-7"}),
        ..Environment::default()
    };

    // Act
    let first = control.evaluate_key(&environment).expect("key resolves");
    let second = control
        .evaluate_key(&environment)
        .expect("key resolves again");

    // Assert
    assert_eq!(first.as_deref(), Some("user-7"));
    assert_eq!(first, second);
}
