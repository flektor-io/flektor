use crate::contracts::ports::{
    FlowControlAdmissionRequest, FlowControlDirective, FlowControlSingletonMode,
};
use crate::domain::context::{ExecutionContext, ExecutionRef};
use crate::domain::error::CoreError;
use crate::domain::expressions::Environment;
use crate::domain::node::{ConcurrencyScope, FlowControl, FlowControlKind, SingletonMode};
use crate::flow_control_expressions::FlowControlKeyEvaluation;
use chrono::{DateTime, Utc};
use serde_json::Value;

pub(crate) struct FlowControlRequest<'a> {
    pub policy: &'a FlowControl,
    pub event: &'a Value,
    pub execution: &'a ExecutionRef,
    pub metadata: &'a ExecutionContext,
    pub workflow_id: &'a str,
    pub directive_id: &'a str,
    pub payload: Option<Value>,
    pub idempotency_key: Option<String>,
    pub now: DateTime<Utc>,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: flow control kind."
)]
pub(crate) fn request(
    input: FlowControlRequest<'_>,
) -> Result<FlowControlAdmissionRequest, CoreError> {
    let FlowControlRequest {
        policy,
        event,
        execution,
        metadata,
        workflow_id,
        directive_id,
        payload,
        idempotency_key,
        now,
    } = input;
    let kind = policy.kind()?;
    let key = policy.evaluate_key(&Environment {
        event: event.clone(),
        ..Environment::default()
    })?;
    let scope = match kind {
        FlowControlKind::Concurrency => match policy
            .concurrency
            .as_ref()
            .expect("flow control kind")
            .scope
        {
            ConcurrencyScope::Workflow => "workflow".into(),
            ConcurrencyScope::Trigger => format!("trigger:{directive_id}"),
            ConcurrencyScope::Execution => format!("execution:{}", execution.canonical()),
        },
        FlowControlKind::Throttle => format!("trigger:{directive_id}"),
        FlowControlKind::RateLimit => format!("trigger:{directive_id}"),
        FlowControlKind::Debounce => format!("trigger:{directive_id}"),
        FlowControlKind::Singleton => format!("trigger:{directive_id}"),
    };
    let directive = match kind {
        FlowControlKind::Concurrency => {
            let policy = policy.concurrency.as_ref().expect("flow control kind");
            FlowControlDirective::Concurrency {
                limit: policy.limit,
                scope: scope.clone(),
            }
        }
        FlowControlKind::Throttle => {
            let policy = policy.throttle.as_ref().expect("flow control kind");
            FlowControlDirective::Throttle {
                limit: policy.limit,
                period_ms: policy.period_ms,
                burst: policy.burst,
            }
        }
        FlowControlKind::RateLimit => {
            let policy = policy.rate_limit.as_ref().expect("flow control kind");
            FlowControlDirective::RateLimit {
                limit: policy.limit,
                period_ms: policy.period_ms,
            }
        }
        FlowControlKind::Debounce => {
            let policy = policy.debounce.as_ref().expect("flow control kind");
            FlowControlDirective::Debounce {
                period_ms: policy.period_ms,
                timeout_ms: policy.timeout_ms,
            }
        }
        FlowControlKind::Singleton => {
            let policy = policy.singleton.as_ref().expect("flow control kind");
            FlowControlDirective::Singleton {
                mode: match policy.mode {
                    SingletonMode::Skip => FlowControlSingletonMode::Skip,
                    SingletonMode::Cancel => FlowControlSingletonMode::Cancel,
                },
            }
        }
    };
    Ok(FlowControlAdmissionRequest {
        namespace: metadata.namespace.clone(),
        environment: metadata.environment.clone(),
        workflow_id: format!("{workflow_id}\0{scope}"),
        directive,
        key,
        execution: execution.clone(),
        now,
        payload,
        idempotency_key,
    })
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{ExecutionContext, ExecutionRef};
    use crate::domain::node::{ConcurrencyControl, ConcurrencyScope, FlowControl};
    use crate::engine::flow_control::{FlowControlRequest, request};
    use chrono::{DateTime, Utc};
    use serde_json::json;

    fn execution() -> ExecutionRef {
        ExecutionRef::new("execution", "run").expect("execution")
    }

    fn metadata() -> ExecutionContext {
        ExecutionContext {
            namespace: "tenant".into(),
            environment: "production".into(),
            ..Default::default()
        }
    }

    #[test]
    fn workflow_scope_is_shared_by_directives_in_the_same_workflow() {
        let policy = FlowControl {
            concurrency: Some(ConcurrencyControl {
                key: json!("customer-1"),
                limit: 1,
                scope: ConcurrencyScope::Workflow,
            }),
            ..Default::default()
        };
        let now = DateTime::<Utc>::from_timestamp(0, 0).expect("timestamp");

        let event = json!({});
        let execution = execution();
        let metadata = metadata();
        let first = request(FlowControlRequest {
            policy: &policy,
            event: &event,
            execution: &execution,
            metadata: &metadata,
            workflow_id: "orders",
            directive_id: "trigger:created",
            payload: None,
            idempotency_key: None,
            now,
        })
        .expect("request");
        let second = request(FlowControlRequest {
            policy: &policy,
            event: &event,
            execution: &execution,
            metadata: &metadata,
            workflow_id: "orders",
            directive_id: "node:reserve",
            payload: None,
            idempotency_key: None,
            now,
        })
        .expect("request");

        assert_eq!(first.workflow_id, "orders\0workflow");
        assert_eq!(first.workflow_id, second.workflow_id);
    }

    #[test]
    fn admission_requests_are_replay_deterministic() {
        let policy = FlowControl {
            concurrency: Some(ConcurrencyControl {
                key: json!("@event.customerId"),
                limit: 2,
                scope: ConcurrencyScope::Trigger,
            }),
            ..Default::default()
        };
        let execution = execution();
        let metadata = metadata();
        let now = DateTime::<Utc>::from_timestamp(123, 456_000_000).expect("timestamp");

        let event = json!({"customerId": "customer-1"});
        let first = request(FlowControlRequest {
            policy: &policy,
            event: &event,
            execution: &execution,
            metadata: &metadata,
            workflow_id: "orders",
            directive_id: "trigger:created",
            payload: Some(json!({"value": 1})),
            idempotency_key: Some("idempotency-1".into()),
            now,
        })
        .expect("request");
        let second = request(FlowControlRequest {
            policy: &policy,
            event: &event,
            execution: &execution,
            metadata: &metadata,
            workflow_id: "orders",
            directive_id: "trigger:created",
            payload: Some(json!({"value": 1})),
            idempotency_key: Some("idempotency-1".into()),
            now,
        })
        .expect("request");

        assert_eq!(first, second);
    }
}
