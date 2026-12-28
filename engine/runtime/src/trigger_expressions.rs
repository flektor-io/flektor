use crate::application::domain_expressions::ValueExpressionEvaluation;
use crate::domain::error::CoreError;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{
    BatchControl, CLOSED_BATCH_EVENT, DeferSpec, InvocationTrigger, TriggerInvocation,
    TriggerSource,
};
use crate::expression_engine::{Environment, ExpressionResolver};
use serde_json::Value;

/// Evaluates an invocation trigger against its event payload.
pub trait InvocationTriggerEvaluation {
    /// Builds a trigger invocation when the event matches its source and predicate.
    fn evaluate(&self, event: &Value) -> Result<Option<TriggerInvocation>, CoreError>;
    /// Reports whether the trigger source and optional predicate match the event.
    fn matches(&self, event: &Value) -> bool;
}

impl InvocationTriggerEvaluation for InvocationTrigger {
    fn evaluate(&self, event: &Value) -> Result<Option<TriggerInvocation>, CoreError> {
        if self.batch.is_some()
            && event.get("event").and_then(Value::as_str) != Some(CLOSED_BATCH_EVENT)
        {
            return Ok(None);
        }
        if !self.matches(event) {
            return Ok(None);
        }
        let key = self
            .key
            .as_ref()
            .map(|expression| expression.evaluate_string(event, "key"))
            .transpose()?;
        let input = self.input.evaluate(event)?;
        let idempotency = self.idempotency.evaluate_string(event, "idempotency")?;
        Ok(Some(TriggerInvocation {
            trigger_id: self.id.clone(),
            target: self.target.clone(),
            key,
            input,
            idempotency,
        }))
    }

    fn matches(&self, event: &Value) -> bool {
        match &self.source {
            TriggerSource::Event { name, predicate } => {
                let event_name = event
                    .get("event")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if event_name == CLOSED_BATCH_EVENT {
                    self.batch.is_some()
                        && event
                            .get("trigger_id")
                            .and_then(Value::as_str)
                            .is_some_and(|trigger_id| trigger_id == self.id)
                } else {
                    event_name == name
                        && predicate.as_ref().is_none_or(|predicate| {
                            TriggerExpressionMatcher::matches(predicate, event)
                        })
                }
            }
            TriggerSource::Schedule { .. } | TriggerSource::WorkflowCompleted { .. } => true,
        }
    }
}

struct TriggerExpressionMatcher;

impl TriggerExpressionMatcher {
    fn matches(predicate: &JsonMap, event: &Value) -> bool {
        let environment = Environment {
            event: event.clone(),
            ..Environment::default()
        };
        ExpressionResolver::evaluate(&Value::Object(predicate.clone()), &environment.as_env())
            .unwrap_or(false)
    }
}

/// Evaluates batch keys and predicates for a configured trigger batch.
pub trait BatchControlEvaluation {
    /// Evaluates the optional batch key, using an empty key when none is configured.
    fn evaluate_key(&self, event: &Value) -> Result<String, CoreError>;
    /// Reports whether the event passes the batch predicate.
    fn matches(&self, event: &Value) -> bool;
}

impl BatchControlEvaluation for BatchControl {
    fn evaluate_key(&self, event: &Value) -> Result<String, CoreError> {
        self.key
            .as_ref()
            .map(|expression| expression.evaluate_string(event, "batch.key"))
            .transpose()
            .map(|key| key.unwrap_or_default())
    }

    fn matches(&self, event: &Value) -> bool {
        self.predicate
            .as_ref()
            .is_none_or(|predicate| TriggerExpressionMatcher::matches(predicate, event))
    }
}

/// Evaluates the idempotency key for a deferred workflow invocation.
pub trait DeferIdempotencyEvaluation {
    /// Resolves the defer idempotency expression against terminal context.
    fn evaluate_idempotency(&self, context: &Value) -> Result<String, CoreError>;
}

impl DeferIdempotencyEvaluation for DeferSpec {
    fn evaluate_idempotency(&self, context: &Value) -> Result<String, CoreError> {
        self.idempotency
            .evaluate_string(context, "defer idempotency")
    }
}

#[cfg(test)]
mod tests {
    use super::DeferIdempotencyEvaluation;
    use crate::domain::context::InvocationTarget;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{DeferRunOn, DeferSpec, ValueExpression};
    use serde_json::json;
    use std::collections::BTreeSet;

    fn defer_spec(idempotency: ValueExpression) -> DeferSpec {
        DeferSpec {
            id: "notify".into(),
            target: InvocationTarget::WorkflowRun {
                workflow_id: "notifications".into(),
                version: Version::init(),
                scope: None,
            },
            run_on: BTreeSet::from([DeferRunOn::Success]),
            input: ValueExpression::Path("$.execution".into()),
            idempotency,
            max_depth: 3,
        }
    }

    #[test]
    fn defer_idempotency_evaluates_paths_from_the_terminal_context() {
        // Arrange
        let spec = defer_spec(ValueExpression::Path("$.request_id".into()));
        let context = json!({"request_id": "req-1"});

        // Act
        let result = spec.evaluate_idempotency(&context);

        // Assert
        assert_eq!(result, Ok("req-1".into()));
    }

    #[test]
    fn defer_idempotency_rejects_values_that_are_not_strings() {
        // Arrange
        let spec = defer_spec(ValueExpression::Literal(json!(42)));

        // Act
        let result = spec.evaluate_idempotency(&json!({}));

        // Assert
        assert!(result.is_err());
    }
}
