use crate::domain::error::CoreError;
use crate::domain::node::CancelOn;
use crate::domain::utils::Component;
use crate::domain::workflow::{BatchControl, InvocationTrigger, TriggerSource, ValueExpression};
use crate::expressions::EVENT_EXPR;
use serde_json::Value;

use super::flow_control::FlowControlExpressionValidation;

pub trait CancelOnExpressionValidation {
    fn validate(&self) -> Result<(), CoreError>;
}

impl CancelOnExpressionValidation for CancelOn {
    fn validate(&self) -> Result<(), CoreError> {
        self.validate_domain()?;
        if let Some(expression) = &self.match_expression {
            EVENT_EXPR
                .check(&Value::Object(expression.clone()), "cancelOn.match")
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        Ok(())
    }
}

pub trait BatchControlExpressionValidation {
    fn validate(&self) -> Result<(), CoreError>;
}

impl BatchControlExpressionValidation for BatchControl {
    fn validate(&self) -> Result<(), CoreError> {
        self.validate_domain()?;
        if let Some(key) = &self.key {
            EVENT_EXPR
                .check(&key.raw(), "batch.key")
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        if let Some(predicate) = &self.predicate {
            EVENT_EXPR
                .check(&Value::Object(predicate.clone()), "batch.if")
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        Ok(())
    }
}

pub trait InvocationTriggerExpressionValidation {
    fn validate(&self) -> Result<(), CoreError>;
    fn validate_expressions(&self) -> Result<(), CoreError>;
}

impl InvocationTriggerExpressionValidation for InvocationTrigger {
    fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.id, "trigger id")?;
        self.target.validate()?;
        if let Some(cancel_on) = &self.cancel_on {
            cancel_on.validate()?;
        }
        if let Some(cancel_previous) = &self.cancel_previous {
            cancel_previous.validate()?;
        }
        if let Some(flow_control) = &self.flow_control {
            flow_control.validate()?;
        }
        if let Some(batch) = &self.batch {
            if !matches!(self.source, TriggerSource::Event { .. }) {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch requires an event source".into(),
                });
            }
            batch.validate()?;
            if self.cancel_on.is_some() {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch cannot be combined with cancelOn".into(),
                });
            }
            if self.flow_control.as_ref().is_some_and(|flow_control| {
                flow_control.debounce.is_some() || flow_control.singleton.is_some()
            }) {
                return Err(CoreError::InvalidCommand {
                    reason: "trigger batch cannot be combined with debounce or singleton".into(),
                });
            }
        }
        match &self.source {
            TriggerSource::Event { name, .. }
            | TriggerSource::Schedule { schedule_id: name }
            | TriggerSource::WorkflowCompleted { workflow: name } => {
                Component::validate(name, "trigger source")?;
            }
        }
        self.validate_expressions()
    }

    fn validate_expressions(&self) -> Result<(), CoreError> {
        if let TriggerSource::Event {
            predicate: Some(predicate),
            ..
        } = &self.source
        {
            EVENT_EXPR
                .check(&Value::Object(predicate.clone()), "source.predicate")
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        if let Some(batch) = &self.batch {
            if let Some(key) = &batch.key {
                EVENT_EXPR
                    .check(&key.raw(), "batch.key")
                    .map_err(|diagnostic| CoreError::InvalidCommand {
                        reason: diagnostic.to_string(),
                    })?;
            }
            if let Some(predicate) = &batch.predicate {
                EVENT_EXPR
                    .check(&Value::Object(predicate.clone()), "batch.if")
                    .map_err(|diagnostic| CoreError::InvalidCommand {
                        reason: diagnostic.to_string(),
                    })?;
            }
        }
        for (expression, path) in [
            (Some(&self.input), "input"),
            (Some(&self.idempotency), "idempotency"),
            (self.key.as_ref(), "key"),
        ] {
            let Some(expression) = expression else {
                continue;
            };
            EVENT_EXPR
                .check(&expression.raw(), path)
                .map_err(|diagnostic| CoreError::InvalidCommand {
                    reason: diagnostic.to_string(),
                })?;
        }
        Ok(())
    }
}

pub trait ValueExpressionEvaluation {
    fn evaluate_string(&self, event: &Value, field: &str) -> Result<String, CoreError>;
}

impl ValueExpressionEvaluation for ValueExpression {
    fn evaluate_string(&self, event: &Value, field: &str) -> Result<String, CoreError> {
        match self.evaluate(event)? {
            Value::String(text) => Ok(text),
            _other => Err(CoreError::InvalidCommand {
                reason: format!(
                    "trigger {field} expression must produce a string, got {}",
                    "<redacted>"
                ),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::InvocationTriggerExpressionValidation;
    use crate::domain::error::CoreError;
    use crate::domain::node::{
        CancelOn, DebounceControl, FlowControl, SingletonControl, SingletonMode,
    };
    use crate::domain::workflow::{
        BatchControl, CancelPrevious, InvocationTrigger, TriggerAdmissionState, TriggerSource,
        ValueExpression,
    };
    use serde_json::{Value, json};

    use crate::domain::context::{ExecutionRef, InvocationTarget};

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
    fn a_predicate_that_breaks_the_event_profile_is_rejected() {
        // Arrange
        let trigger = InvocationTrigger {
            source: TriggerSource::Event {
                name: "order.created".into(),
                predicate: json!({"$eq": ["@variables.count", 1]}).as_object().cloned(),
            },
            ..event_trigger()
        };

        // Act
        let result = trigger.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn every_trigger_source_validates_its_own_name() {
        // Arrange
        let scheduled = InvocationTrigger {
            source: TriggerSource::Schedule {
                schedule_id: "nightly".into(),
            },
            ..event_trigger()
        };
        let chained = InvocationTrigger {
            source: TriggerSource::WorkflowCompleted {
                workflow: "orders".into(),
            },
            ..event_trigger()
        };
        let unnamed = InvocationTrigger {
            source: TriggerSource::Schedule {
                schedule_id: String::new(),
            },
            ..event_trigger()
        };

        // Act
        let schedule_result = scheduled.validate();
        let chained_result = chained.validate();
        let unnamed_result = unnamed.validate();

        // Assert
        assert!(schedule_result.is_ok());
        assert!(chained_result.is_ok());
        assert!(unnamed_result.is_err());
    }

    #[test]
    fn a_trigger_without_a_key_validates_the_expressions_it_does_have() {
        // Arrange
        let trigger = InvocationTrigger {
            key: None,
            source: TriggerSource::Event {
                name: "order.created".into(),
                predicate: None,
            },
            input: ValueExpression::Literal(json!({"kind": "new"})),
            ..event_trigger()
        };

        // Act
        let result = trigger.validate();
        let raw = trigger.input.raw();

        // Assert
        assert!(result.is_ok());
        assert_eq!(raw, json!({"kind": "new"}));
    }

    #[test]
    fn batch_rejects_conflicting_trigger_policies() {
        // Arrange
        let mut cancel_on = event_trigger();
        cancel_on.batch = Some(BatchControl {
            max_size: 2,
            timeout_ms: 1_000,
            key: None,
            predicate: None,
        });
        cancel_on.cancel_on = Some(CancelOn {
            event: "order.cancelled".into(),
            match_expression: None,
            timeout_ms: 1_000,
        });

        let mut debounce = event_trigger();
        debounce.batch = cancel_on.batch.clone();
        debounce.flow_control = Some(FlowControl {
            debounce: Some(DebounceControl {
                period_ms: 1_000,
                timeout_ms: 2_000,
            }),
            ..FlowControl::default()
        });

        let mut singleton = event_trigger();
        singleton.batch = cancel_on.batch.clone();
        singleton.flow_control = Some(FlowControl {
            singleton: Some(SingletonControl {
                key: Value::String("order".into()),
                mode: SingletonMode::Skip,
                reason: None,
            }),
            ..FlowControl::default()
        });

        // Act
        let results = [cancel_on, debounce, singleton].map(|trigger| trigger.validate());

        // Assert
        for result in results {
            assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
        }
    }

    #[test]
    fn trigger_cancellation_policies_validate_and_admission_replaces_the_active_run() {
        // Arrange
        let mut state = TriggerAdmissionState::default();
        let first = ExecutionRef::new("first", "run-0").expect("first");
        let second = ExecutionRef::new("second", "run-0").expect("second");
        let trigger = InvocationTrigger {
            cancel_previous: Some(CancelPrevious {
                scope: Some("binding".into()),
                grace_ms: 50,
            }),
            ..event_trigger()
        };

        // Act
        let policy = trigger.validate();
        let previous = state.admit(first.clone());
        let replaced = state.admit(second.clone());

        // Assert
        assert!(policy.is_ok());
        assert!(trigger.admission_key().is_some());
        assert_eq!(previous, None);
        assert_eq!(replaced, Some(first));
        assert_eq!(state.active(), Some(&second));
    }

    #[test]
    fn trigger_validation_and_non_event_sources_cover_required_components() {
        // Arrange
        let mut trigger = event_trigger();
        trigger.id.clear();

        // Act
        let invalid_id = trigger.validate();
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
        let scheduled = schedule.validate();

        // Assert
        assert!(invalid_id.is_err());
        assert!(scheduled.is_ok());
    }

    #[test]
    fn an_event_expression_cannot_reach_outside_the_event() {
        // Arrange
        let trigger = InvocationTrigger {
            input: ValueExpression::Path("@node.other.output.x".into()),
            ..event_trigger()
        };
        let error = trigger
            .validate()
            // Act
            .expect_err("EventExpr solo admite event y consts");

        // Assert
        let CoreError::InvalidCommand { reason: message } = &error else {
            panic!("expression validation returns an invalid command");
        };
        assert!(message.contains("forbidden_reference"));
        assert_eq!(error.to_string(), "invalid durable command: <redacted>");
    }
}
