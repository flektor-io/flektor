mod consts;
mod flow_control;
mod node_template;
mod source;
mod trigger_validation;
mod workflow_template;

pub use consts::WorkflowConstResolution;
pub use flow_control::FlowControlExpressionValidation;
pub use node_template::{NodeTemplateExpansionError, NodeTemplateExpressionExpansion};
pub use source::SourceBindingExpressionValidator;
pub use trigger_validation::{
    BatchControlExpressionValidation, CancelOnExpressionValidation,
    InvocationTriggerExpressionValidation, ValueExpressionEvaluation,
};
pub use workflow_template::WorkflowTemplateExpansion;

use crate::domain::utils::JsonMap;
use crate::expressions::{Environment, ExprError, ExpressionResolver};
use serde_json::Value;

pub struct WaitEventMatcher;

impl WaitEventMatcher {
    pub fn matches(match_expression: Option<&JsonMap>, event: &JsonMap) -> Result<bool, ExprError> {
        let Some(expression) = match_expression.filter(|expression| !expression.is_empty()) else {
            return Ok(true);
        };
        let environment = Environment {
            event: Value::Object(event.clone()),
            ..Environment::default()
        };
        ExpressionResolver::evaluate(&Value::Object(expression.clone()), &environment.as_env())
    }
}

#[cfg(test)]
mod tests {
    use super::WaitEventMatcher;
    use crate::domain::utils::JsonMap;
    use serde_json::json;

    #[test]
    fn wait_event_match_evaluation_is_deterministic_and_defaults_to_true() {
        // Arrange
        let expression = JsonMap::from_iter([("$eq".into(), json!(["@event.kind", "order"]))]);
        let matching = JsonMap::from_iter([(String::from("kind"), json!("order"))]);
        let non_matching = JsonMap::from_iter([(String::from("kind"), json!("invoice"))]);

        // Act
        let first = WaitEventMatcher::matches(Some(&expression), &matching).expect("matches");
        let repeated = WaitEventMatcher::matches(Some(&expression), &matching).expect("repeats");
        let rejected =
            WaitEventMatcher::matches(Some(&expression), &non_matching).expect("rejects");
        let defaulted = WaitEventMatcher::matches(None, &JsonMap::new()).expect("defaults");

        // Assert
        assert!(first);
        assert_eq!(repeated, first);
        assert!(!rejected);
        assert!(defaulted);
    }
}
