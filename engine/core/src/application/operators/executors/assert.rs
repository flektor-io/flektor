use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, NodeFailure};
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::DecodeIssue;
use crate::domain::utils::JsonMap;
use crate::expressions::{Environment, ExpressionResolver};
use crate::operators::config::AssertConfig;
use crate::operators::executors::ExecutorSupport;
use async_trait::async_trait;
use serde_json::Value;

pub struct Assert {
    spec: NodeDefinition,
}

impl Assert {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("ASSERT", input),
        }
    }
}

#[async_trait]
impl NodeOperator for Assert {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "ASSERT")?;
        if self.spec.input.is_empty() {
            return Ok(());
        }
        let config: AssertConfig = serde_json::from_value(Value::Object(self.spec.input.clone()))
            .map_err(|error| CoreError::Message {
            message: ["ASSERT config: ", &DecodeIssue(&error).safe_message()].concat(),
        })?;
        config.validate()
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        ExecutorSupport::validate_spec(&self.spec, "ASSERT")
            .map_err(ExecutorSupport::core_err_to_node)?;
        let mut values = if input.values.is_empty() {
            self.spec.input.clone()
        } else {
            input.values.clone()
        };
        if let Some(condition) = self.spec.input.get("condition") {
            values.insert("condition".into(), condition.clone());
        }
        let config: AssertConfig = serde_json::from_value(Value::Object(values))
            .map_err(|error| Error::Message(format!("ASSERT resolved config: {error}")))?;
        config
            .validate()
            .map_err(ExecutorSupport::core_err_to_node)?;
        let environment = Environment::for_input(&input, &context.execution);
        let condition = Value::Object(config.condition.clone());
        let passed = ExpressionResolver::evaluate(&condition, &environment.as_env())
            .map_err(|error| Error::Message(format!("ASSERT condition: {error}")))?;
        if !passed {
            let code = config
                .code
                .unwrap_or_else(|| "FLEKTOR.ASSERT.FAILED".into());
            let message = if config.message.is_empty() {
                "assertion condition evaluated to false".into()
            } else {
                config.message
            };
            return Err(Error::Classified(Box::new(NodeFailure::from_operation(
                code, message,
            ))));
        }
        Ok(Output {
            values: JsonMap::from_iter([("passed".into(), Value::Bool(true))]),
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::Error;
    use crate::contracts::ports::{NodeOperator, NodeRuntime};
    use crate::domain::context::NodeContext;
    use crate::domain::node::{ExecutionSnapshot, NodeDefinition, ResolvedInput};
    use crate::domain::utils::JsonMap;
    use crate::operators::config::AssertConfig;
    use crate::operators::executors::assert::Assert;
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test]
    async fn assert_uses_the_deterministic_expression_environment() {
        let operator = Assert::new(Some(
            serde_json::to_value(AssertConfig {
                condition: JsonMap::from_iter([("$eq".into(), json!(["@variables.region", "ar"]))]),
                ..AssertConfig::default()
            })
            .unwrap()
            .as_object()
            .unwrap()
            .clone(),
        ));
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            snapshot: Arc::new(ExecutionSnapshot {
                variables: JsonMap::from_iter([("region".into(), json!("ar"))]),
                ..ExecutionSnapshot::default()
            }),
            ..ResolvedInput::default()
        };
        let outcome = operator
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .unwrap();
        assert_eq!(outcome.as_complete().unwrap().values["passed"], json!(true));
    }

    #[tokio::test]
    async fn a_failed_assert_reports_the_configured_code_and_message() {
        // Arrange
        let operator = Assert::new(None);
        let input = ResolvedInput {
            values: JsonMap::from_iter([
                ("condition".into(), json!({"$eq": [1, 2]})),
                ("code".into(), json!("FLEKTOR.ASSERT.NO_STOCK")),
                ("message".into(), json!("there is no stock")),
            ]),
            ..ResolvedInput::default()
        };

        // Act
        let error = operator
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect_err("the condition is false");

        // Assert
        let Error::Classified(failure) = error else {
            panic!("the failure keeps its code");
        };
        assert_eq!(failure.operation_code(), Some("FLEKTOR.ASSERT.NO_STOCK"));
        assert_eq!(failure.message, "there is no stock");
    }

    #[tokio::test]
    async fn assert_keeps_its_condition_expression_when_resolved_inputs_are_present() {
        let condition = JsonMap::from_iter([("$eq".into(), json!(["@variables.region", "ar"]))]);
        let operator = Assert::new(None);
        let input = ResolvedInput {
            values: JsonMap::from_iter([
                ("condition".into(), serde_json::Value::Object(condition)),
                ("code".into(), json!("FLEKTOR.ASSERT.TEST_FAILED")),
            ]),
            snapshot: Arc::new(ExecutionSnapshot {
                variables: JsonMap::from_iter([("region".into(), json!("ar"))]),
                ..ExecutionSnapshot::default()
            }),
            ..ResolvedInput::default()
        };

        let outcome = operator
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("assert outcome");

        assert_eq!(
            outcome.as_complete().expect("complete").values["passed"],
            json!(true)
        );
    }
}
