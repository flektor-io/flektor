use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::JsonMap;
use crate::expressions::{Environment, ExprError, ExpressionResolver};
use crate::operators::config::AssertConfig;
use crate::operators::executors::ExecutorSupport;
use async_trait::async_trait;
use serde_json::Value;
use std::collections::HashMap;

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

fn evaluate_condition(input: &ResolvedInput, condition: &JsonMap) -> Result<bool, ExprError> {
    let environment = Environment {
        event: Value::Object(input.event().clone()),
        context: Value::Object(input.context().clone()),
        node_output: input
            .node_outputs()
            .iter()
            .map(|(name, value)| (name.clone(), Value::Object(value.clone())))
            .collect::<HashMap<_, _>>(),
        node_status: input
            .node_statuses()
            .iter()
            .map(|(name, status)| (name.clone(), status.to_string()))
            .collect::<HashMap<_, _>>(),
        cache_generation: input.cache_generation,
        variables: input.variables().clone(),
        config: input.config().clone(),
        ..Environment::default()
    };
    ExpressionResolver::evaluate(&Value::Object(condition.clone()), &environment.as_env())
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
            .map_err(|_error| CoreError::Message {
            message: format!("ASSERT config: {error}", error = "<redacted>"),
        })?;
        config.validate()
    }

    async fn run(
        &self,
        _context: &NodeContext,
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
        let passed = evaluate_condition(&input, &config.condition)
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
            return Err(Error::Failed(format!("{code}: {message}")));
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
