use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome, VariablePatch};
use crate::domain::utils::DecodeIssue;
use crate::domain::utils::JsonMap;
use crate::operators::config::SetConfig;
use crate::operators::executors::ExecutorSupport;
use async_trait::async_trait;

pub struct Set {
    spec: NodeDefinition,
}

impl Set {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("SET", input),
        }
    }

    pub fn with_config(config: SetConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let input = serde_json::to_value(config)
            .map_err(|error| CoreError::Message {
                message: ["SET config: ", &DecodeIssue(&error).safe_message()].concat(),
            })?
            .as_object()
            .cloned()
            .unwrap_or_default();
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for Set {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "SET")?;
        let config: SetConfig = serde_json::from_value(serde_json::Value::Object(
            self.spec.input.clone(),
        ))
        .map_err(|error| CoreError::Message {
            message: ["SET config: ", &DecodeIssue(&error).safe_message()].concat(),
        })?;
        config.validate()
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let config: SetConfig = serde_json::from_value(serde_json::Value::Object(input.values))
            .map_err(|error| Error::Message(format!("SET resolved config: {error}")))?;
        config
            .validate()
            .map_err(ExecutorSupport::core_err_to_node)?;
        Ok(Output {
            values: JsonMap::new(),
            variables: VariablePatch {
                set: config.set,
                unset: config.unset,
            },
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::NodeOperator;
    use crate::domain::context::NodeContext;
    use crate::domain::node::ExecutionSnapshot;
    use crate::operators::executors::set::{
        JsonMap, NodeDefinition, NodeRuntime, ResolvedInput, Set, SetConfig,
    };
    use std::sync::Arc;

    #[test]
    fn set_config_is_an_explicit_variable_patch() {
        // Arrange
        let config: SetConfig = serde_json::from_value(serde_json::json!({
            "set": {"region": "ar"},
            "unset": ["old_value"]
        }))
        .expect("SET config");

        // Act
        config.validate().expect("valid variable patch");

        // Assert
        assert_eq!(config.set["region"], serde_json::json!("ar"));
        assert_eq!(config.unset, vec!["old_value".to_string()]);
    }

    #[tokio::test]
    async fn set_operator_builds_and_executes_a_variable_patch() {
        // Arrange
        let operator = Set::with_config(SetConfig {
            set: JsonMap::from_iter([("region".into(), serde_json::json!("ar"))]),
            unset: vec!["old".into()],
        })
        .expect("SET operator");
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([
                ("set".into(), serde_json::json!({"region": "ar"})),
                ("unset".into(), serde_json::json!(["old"])),
            ]),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };

        // Act
        let output = operator
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("SET outcome")
            .into_complete()
            .expect("complete");

        // Assert
        assert_eq!(output.variables.set["region"], serde_json::json!("ar"));
        assert_eq!(output.variables.unset, vec!["old"]);
    }
}
