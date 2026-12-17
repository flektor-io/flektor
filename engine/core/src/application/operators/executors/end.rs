use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;

use crate::operators::config::EndConfig;
use crate::operators::executors::ExecutorSupport;
use crate::operators::helpers::OperatorInput;

pub struct End {
    spec: NodeDefinition,
}

impl End {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("END", input),
        }
    }

    pub fn with_config(config: EndConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let input = OperatorInput::config_map(config)?;
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for End {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "END")
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        Ok(Output {
            values: input.values,
            variables: Default::default(),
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
    use crate::operators::executors::end::{
        End, EndConfig, JsonMap, NodeDefinition, NodeRuntime, ResolvedInput,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn end_returns_the_input_as_the_terminal_output() {
        // Arrange
        let values = JsonMap::from_iter([("result".into(), serde_json::json!("ok"))]);
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: values.clone(),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };

        // Act
        let outcome = End::new(None)
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("end outcome");

        // Assert
        assert_eq!(outcome.as_complete().expect("complete").values, values);
    }

    #[test]
    fn end_with_config_preserves_a_valid_http_contract() {
        // Arrange
        let config = EndConfig {
            kind: "http".into(),
            status_code: 204,
            ..Default::default()
        };

        // Act
        let operator = End::with_config(config).expect("END operator");

        // Assert
        assert!(operator.validate().is_ok());
        assert_eq!(operator.spec().execution_kind(), "END");
    }
}
