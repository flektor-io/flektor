use crate::domain::utils::JsonMap;
use crate::operators::executors::ExecutorSupport;
use crate::operators::helpers::OperatorInput;

use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::operators::config::MappingConfig;
use async_trait::async_trait;

pub struct Mapping {
    spec: NodeDefinition,
}

impl Mapping {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("MAPPING", input),
        }
    }

    pub fn with_config(config: MappingConfig) -> Result<Self, CoreError> {
        let input = OperatorInput::config_map(config)?;
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for Mapping {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "MAPPING")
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
    use crate::operators::executors::mapping::{
        JsonMap, Mapping, NodeDefinition, NodeRuntime, ResolvedInput,
    };
    use std::sync::Arc;

    #[tokio::test]
    async fn mapping_returns_resolved_values_without_mutating_them() {
        // Arrange
        let values = JsonMap::from_iter([("answer".into(), serde_json::json!(42))]);
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: values.clone(),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };

        // Act
        let outcome = Mapping::new(None)
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("mapping outcome");

        // Assert
        assert_eq!(outcome.as_complete().expect("complete").values, values);
    }

    #[test]
    fn mapping_accepts_a_json_map_configuration() {
        // Arrange
        let config = JsonMap::from_iter([("values".into(), serde_json::json!({"ok": true}))]);

        // Act
        let operator = Mapping::with_config(config).expect("mapping operator");

        // Assert
        assert!(operator.validate().is_ok());
        assert_eq!(operator.spec().execution_kind(), "MAPPING");
    }
}
