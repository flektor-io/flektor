use crate::contracts::ports::Error;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Operation};
use crate::domain::utils::JsonMap;

pub(super) struct ExecutorSupport;

impl ExecutorSupport {
    pub(crate) fn validate_spec(spec: &NodeDefinition, expected: &str) -> Result<(), CoreError> {
        let kind = spec.execution_kind();
        if !kind.is_empty() && kind != expected {
            return Err(CoreError::Message {
                message: format!("operator type must be {expected}"),
            });
        }
        Ok(())
    }

    pub(crate) fn task_spec(kind: &str, input: Option<JsonMap>) -> NodeDefinition {
        NodeDefinition {
            operation: Self::node_type(kind),
            input: input.unwrap_or_default(),
            ..Default::default()
        }
    }

    fn node_type(kind: &str) -> Operation {
        Operation::from_kind(kind)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(crate) fn core_err_to_node(err: CoreError) -> Error {
        Error::Message(err.to_string())
    }
}
