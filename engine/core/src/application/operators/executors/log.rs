use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use serde_json::{Value, json};

use crate::operators::executors::ExecutorSupport;

/// Writes a record from the workflow definition. The operator only returns what the record says;
/// the engine writes it after the node commits, so a replay adds no record.
pub struct Log {
    spec: NodeDefinition,
}

impl Log {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("LOG", input),
        }
    }
}

#[async_trait]
impl NodeOperator for Log {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "LOG")
    }

    async fn run(
        &self,
        _context: &NodeContext,
        input: ResolvedInput,
        _runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let level = match input.values.get("level") {
            None => "info",
            Some(Value::String(level))
                if matches!(level.as_str(), "debug" | "info" | "warn" | "error") =>
            {
                level
            }
            Some(_) => {
                return Err(Error::Message(
                    "LOG level must be debug, info, warn, or error".into(),
                ));
            }
        };
        let message = input
            .values
            .get("message")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::Message("LOG message must be a string".into()))?;
        let fields = match input.values.get("fields") {
            None => json!({}),
            Some(fields @ Value::Object(_)) => fields.clone(),
            Some(_) => return Err(Error::Message("LOG fields must be an object".into())),
        };
        Ok(Output {
            values: JsonMap::from_iter([
                ("level".into(), Value::String(level.into())),
                ("message".into(), Value::String(message.into())),
                ("fields".into(), fields),
            ]),
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}
