use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::{InvocationTarget, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome};
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use async_trait::async_trait;
use serde_json::{Value, json};

use crate::operators::executors::ExecutorSupport;

pub struct EntityCall {
    spec: NodeDefinition,
}

impl EntityCall {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("ENTITY_CALL", input),
        }
    }
}

#[async_trait]
impl NodeOperator for EntityCall {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "ENTITY_CALL")
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let target = input
            .values
            .get("target")
            .cloned()
            .ok_or_else(|| Error::Message("ENTITY_CALL target is required".into()))
            .and_then(|value| {
                serde_json::from_value::<InvocationTarget>(value)
                    .map_err(|error| Error::Message(format!("invalid ENTITY_CALL target: {error}")))
            })?;
        target
            .ensure_invokable()
            .map_err(ExecutorSupport::core_err_to_node)?;
        if !matches!(target, InvocationTarget::Entity { .. }) {
            return Err(Error::Message(
                "ENTITY_CALL target must be an entity".into(),
            ));
        }

        let invoker = runtime
            .ports
            .entity_invocation
            .clone()
            .ok_or_else(|| Error::Message("ENTITY_CALL requires entity_invocation".into()))?;
        let execution = context
            .execution
            .execution_ref()
            .map_err(ExecutorSupport::core_err_to_node)?;
        let resource = JsonOps::resource_name(&input.values)
            .map_err(ExecutorSupport::core_err_to_node)?
            .unwrap_or_else(|| self.spec.id.clone());
        let invocation_id = format!(
            "entity-call/{}/{}",
            context.execution.invocation_id, resource
        );
        let result = invoker
            .invoke(
                context,
                &target,
                input.values.get("input").cloned().unwrap_or(Value::Null),
                execution,
                invocation_id,
            )
            .await
            .map_err(ExecutorSupport::core_err_to_node)?;

        let mut values = JsonMap::new();
        values.insert(
            "status".into(),
            serde_json::to_value(result.status).unwrap_or(Value::Null),
        );
        values.insert("revision".into(), json!(result.revision));
        if let Some(output) = result.output {
            values.insert("output".into(), output);
        }
        if let Some(command_id) = result.command_id {
            values.insert("commandId".into(), Value::String(command_id));
        }
        Ok(Output {
            values,
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::NodeOperator;
    use crate::operators::executors::entity_call::EntityCall;

    #[test]
    fn entity_call_has_a_stable_operator_kind() {
        assert_eq!(EntityCall::new(None).spec().execution_kind(), "ENTITY_CALL");
    }
}
