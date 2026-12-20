use crate::contracts::ports::{
    Error as NodeError, NodeOperator, NodeRuntime, RemoteOperatorConnectorKey,
    RemoteOperatorRequest,
};
use crate::domain::context::NodeContext;
use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
use async_trait::async_trait;

#[derive(Clone)]
pub(super) struct RemoteOperationNode {
    pub(super) spec: NodeDefinition,
    pub(super) endpoint: String,
    pub(super) kind: String,
    pub(super) version: u32,
    pub(super) token: Option<String>,
}

#[async_trait]
impl NodeOperator for RemoteOperationNode {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, NodeError> {
        if context.is_cancelled() {
            return Err(NodeError::Message(
                "remote operator invocation cancelled".into(),
            ));
        }
        let operator = runtime
            .ports
            .connector::<RemoteOperatorConnectorKey>()
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        let output = operator
            .execute(
                context,
                RemoteOperatorRequest {
                    endpoint: self.endpoint.clone(),
                    kind: self.kind.clone(),
                    version: self.version,
                    token: self.token.clone(),
                    execution_id: context.execution.execution.execution_id.to_string(),
                    run_id: context.execution.execution.run_id.to_string(),
                    invocation_id: context.execution.invocation_id.clone(),
                    node_id: input.node.id.clone(),
                    attempt: context.execution.attempt,
                    idempotency_key: context.execution.idempotency_key.clone(),
                    input: input.values,
                    context: context.metadata_value(),
                },
            )
            .await
            .map_err(|error| NodeError::Failed(error.to_string()))?;
        Ok(RunOutcome::complete(output))
    }
}
