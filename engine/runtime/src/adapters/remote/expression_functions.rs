use crate::adapters::remote::wire::invoke;
use crate::contracts::port_bridge::PortBridgeTransport;
use crate::contracts::ports::{
    ExpressionFunctionInvocation, ExpressionFunctionPort, ExpressionFunctionResult,
};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::workflow::WorkflowFunction;
use async_trait::async_trait;
use serde_json::json;
use std::sync::Arc;

const EXPRESSION_FUNCTIONS_PORT: &str = "expressionFunctions";

pub struct RemoteExpressionFunctionPort {
    transport: Arc<dyn PortBridgeTransport>,
}

impl RemoteExpressionFunctionPort {
    pub fn new(transport: Arc<dyn PortBridgeTransport>) -> Self {
        Self { transport }
    }
}

#[async_trait]
impl ExpressionFunctionPort for RemoteExpressionFunctionPort {
    async fn resolve_batch(
        &self,
        context: &NodeContext,
        calls: &[ExpressionFunctionInvocation],
    ) -> Result<Vec<ExpressionFunctionResult>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            EXPRESSION_FUNCTIONS_PORT,
            "resolveBatch",
            json!([{"calls": calls}]),
        )
        .await?;
        serde_json::from_value(value).map_err(|_| CoreError::Store {
            reason: "expression function bridge returned an invalid response".into(),
        })
    }

    fn supports(&self, function: &WorkflowFunction) -> bool {
        function.validate().is_ok()
    }
}
