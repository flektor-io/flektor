use async_trait::async_trait;
use serde_json::Value;

use flektor_plugin_sdk::OperatorError;

use super::config::PythonConfig;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PythonInvocationContext {
    pub deadline_unix_ms: Option<u64>,
    pub idempotency_key: String,
}

#[derive(Clone, Debug)]
pub struct PythonRequest {
    pub config: PythonConfig,
    pub input: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PythonResponse {
    pub output: Value,
}

#[async_trait]
pub trait PythonInfrastructure: Send + Sync {
    async fn run(
        &self,
        context: PythonInvocationContext,
        request: PythonRequest,
    ) -> Result<PythonResponse, OperatorError>;
}
