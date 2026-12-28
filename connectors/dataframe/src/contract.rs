use async_trait::async_trait;
use serde_json::Value;

use flektor_plugin_sdk::OperatorError;

use crate::dataframe::config::DataFrameConfig;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DataFrameInvocationContext {
    pub deadline_unix_ms: Option<u64>,
    pub idempotency_key: String,
}

#[derive(Clone, Debug)]
pub struct DataFrameRequest {
    pub config: DataFrameConfig,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DataFrameResponse {
    pub output: Value,
}

#[async_trait]
pub trait DataFrameInfrastructure: Send + Sync {
    async fn execute(
        &self,
        context: DataFrameInvocationContext,
        request: DataFrameRequest,
    ) -> Result<DataFrameResponse, OperatorError>;
}
