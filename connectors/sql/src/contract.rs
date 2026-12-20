use async_trait::async_trait;
use serde_json::Value;

use flektor_plugin_sdk::OperatorError;

use crate::sql::config::DatabaseConfig;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SqlInvocationContext {
    pub deadline_unix_ms: Option<u64>,
    pub idempotency_key: String,
}

#[derive(Clone, Debug)]
pub struct SqlRequest {
    pub config: DatabaseConfig,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SqlResponse {
    pub output: Value,
}

#[async_trait]
pub trait SqlInfrastructure: Send + Sync {
    async fn execute(
        &self,
        context: SqlInvocationContext,
        request: SqlRequest,
    ) -> Result<SqlResponse, OperatorError>;
}
