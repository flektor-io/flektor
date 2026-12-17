use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flektor_contracts::ports::EgressAuthorizer;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityInvokerProvider,
    CapabilityProviderCatalog, CapabilityProviderIdentity, ConnectorError, DataErrorClass,
    OperatorError, SecretHandleResolver, StreamingArtifactStore,
};
use serde::Deserialize;
use serde_json::Value;

use crate::provider_sql::definition::{BATCH_CAPABILITY, EXECUTE_CAPABILITY, QUERY_CAPABILITY};
#[cfg(feature = "sql-mysql")]
use crate::provider_sql::mysql::MySqlProvider;
#[cfg(feature = "sql-postgres")]
use crate::provider_sql::postgres::PostgresSqlProvider;

const PROVIDER_ID: &str = "flektor-provider-sql";

pub struct SqlCapabilityRouter {
    #[cfg(feature = "sql-postgres")]
    postgres: Arc<PostgresSqlProvider>,
    #[cfg(feature = "sql-mysql")]
    mysql: Arc<MySqlProvider>,
}

impl SqlCapabilityRouter {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        #[cfg(feature = "sql-postgres")]
        let postgres = Arc::new(PostgresSqlProvider::configured(
            settings.clone(),
            Arc::clone(&secrets),
            Arc::clone(&egress),
            artifacts.clone(),
        )?);
        #[cfg(feature = "sql-mysql")]
        let mysql = Arc::new(MySqlProvider::configured(
            settings, secrets, egress, artifacts,
        )?);
        Ok(Self {
            #[cfg(feature = "sql-postgres")]
            postgres,
            #[cfg(feature = "sql-mysql")]
            mysql,
        })
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(Self::capability_catalog()?, self)
    }

    pub fn quiesce(&self) {
        #[cfg(feature = "sql-postgres")]
        self.postgres.quiesce();
        #[cfg(feature = "sql-mysql")]
        self.mysql.quiesce();
    }

    pub async fn shutdown(&self, grace: Duration) -> Result<(), OperatorError> {
        #[cfg(feature = "sql-postgres")]
        self.postgres.shutdown(grace).await?;
        #[cfg(feature = "sql-mysql")]
        self.mysql.shutdown(grace).await?;
        Ok(())
    }

    fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
        #[derive(Deserialize)]
        struct CapabilityDescriptorFile {
            capabilities: Vec<CapabilityDescriptor>,
        }

        let file: CapabilityDescriptorFile = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/capability-descriptors.json"
        ))
        .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        let capabilities = file
            .capabilities
            .into_iter()
            .filter(|descriptor| {
                matches!(
                    descriptor.name.as_str(),
                    QUERY_CAPABILITY | EXECUTE_CAPABILITY | BATCH_CAPABILITY
                )
            })
            .collect();
        Ok(CapabilityProviderCatalog {
            protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
            contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
            provider: CapabilityProviderIdentity {
                id: PROVIDER_ID.into(),
                version: env!("CARGO_PKG_VERSION").into(),
            },
            capabilities,
        })
    }

    fn select(&self, input: &Value) -> Result<&dyn CapabilityInvoker, OperatorError> {
        match input
            .get("driverProfile")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            #[cfg(feature = "sql-postgres")]
            "postgres" => Ok(self.postgres.as_ref()),
            #[cfg(feature = "sql-mysql")]
            "mysql" => Ok(self.mysql.as_ref()),
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for SqlCapabilityRouter {
    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        let mut max = 0usize;
        #[cfg(feature = "sql-postgres")]
        {
            max = max.saturating_add(self.postgres.max_in_flight(capability)?);
        }
        #[cfg(feature = "sql-mysql")]
        {
            max = max.saturating_add(self.mysql.max_in_flight(capability)?);
        }
        Some(max.max(1))
    }

    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.select(&input)?.invoke(capability, input).await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.select(&request.input)?
            .invoke_with_context(request)
            .await
    }

    fn capability_descriptor(&self, _capability: &str) -> Option<&CapabilityDescriptor> {
        None
    }
}
