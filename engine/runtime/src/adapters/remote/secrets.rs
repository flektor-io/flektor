//! Remote secrets port implementations.

use crate::adapters::remote::wire::{decode_resolved_secrets, from_value, invoke};
use crate::adapters::remote::{RemoteRuntimeProfilePort, RemoteSecretStorePort};

use crate::contracts::configuration::ResolvedSecret;
use crate::contracts::ports::{ProfileResolution, RuntimeProfilePort, SecretRef, SecretStorePort};
use crate::domain::context::{NodeContext, RuntimeProfileBinding, RuntimeProfileRef};
use crate::domain::error::CoreError;
use crate::domain::runtime::{SecretError, SecretString};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use serde_json::json;

#[async_trait]
impl SecretStorePort for RemoteSecretStorePort {
    async fn put(
        &self,
        context: &NodeContext,
        idempotency_key: &str,
        secret: SecretString,
    ) -> Result<SecretRef, SecretError> {
        invoke(
            &self.transport,
            context,
            "secretStorePort",
            "put",
            json!([idempotency_key, secret.expose()]),
        )
        .await
        .map_err(|error| SecretError::Provider(error.to_string()))
        .and_then(|value| {
            from_value(value).map_err(|error| SecretError::Provider(error.to_string()))
        })
    }

    async fn resolve(
        &self,
        context: &NodeContext,
        secret_ref: &SecretRef,
    ) -> Result<SecretString, SecretError> {
        invoke(
            &self.transport,
            context,
            "secretStorePort",
            "resolve",
            json!([secret_ref]),
        )
        .await
        .map_err(|error| SecretError::Provider(error.to_string()))
        .and_then(|value| {
            value
                .as_str()
                .map(SecretString::new)
                .ok_or_else(|| SecretError::NotFound(secret_ref.reference.clone()))
        })
    }
}

#[async_trait]
impl RuntimeProfilePort for RemoteRuntimeProfilePort {
    async fn resolve(
        &self,
        context: &NodeContext,
        request: ProfileResolution,
    ) -> Result<RuntimeProfileBinding, CoreError> {
        invoke(
            &self.transport,
            context,
            "runtimeProfilePort",
            "resolve",
            json!([{
                "selector": request.selector,
                "tenant": request.tenant,
                "namespace": request.namespace,
                "workflowId": request.workflow_id,
            }]),
        )
        .await
        .and_then(from_value)
    }

    async fn config(
        &self,
        context: &NodeContext,
        effective: &RuntimeProfileRef,
    ) -> Result<JsonMap, CoreError> {
        invoke(
            &self.transport,
            context,
            "runtimeProfilePort",
            "config",
            json!([effective]),
        )
        .await
        .and_then(from_value)
    }

    async fn open_secrets(
        &self,
        context: &NodeContext,
        binding: &RuntimeProfileBinding,
    ) -> Result<Vec<ResolvedSecret>, CoreError> {
        let value = invoke(
            &self.transport,
            context,
            "runtimeProfilePort",
            "openSecrets",
            json!([binding]),
        )
        .await?;
        decode_resolved_secrets(&value)
    }
}
