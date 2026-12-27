//! Requests, dispatch, and catalog shared by the messaging brokers.

use std::collections::BTreeMap;
use std::future::Future;

use flektor_messaging::{
    ACK_CAPABILITY, CONSUME_CAPABILITY, PUBLISH_BATCH_CAPABILITY, PUBLISH_CAPABILITY,
    PublishPartitioner,
};
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
use flektor_messaging::{PublishBatchConfig, PublishBatchMessage, PublishConfig};
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
use flektor_plugin_sdk::CapabilityInvocationRequest;
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityProviderCatalog, CapabilityProviderIdentity, ConnectorError, OperatorError,
    PayloadRef,
};
use serde::Deserialize;
use serde_json::{Value, json};

const PROVIDER_ID: &str = "flektor-provider-messaging";
const MAX_APPLICATION_HEADER_NAME_BYTES: usize = 64;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) struct PublishRequest {
    pub(super) resource: String,
    pub(super) destination: String,
    #[serde(default)]
    pub(super) key: Option<String>,
    #[serde(default)]
    pub(super) headers: BTreeMap<String, String>,
    #[serde(default)]
    pub(super) partitioner: PublishPartitioner,
    #[serde(default)]
    pub(super) partition: Option<i32>,
    pub(super) payload: PayloadRef,
    pub(super) effect_key: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) struct PublishBatchRequest {
    pub(super) resource: String,
    pub(super) messages: Vec<PublishBatchItem>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub(super) struct PublishBatchItem {
    pub(super) destination: String,
    #[serde(default)]
    pub(super) key: Option<String>,
    #[serde(default)]
    pub(super) headers: BTreeMap<String, String>,
    #[serde(default)]
    pub(super) partitioner: PublishPartitioner,
    #[serde(default)]
    pub(super) partition: Option<i32>,
    pub(super) payload: PayloadRef,
    pub(super) effect_key: String,
}

impl PublishBatchItem {
    #[cfg(any(feature = "messaging-amqp", feature = "messaging-kafka"))]
    pub(super) fn into_request(self, resource: &str) -> PublishRequest {
        PublishRequest {
            resource: resource.to_owned(),
            destination: self.destination,
            key: self.key,
            headers: self.headers,
            partitioner: self.partitioner,
            partition: self.partition,
            payload: self.payload,
            effect_key: self.effect_key,
        }
    }
}

#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
impl PublishRequest {
    /// Applies the neutral publish limits of the messaging contract.
    pub(super) fn validate_contract(&self) -> Result<(), OperatorError> {
        PublishConfig {
            resource: self.resource.clone(),
            destination: self.destination.clone(),
            key: self.key.clone(),
            headers: self.headers.clone(),
            partitioner: self.partitioner,
            partition: self.partition,
            payload: self.payload.clone(),
        }
        .validate()
    }
}

#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
impl PublishBatchRequest {
    /// Applies the neutral batch limits of the messaging contract.
    pub(super) fn validate_contract(&self) -> Result<(), OperatorError> {
        PublishBatchConfig {
            resource: self.resource.clone(),
            messages: self
                .messages
                .iter()
                .map(|message| PublishBatchMessage {
                    destination: message.destination.clone(),
                    key: message.key.clone(),
                    headers: message.headers.clone(),
                    partitioner: message.partitioner,
                    partition: message.partition,
                    payload: message.payload.clone(),
                })
                .collect(),
        }
        .validate()
    }
}

/// The four messaging operations of one broker.
///
/// The futures are statically dispatched: [`CapabilityInvoker`] and [`CapabilityProvider`] already
/// box the outer call.
///
/// [`CapabilityInvoker`]: flektor_plugin_sdk::CapabilityInvoker
/// [`CapabilityProvider`]: flektor_plugin_sdk::CapabilityProvider
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
pub(super) trait MessagingBroker: Sync {
    fn broker_catalog(&self) -> &CapabilityProviderCatalog;

    fn configuration_error() -> OperatorError;

    fn publish(&self, input: Value) -> impl Future<Output = Result<Value, OperatorError>> + Send;

    fn publish_batch(
        &self,
        input: Value,
    ) -> impl Future<Output = Result<Value, OperatorError>> + Send;

    fn consume(&self, input: Value) -> impl Future<Output = Result<Value, OperatorError>> + Send;

    fn acknowledge(
        &self,
        input: Value,
    ) -> impl Future<Output = Result<Value, OperatorError>> + Send;

    /// Runs the operation that `capability` names.
    fn dispatch(
        &self,
        capability: &str,
        input: Value,
    ) -> impl Future<Output = Result<Value, OperatorError>> + Send {
        async move {
            match capability {
                PUBLISH_CAPABILITY => self.publish(input).await,
                PUBLISH_BATCH_CAPABILITY => self.publish_batch(input).await,
                CONSUME_CAPABILITY => self.consume(input).await,
                ACK_CAPABILITY => self.acknowledge(input).await,
                _ => Err(OperatorError::capability_missing(capability)),
            }
        }
    }

    /// Checks that the request was built against this catalog, then runs its operation.
    fn dispatch_request(
        &self,
        request: CapabilityInvocationRequest,
    ) -> impl Future<Output = Result<Value, OperatorError>> + Send {
        async move {
            let expected = match request.capability.as_str() {
                PUBLISH_CAPABILITY => "publish",
                PUBLISH_BATCH_CAPABILITY => "publish_batch",
                CONSUME_CAPABILITY => "consume",
                ACK_CAPABILITY => "ack",
                _ => return Err(OperatorError::capability_missing(request.capability)),
            };
            let descriptor = self
                .broker_catalog()
                .capability(&request.capability)
                .ok_or_else(Self::configuration_error)?;
            if request.operation != expected
                || request.descriptor_digest != descriptor.digest
                || request.request_schema_digest != descriptor.request_schema_digest
                || request.response_schema_digest != descriptor.response_schema_digest
            {
                return Err(OperatorError::capability_schema_incompatible(
                    &request.capability,
                ));
            }
            self.dispatch(&request.capability, request.input).await
        }
    }
}

pub(super) fn is_messaging_capability(capability: &str) -> bool {
    matches!(
        capability,
        PUBLISH_CAPABILITY | PUBLISH_BATCH_CAPABILITY | CONSUME_CAPABILITY | ACK_CAPABILITY
    )
}

pub(super) fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
    #[derive(Deserialize)]
    struct DescriptorFile {
        capabilities: Vec<CapabilityDescriptor>,
    }
    let file: DescriptorFile = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
    Ok(CapabilityProviderCatalog {
        protocol: CAPABILITY_PROVIDER_PROTOCOL.into(),
        contract_version: CAPABILITY_PROVIDER_CONTRACT_VERSION.into(),
        provider: CapabilityProviderIdentity {
            id: PROVIDER_ID.into(),
            version: env!("CARGO_PKG_VERSION").into(),
        },
        capabilities: file
            .capabilities
            .into_iter()
            .filter(|descriptor| is_messaging_capability(&descriptor.name))
            .collect(),
    })
}

/// Accepts HTTP token characters and keeps the `flektor-` prefix for the runtime.
pub(super) fn valid_application_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_APPLICATION_HEADER_NAME_BYTES
        && !name.to_ascii_lowercase().starts_with("flektor-")
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte))
}

pub(super) fn batch_failure(index: usize, effect_key: &str, error: &OperatorError) -> Value {
    json!({
        "index": index,
        "effectKey": effect_key,
        "error": { "code": error.code, "message": error.message, "kind": error.kind }
    })
}
