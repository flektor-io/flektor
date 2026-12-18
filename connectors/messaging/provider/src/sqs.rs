use reqwest::redirect::Policy as RedirectPolicy;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::{BTreeMap, HashMap};
use std::mem::take as MemTake;
use std::net::{IpAddr, SocketAddr};
use std::str::from_utf8 as str_from_utf8;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::time::Instant as TimeInstant;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use chrono::Utc;
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_contracts::tls::initialize_tls_provider as FlektorInitializeTlsProvider;
use flektor_messaging::{
    ACK_CAPABILITY, AckConfig, AckMode, AckReport, AckStrength, CONSUME_CAPABILITY, ConsumeReceipt,
    ConsumeWindowConfig, ConsumedMessage, PUBLISH_BATCH_CAPABILITY, PUBLISH_CAPABILITY,
    PublishBatchConfig, PublishBatchMessage, PublishConfig, PublishPartitioner,
};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityInvokerProvider, CapabilityProvider,
    CapabilityProviderCatalog, CapabilityProviderIdentity, ConnectorError, ConnectorErrorKind,
    OperatorError, PayloadRef, SecretHandle, SecretHandleResolver, StreamingArtifactStore,
    sign_aws_sigv4,
};
use quick_xml::de::from_str;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use url::Url;
use zeroize::Zeroize;

use crate::claim_check::{
    AwsExtendedSizeAttribute, ClaimCheckConfig, ClaimCheckFormat, MAX_CLAIM_CHECK_BYTES,
    aws_extended_size_attribute, claim_check_publish_after_upload, claim_check_too_large_error,
    claim_check_unresolved_error, decode_aws_extended_client_pointer,
    decode_aws_extended_size_attribute, decode_flektor, encode_aws_extended_client_pointer,
    encode_flektor, has_flektor_envelope, resolve_aws_payload, resolve_flektor_payload,
    upload_payload,
};
use crate::payload::{PayloadError, payload_ref_from_bytes, read_payload};

const PROVIDER_ID: &str = "flektor-provider-messaging";
const MAX_BINDINGS: usize = 128;
const MAX_QUEUES: usize = 256;
const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_PAYLOAD_BYTES: usize = 740 * 1024;
const DEFAULT_MESSAGE_BYTES: usize = 700 * 1024;
const DEFAULT_IN_FLIGHT: usize = 32;
const MAX_IN_FLIGHT: usize = 256;
const MAX_SQS_BATCH: usize = 10;
const MAX_SQS_MESSAGE_ATTRIBUTES: usize = 10;
const MAX_SQS_ATTRIBUTE_VALUE_BYTES: usize = 256 * 1024;
const MAX_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SqsMessagingSettings {
    pub bindings: BTreeMap<String, SqsBinding>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SqsBinding {
    pub endpoint: String,
    pub region: String,
    pub access_key_id_handle: String,
    pub secret_access_key_handle: String,
    pub queues: BTreeMap<String, String>,
    pub subscriptions: BTreeMap<String, String>,
    #[serde(default)]
    pub(crate) claim_checks: BTreeMap<String, ClaimCheckConfig>,
    #[serde(default = "default_group_id")]
    pub fifo_group_id: String,
    #[serde(default = "default_message_bytes")]
    pub max_bytes: usize,
    #[serde(default = "default_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_group_id() -> String {
    "flektor".into()
}

fn default_message_bytes() -> usize {
    DEFAULT_MESSAGE_BYTES
}

fn default_in_flight() -> usize {
    DEFAULT_IN_FLIGHT
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

impl SqsMessagingSettings {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        let settings: Self =
            serde_json::from_value(value).map_err(|_| SqsError::configuration())?;
        settings.validate()?;
        Ok(settings)
    }

    fn validate(&self) -> Result<(), OperatorError> {
        if self.bindings.is_empty() || self.bindings.len() > MAX_BINDINGS {
            return Err(SqsError::configuration());
        }
        let mut subscriptions = CollectionsBTreeSet::new();
        let mut queue_count = 0_usize;
        for (name, binding) in &self.bindings {
            let endpoint = Url::parse(&binding.endpoint).map_err(|_| SqsError::configuration())?;
            let host = endpoint.host_str().ok_or_else(SqsError::configuration)?;
            let is_loopback = host == "localhost"
                || host
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback());
            if name.trim().is_empty()
                || name.len() > 256
                || name.contains(['\0', '/', '\\'])
                || endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && is_loopback)
                || !endpoint.username().is_empty()
                || endpoint.password().is_some()
                || endpoint.query().is_some()
                || endpoint.fragment().is_some()
                || !endpoint.path().trim_matches('/').is_empty()
                || binding.region.is_empty()
                || binding.region.len() > 64
                || !binding
                    .region
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
                || binding.max_bytes == 0
                || binding.max_bytes > MAX_PAYLOAD_BYTES
                || binding.max_in_flight == 0
                || binding.max_in_flight > MAX_IN_FLIGHT
                || binding.timeout_ms == 0
                || binding.timeout_ms > MAX_TIMEOUT_MS
                || binding.fifo_group_id.is_empty()
                || binding.fifo_group_id.len() > 128
            {
                return Err(SqsError::configuration());
            }
            SecretHandle::parse(&binding.access_key_id_handle)?;
            SecretHandle::parse(&binding.secret_access_key_handle)?;
            queue_count = queue_count.saturating_add(binding.queues.len());
            if binding.queues.is_empty() || queue_count > MAX_QUEUES {
                return Err(SqsError::configuration());
            }
            for (queue_name, queue_url) in &binding.queues {
                let queue_url = Url::parse(queue_url).map_err(|_| SqsError::configuration())?;
                if queue_name.trim().is_empty()
                    || queue_name.len() > 249
                    || queue_name.contains(['\0', '/', '\\'])
                    || queue_url.origin() != endpoint.origin()
                    || queue_url.path().trim_matches('/').is_empty()
                    || queue_url.query().is_some()
                    || queue_url.fragment().is_some()
                    || !queue_url.username().is_empty()
                    || queue_url.password().is_some()
                {
                    return Err(SqsError::configuration());
                }
            }
            for (destination, claim_check) in &binding.claim_checks {
                if !binding.queues.contains_key(destination)
                    || !claim_check.validate(binding.max_bytes, true)
                {
                    return Err(SqsError::configuration());
                }
            }
            for (subscription, queue) in &binding.subscriptions {
                if subscription.trim().is_empty()
                    || subscription.len() > 128
                    || !binding.queues.contains_key(queue)
                    || !subscriptions.insert(subscription)
                {
                    return Err(SqsError::configuration());
                }
            }
        }
        Ok(())
    }
}

pub struct SqsMessagingProvider {
    settings: SqsMessagingSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    leases: Mutex<HashMap<String, SqsLease>>,
    catalog: CapabilityProviderCatalog,
}

struct SqsLease {
    resource: String,
    queue: String,
    receipt_handle: String,
    expires_at: Instant,
    receipt: ConsumeReceipt,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct SqsPublishRequest {
    resource: String,
    destination: String,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    partitioner: PublishPartitioner,
    #[serde(default)]
    partition: Option<i32>,
    payload: PayloadRef,
    effect_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct SqsBatchRequest {
    resource: String,
    messages: Vec<SqsBatchMessage>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct SqsBatchMessage {
    destination: String,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default)]
    partitioner: PublishPartitioner,
    #[serde(default)]
    partition: Option<i32>,
    payload: PayloadRef,
    effect_key: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct MessageEnvelope {
    encoding: String,
    payload_base64: String,
    headers: BTreeMap<String, String>,
    effect_key: String,
    #[serde(default)]
    key: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ClaimCheckMetadata {
    headers: BTreeMap<String, String>,
    effect_key: String,
    #[serde(default)]
    key: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SendMessageResponse {
    send_message_result: SendMessageResult,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SendMessageResult {
    #[serde(rename = "MessageId")]
    _message_id: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct SendMessageBatchResponse {
    #[serde(default)]
    send_message_batch_result: SendMessageBatchResult,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct SendMessageBatchResult {
    #[serde(default)]
    successful: SqsBatchSuccesses,
    #[serde(default)]
    failed: SqsBatchFailures,
}

#[derive(Deserialize, Default)]
struct SqsBatchSuccesses {
    #[serde(default, rename = "member")]
    member: Vec<SqsBatchSuccess>,
}

#[derive(Deserialize, Default)]
struct SqsBatchFailures {
    #[serde(default, rename = "member")]
    member: Vec<SqsBatchFailure>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqsBatchSuccess {
    id: String,
    #[serde(rename = "MessageId")]
    _message_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqsBatchFailure {
    id: String,
    code: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct ReceiveMessageResponse {
    #[serde(default)]
    receive_message_result: ReceiveMessageResult,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "PascalCase")]
struct ReceiveMessageResult {
    #[serde(default)]
    message: Vec<ReceivedSqsMessage>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ReceivedSqsMessage {
    message_id: String,
    receipt_handle: String,
    body: String,
    #[serde(default, rename = "Attribute")]
    attributes: Vec<SqsSystemAttribute>,
    #[serde(default, rename = "MessageAttribute")]
    message_attributes: Vec<SqsMessageAttribute>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqsMessageAttribute {
    name: String,
    value: SqsMessageAttributeValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqsSystemAttribute {
    name: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct SqsMessageAttributeValue {
    #[serde(default)]
    data_type: String,
    #[serde(default)]
    string_value: String,
}

struct SqsOutgoingMessageAttribute {
    name: String,
    data_type: String,
    value: String,
}

impl SqsMessagingProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        let settings = SqsMessagingSettings::from_value(settings)?;
        let catalog = Self::capability_catalog().map_err(|_| SqsError::configuration())?;
        Ok(Self {
            settings,
            secrets,
            egress,
            artifacts,
            leases: Mutex::new(HashMap::new()),
            catalog,
        })
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(self.catalog.clone(), self)
    }

    async fn resolve_message_body(
        &self,
        message: &ReceivedSqsMessage,
        destination: &str,
        binding: &SqsBinding,
    ) -> Result<(Vec<u8>, BTreeMap<String, String>, bool), OperatorError> {
        let claim_marker = message
            .message_attributes
            .iter()
            .find(|attribute| attribute.name == "flektor-claim-check");
        if claim_marker.is_some_and(|attribute| {
            attribute.value.data_type != "String" || attribute.value.string_value != "v1"
        }) {
            return Err(claim_check_unresolved_error());
        }
        let flektor_shape = has_flektor_envelope(message.body.as_bytes());
        let flektor_reference = if flektor_shape {
            Some(
                decode_flektor(message.body.as_bytes())
                    .map_err(|_| claim_check_unresolved_error())?
                    .ok_or_else(claim_check_unresolved_error)?,
            )
        } else {
            None
        };
        let aws_pointer =
            decode_aws_extended_client_pointer(message.body.as_bytes()).unwrap_or_default();
        let aws_size_attribute = message.message_attributes.iter().find(|attribute| {
            attribute.name == "ExtendedPayloadSize" || attribute.name == "SQSLargePayloadSize"
        });
        let is_claim_check = claim_marker.is_some()
            || flektor_reference.is_some()
            || aws_pointer.is_some()
            || aws_size_attribute.is_some();
        if !is_claim_check {
            let (payload, headers) = decode_envelope(&message.body);
            return Ok((payload, headers, false));
        }
        let claim_config = binding
            .claim_checks
            .get(destination)
            .ok_or_else(claim_check_unresolved_error)?;
        let payload = if let Some(reference) = flektor_reference {
            resolve_flektor_payload(
                claim_config,
                destination,
                &reference,
                self.secrets.as_ref(),
                &self.egress,
            )
            .await?
        } else if let Some((bucket, key)) = aws_pointer {
            let attribute = aws_size_attribute.ok_or_else(claim_check_unresolved_error)?;
            let size = decode_aws_extended_size_attribute(
                &attribute.name,
                &attribute.value.data_type,
                &attribute.value.string_value,
            )
            .map_err(|_| claim_check_unresolved_error())?
            .ok_or_else(claim_check_unresolved_error)?;
            resolve_aws_payload(
                claim_config,
                destination,
                &bucket,
                &key,
                size,
                self.secrets.as_ref(),
                &self.egress,
            )
            .await?
        } else {
            return Err(claim_check_unresolved_error());
        };
        let metadata = message
            .message_attributes
            .iter()
            .find(|attribute| attribute.name == "FlektorMessageMetadata");
        let headers = match metadata {
            Some(attribute) if attribute.value.data_type == "String" => {
                let metadata: ClaimCheckMetadata =
                    serde_json::from_str(&attribute.value.string_value)
                        .map_err(|_| claim_check_unresolved_error())?;
                let ClaimCheckMetadata {
                    headers,
                    effect_key: _effect_key,
                    key: _key,
                } = metadata;
                sanitize_application_headers(headers)
            }
            Some(_) => return Err(claim_check_unresolved_error()),
            None => BTreeMap::new(),
        };
        Ok((payload, headers, true))
    }

    async fn publish(&self, value: Value) -> Result<Value, OperatorError> {
        let request: SqsPublishRequest =
            serde_json::from_value(value).map_err(|_| SqsError::invalid_request())?;
        validate_publish(
            &request.resource,
            &request.destination,
            request.partitioner,
            request.partition,
            &request.effect_key,
        )?;
        PublishConfig {
            resource: request.resource.clone(),
            destination: request.destination.clone(),
            key: request.key.clone(),
            headers: request.headers.clone(),
            partitioner: request.partitioner,
            partition: request.partition,
            payload: request.payload.clone(),
        }
        .validate()?;
        let binding = self
            .settings
            .bindings
            .get(&request.resource)
            .ok_or_else(SqsError::destination_not_found)?;
        let queue_url = binding
            .queues
            .get(&request.destination)
            .ok_or_else(SqsError::destination_not_found)?;
        validate_fifo_key(queue_url, request.key.as_deref())?;
        let claim_config = binding.claim_checks.get(&request.destination);
        let (body, message_attributes, claim_checked) = match claim_config {
            Some(config) => {
                self.claim_check_body(
                    config,
                    &request.destination,
                    &request.payload,
                    &request.headers,
                    request.key.as_deref(),
                    &request.effect_key,
                )
                .await?
            }
            None => (
                self.envelope_body(
                    &request.payload,
                    &request.headers,
                    request.key.as_deref(),
                    &request.effect_key,
                    binding.max_bytes,
                )
                .await?,
                Vec::new(),
                false,
            ),
        };
        let mut fields = vec![
            ("Action".to_owned(), "SendMessage".to_owned()),
            ("Version".to_owned(), "2012-11-05".to_owned()),
            ("MessageBody".to_owned(), body),
        ];
        append_message_attributes(&mut fields, "MessageAttribute", &message_attributes);
        if queue_url.ends_with(".fifo") {
            fields.push(("MessageDeduplicationId".into(), request.effect_key.clone()));
            fields.push((
                "MessageGroupId".into(),
                request
                    .key
                    .clone()
                    .unwrap_or_else(|| binding.fifo_group_id.clone()),
            ));
        }
        let response = match self.perform(queue_url, &fields, &request.resource).await {
            Err(error) if claim_checked => return Err(claim_check_publish_after_upload(error)),
            result => result?,
        };
        let response: SendMessageResponse = match from_str(&response) {
            Ok(response) => response,
            Err(_) if claim_checked => {
                return Err(claim_check_publish_after_upload(SqsError::response()));
            }
            Err(_) => return Err(SqsError::response()),
        };
        let _message_id = response.send_message_result._message_id;
        Ok(json!({
            "topic": request.destination,
            "partition": 0,
            "offset": 0,
            "timestampMs": now_ms(),
            "effectKey": request.effect_key,
        }))
    }

    async fn publish_batch(&self, value: Value) -> Result<Value, OperatorError> {
        let request: SqsBatchRequest =
            serde_json::from_value(value).map_err(|_| SqsError::invalid_request())?;
        let binding = self
            .settings
            .bindings
            .get(&request.resource)
            .ok_or_else(SqsError::destination_not_found)?;
        let validation = PublishBatchConfig {
            resource: request.resource.clone(),
            messages: request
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
        };
        validation.validate()?;
        let mut results = vec![Value::Null; request.messages.len()];
        let mut claim_checked_by_index = vec![false; request.messages.len()];
        let mut queued = BTreeMap::<
            String,
            Vec<(
                usize,
                String,
                String,
                bool,
                Vec<SqsOutgoingMessageAttribute>,
                bool,
            )>,
        >::new();
        for (index, message) in request.messages.iter().enumerate() {
            validate_publish(
                &request.resource,
                &message.destination,
                message.partitioner,
                message.partition,
                &message.effect_key,
            )?;
            let Some(queue_url) = binding.queues.get(&message.destination) else {
                results[index] = batch_failure(
                    index,
                    &message.effect_key,
                    &SqsError::destination_not_found(),
                );
                continue;
            };
            validate_fifo_key(queue_url, message.key.as_deref())?;
            let claim_config = binding.claim_checks.get(&message.destination);
            let (body, attributes, claim_checked) = match claim_config {
                Some(claim_config) => {
                    self.claim_check_body(
                        claim_config,
                        &message.destination,
                        &message.payload,
                        &message.headers,
                        message.key.as_deref(),
                        &message.effect_key,
                    )
                    .await?
                }
                None => (
                    self.envelope_body(
                        &message.payload,
                        &message.headers,
                        message.key.as_deref(),
                        &message.effect_key,
                        binding.max_bytes,
                    )
                    .await?,
                    Vec::new(),
                    false,
                ),
            };
            claim_checked_by_index[index] = claim_checked;
            let fifo = queue_url.ends_with(".fifo");
            let mut entry = format!("m{index}");
            if entry.len() > 80 {
                entry.truncate(80);
            }
            queued.entry(queue_url.clone()).or_default().push((
                index,
                entry,
                body,
                fifo,
                attributes,
                claim_checked,
            ));
        }
        for (queue_url, messages) in queued {
            let mut chunks = Vec::new();
            let mut current = Vec::new();
            let mut current_bytes = 0_usize;
            for message in messages {
                let message_size = message.2.len().saturating_add(
                    message
                        .4
                        .iter()
                        .map(|attribute| {
                            attribute.name.len() + attribute.data_type.len() + attribute.value.len()
                        })
                        .sum::<usize>(),
                );
                if !current.is_empty()
                    && (current.len() == MAX_SQS_BATCH
                        || current_bytes.saturating_add(message_size) > MAX_MESSAGE_BYTES)
                {
                    chunks.push(MemTake(&mut current));
                    current_bytes = 0;
                }
                current_bytes = current_bytes.saturating_add(message_size);
                current.push(message);
            }
            if !current.is_empty() {
                chunks.push(current);
            }
            for chunk in chunks {
                let mut fields = vec![
                    ("Action".to_owned(), "SendMessageBatch".to_owned()),
                    ("Version".to_owned(), "2012-11-05".to_owned()),
                ];
                for (slot, (index, id, encoded, fifo, attributes, _)) in chunk.iter().enumerate() {
                    let message = &request.messages[*index];
                    let prefix = format!("SendMessageBatchRequestEntry.{}.", slot + 1);
                    fields.push((format!("{prefix}Id"), id.clone()));
                    fields.push((format!("{prefix}MessageBody"), encoded.clone()));
                    append_message_attributes(
                        &mut fields,
                        &format!("{prefix}MessageAttribute"),
                        attributes,
                    );
                    if *fifo {
                        fields.push((
                            format!("{prefix}MessageDeduplicationId"),
                            message.effect_key.clone(),
                        ));
                        fields.push((
                            format!("{prefix}MessageGroupId"),
                            message
                                .key
                                .clone()
                                .unwrap_or_else(|| binding.fifo_group_id.clone()),
                        ));
                    }
                }
                let response = self.perform(&queue_url, &fields, &request.resource).await;
                let parsed = match response {
                    Ok(response) => from_str::<SendMessageBatchResponse>(&response)
                        .map_err(|_| SqsError::response()),
                    Err(error) => {
                        for (index, _, _, _, _, uploaded) in chunk {
                            let effect_key = &request.messages[index].effect_key;
                            let error = if uploaded {
                                claim_check_publish_after_upload(error.clone())
                            } else {
                                error.clone()
                            };
                            results[index] = batch_failure(index, effect_key, &error);
                        }
                        continue;
                    }
                };
                let parsed = match parsed {
                    Ok(parsed) => parsed.send_message_batch_result,
                    Err(error) => {
                        for (index, _, _, _, _, uploaded) in chunk {
                            let error = if uploaded {
                                claim_check_publish_after_upload(error.clone())
                            } else {
                                error.clone()
                            };
                            results[index] =
                                batch_failure(index, &request.messages[index].effect_key, &error);
                        }
                        continue;
                    }
                };
                for success in parsed.successful.member {
                    if let Some((index, _, _, _, _, _)) =
                        chunk.iter().find(|(_, id, _, _, _, _)| *id == success.id)
                    {
                        let message = &request.messages[*index];
                        results[*index] = json!({
                            "index": index,
                            "effectKey": message.effect_key,
                            "receipt": {
                                "topic": message.destination,
                                "partition": 0,
                                "offset": 0,
                                "timestampMs": now_ms(),
                                "effectKey": message.effect_key,
                            }
                        });
                    }
                }
                for failure in parsed.failed.member {
                    if let Some((index, _, _, _, _, uploaded)) =
                        chunk.iter().find(|(_, id, _, _, _, _)| *id == failure.id)
                    {
                        let error = SqsError::batch_failure(&failure.code);
                        let error = if *uploaded {
                            claim_check_publish_after_upload(error)
                        } else {
                            error
                        };
                        results[*index] =
                            batch_failure(*index, &request.messages[*index].effect_key, &error);
                    }
                }
            }
        }
        for (index, result) in results.iter_mut().enumerate() {
            if result.is_null() {
                let error = SqsError::response();
                let error = if claim_checked_by_index[index] {
                    claim_check_publish_after_upload(error)
                } else {
                    error
                };
                *result = batch_failure(index, &request.messages[index].effect_key, &error);
            }
        }
        Ok(json!({"results": results}))
    }

    async fn consume(&self, value: Value) -> Result<Value, OperatorError> {
        let config: ConsumeWindowConfig =
            serde_json::from_value(value).map_err(|_| SqsError::invalid_request())?;
        config.validate()?;
        let (resource, queue_name) = self
            .settings
            .bindings
            .iter()
            .find_map(|(resource, binding)| {
                binding
                    .subscriptions
                    .get(&config.subscription)
                    .map(|queue| (resource.clone(), queue.clone()))
            })
            .ok_or_else(SqsError::destination_not_found)?;
        let binding = self
            .settings
            .bindings
            .get(&resource)
            .ok_or_else(SqsError::configuration)?;
        let active = {
            let now = Instant::now();
            let mut leases = self.leases.lock().await;
            leases.retain(|_, lease| lease.expires_at > now);
            leases
                .values()
                .filter(|lease| lease.resource == resource)
                .count()
        };
        if active >= binding.max_in_flight {
            return Err(SqsError::backpressure());
        }
        let max_messages = config
            .max_messages
            .min(binding.max_in_flight - active)
            .min(MAX_SQS_BATCH);
        let queue_url = binding
            .queues
            .get(&queue_name)
            .ok_or_else(SqsError::destination_not_found)?;
        let deadline = TimeInstant::now() + Duration::from_millis(config.max_wait_ms);
        let mut consumed = Vec::with_capacity(max_messages);
        let mut consumed_bytes = 0_usize;
        while consumed.len() < max_messages {
            let remaining = deadline.saturating_duration_since(TimeInstant::now());
            if remaining.is_zero() {
                break;
            }
            let wait_seconds = (remaining.as_secs().min(20)) as u8;
            let visibility_seconds = config.lease_ms.div_ceil(1000).clamp(1, 120);
            let fields = vec![
                ("Action".into(), "ReceiveMessage".into()),
                ("Version".into(), "2012-11-05".into()),
                ("MaxNumberOfMessages".into(), "1".into()),
                ("WaitTimeSeconds".into(), wait_seconds.to_string()),
                ("VisibilityTimeout".into(), visibility_seconds.to_string()),
                ("AttributeName.1".into(), "ApproximateReceiveCount".into()),
                ("MessageAttributeName.1".into(), "All".into()),
            ];
            let response = self.perform(queue_url, &fields, &resource).await?;
            let response: ReceiveMessageResponse =
                from_str(&response).map_err(|_| SqsError::response())?;
            let Some(message) = response.receive_message_result.message.into_iter().next() else {
                if remaining < Duration::from_secs(1) {
                    break;
                }
                continue;
            };
            let (payload_bytes, headers, claim_checked) = self
                .resolve_message_body(&message, &queue_name, binding)
                .await?;
            let resolved_limit = binding
                .claim_checks
                .get(&queue_name)
                .map(|claim_check| claim_check.max_resolved_bytes)
                .unwrap_or(binding.max_bytes);
            if payload_bytes.len() > resolved_limit {
                let change_visibility = vec![
                    ("Action".into(), "ChangeMessageVisibility".into()),
                    ("Version".into(), "2012-11-05".into()),
                    ("ReceiptHandle".into(), message.receipt_handle),
                    ("VisibilityTimeout".into(), "0".into()),
                ];
                self.perform(queue_url, &change_visibility, &resource)
                    .await?;
                if consumed.is_empty() {
                    return Err(if claim_checked {
                        claim_check_too_large_error()
                    } else {
                        SqsError::payload_too_large()
                    });
                }
                break;
            }
            let next = consumed_bytes.saturating_add(payload_bytes.len());
            if next > config.max_bytes {
                let change_visibility = vec![
                    ("Action".into(), "ChangeMessageVisibility".into()),
                    ("Version".into(), "2012-11-05".into()),
                    ("ReceiptHandle".into(), message.receipt_handle),
                    ("VisibilityTimeout".into(), "0".into()),
                ];
                self.perform(queue_url, &change_visibility, &resource)
                    .await?;
                if consumed.is_empty() {
                    return Err(SqsError::payload_too_large());
                }
                break;
            }
            consumed_bytes = next;
            let payload = payload_ref_from_bytes(
                &payload_bytes,
                Some("application/octet-stream"),
                resolved_limit,
                self.artifacts.as_ref(),
            )
            .await
            .map_err(SqsError::payload)?;
            let receipt_id = uuid::Uuid::new_v4().simple().to_string();
            let lease_expires_at = now_ms().saturating_add(config.lease_ms);
            let attempt = message
                .attributes
                .iter()
                .find(|attribute| attribute.name == "ApproximateReceiveCount")
                .and_then(|attribute| attribute.value.parse::<u32>().ok())
                .filter(|attempt| *attempt > 0)
                .unwrap_or(1);
            let receipt = ConsumeReceipt {
                receipt_id: receipt_id.clone(),
                topic: queue_name.clone(),
                partition: 0,
                offset: 0,
                lease_expires_at,
                delivery_id: message.message_id.clone(),
                attempt,
                ack: if config.ack_mode == AckMode::OnSuccess {
                    AckStrength::Weak
                } else {
                    AckStrength::Strong
                },
            };
            if config.ack_mode == AckMode::OnSuccess {
                let delete_fields = vec![
                    ("Action".into(), "DeleteMessage".into()),
                    ("Version".into(), "2012-11-05".into()),
                    ("ReceiptHandle".into(), message.receipt_handle),
                ];
                self.perform(queue_url, &delete_fields, &resource).await?;
            } else {
                self.leases.lock().await.insert(
                    receipt_id,
                    SqsLease {
                        resource: resource.clone(),
                        queue: queue_name.clone(),
                        receipt_handle: message.receipt_handle,
                        expires_at: Instant::now() + Duration::from_millis(config.lease_ms),
                        receipt: receipt.clone(),
                    },
                );
            }
            consumed.push(ConsumedMessage {
                receipt,
                payload,
                headers,
            });
            if wait_seconds == 0 {
                break;
            }
        }
        serde_json::to_value(consumed).map_err(|_| SqsError::response())
    }

    async fn acknowledge(&self, value: Value) -> Result<Value, OperatorError> {
        let config: AckConfig =
            serde_json::from_value(value).map_err(|_| SqsError::invalid_request())?;
        config.validate()?;
        let mut acknowledged = 0_usize;
        for receipt in config.receipts {
            let lease = {
                let leases = self.leases.lock().await;
                let lease = leases
                    .get(&receipt.receipt_id)
                    .ok_or_else(SqsError::lease_unknown)?;
                if lease.expires_at <= Instant::now() {
                    drop(leases);
                    self.leases.lock().await.remove(&receipt.receipt_id);
                    return Err(SqsError::lease_expired());
                }
                if lease.receipt != receipt {
                    return Err(SqsError::lease_unknown());
                }
                (
                    lease.resource.clone(),
                    lease.queue.clone(),
                    lease.receipt_handle.clone(),
                )
            };
            let binding = self
                .settings
                .bindings
                .get(&lease.0)
                .ok_or_else(SqsError::configuration)?;
            let queue_url = binding
                .queues
                .get(&lease.1)
                .ok_or_else(SqsError::destination_not_found)?;
            let fields = vec![
                ("Action".into(), "DeleteMessage".into()),
                ("Version".into(), "2012-11-05".into()),
                ("ReceiptHandle".into(), lease.2),
            ];
            self.perform(queue_url, &fields, &lease.0)
                .await
                .map_err(|_| SqsError::uncertain_ack())?;
            self.leases.lock().await.remove(&receipt.receipt_id);
            acknowledged += 1;
        }
        serde_json::to_value(AckReport {
            acknowledged,
            committed_offsets: Vec::new(),
        })
        .map_err(|_| SqsError::response())
    }

    async fn envelope_body(
        &self,
        payload: &PayloadRef,
        headers: &BTreeMap<String, String>,
        key: Option<&str>,
        effect_key: &str,
        max_bytes: usize,
    ) -> Result<String, OperatorError> {
        let payload = read_payload(payload, max_bytes, self.artifacts.as_ref())
            .await
            .map_err(SqsError::payload)?;
        self.encode_message_envelope(payload, headers, key, effect_key)
    }

    fn encode_message_envelope(
        &self,
        payload: Vec<u8>,
        headers: &BTreeMap<String, String>,
        key: Option<&str>,
        effect_key: &str,
    ) -> Result<String, OperatorError> {
        let envelope = MessageEnvelope {
            encoding: "base64".into(),
            payload_base64: BASE64.encode(payload),
            headers: headers.clone(),
            effect_key: effect_key.to_owned(),
            key: key.map(str::to_owned),
        };
        let body = serde_json::to_string(&envelope).map_err(|_| SqsError::invalid_request())?;
        if body.len() > MAX_MESSAGE_BYTES {
            return Err(SqsError::payload_too_large());
        }
        Ok(body)
    }

    async fn claim_check_body(
        &self,
        config: &ClaimCheckConfig,
        destination: &str,
        payload: &PayloadRef,
        headers: &BTreeMap<String, String>,
        key: Option<&str>,
        effect_key: &str,
    ) -> Result<(String, Vec<SqsOutgoingMessageAttribute>, bool), OperatorError> {
        let payload = read_payload(payload, MAX_CLAIM_CHECK_BYTES, self.artifacts.as_ref())
            .await
            .map_err(SqsError::payload)?;
        if payload.len() <= config.threshold_bytes {
            return Ok((
                self.encode_message_envelope(payload, headers, key, effect_key)?,
                Vec::new(),
                false,
            ));
        }
        if config.format == ClaimCheckFormat::AwsExtendedClient && str_from_utf8(&payload).is_err()
        {
            return Err(SqsError::invalid_request());
        }
        let metadata = serde_json::to_string(&ClaimCheckMetadata {
            headers: headers.clone(),
            effect_key: effect_key.to_owned(),
            key: key.map(str::to_owned),
        })
        .map_err(|_| SqsError::invalid_request())?;
        if metadata.len() > MAX_SQS_ATTRIBUTE_VALUE_BYTES {
            return Err(SqsError::invalid_request());
        }
        let reference = upload_payload(
            config,
            destination,
            payload,
            self.secrets.as_ref(),
            &self.egress,
        )
        .await?;
        let mut attributes = vec![SqsOutgoingMessageAttribute {
            name: "FlektorMessageMetadata".into(),
            data_type: "String".into(),
            value: metadata,
        }];
        let body = match config.format {
            ClaimCheckFormat::Flektor => {
                attributes.push(SqsOutgoingMessageAttribute {
                    name: "flektor-claim-check".into(),
                    data_type: "String".into(),
                    value: "v1".into(),
                });
                encode_flektor(&reference).map_err(|_| SqsError::invalid_request())?
            }
            ClaimCheckFormat::AwsExtendedClient => {
                let AwsExtendedSizeAttribute {
                    name,
                    data_type,
                    value,
                } = aws_extended_size_attribute(reference.size_bytes);
                attributes.push(SqsOutgoingMessageAttribute {
                    name: name.into(),
                    data_type: data_type.into(),
                    value,
                });
                encode_aws_extended_client_pointer(&reference.bucket, &reference.key)
                    .map_err(|_| SqsError::invalid_request())?
            }
        };
        let body = String::from_utf8(body).map_err(|_| SqsError::invalid_request())?;
        if attributes.len() > MAX_SQS_MESSAGE_ATTRIBUTES || body.len() > MAX_MESSAGE_BYTES {
            return Err(SqsError::payload_too_large());
        }
        Ok((body, attributes, true))
    }

    async fn perform(
        &self,
        queue_url: &str,
        fields: &[(String, String)],
        resource: &str,
    ) -> Result<String, OperatorError> {
        let url = Url::parse(queue_url).map_err(|_| SqsError::configuration())?;
        let egress = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        let authorized = egress
            .authorize(EgressRequest::new(url.clone(), "POST"))
            .await
            .map_err(|_| SqsError::egress())?;
        let host = url.host_str().ok_or_else(SqsError::configuration)?;
        let port = url
            .port_or_known_default()
            .ok_or_else(SqsError::configuration)?;
        let addresses = authorized
            .addresses()
            .iter()
            .map(|address| SocketAddr::new(*address, port))
            .collect::<Vec<_>>();
        if addresses.is_empty() {
            return Err(SqsError::egress());
        }
        let body = form_body(fields);
        let binding = self
            .settings
            .bindings
            .get(resource)
            .ok_or_else(SqsError::configuration)?;
        let mut access_key =
            resolve_secret_string(&binding.access_key_id_handle, self.secrets.as_ref())?;
        let mut secret_key =
            resolve_secret_string(&binding.secret_access_key_handle, self.secrets.as_ref())?;
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded; charset=utf-8"),
        );
        let host_header = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        };
        let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let signature = sign_aws_sigv4(
            "POST",
            &host_header,
            url.path(),
            "",
            &binding.region,
            "sqs",
            &access_key,
            &secret_key,
            body.as_bytes(),
            &date,
        );
        access_key.zeroize();
        secret_key.zeroize();
        let signature = signature.map_err(|_| SqsError::auth())?;
        headers.insert(
            "host",
            HeaderValue::from_str(&host_header).map_err(|_| SqsError::auth())?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&signature.amz_date).map_err(|_| SqsError::auth())?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(&signature.payload_hash).map_err(|_| SqsError::auth())?,
        );
        headers.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&signature.authorization).map_err(|_| SqsError::auth())?,
        );
        FlektorInitializeTlsProvider().map_err(|_| SqsError::connect())?;
        let client = reqwest::Client::builder()
            .resolve_to_addrs(host, &addresses)
            .redirect(RedirectPolicy::none())
            .timeout(Duration::from_millis(binding.timeout_ms))
            .build()
            .map_err(|_| SqsError::connect())?;
        let mut response = client
            .post(url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| SqsError::connect())?;
        let status = response.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| SqsError::connect())? {
            if bytes.len().saturating_add(chunk.len()) > MAX_MESSAGE_BYTES {
                return Err(SqsError::response());
            }
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            return Err(match status.as_u16() {
                401 | 403 => SqsError::auth(),
                404 => SqsError::destination_not_found(),
                429 => SqsError::backpressure(),
                _ => SqsError::connect(),
            });
        }
        String::from_utf8(bytes).map_err(|_| SqsError::response())
    }

    fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
        #[derive(Deserialize)]
        struct DescriptorFile {
            capabilities: Vec<CapabilityDescriptor>,
        }
        let file: DescriptorFile = serde_json::from_str(include_str!(
            "../../../../contracts/1.0.0/capability-descriptors.json"
        ))
        .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        let capabilities = file
            .capabilities
            .into_iter()
            .filter(|descriptor| {
                matches!(
                    descriptor.name.as_str(),
                    PUBLISH_CAPABILITY
                        | PUBLISH_BATCH_CAPABILITY
                        | CONSUME_CAPABILITY
                        | ACK_CAPABILITY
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
}

#[async_trait]
impl CapabilityProvider for SqsMessagingProvider {
    fn catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    async fn invoke(&self, request: CapabilityInvocationRequest) -> Result<Value, OperatorError> {
        let expected = match request.capability.as_str() {
            PUBLISH_CAPABILITY => "publish",
            PUBLISH_BATCH_CAPABILITY => "publish_batch",
            CONSUME_CAPABILITY => "consume",
            ACK_CAPABILITY => "ack",
            _ => return Err(OperatorError::capability_missing(request.capability)),
        };
        let descriptor = self
            .catalog
            .capability(&request.capability)
            .ok_or_else(SqsError::configuration)?;
        if request.operation != expected
            || request.descriptor_digest != descriptor.digest
            || request.request_schema_digest != descriptor.request_schema_digest
            || request.response_schema_digest != descriptor.response_schema_digest
        {
            return Err(OperatorError::capability_schema_incompatible(
                &request.capability,
            ));
        }
        match request.capability.as_str() {
            PUBLISH_CAPABILITY => self.publish(request.input).await,
            PUBLISH_BATCH_CAPABILITY => self.publish_batch(request.input).await,
            CONSUME_CAPABILITY => self.consume(request.input).await,
            ACK_CAPABILITY => self.acknowledge(request.input).await,
            _ => Err(OperatorError::capability_missing(request.capability)),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for SqsMessagingProvider {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        match capability {
            PUBLISH_CAPABILITY => self.publish(input).await,
            PUBLISH_BATCH_CAPABILITY => self.publish_batch(input).await,
            CONSUME_CAPABILITY => self.consume(input).await,
            ACK_CAPABILITY => self.acknowledge(input).await,
            _ => Err(OperatorError::capability_missing(capability)),
        }
    }

    fn has_capability(&self, capability: &str) -> bool {
        matches!(
            capability,
            PUBLISH_CAPABILITY | PUBLISH_BATCH_CAPABILITY | CONSUME_CAPABILITY | ACK_CAPABILITY
        )
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.catalog.capability(capability)
    }
}

fn validate_publish(
    resource: &str,
    destination: &str,
    partitioner: PublishPartitioner,
    partition: Option<i32>,
    effect_key: &str,
) -> Result<(), OperatorError> {
    if resource.trim().is_empty()
        || destination.trim().is_empty()
        || effect_key.is_empty()
        || partitioner != PublishPartitioner::KeyHash
        || partition.is_some()
    {
        return Err(SqsError::invalid_request());
    }
    Ok(())
}

fn validate_fifo_key(queue_url: &str, key: Option<&str>) -> Result<(), OperatorError> {
    if queue_url.ends_with(".fifo") && key.is_some_and(|key| key.len() > 128) {
        return Err(SqsError::invalid_request());
    }
    Ok(())
}

fn form_body(fields: &[(String, String)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in fields {
        serializer.append_pair(key, value);
    }
    serializer.finish()
}

fn append_message_attributes(
    fields: &mut Vec<(String, String)>,
    prefix: &str,
    attributes: &[SqsOutgoingMessageAttribute],
) {
    for (index, attribute) in attributes.iter().enumerate() {
        let prefix = format!("{prefix}.{}", index + 1);
        fields.push((format!("{prefix}.Name"), attribute.name.clone()));
        fields.push((
            format!("{prefix}.Value.DataType"),
            attribute.data_type.clone(),
        ));
        fields.push((
            format!("{prefix}.Value.StringValue"),
            attribute.value.clone(),
        ));
    }
}

fn decode_envelope(body: &str) -> (Vec<u8>, BTreeMap<String, String>) {
    if let Ok(envelope) = serde_json::from_str::<MessageEnvelope>(body)
        && envelope.encoding == "base64"
        && let Ok(payload) = BASE64.decode(envelope.payload_base64)
    {
        return (payload, sanitize_application_headers(envelope.headers));
    }
    (body.as_bytes().to_vec(), BTreeMap::new())
}

fn sanitize_application_headers(headers: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut output = BTreeMap::new();
    let mut names = CollectionsBTreeSet::new();
    let mut total_bytes = 0_usize;
    for (name, value) in headers {
        let folded = name.to_ascii_lowercase();
        if !valid_application_header_name(&name)
            || value.len() > 1024
            || !names.insert(folded)
            || names.len() > 16
        {
            continue;
        }
        let Some(next_bytes) = total_bytes
            .checked_add(name.len())
            .and_then(|bytes| bytes.checked_add(value.len()))
            .filter(|bytes| *bytes <= 16 * 1024)
        else {
            continue;
        };
        total_bytes = next_bytes;
        output.insert(name, value);
    }
    output
}

fn valid_application_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.to_ascii_lowercase().starts_with("flektor-")
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn batch_failure(index: usize, effect_key: &str, error: &OperatorError) -> Value {
    json!({"index": index, "effectKey": effect_key, "error": {"code": error.code, "message": error.message, "kind": error.kind}})
}

fn resolve_secret(
    handle: &str,
    secrets: &dyn SecretHandleResolver,
) -> Result<Vec<u8>, OperatorError> {
    SecretHandle::parse(handle)?.resolve(secrets)
}

fn resolve_secret_string(
    handle: &str,
    secrets: &dyn SecretHandleResolver,
) -> Result<String, OperatorError> {
    let mut bytes = resolve_secret(handle, secrets)?;
    match String::from_utf8(bytes.clone()) {
        Ok(value) => {
            bytes.zeroize();
            Ok(value)
        }
        Err(_) => {
            bytes.zeroize();
            Err(SqsError::auth())
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

struct SqsError;

impl SqsError {
    fn make(code: &'static str, message: &'static str, kind: ConnectorErrorKind) -> OperatorError {
        OperatorError::new(code, message).with_kind(kind)
    }
    fn configuration() -> OperatorError {
        Self::make(
            "MESSAGING_CONFIG_INVALID",
            "SQS binding is invalid",
            ConnectorErrorKind::Configuration,
        )
    }
    fn invalid_request() -> OperatorError {
        Self::make(
            "MESSAGING_INVALID_REQUEST",
            "SQS messaging request is invalid",
            ConnectorErrorKind::Validation,
        )
    }
    fn auth() -> OperatorError {
        Self::make(
            "MESSAGING_AUTH_FAILED",
            "SQS authentication failed",
            ConnectorErrorKind::Authentication,
        )
    }
    fn connect() -> OperatorError {
        Self::make(
            "MESSAGING_CONNECT_FAILED",
            "SQS request failed",
            ConnectorErrorKind::Transient,
        )
    }
    fn response() -> OperatorError {
        Self::make(
            "MESSAGING_RESPONSE_INVALID",
            "SQS response is invalid",
            ConnectorErrorKind::Transient,
        )
    }
    fn destination_not_found() -> OperatorError {
        Self::make(
            "MESSAGING_DESTINATION_NOT_FOUND",
            "SQS destination is not configured",
            ConnectorErrorKind::NotFound,
        )
    }
    fn egress() -> OperatorError {
        Self::make(
            "FLEKTOR.EGRESS.DENIED",
            "SQS endpoint is denied by Host egress policy",
            ConnectorErrorKind::Policy,
        )
    }
    fn backpressure() -> OperatorError {
        Self::make(
            "MESSAGING_BACKPRESSURE",
            "SQS in-flight capacity is exhausted",
            ConnectorErrorKind::RateLimited,
        )
    }
    fn payload_too_large() -> OperatorError {
        Self::make(
            "MESSAGING_PAYLOAD_TOO_LARGE",
            "SQS payload exceeds the binding limit",
            ConnectorErrorKind::Validation,
        )
    }
    fn lease_unknown() -> OperatorError {
        Self::make(
            "MESSAGING_LEASE_UNKNOWN",
            "SQS receipt is unknown to this Host process",
            ConnectorErrorKind::NotFound,
        )
    }
    fn lease_expired() -> OperatorError {
        Self::make(
            "MESSAGING_LEASE_EXPIRED",
            "SQS receipt lease expired",
            ConnectorErrorKind::Conflict,
        )
    }
    fn uncertain_ack() -> OperatorError {
        Self::make(
            "MESSAGING_OUTCOME_UNCERTAIN",
            "SQS delete outcome is uncertain; retry the receipt",
            ConnectorErrorKind::Conflict,
        )
    }
    fn batch_failure(code: &str) -> OperatorError {
        match code {
            "InvalidAddress" | "AWS.SimpleQueueService.NonExistentQueue" => {
                Self::destination_not_found()
            }
            "InvalidSecurity" | "AccessDenied" => Self::auth(),
            "RequestThrottled" => Self::backpressure(),
            _ => Self::connect(),
        }
    }
    fn payload(error: PayloadError) -> OperatorError {
        match error {
            PayloadError::TooLarge => Self::payload_too_large(),
            PayloadError::Integrity => Self::make(
                "MESSAGING_PAYLOAD_INTEGRITY",
                "SQS artifact payload failed integrity validation",
                ConnectorErrorKind::Integrity,
            ),
            PayloadError::Unavailable => Self::make(
                "MESSAGING_ARTIFACT_UNAVAILABLE",
                "SQS payload artifact storage is unavailable",
                ConnectorErrorKind::Transient,
            ),
            PayloadError::Invalid => Self::invalid_request(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_message_batch_response_parses_success_and_failure_members() {
        let response = r#"<SendMessageBatchResponse>
            <SendMessageBatchResult>
                <Successful><member><Id>m0</Id><MessageId>message-0</MessageId><MD5OfMessageBody>abc</MD5OfMessageBody></member></Successful>
                <Failed><member><Id>m1</Id><Code>AccessDenied</Code><Message>Denied</Message><SenderFault>true</SenderFault></member></Failed>
            </SendMessageBatchResult>
        </SendMessageBatchResponse>"#;

        let parsed: SendMessageBatchResponse = from_str(response).expect("valid SQS batch XML");

        assert_eq!(parsed.send_message_batch_result.successful.member.len(), 1);
        assert_eq!(
            parsed.send_message_batch_result.successful.member[0].id,
            "m0"
        );
        assert_eq!(parsed.send_message_batch_result.failed.member.len(), 1);
        assert_eq!(
            parsed.send_message_batch_result.failed.member[0].code,
            "AccessDenied"
        );
    }

    #[test]
    fn receive_message_response_parses_repeated_attributes() {
        let response = r#"<ReceiveMessageResponse>
            <ReceiveMessageResult>
                <Message>
                    <MessageId>message-0</MessageId>
                    <ReceiptHandle>receipt-0</ReceiptHandle>
                    <Body>payload</Body>
                    <Attribute><Name>ApproximateReceiveCount</Name><Value>3</Value></Attribute>
                    <MessageAttribute>
                        <Name>ExtendedPayloadSize</Name>
                        <Value><DataType>Number</DataType><StringValue>128</StringValue></Value>
                    </MessageAttribute>
                </Message>
            </ReceiveMessageResult>
        </ReceiveMessageResponse>"#;

        let parsed: ReceiveMessageResponse = from_str(response).expect("valid SQS receive XML");

        assert_eq!(parsed.receive_message_result.message.len(), 1);
        assert_eq!(
            parsed.receive_message_result.message[0].attributes[0].value,
            "3"
        );
        let message_attribute = &parsed.receive_message_result.message[0].message_attributes[0];
        assert_eq!(message_attribute.name, "ExtendedPayloadSize");
        assert_eq!(message_attribute.value.data_type, "Number");
        assert_eq!(message_attribute.value.string_value, "128");
    }

    #[test]
    fn sqs_claim_check_settings_accept_aws_extended_client_per_queue() {
        let settings = SqsMessagingSettings::from_value(json!({
            "bindings": {
                "orders": {
                    "endpoint": "http://localhost:4566",
                    "region": "us-east-1",
                    "accessKeyIdHandle": "@secret.SQS_ACCESS",
                    "secretAccessKeyHandle": "@secret.SQS_SECRET",
                    "queues": {"orders.created": "http://localhost:4566/123/orders"},
                    "subscriptions": {"orders-worker": "orders.created"},
                    "maxBytes": 65536,
                    "claimChecks": {
                        "orders.created": {
                            "thresholdBytes": 32768,
                            "format": "awsExtendedClient",
                            "store": {
                                "bucket": "message-objects",
                                "keyPrefix": "claims",
                                "endpoint": "http://localhost:9000",
                                "region": "us-east-1",
                                "awsCredentials": {
                                    "accessKeyIdHandle": "@secret.S3_ACCESS",
                                    "secretAccessKeyHandle": "@secret.S3_SECRET"
                                }
                            }
                        }
                    }
                }
            }
        }))
        .expect("SQS claim-check binding");

        assert_eq!(
            settings.bindings["orders"].claim_checks["orders.created"].format,
            ClaimCheckFormat::AwsExtendedClient
        );
    }

    #[test]
    fn outgoing_sqs_claim_check_attributes_use_the_query_api_field_shape() {
        let mut fields = Vec::new();
        let attributes = [
            SqsOutgoingMessageAttribute {
                name: "ExtendedPayloadSize".into(),
                data_type: "Number".into(),
                value: "42".into(),
            },
            SqsOutgoingMessageAttribute {
                name: "FlektorMessageMetadata".into(),
                data_type: "String".into(),
                value: "{}".into(),
            },
        ];

        append_message_attributes(
            &mut fields,
            "SendMessageBatchRequestEntry.1.MessageAttribute",
            &attributes,
        );

        assert_eq!(
            fields,
            vec![
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Name".into(),
                    "ExtendedPayloadSize".into()
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.DataType".into(),
                    "Number".into()
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.StringValue".into(),
                    "42".into()
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.2.Name".into(),
                    "FlektorMessageMetadata".into()
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.2.Value.DataType".into(),
                    "String".into()
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.2.Value.StringValue".into(),
                    "{}".into()
                ),
            ]
        );
    }

    #[test]
    fn decoded_headers_reject_reserved_and_case_insensitive_duplicates() {
        let headers = [
            ("X-Trace".to_owned(), "trace".to_owned()),
            ("x-trace".to_owned(), "duplicate".to_owned()),
            ("flektor-secret".to_owned(), "reserved".to_owned()),
            ("bad name".to_owned(), "invalid".to_owned()),
        ]
        .into();

        let sanitized = sanitize_application_headers(headers);

        assert_eq!(
            sanitized,
            BTreeMap::from([("X-Trace".into(), "trace".into())])
        );
    }
}
