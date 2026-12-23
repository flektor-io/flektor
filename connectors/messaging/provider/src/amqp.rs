use lapin::Error as LapinError;
use lapin::message::Delivery as MessageDelivery;
use lapin::runtime::default_runtime as LapinDefaultRuntime;
use lapin::tcp::AsyncTcpStream as TcpAsyncTcpStream;
use lapin::tcp::OwnedTLSConfig as TcpOwnedTLSConfig;
use lapin::uri::AMQPScheme as UriAMQPScheme;
use lapin::uri::AMQPUri as UriAMQPUri;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::{BTreeMap, HashMap};
use std::io::Error as IoError;
use std::net::{IpAddr, SocketAddr};
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use std::time::SystemTime as TimeSystemTime;
use std::time::UNIX_EPOCH as TimeUNIXEPOCH;
use std::time::{Duration, Instant};
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_messaging::{
    AckConfig, AckMode, AckReport, AckStrength, ConsumeReceipt, ConsumeWindowConfig,
    ConsumedMessage, PublishPartitioner,
};
use flektor_plugin_sdk::{
    CapabilityDescriptor, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityInvokerProvider, CapabilityProvider, CapabilityProviderCatalog, ConnectorError,
    ConnectorErrorKind, OperatorError, SecretHandle, SecretHandleResolver, StreamingArtifactStore,
};
use futures::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, Consumer,
    PublisherConfirm as PublisherConfirmPublisherConfirm,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use url::Url;
use zeroize::{Zeroize, Zeroizing};

use crate::broker::{
    MessagingBroker, PublishBatchRequest, PublishRequest, batch_failure, capability_catalog,
    is_messaging_capability, valid_application_header_name,
};
use crate::claim_check::{
    ClaimCheckConfig, MAX_CLAIM_CHECK_BYTES, claim_check_publish_after_upload,
    claim_check_too_large_error, claim_check_unresolved_error, decode_flektor,
    has_flektor_envelope, prepare_flektor_payload, resolve_flektor_payload,
};
use crate::payload::{PayloadError, payload_ref_from_bytes, read_payload};

const MAX_BINDINGS: usize = 128;
const MAX_SUBSCRIPTIONS: usize = 128;
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MESSAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_IN_FLIGHT: usize = 32;
const MAX_IN_FLIGHT: usize = 256;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const MAX_TIMEOUT_MS: u64 = 300_000;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AmqpMessagingSettings {
    pub bindings: BTreeMap<String, AmqpBinding>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AmqpBinding {
    pub endpoint: String,
    pub username_handle: String,
    pub password_handle: String,
    #[serde(default)]
    pub ca_pem_handle: Option<String>,
    #[serde(default)]
    pub subscriptions: BTreeMap<String, AmqpSubscriptionBinding>,
    #[serde(default)]
    pub(crate) claim_checks: BTreeMap<String, ClaimCheckConfig>,
    #[serde(default = "default_message_bytes")]
    pub max_bytes: usize,
    #[serde(default = "default_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct AmqpSubscriptionBinding {
    pub queue: String,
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

impl AmqpMessagingSettings {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        let settings: Self =
            serde_json::from_value(value).map_err(|_| AmqpError::configuration())?;
        settings.validate()?;
        Ok(settings)
    }

    fn validate(&self) -> Result<(), OperatorError> {
        if self.bindings.is_empty() || self.bindings.len() > MAX_BINDINGS {
            return Err(AmqpError::configuration());
        }
        let mut names = CollectionsBTreeSet::new();
        let mut subscription_count = 0_usize;
        for (name, binding) in &self.bindings {
            let endpoint = Url::parse(&binding.endpoint).map_err(|_| AmqpError::configuration())?;
            let host = endpoint.host_str().ok_or_else(AmqpError::configuration)?;
            let is_loopback = host == "localhost"
                || host
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback());
            if name.trim().is_empty()
                || name.len() > 256
                || name.contains(['\0', '/', '\\'])
                || !matches!(endpoint.scheme(), "amqp" | "amqps")
                || (!is_loopback && endpoint.scheme() != "amqps")
                || !endpoint.username().is_empty()
                || endpoint.password().is_some()
                || endpoint.query().is_some()
                || endpoint.fragment().is_some()
                || binding.max_bytes == 0
                || binding.max_bytes > MAX_MESSAGE_BYTES
                || binding.max_in_flight == 0
                || binding.max_in_flight > MAX_IN_FLIGHT
                || binding.timeout_ms == 0
                || binding.timeout_ms > MAX_TIMEOUT_MS
            {
                return Err(AmqpError::configuration());
            }
            SecretHandle::parse(&binding.username_handle)?;
            SecretHandle::parse(&binding.password_handle)?;
            if let Some(handle) = &binding.ca_pem_handle {
                SecretHandle::parse(handle)?;
            }
            subscription_count = subscription_count.saturating_add(binding.subscriptions.len());
            if subscription_count > MAX_SUBSCRIPTIONS {
                return Err(AmqpError::configuration());
            }
            for (subscription, config) in &binding.subscriptions {
                if subscription.trim().is_empty()
                    || subscription.len() > 128
                    || config.queue.trim().is_empty()
                    || config.queue.len() > 249
                    || config.queue.contains('\0')
                    || !names.insert(subscription)
                {
                    return Err(AmqpError::configuration());
                }
            }
            for (destination, claim_check) in &binding.claim_checks {
                if destination.trim().is_empty()
                    || destination.len() > 255
                    || destination.contains('\0')
                    || !claim_check.validate(binding.max_bytes, false)
                {
                    return Err(AmqpError::configuration());
                }
            }
        }
        Ok(())
    }
}

pub struct AmqpMessagingProvider {
    settings: AmqpMessagingSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    sessions: Mutex<BTreeMap<String, Arc<AmqpSession>>>,
    initialization: Mutex<()>,
    catalog: CapabilityProviderCatalog,
}

struct AmqpSession {
    connection: Connection,
    publish: Mutex<Channel>,
    consumers: Mutex<BTreeMap<String, Consumer>>,
    leases: Mutex<HashMap<String, AmqpLease>>,
    in_flight: Arc<Semaphore>,
}

struct AmqpLease {
    delivery: MessageDelivery,
    expires_at: Instant,
    receipt: ConsumeReceipt,
}

impl AmqpMessagingProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        let settings = AmqpMessagingSettings::from_value(settings)?;
        let catalog = capability_catalog().map_err(|_| AmqpError::configuration())?;
        Ok(Self {
            settings,
            secrets,
            egress,
            artifacts,
            sessions: Mutex::new(BTreeMap::new()),
            initialization: Mutex::new(()),
            catalog,
        })
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(self.catalog.clone(), self)
    }

    async fn session(&self, resource: &str) -> Result<Arc<AmqpSession>, OperatorError> {
        if let Some(session) = self.sessions.lock().await.get(resource).cloned()
            && session.connection.status().connected()
        {
            return Ok(session);
        }
        let _guard = self.initialization.lock().await;
        if let Some(session) = self.sessions.lock().await.get(resource).cloned()
            && session.connection.status().connected()
        {
            return Ok(session);
        }
        let binding = self
            .settings
            .bindings
            .get(resource)
            .ok_or_else(AmqpError::destination_not_found)?;
        let egress = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        let endpoint = Url::parse(&binding.endpoint).map_err(|_| AmqpError::configuration())?;
        let authorized = egress
            .authorize(EgressRequest::new(endpoint.clone(), "CONNECT"))
            .await
            .map_err(|_| AmqpError::egress())?;
        if authorized.addresses().is_empty() {
            return Err(AmqpError::egress());
        }
        let mut uri: UriAMQPUri = binding
            .endpoint
            .parse()
            .map_err(|_| AmqpError::configuration())?;
        let username = Zeroizing::new(resolve_secret(
            &binding.username_handle,
            self.secrets.as_ref(),
        )?);
        let password = Zeroizing::new(resolve_secret(
            &binding.password_handle,
            self.secrets.as_ref(),
        )?);
        uri.authority.userinfo.username =
            String::from_utf8(username.to_vec()).map_err(|_| AmqpError::auth())?;
        uri.authority.userinfo.password =
            String::from_utf8(password.to_vec()).map_err(|_| AmqpError::auth())?;
        let mut tls_config = TcpOwnedTLSConfig::default();
        if let Some(handle) = &binding.ca_pem_handle {
            let ca = Zeroizing::new(resolve_secret(handle, self.secrets.as_ref())?);
            tls_config.cert_chain =
                Some(String::from_utf8(ca.to_vec()).map_err(|_| AmqpError::configuration())?);
        }
        let hostname = uri.authority.host.trim_matches(['[', ']']).to_owned();
        let addresses = authorized
            .addresses()
            .iter()
            .map(|ip| SocketAddr::new(*ip, uri.authority.port))
            .collect::<Vec<_>>();
        let timeout = Duration::from_millis(binding.timeout_ms);
        let properties = ConnectionProperties::default();
        let runtime = LapinDefaultRuntime().map_err(|_| AmqpError::connect())?;
        let tls_for_connector = tls_config;
        let connector = async move |uri: UriAMQPUri, runtime| {
            let mut last_error = None;
            for address in &addresses {
                let stream = match TcpAsyncTcpStream::connect(&runtime, *address).await {
                    Ok(stream) => stream,
                    Err(error) => {
                        last_error = Some(error);
                        continue;
                    }
                };
                let stream = if uri.scheme == UriAMQPScheme::AMQPS {
                    match stream.into_tls(&hostname, tls_for_connector.as_ref()).await {
                        Ok(stream) => stream,
                        Err(error) => {
                            last_error = Some(error);
                            continue;
                        }
                    }
                } else {
                    stream
                };
                return Ok(stream);
            }
            Err(last_error
                .unwrap_or_else(|| IoError::other("broker connect failed"))
                .into())
        };
        let connection = TimeTimeout(
            timeout,
            Connection::connector(uri.clone(), runtime, connector, properties),
        )
        .await;
        uri.authority.userinfo.username.zeroize();
        uri.authority.userinfo.password.zeroize();
        let connection = connection
            .map_err(|_| AmqpError::connect())?
            .map_err(|_| AmqpError::connect())?;
        let publish = connection
            .create_channel()
            .await
            .map_err(|_| AmqpError::connect())?;
        publish
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(|_| AmqpError::connect())?;
        let session = Arc::new(AmqpSession {
            connection,
            publish: Mutex::new(publish),
            consumers: Mutex::new(BTreeMap::new()),
            leases: Mutex::new(HashMap::new()),
            in_flight: Arc::new(Semaphore::new(binding.max_in_flight)),
        });
        self.sessions
            .lock()
            .await
            .insert(resource.to_owned(), Arc::clone(&session));
        Ok(session)
    }

    /// Reads the payload, moves it to the claim-check store when the destination has one, and
    /// marks the message. Returns whether the payload was uploaded.
    async fn prepare_payload(
        &self,
        binding: &AmqpBinding,
        request: &mut PublishRequest,
    ) -> Result<(Vec<u8>, bool), OperatorError> {
        let claim_config = binding.claim_checks.get(&request.destination);
        let payload_limit = if claim_config.is_some() {
            MAX_CLAIM_CHECK_BYTES
        } else {
            binding.max_bytes
        };
        let payload = read_payload(&request.payload, payload_limit, self.artifacts.as_ref())
            .await
            .map_err(AmqpError::payload)?;
        let (payload, claim_checked) = match claim_config {
            Some(config) => {
                prepare_flektor_payload(
                    config,
                    &request.destination,
                    payload,
                    self.secrets.as_ref(),
                    &self.egress,
                )
                .await?
            }
            None => (payload, false),
        };
        if payload.len() > binding.max_bytes {
            return Err(AmqpError::payload_too_large());
        }
        if claim_checked {
            request
                .headers
                .insert("flektor-claim-check".into(), "v1".into());
        }
        Ok((payload, claim_checked))
    }

    async fn enqueue(
        &self,
        session: &AmqpSession,
        request: &PublishRequest,
        payload: &[u8],
    ) -> Result<PublisherConfirmPublisherConfirm, OperatorError> {
        let mut headers = FieldTable::default();
        for (name, value) in &request.headers {
            headers.insert(
                name.clone().into(),
                AMQPValue::LongString(LongString::from(value.as_bytes().to_vec())),
            );
        }
        headers.insert(
            "flektor-effect-key".into(),
            AMQPValue::LongString(LongString::from(request.effect_key.as_bytes().to_vec())),
        );
        if let Some(key) = &request.key {
            headers.insert(
                "flektor-key".into(),
                AMQPValue::LongString(LongString::from(key.as_bytes().to_vec())),
            );
        }
        let properties = BasicProperties::default()
            .with_headers(headers)
            .with_message_id(request.effect_key.clone().into());
        let channel = session.publish.lock().await;
        channel
            .basic_publish(
                "".into(),
                request.destination.as_str().into(),
                BasicPublishOptions::default(),
                payload,
                properties,
            )
            .await
            .map_err(|_| AmqpError::connect())
    }
}

impl MessagingBroker for AmqpMessagingProvider {
    fn broker_catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    fn configuration_error() -> OperatorError {
        AmqpError::configuration()
    }

    async fn publish(&self, value: Value) -> Result<Value, OperatorError> {
        let mut request: PublishRequest =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        validate_publish_request(&request)?;
        request.validate_contract()?;
        let binding = self
            .settings
            .bindings
            .get(&request.resource)
            .ok_or_else(AmqpError::destination_not_found)?;
        let session = self.session(&request.resource).await?;
        let _permit = session
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AmqpError::backpressure())?;
        let (payload, claim_checked) = self.prepare_payload(binding, &mut request).await?;
        let confirmation = match self.enqueue(&session, &request, &payload).await {
            Err(error) if claim_checked => {
                return Err(claim_check_publish_after_upload(error));
            }
            result => result?,
        };
        let confirmation = TimeTimeout(Duration::from_millis(binding.timeout_ms), confirmation)
            .await
            .map_err(|_| {
                let error = AmqpError::uncertain(&request.effect_key);
                if claim_checked {
                    claim_check_publish_after_upload(error)
                } else {
                    error
                }
            })?
            .map_err(|_| {
                let error = AmqpError::connect();
                if claim_checked {
                    claim_check_publish_after_upload(error)
                } else {
                    error
                }
            })?;
        if !matches!(confirmation, Confirmation::Ack(_)) {
            let error = AmqpError::uncertain(&request.effect_key);
            return Err(if claim_checked {
                claim_check_publish_after_upload(error)
            } else {
                error
            });
        }
        Ok(receipt(&request.destination, &request.effect_key))
    }

    async fn publish_batch(&self, value: Value) -> Result<Value, OperatorError> {
        let config: PublishBatchRequest =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        config.validate_contract()?;
        let binding = self
            .settings
            .bindings
            .get(&config.resource)
            .ok_or_else(AmqpError::destination_not_found)?;
        let session = self.session(&config.resource).await?;
        let _permits = session
            .in_flight
            .clone()
            .acquire_many_owned(config.messages.len() as u32)
            .await
            .map_err(|_| AmqpError::backpressure())?;
        let mut requests = Vec::with_capacity(config.messages.len());
        let mut payloads = Vec::with_capacity(config.messages.len());
        let mut claim_checked = Vec::with_capacity(config.messages.len());
        for message in config.messages {
            let mut request = message.into_request(&config.resource);
            validate_publish_request(&request)?;
            let (payload, uploaded) = self.prepare_payload(binding, &mut request).await?;
            payloads.push(payload);
            claim_checked.push(uploaded);
            requests.push(request);
        }
        let mut confirms = Vec::with_capacity(requests.len());
        for (request, payload) in requests.iter().zip(&payloads) {
            confirms.push(self.enqueue(&session, request, payload).await);
        }
        let mut results = Vec::with_capacity(requests.len());
        for (index, ((request, confirmation), uploaded)) in
            requests.iter().zip(confirms).zip(claim_checked).enumerate()
        {
            let result = match confirmation {
                Ok(confirm) => {
                    match TimeTimeout(Duration::from_millis(binding.timeout_ms), confirm).await {
                        Ok(Ok(Confirmation::Ack(_))) => json!({
                            "index": index,
                            "effectKey": request.effect_key,
                            "receipt": receipt(&request.destination, &request.effect_key),
                        }),
                        _ => {
                            let error = AmqpError::uncertain(&request.effect_key);
                            batch_failure(
                                index,
                                &request.effect_key,
                                &if uploaded {
                                    claim_check_publish_after_upload(error)
                                } else {
                                    error
                                },
                            )
                        }
                    }
                }
                Err(error) => batch_failure(
                    index,
                    &request.effect_key,
                    &if uploaded {
                        claim_check_publish_after_upload(error)
                    } else {
                        error
                    },
                ),
            };
            results.push(result);
        }
        Ok(json!({"results": results}))
    }

    async fn consume(&self, value: Value) -> Result<Value, OperatorError> {
        let config: ConsumeWindowConfig =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        config.validate()?;
        if config.max_messages > MAX_IN_FLIGHT {
            return Err(AmqpError::backpressure());
        }
        let (resource, queue) = self
            .settings
            .bindings
            .iter()
            .find_map(|(resource, binding)| {
                binding
                    .subscriptions
                    .get(&config.subscription)
                    .map(|subscription| (resource.clone(), subscription.queue.clone()))
            })
            .ok_or_else(AmqpError::destination_not_found)?;
        let binding = self
            .settings
            .bindings
            .get(&resource)
            .ok_or_else(AmqpError::configuration)?;
        let session = self.session(&resource).await?;
        let expired = {
            let mut leases = session.leases.lock().await;
            leases
                .extract_if(|_, lease| lease.expires_at <= Instant::now())
                .map(|(_, lease)| lease.delivery)
                .collect::<Vec<_>>()
        };
        for delivery in expired {
            let _ = requeue(&delivery).await;
        }
        let active = session.leases.lock().await.len();
        if active >= binding.max_in_flight {
            return Err(AmqpError::backpressure());
        }
        let limit = config.max_messages.min(binding.max_in_flight - active);
        let mut consumers = session.consumers.lock().await;
        if !consumers.contains_key(&config.subscription) {
            let channel = session
                .connection
                .create_channel()
                .await
                .map_err(|_| AmqpError::connect())?;
            channel
                .basic_qos(binding.max_in_flight as u16, BasicQosOptions::default())
                .await
                .map_err(|_| AmqpError::connect())?;
            let consumer = channel
                .basic_consume(
                    queue.as_str().into(),
                    format!("flektor-{}", config.subscription).into(),
                    BasicConsumeOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|_| AmqpError::destination_not_found())?;
            consumers.insert(config.subscription.clone(), consumer);
        }
        let consumer = consumers
            .get_mut(&config.subscription)
            .ok_or_else(AmqpError::connect)?;
        let deadline = TimeInstant::now() + Duration::from_millis(config.max_wait_ms);
        let mut output = Vec::with_capacity(limit);
        let mut bytes = 0_usize;
        while output.len() < limit {
            let remaining = deadline.saturating_duration_since(TimeInstant::now());
            if remaining.is_zero() {
                break;
            }
            let delivery = match TimeTimeout(remaining, consumer.next()).await {
                Ok(Some(Ok(delivery))) => delivery,
                Ok(Some(Err(_))) => return Err(AmqpError::rebalanced()),
                Ok(None) | Err(_) => break,
            };
            let mut headers = read_headers(&delivery.properties);
            let marker = headers.remove("flektor-claim-check");
            if marker.as_deref().is_some_and(|value| value != "v1") {
                let _ = requeue(&delivery).await;
                return Err(claim_check_unresolved_error());
            }
            let claim_config = binding.claim_checks.get(&queue);
            let has_envelope = has_flektor_envelope(&delivery.data);
            let (payload_bytes, claim_checked) = if marker.is_some() || has_envelope {
                let Some(claim_config) = claim_config else {
                    let _ = requeue(&delivery).await;
                    return Err(claim_check_unresolved_error());
                };
                let reference = match decode_flektor(&delivery.data) {
                    Ok(Some(reference)) => reference,
                    _ => {
                        let _ = requeue(&delivery).await;
                        return Err(claim_check_unresolved_error());
                    }
                };
                let payload = match resolve_flektor_payload(
                    claim_config,
                    &queue,
                    &reference,
                    self.secrets.as_ref(),
                    &self.egress,
                )
                .await
                {
                    Ok(payload) => payload,
                    Err(error) => {
                        let _ = requeue(&delivery).await;
                        return Err(error);
                    }
                };
                (payload, true)
            } else {
                (delivery.data.clone(), false)
            };
            let resolved_limit = claim_config
                .map(|claim_config| claim_config.max_resolved_bytes)
                .unwrap_or(binding.max_bytes);
            if payload_bytes.len() > resolved_limit {
                let _ = requeue(&delivery).await;
                return Err(if claim_checked {
                    claim_check_too_large_error()
                } else {
                    AmqpError::payload_too_large()
                });
            }
            let next_bytes = bytes.saturating_add(payload_bytes.len());
            if next_bytes > config.max_bytes {
                requeue(&delivery)
                    .await
                    .map_err(|_| AmqpError::rebalanced())?;
                if output.is_empty() {
                    return Err(AmqpError::payload_too_large());
                }
                break;
            }
            bytes = next_bytes;
            let receipt_id = uuid::Uuid::new_v4().simple().to_string();
            let expires_at = Instant::now() + Duration::from_millis(config.lease_ms);
            let lease_expires_at = now_ms().saturating_add(config.lease_ms);
            let payload = match payload_ref_from_bytes(
                &payload_bytes,
                Some("application/octet-stream"),
                resolved_limit,
                self.artifacts.as_ref(),
            )
            .await
            {
                Ok(payload) => payload,
                Err(error) => {
                    let _ = requeue(&delivery).await;
                    return Err(if claim_checked && error == PayloadError::TooLarge {
                        claim_check_too_large_error()
                    } else {
                        AmqpError::payload(error)
                    });
                }
            };
            let receipt = ConsumeReceipt {
                receipt_id: receipt_id.clone(),
                topic: queue.clone(),
                partition: 0,
                offset: 0,
                lease_expires_at,
                delivery_id: delivery
                    .properties
                    .message_id()
                    .as_ref()
                    .map(|id| id.as_str())
                    .filter(|id| !id.is_empty() && id.len() <= 512)
                    .map(str::to_owned)
                    .unwrap_or_else(|| receipt_id.clone()),
                attempt: if delivery.redelivered { 2 } else { 1 },
                ack: if config.ack_mode == AckMode::OnSuccess {
                    AckStrength::Weak
                } else {
                    AckStrength::Strong
                },
            };
            if config.ack_mode == AckMode::OnSuccess {
                delivery
                    .ack(BasicAckOptions::default())
                    .await
                    .map_err(|_| AmqpError::rebalanced())?;
            } else {
                session.leases.lock().await.insert(
                    receipt_id,
                    AmqpLease {
                        delivery,
                        expires_at,
                        receipt: receipt.clone(),
                    },
                );
            }
            output.push(ConsumedMessage {
                receipt,
                payload,
                headers,
            });
        }
        serde_json::to_value(output).map_err(|_| AmqpError::invalid_request())
    }

    async fn acknowledge(&self, value: Value) -> Result<Value, OperatorError> {
        let config: AckConfig =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        config.validate()?;
        let mut acknowledged = 0_usize;
        for receipt in config.receipts {
            let sessions = self
                .sessions
                .lock()
                .await
                .values()
                .cloned()
                .collect::<Vec<_>>();
            let mut matched = None;
            for session in sessions {
                let lease = { session.leases.lock().await.remove(&receipt.receipt_id) };
                if let Some(lease) = lease {
                    matched = Some((session, lease));
                    break;
                }
            }
            let (session, lease) = matched.ok_or_else(AmqpError::lease_unknown)?;
            if lease.receipt != receipt {
                session
                    .leases
                    .lock()
                    .await
                    .insert(receipt.receipt_id.clone(), lease);
                return Err(AmqpError::lease_unknown());
            }
            if lease.expires_at <= Instant::now() {
                return Err(AmqpError::lease_expired());
            }
            lease
                .delivery
                .ack(BasicAckOptions::default())
                .await
                .map_err(|_| AmqpError::rebalanced())?;
            acknowledged += 1;
        }
        serde_json::to_value(AckReport {
            acknowledged,
            committed_offsets: Vec::new(),
        })
        .map_err(|_| AmqpError::invalid_request())
    }
}

#[async_trait]
impl CapabilityProvider for AmqpMessagingProvider {
    fn catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    async fn invoke(&self, request: CapabilityInvocationRequest) -> Result<Value, OperatorError> {
        self.dispatch_request(request).await
    }
}

#[async_trait]
impl CapabilityInvoker for AmqpMessagingProvider {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.dispatch(capability, input).await
    }

    fn has_capability(&self, capability: &str) -> bool {
        is_messaging_capability(capability)
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.catalog.capability(capability)
    }
}

fn validate_publish_request(request: &PublishRequest) -> Result<(), OperatorError> {
    if request.resource.trim().is_empty()
        || request.destination.trim().is_empty()
        || request.destination.len() > 255
        || request.destination.contains('\0')
        || request.effect_key.is_empty()
        || request.partitioner != PublishPartitioner::KeyHash
        || request.partition.is_some()
    {
        return Err(AmqpError::invalid_request());
    }
    Ok(())
}

/// Returns the delivery to its queue for another consumer.
async fn requeue(delivery: &MessageDelivery) -> Result<bool, LapinError> {
    delivery
        .nack(BasicNackOptions {
            requeue: true,
            ..Default::default()
        })
        .await
}

fn receipt(destination: &str, effect_key: &str) -> Value {
    json!({
        "topic": destination,
        "partition": 0,
        "offset": 0,
        "timestampMs": now_ms(),
        "effectKey": effect_key,
    })
}

fn read_headers(properties: &BasicProperties) -> BTreeMap<String, String> {
    let mut headers = BTreeMap::new();
    let mut names = CollectionsBTreeSet::new();
    let mut total_bytes = 0_usize;
    if let Some(table) = properties.headers() {
        for (key, value) in table {
            let name = key.to_string();
            let folded = name.to_ascii_lowercase();
            if name == "flektor-claim-check" {
                if let AMQPValue::LongString(marker) = value
                    && marker.as_bytes().len() <= 16
                    && let Ok(value) = StrFromUtf8(marker.as_bytes())
                    && !headers.contains_key(&name)
                {
                    headers.insert(name, value.to_owned());
                }
                continue;
            }
            if !valid_application_header_name(&name) || !names.insert(folded) || names.len() > 16 {
                continue;
            }
            let AMQPValue::LongString(value) = value else {
                continue;
            };
            if value.as_bytes().len() > 1024 {
                continue;
            }
            let Some(next_bytes) = total_bytes
                .checked_add(name.len())
                .and_then(|bytes| bytes.checked_add(value.as_bytes().len()))
                .filter(|bytes| *bytes <= 16 * 1024)
            else {
                continue;
            };
            let Ok(value) = StrFromUtf8(value.as_bytes()) else {
                continue;
            };
            total_bytes = next_bytes;
            headers.insert(name, value.to_owned());
        }
    }
    headers
}

fn resolve_secret(
    handle: &str,
    secrets: &dyn SecretHandleResolver,
) -> Result<Vec<u8>, OperatorError> {
    SecretHandle::parse(handle)?.resolve(secrets)
}

fn now_ms() -> u64 {
    TimeSystemTime::now()
        .duration_since(TimeUNIXEPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

struct AmqpError;

impl AmqpError {
    fn make(code: &'static str, message: &'static str, kind: ConnectorErrorKind) -> OperatorError {
        OperatorError::new(code, message).with_kind(kind)
    }

    fn configuration() -> OperatorError {
        Self::make(
            "MESSAGING_CONFIG_INVALID",
            "AMQP binding is invalid",
            ConnectorErrorKind::Configuration,
        )
    }
    fn invalid_request() -> OperatorError {
        Self::make(
            "MESSAGING_INVALID_REQUEST",
            "AMQP messaging request is invalid",
            ConnectorErrorKind::Validation,
        )
    }
    fn auth() -> OperatorError {
        Self::make(
            "MESSAGING_AUTH_FAILED",
            "AMQP authentication failed",
            ConnectorErrorKind::Authentication,
        )
    }
    fn connect() -> OperatorError {
        Self::make(
            "MESSAGING_CONNECT_FAILED",
            "AMQP broker connection failed",
            ConnectorErrorKind::Transient,
        )
    }
    fn destination_not_found() -> OperatorError {
        Self::make(
            "MESSAGING_DESTINATION_NOT_FOUND",
            "AMQP destination is not configured",
            ConnectorErrorKind::NotFound,
        )
    }
    fn egress() -> OperatorError {
        Self::make(
            "FLEKTOR.EGRESS.DENIED",
            "AMQP broker is denied by Host egress policy",
            ConnectorErrorKind::Policy,
        )
    }
    fn backpressure() -> OperatorError {
        Self::make(
            "MESSAGING_BACKPRESSURE",
            "AMQP in-flight capacity is exhausted",
            ConnectorErrorKind::RateLimited,
        )
    }
    fn payload_too_large() -> OperatorError {
        Self::make(
            "MESSAGING_PAYLOAD_TOO_LARGE",
            "AMQP payload exceeds the binding limit",
            ConnectorErrorKind::Validation,
        )
    }
    fn uncertain(effect_key: &str) -> OperatorError {
        let mut error = Self::make(
            "MESSAGING_OUTCOME_UNCERTAIN",
            "AMQP may have accepted the message; reconcile by effect key before retrying",
            ConnectorErrorKind::Conflict,
        );
        error.details.insert("effectKey".into(), json!(effect_key));
        error
    }
    fn lease_unknown() -> OperatorError {
        Self::make(
            "MESSAGING_LEASE_UNKNOWN",
            "AMQP consume receipt is unknown to this Host process",
            ConnectorErrorKind::NotFound,
        )
    }
    fn lease_expired() -> OperatorError {
        Self::make(
            "MESSAGING_LEASE_EXPIRED",
            "AMQP consume receipt lease expired",
            ConnectorErrorKind::Conflict,
        )
    }
    fn rebalanced() -> OperatorError {
        Self::make(
            "MESSAGING_REBALANCED",
            "AMQP channel was lost before acknowledgement",
            ConnectorErrorKind::Conflict,
        )
    }
    fn payload(error: PayloadError) -> OperatorError {
        match error {
            PayloadError::TooLarge => Self::payload_too_large(),
            PayloadError::Integrity => Self::make(
                "MESSAGING_PAYLOAD_INTEGRITY",
                "AMQP payload artifact failed integrity validation",
                ConnectorErrorKind::Integrity,
            ),
            PayloadError::Unavailable => Self::make(
                "MESSAGING_ARTIFACT_UNAVAILABLE",
                "AMQP payload artifact storage is unavailable",
                ConnectorErrorKind::Transient,
            ),
            PayloadError::Invalid => Self::invalid_request(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(endpoint: &str) -> Value {
        json!({
            "bindings": {
                "orders": {
                    "endpoint": endpoint,
                    "usernameHandle": "@secret.AMQP_USER",
                    "passwordHandle": "@secret.AMQP_PASSWORD",
                    "subscriptions": {"orders": {"queue": "orders.created"}}
                }
            }
        })
    }

    #[test]
    fn remote_amqp_requires_tls_and_secret_handle_credentials() {
        let cleartext = AmqpMessagingSettings::from_value(settings("amqp://rabbit.example.test"));
        let credential_url = AmqpMessagingSettings::from_value(json!({
            "bindings": {
                "orders": {
                    "endpoint": "amqps://user:password@rabbit.example.test:5671",
                    "usernameHandle": "@secret.AMQP_USER",
                    "passwordHandle": "@secret.AMQP_PASSWORD"
                }
            }
        }));
        let tls = AmqpMessagingSettings::from_value(settings("amqps://rabbit.example.test:5671"));

        assert_eq!(
            cleartext.expect_err("remote cleartext").code,
            "MESSAGING_CONFIG_INVALID"
        );
        assert_eq!(
            credential_url.expect_err("URL credentials").code,
            "MESSAGING_CONFIG_INVALID"
        );
        assert!(tls.is_ok());
    }

    #[test]
    fn claim_check_is_configured_per_amqp_destination() {
        let mut value = settings("amqp://localhost");
        value["bindings"]["orders"]["claimChecks"] = json!({
            "orders.created": {
                "thresholdBytes": 512,
                "store": {
                    "bucket": "workflow-objects",
                    "keyPrefix": "claims",
                    "region": "us-east-1",
                    "awsCredentials": {
                        "accessKeyIdHandle": "@secret.S3_ACCESS",
                        "secretAccessKeyHandle": "@secret.S3_SECRET"
                    }
                }
            }
        });

        let parsed = AmqpMessagingSettings::from_value(value).expect("AMQP claim-check binding");

        assert_eq!(
            parsed.bindings["orders"].claim_checks["orders.created"].threshold_bytes,
            512
        );
    }

    #[test]
    fn application_header_names_keep_the_reserved_prefix_and_token_rules() {
        assert!(valid_application_header_name("X-Trace"));
        assert!(!valid_application_header_name("flektor-effect-key"));
        assert!(!valid_application_header_name("bad name"));
        assert!(!valid_application_header_name("étiquette"));
    }
}
