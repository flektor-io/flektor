use lapin::message::Delivery as MessageDelivery;
use lapin::publisher_confirm::PublisherConfirm as PublisherConfirmPublisherConfirm;
use lapin::tcp::HandshakeError as TcpHandshakeError;
use lapin::tcp::HandshakeResult as TcpHandshakeResult;
use lapin::tcp::OwnedTLSConfig as TcpOwnedTLSConfig;
use lapin::tcp::TcpStream as TcpTcpStream;
use lapin::uri::AMQPScheme as UriAMQPScheme;
use lapin::uri::AMQPUri as UriAMQPUri;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::{BTreeMap, HashMap};
use std::io::Error as IoError;
use std::net::{IpAddr, SocketAddr, TcpStream};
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
    ACK_CAPABILITY, AckConfig, AckMode, AckReport, AckStrength, CONSUME_CAPABILITY, ConsumeReceipt,
    ConsumeWindowConfig, ConsumedMessage, PUBLISH_BATCH_CAPABILITY, PUBLISH_CAPABILITY,
    PublishBatchConfig, PublishBatchMessage, PublishConfig, PublishPartitioner,
};
use flektor_plugin_sdk::{
    CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL, CapabilityDescriptor,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityInvokerProvider, CapabilityProvider,
    CapabilityProviderCatalog, CapabilityProviderIdentity, ConnectorError, ConnectorErrorKind,
    OperatorError, PayloadRef, SecretHandle, SecretHandleResolver, StreamingArtifactStore,
};
use futures::StreamExt;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions,
};
use lapin::publisher_confirm::Confirmation;
use lapin::types::{AMQPValue, FieldTable, LongString};
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties, Consumer};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Semaphore};
use tokio_executor_trait::Tokio as TokioExecutor;
use tokio_reactor_trait::Tokio as TokioReactor;
use url::Url;
use zeroize::{Zeroize, Zeroizing};

use crate::claim_check::{
    ClaimCheckConfig, MAX_CLAIM_CHECK_BYTES, claim_check_publish_after_upload,
    claim_check_too_large_error, claim_check_unresolved_error, decode_flektor,
    has_flektor_envelope, prepare_flektor_payload, resolve_flektor_payload,
};
use crate::payload::{PayloadError, payload_ref_from_bytes, read_payload};

const PROVIDER_ID: &str = "flektor-provider-messaging";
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct AmqpPublishRequest {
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
struct AmqpBatchRequest {
    resource: String,
    messages: Vec<AmqpBatchMessage>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct AmqpBatchMessage {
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

impl AmqpMessagingProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        let settings = AmqpMessagingSettings::from_value(settings)?;
        let catalog = Self::capability_catalog().map_err(|_| AmqpError::configuration())?;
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
        let properties = ConnectionProperties::default()
            .with_executor(TokioExecutor::current())
            .with_reactor(TokioReactor::current());
        let tls_for_connector = tls_config;
        #[expect(
            clippy::result_large_err,
            reason = "Lapin requires this connector callback to return its upstream HandshakeError type unchanged."
        )]
        let connector: Box<dyn Fn(&UriAMQPUri) -> TcpHandshakeResult + Send + Sync> =
            Box::new(move |uri| {
                let mut last_error = None;
                for address in &addresses {
                    match TcpStream::connect_timeout(address, timeout) {
                        Ok(stream) => {
                            let stream = match TcpTcpStream::from_std(stream) {
                                Ok(stream) => stream,
                                Err(error) => {
                                    last_error = Some(error);
                                    continue;
                                }
                            };
                            let stream = if uri.scheme == UriAMQPScheme::AMQPS {
                                match stream.into_tls(&hostname, tls_for_connector.as_ref()) {
                                    Ok(stream) => stream,
                                    Err(error) => {
                                        last_error = Some(IoError::other(error));
                                        continue;
                                    }
                                }
                            } else {
                                stream
                            };
                            return stream
                                .set_nonblocking(true)
                                .map(|()| stream)
                                .map_err(Into::into);
                        }
                        Err(error) => last_error = Some(error),
                    }
                }
                Err(TcpHandshakeError::Failure(
                    last_error.unwrap_or_else(|| IoError::other("broker connect failed")),
                ))
            });
        let connection = TimeTimeout(
            timeout,
            Connection::connector(uri.clone(), connector, properties),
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

    async fn publish(&self, value: Value) -> Result<Value, OperatorError> {
        let mut request: AmqpPublishRequest =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        validate_publish_request(&request)?;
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
            .ok_or_else(AmqpError::destination_not_found)?;
        let session = self.session(&request.resource).await?;
        let _permit = session
            .in_flight
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| AmqpError::backpressure())?;
        let claim_config = binding.claim_checks.get(&request.destination);
        let payload_limit = claim_config
            .map(|_| MAX_CLAIM_CHECK_BYTES)
            .unwrap_or(binding.max_bytes);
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

    async fn enqueue(
        &self,
        session: &AmqpSession,
        request: &AmqpPublishRequest,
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
                "",
                &request.destination,
                BasicPublishOptions::default(),
                payload,
                properties,
            )
            .await
            .map_err(|_| AmqpError::connect())
    }

    async fn publish_batch(&self, value: Value) -> Result<Value, OperatorError> {
        let config: AmqpBatchRequest =
            serde_json::from_value(value).map_err(|_| AmqpError::invalid_request())?;
        PublishBatchConfig {
            resource: config.resource.clone(),
            messages: config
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
        .validate()?;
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
            let mut request = AmqpPublishRequest {
                resource: config.resource.clone(),
                destination: message.destination,
                key: message.key,
                headers: message.headers,
                partitioner: message.partitioner,
                partition: message.partition,
                payload: message.payload,
                effect_key: message.effect_key,
            };
            validate_publish_request(&request)?;
            let claim_config = binding.claim_checks.get(&request.destination);
            let payload_limit = claim_config
                .map(|_| MAX_CLAIM_CHECK_BYTES)
                .unwrap_or(binding.max_bytes);
            let payload = read_payload(&request.payload, payload_limit, self.artifacts.as_ref())
                .await
                .map_err(AmqpError::payload)?;
            let (payload, uploaded) = match claim_config {
                Some(claim_config) => {
                    prepare_flektor_payload(
                        claim_config,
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
            if uploaded {
                request
                    .headers
                    .insert("flektor-claim-check".into(), "v1".into());
            }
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
                                if uploaded {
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
                    if uploaded {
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
            let expired_ids = leases
                .iter()
                .filter(|(_, lease)| lease.expires_at <= Instant::now())
                .map(|(receipt_id, _)| receipt_id.clone())
                .collect::<Vec<_>>();
            expired_ids
                .into_iter()
                .filter_map(|receipt_id| leases.remove(&receipt_id).map(|lease| lease.delivery))
                .collect::<Vec<_>>()
        };
        for delivery in expired {
            let _ = delivery
                .nack(BasicNackOptions {
                    requeue: true,
                    ..Default::default()
                })
                .await;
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
                    &queue,
                    &format!("flektor-{}", config.subscription),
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
                let _ = delivery
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await;
                return Err(claim_check_unresolved_error());
            }
            let claim_config = binding.claim_checks.get(&queue);
            let has_envelope = has_flektor_envelope(&delivery.data);
            let (payload_bytes, claim_checked) = if marker.is_some() || has_envelope {
                let Some(claim_config) = claim_config else {
                    let _ = delivery
                        .nack(BasicNackOptions {
                            requeue: true,
                            ..Default::default()
                        })
                        .await;
                    return Err(claim_check_unresolved_error());
                };
                let reference = match decode_flektor(&delivery.data) {
                    Ok(Some(reference)) => reference,
                    _ => {
                        let _ = delivery
                            .nack(BasicNackOptions {
                                requeue: true,
                                ..Default::default()
                            })
                            .await;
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
                        let _ = delivery
                            .nack(BasicNackOptions {
                                requeue: true,
                                ..Default::default()
                            })
                            .await;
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
                let _ = delivery
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
                    .await;
                return Err(if claim_checked {
                    claim_check_too_large_error()
                } else {
                    AmqpError::payload_too_large()
                });
            }
            let next_bytes = bytes.saturating_add(payload_bytes.len());
            if next_bytes > config.max_bytes {
                delivery
                    .nack(BasicNackOptions {
                        requeue: true,
                        ..Default::default()
                    })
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
                    let _ = delivery
                        .nack(BasicNackOptions {
                            requeue: true,
                            ..Default::default()
                        })
                        .await;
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
impl CapabilityProvider for AmqpMessagingProvider {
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
            .ok_or_else(AmqpError::configuration)?;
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
impl CapabilityInvoker for AmqpMessagingProvider {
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

fn validate_publish_request(request: &AmqpPublishRequest) -> Result<(), OperatorError> {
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

fn receipt(destination: &str, effect_key: &str) -> Value {
    json!({
        "topic": destination,
        "partition": 0,
        "offset": 0,
        "timestampMs": now_ms(),
        "effectKey": effect_key,
    })
}

fn batch_failure(index: usize, effect_key: &str, error: OperatorError) -> Value {
    json!({
        "index": index,
        "effectKey": effect_key,
        "error": { "code": error.code, "message": error.message, "kind": error.kind }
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
