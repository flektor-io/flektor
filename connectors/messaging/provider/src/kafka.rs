//! Opt-in Kafka implementation for the versioned messaging capabilities.

use rdkafka::message::BorrowedMessage as MessageBorrowedMessage;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{self, Write};
use std::mem;
use std::net::IpAddr;
use std::slice::from_ref as SliceFromRef;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use flektor_contracts::ports::{EgressAuthorizer, EgressRequest};
use flektor_contracts::telemetry::names;
use flektor_plugin_sdk::{
    ArtifactReadStream, CAPABILITY_PROVIDER_CONTRACT_VERSION, CAPABILITY_PROVIDER_PROTOCOL,
    CapabilityDescriptor, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityInvokerProvider, CapabilityProvider, CapabilityProviderCatalog,
    CapabilityProviderIdentity, ConnectorError, ConnectorErrorKind, INLINE_MAX_BYTES,
    OperatorError, PayloadRef, SecretHandle, SecretHandleResolver, StreamingArtifactStore,
    UploadSession,
};
use futures::TryStreamExt;
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::types::RDKafkaRespErr;
use serde::Deserialize;
use serde_json::{Value, from_str, from_value, json};
use sha2::{Digest, Sha256};
use tokio::runtime::Handle;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use url::Url;
use zeroize::Zeroize;

use crate::claim_check::{
    ClaimCheckConfig, MAX_CLAIM_CHECK_BYTES, claim_check_publish_after_upload,
    claim_check_too_large_error, claim_check_unresolved_error, decode_flektor,
    has_flektor_envelope, prepare_flektor_payload, resolve_flektor_payload,
};

mod consume;

use consume::{
    ConsumerSession, ConsumerState, LeaseAcknowledgement, LeaseError, PartitionCommit,
    PendingMessage, RewindStatus, WindowMessage,
};
use flektor_messaging::{
    AckConfig, AckMode, AckReport, AckStrength, CommittedOffset, ConsumeReceipt,
    ConsumeWindowConfig, ConsumedMessage, PUBLISH_BATCH_CAPABILITY, PublishPartitioner,
};

const CAPABILITY: &str = "flektor.messaging.publish.v1";
const CONSUME_CAPABILITY: &str = "flektor.messaging.consume.v1";
const ACK_CAPABILITY: &str = "flektor.messaging.ack.v1";
const PROVIDER_ID: &str = "flektor-provider-messaging";
const MAX_BINDINGS: usize = 128;
const MAX_SUBSCRIPTIONS: usize = 128;
const MAX_SUBSCRIPTION_NAME_BYTES: usize = 128;
const MAX_BOOTSTRAP_SERVERS: usize = 16;
const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MESSAGE_BYTES: usize = 1024 * 1024;
const DEFAULT_CONSUME_BYTES: usize = 16 * 1024 * 1024;
const MIN_RDKAFKA_MESSAGE_BYTES: usize = 1000;
const DEFAULT_IN_FLIGHT: usize = 32;
const MAX_IN_FLIGHT: usize = 256;
const DEFAULT_IN_FLIGHT_BYTES: usize = 32 * 1024 * 1024;
const MAX_IN_FLIGHT_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_DELIVERY_TIMEOUT_MS: u64 = 30_000;
const MAX_DELIVERY_TIMEOUT_MS: u64 = 300_000;
const EFFECT_HEADER: &str = "flektor-effect-key";
const MAX_BATCH_MESSAGES: usize = 100;
const MAX_BATCH_BYTES: usize = 16 * 1024 * 1024;
const MAX_APPLICATION_HEADERS: usize = 16;
const MAX_APPLICATION_HEADER_NAME_BYTES: usize = 64;
const MAX_APPLICATION_HEADER_VALUE_BYTES: usize = 1024;
const MAX_APPLICATION_HEADER_BYTES: usize = 16 * 1024;
const MAX_KAFKA_BROKERS: usize = 1024;
const MAX_EGRESS_ADDRESSES_PER_BROKER: usize = 32;

type KafkaProducer = FutureProducer<KafkaClientContext>;
type KafkaStreamConsumer = StreamConsumer<KafkaClientContext>;
type AuthorizedBrokerAddresses = BTreeMap<(String, u16), Vec<IpAddr>>;

#[derive(Clone, Debug, Default)]
struct KafkaClientContext {
    authorized_addresses: Arc<RwLock<AuthorizedBrokerAddresses>>,
}

impl KafkaClientContext {
    fn pin(&self, host: &str, port: u16, addresses: &[IpAddr]) -> Result<(), ()> {
        if addresses.is_empty() || addresses.len() > MAX_EGRESS_ADDRESSES_PER_BROKER {
            return Err(());
        }
        let mut addresses = addresses.to_vec();
        addresses.sort_unstable();
        addresses.dedup();
        let mut authorized = self
            .authorized_addresses
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let key = (Self::normalize_host(host), port);
        if !authorized.contains_key(&key)
            && authorized.len() >= MAX_KAFKA_BROKERS + MAX_BOOTSTRAP_SERVERS
        {
            return Err(());
        }
        authorized.insert(key, addresses);
        Ok(())
    }

    fn normalize_host(host: &str) -> String {
        let host = host.trim_matches(['[', ']']);
        host.parse::<IpAddr>().map_or_else(
            |_| host.trim_end_matches('.').to_ascii_lowercase(),
            |ip| ip.to_string(),
        )
    }
}

impl ClientContext for KafkaClientContext {
    fn resolve_addresses(&self, node: &str, service: &str) -> Option<Vec<IpAddr>> {
        let Ok(port) = service.parse::<u16>() else {
            return Some(Vec::new());
        };
        let key = (Self::normalize_host(node), port);
        Some(
            self.authorized_addresses
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&key)
                .cloned()
                .unwrap_or_default(),
        )
    }
}

impl ConsumerContext for KafkaClientContext {}

fn bounded_setting_name(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max_bytes && !value.contains('\0')
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KafkaMessagingSettings {
    pub bindings: BTreeMap<String, KafkaBinding>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct KafkaBinding {
    pub bootstrap_servers: Vec<String>,
    pub security: KafkaSecurity,
    #[serde(default)]
    pub subscriptions: BTreeMap<String, KafkaSubscriptionBinding>,
    #[serde(default)]
    pub(crate) claim_checks: BTreeMap<String, ClaimCheckConfig>,
    pub max_bytes: usize,
    pub max_consume_bytes: usize,
    pub max_in_flight: usize,
    pub max_in_flight_bytes: usize,
    pub delivery_timeout_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct KafkaSubscriptionBinding {
    pub topic: String,
    pub group_id: String,
}

impl Default for KafkaBinding {
    fn default() -> Self {
        Self {
            bootstrap_servers: Vec::new(),
            security: KafkaSecurity::Plaintext,
            subscriptions: BTreeMap::new(),
            claim_checks: BTreeMap::new(),
            max_bytes: DEFAULT_MESSAGE_BYTES,
            max_consume_bytes: DEFAULT_CONSUME_BYTES,
            max_in_flight: DEFAULT_IN_FLIGHT,
            max_in_flight_bytes: DEFAULT_IN_FLIGHT_BYTES,
            delivery_timeout_ms: DEFAULT_DELIVERY_TIMEOUT_MS,
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(
    tag = "mode",
    deny_unknown_fields,
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum KafkaSecurity {
    #[default]
    Plaintext,
    Tls {
        #[serde(default)]
        ca_pem_handle: Option<String>,
    },
    SaslTls {
        mechanism: KafkaSaslMechanism,
        username_handle: String,
        password_handle: String,
        #[serde(default)]
        ca_pem_handle: Option<String>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum KafkaSaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl KafkaSaslMechanism {
    const fn as_config(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

impl KafkaMessagingSettings {
    pub fn from_value(value: Value) -> Result<Self, OperatorError> {
        let settings: Self = from_value(value).map_err(|_| KafkaMessagingError::configuration())?;
        settings.validate()?;
        Ok(settings)
    }

    fn validate(&self) -> Result<(), OperatorError> {
        if self.bindings.is_empty() || self.bindings.len() > MAX_BINDINGS {
            return Err(KafkaMessagingError::configuration());
        }
        let mut subscription_names = BTreeSet::new();
        let mut group_ids = BTreeSet::new();
        let mut subscription_count = 0_usize;
        for (name, binding) in &self.bindings {
            if name.trim().is_empty()
                || name.len() > 256
                || name.contains(['\0', '/', '\\'])
                || binding.bootstrap_servers.is_empty()
                || binding.bootstrap_servers.len() > MAX_BOOTSTRAP_SERVERS
                || binding.max_bytes == 0
                || binding.max_bytes > MAX_MESSAGE_BYTES
                || binding.max_consume_bytes == 0
                || binding.max_consume_bytes > MAX_IN_FLIGHT_BYTES
                || binding.max_in_flight == 0
                || binding.max_in_flight > MAX_IN_FLIGHT
                || binding.max_in_flight_bytes < binding.max_bytes
                || binding.max_in_flight_bytes > MAX_IN_FLIGHT_BYTES
                || binding.max_in_flight_bytes > u32::MAX as usize
                || binding.delivery_timeout_ms == 0
                || binding.delivery_timeout_ms > MAX_DELIVERY_TIMEOUT_MS
            {
                return Err(KafkaMessagingError::configuration());
            }
            subscription_count = subscription_count.saturating_add(binding.subscriptions.len());
            if subscription_count > MAX_SUBSCRIPTIONS {
                return Err(KafkaMessagingError::configuration());
            }
            for (subscription, config) in &binding.subscriptions {
                if !bounded_setting_name(subscription, MAX_SUBSCRIPTION_NAME_BYTES)
                    || !PublishRequest::valid_topic(&config.topic)
                    || !bounded_setting_name(&config.group_id, 255)
                    || !subscription_names.insert(subscription)
                    || !group_ids.insert((name.as_str(), config.group_id.as_str()))
                {
                    return Err(KafkaMessagingError::configuration());
                }
            }
            for (destination, claim_check) in &binding.claim_checks {
                if !PublishRequest::valid_topic(destination)
                    || !claim_check.validate(binding.max_bytes, false)
                {
                    return Err(KafkaMessagingError::configuration());
                }
            }
            let mut all_loopback = true;
            for server in &binding.bootstrap_servers {
                let (host, _) = KafkaBinding::parse_bootstrap_server(server)?;
                all_loopback &= host
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback());
            }
            if matches!(binding.security, KafkaSecurity::Plaintext) && !all_loopback {
                return Err(KafkaMessagingError::auth());
            }
            match &binding.security {
                KafkaSecurity::Plaintext | KafkaSecurity::Tls { .. } => {}
                KafkaSecurity::SaslTls {
                    username_handle,
                    password_handle,
                    ca_pem_handle,
                    ..
                } => {
                    SecretHandle::parse(username_handle)?;
                    SecretHandle::parse(password_handle)?;
                    if let Some(handle) = ca_pem_handle {
                        SecretHandle::parse(handle)?;
                    }
                }
            }
            if let KafkaSecurity::Tls {
                ca_pem_handle: Some(handle),
            } = &binding.security
            {
                SecretHandle::parse(handle)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct PublishRequest {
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

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct PublishBatchRequest {
    resource: String,
    messages: Vec<PublishBatchItem>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
struct PublishBatchItem {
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

impl PublishBatchItem {
    fn into_request(self, resource: &str) -> PublishRequest {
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

#[derive(Clone)]
struct ProducerPool {
    producer: KafkaProducer,
    context: KafkaClientContext,
    in_flight: Arc<Semaphore>,
    queued_bytes: Arc<Semaphore>,
    round_robin: Arc<AtomicU64>,
    delivery_timeout_ms: u64,
}

impl ProducerPool {
    async fn authorize_current_brokers(
        &self,
        egress: &dyn EgressAuthorizer,
    ) -> Result<(), OperatorError> {
        let producer = self.producer.clone();
        let timeout = Duration::from_millis(self.delivery_timeout_ms);
        let brokers = TaskSpawnBlocking(move || {
            let metadata = producer
                .client()
                .fetch_metadata(None, timeout)
                .map_err(|error| KafkaMessagingError::map_connect(&error))?;
            if metadata.brokers().len() > MAX_KAFKA_BROKERS {
                return Err(KafkaMessagingError::egress());
            }
            Ok::<_, OperatorError>(
                metadata
                    .brokers()
                    .iter()
                    .map(|broker| (broker.host().to_owned(), broker.port()))
                    .collect::<Vec<_>>(),
            )
        })
        .await
        .map_err(|_| KafkaMessagingError::timeout())??;
        KafkaMessagingProvider::authorize_brokers(egress, &self.context, &brokers).await
    }

    fn supervise_delivery<F, T>(
        delivery: F,
        producer: Option<KafkaProducer>,
        in_flight: OwnedSemaphorePermit,
        bytes: OwnedSemaphorePermit,
    ) -> JoinHandle<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        tokio::spawn(async move {
            let result = delivery.await;
            drop(producer);
            drop(in_flight);
            drop(bytes);
            result
        })
    }

    async fn validate_destination(&self, topic: String) -> Result<i32, OperatorError> {
        let producer = self.producer.clone();
        let timeout = Duration::from_millis(self.delivery_timeout_ms);
        TaskSpawnBlocking(move || {
            let metadata = producer
                .client()
                .fetch_metadata(Some(&topic), timeout)
                .map_err(|error| KafkaMessagingError::map_connect(&error))?;
            let destination = metadata
                .topics()
                .iter()
                .find(|candidate| candidate.name() == topic)
                .ok_or_else(KafkaMessagingError::destination_not_found)?;
            match destination.error() {
                Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART) => {
                    return Err(KafkaMessagingError::destination_not_found());
                }
                Some(RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED) => {
                    return Err(KafkaMessagingError::authorization());
                }
                Some(_) => return Err(KafkaMessagingError::timeout()),
                None if destination.partitions().is_empty() => {
                    return Err(KafkaMessagingError::destination_not_found());
                }
                None => {}
            }
            let partition_count = i32::try_from(destination.partitions().len())
                .map_err(|_| KafkaMessagingError::destination_not_found())?;
            Ok(partition_count)
        })
        .await
        .map_err(|_| KafkaMessagingError::timeout())?
    }

    async fn publish(
        &self,
        request: PublishRequest,
        payload: Vec<u8>,
        in_flight: OwnedSemaphorePermit,
        bytes: OwnedSemaphorePermit,
    ) -> Result<Value, OperatorError> {
        let key = request.key.as_deref().unwrap_or(&request.effect_key);
        let mut headers = OwnedHeaders::new();
        for (name, value) in &request.headers {
            headers = headers.insert(Header {
                key: name,
                value: Some(value.as_str()),
            });
        }
        headers = headers.insert(Header {
            key: EFFECT_HEADER,
            value: Some(request.effect_key.as_str()),
        });
        let mut record = FutureRecord::to(&request.destination)
            .key(key)
            .payload(payload.as_slice())
            .headers(headers)
            .timestamp(ProducerPool::now_ms());
        record.partition = request.partition;
        let delivery = match self.producer.send_result(record) {
            Ok(delivery) => delivery,
            Err((error, _record)) => return Err(KafkaMessagingError::map_enqueue(&error)),
        };
        let effect_key = request.effect_key.clone();
        let topic = request.destination.clone();
        let supervised_delivery = async move {
            match delivery.await {
                Ok(Ok(delivery)) => {
                    let timestamp_ms = match delivery.timestamp {
                        Timestamp::CreateTime(value) | Timestamp::LogAppendTime(value) => {
                            value.max(0)
                        }
                        Timestamp::NotAvailable => ProducerPool::now_ms(),
                    };
                    Ok(json!({
                        "topic": topic,
                        "partition": delivery.partition,
                        "offset": delivery.offset,
                        "timestampMs": timestamp_ms,
                        "effectKey": effect_key,
                    }))
                }
                Ok(Err((error, _message))) => {
                    Err(KafkaMessagingError::map_delivery(&error, &effect_key))
                }
                Err(_) => Err(KafkaMessagingError::uncertain(&effect_key)),
            }
        };
        let task = ProducerPool::supervise_delivery(
            supervised_delivery,
            Some(self.producer.clone()),
            in_flight,
            bytes,
        );
        task.await
            .map_err(|_| KafkaMessagingError::uncertain(&request.effect_key))?
    }

    async fn publish_batch(
        &self,
        requests: Vec<PublishRequest>,
        payloads: Vec<Vec<u8>>,
        preflight_failures: Vec<Option<OperatorError>>,
        in_flight: OwnedSemaphorePermit,
        bytes: OwnedSemaphorePermit,
    ) -> Result<Value, OperatorError> {
        let mut results = vec![Value::Null; requests.len()];
        let mut pending = Vec::with_capacity(requests.len());
        let effect_keys = requests
            .iter()
            .map(|request| request.effect_key.clone())
            .collect::<Vec<_>>();
        for (index, (request, payload)) in requests.into_iter().zip(payloads).enumerate() {
            if let Some(error) = preflight_failures[index].as_ref() {
                results[index] = Self::batch_failure(index, &request.effect_key, &error.clone());
                continue;
            }
            let key = request.key.as_deref().unwrap_or(&request.effect_key);
            let mut headers = OwnedHeaders::new();
            for (name, value) in &request.headers {
                headers = headers.insert(Header {
                    key: name,
                    value: Some(value.as_str()),
                });
            }
            headers = headers.insert(Header {
                key: EFFECT_HEADER,
                value: Some(request.effect_key.as_str()),
            });
            let mut record = FutureRecord::to(&request.destination)
                .key(key)
                .payload(payload.as_slice())
                .headers(headers)
                .timestamp(ProducerPool::now_ms());
            record.partition = request.partition;
            let effect_key = request.effect_key.clone();
            let topic = request.destination.clone();
            match self.producer.send_result(record) {
                Ok(delivery) => pending.push((index, effect_key, topic, delivery)),
                Err((error, _record)) => {
                    let error = KafkaMessagingError::map_enqueue(&error);
                    results[index] = Self::batch_failure(index, &effect_key, &error);
                }
            }
        }

        let producer = self.producer.clone();
        let task = tokio::spawn(async move {
            for (index, effect_key, topic, delivery) in pending {
                let result = match delivery.await {
                    Ok(Ok(delivery)) => {
                        let timestamp_ms = match delivery.timestamp {
                            Timestamp::CreateTime(value) | Timestamp::LogAppendTime(value) => {
                                value.max(0)
                            }
                            Timestamp::NotAvailable => ProducerPool::now_ms(),
                        };
                        json!({
                            "index": index,
                            "effectKey": effect_key.clone(),
                            "receipt": {
                                "topic": topic,
                                "partition": delivery.partition,
                                "offset": delivery.offset,
                                "timestampMs": timestamp_ms,
                                "effectKey": effect_key,
                            }
                        })
                    }
                    Ok(Err((error, _message))) => Self::batch_failure(
                        index,
                        &effect_key,
                        &KafkaMessagingError::map_delivery(&error, &effect_key),
                    ),
                    Err(_) => Self::batch_failure(
                        index,
                        &effect_key,
                        &KafkaMessagingError::uncertain(&effect_key),
                    ),
                };
                results[index] = result;
            }
            drop(producer);
            drop(in_flight);
            drop(bytes);
            json!({"results": results})
        });
        task.await
            .map_err(|_| KafkaMessagingError::uncertain_batch(&effect_keys))
    }

    fn batch_failure(index: usize, effect_key: &str, error: &OperatorError) -> Value {
        json!({
            "index": index,
            "effectKey": effect_key,
            "error": {
                "code": error.code,
                "message": error.message,
                "kind": error.kind,
            }
        })
    }
}

pub struct KafkaMessagingProvider {
    instance_id: String,
    settings: KafkaMessagingSettings,
    secrets: Arc<dyn SecretHandleResolver>,
    egress: Arc<dyn EgressAuthorizer>,
    artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    producers: Mutex<BTreeMap<String, ProducerPool>>,
    producer_initialization: Mutex<()>,
    consumers: Mutex<BTreeMap<(String, String), Arc<ConsumerSession>>>,
    consumer_initialization: Mutex<()>,
    catalog: CapabilityProviderCatalog,
}

impl KafkaMessagingProvider {
    pub fn configured(
        settings: Value,
        secrets: Arc<dyn SecretHandleResolver>,
        egress: Arc<dyn EgressAuthorizer>,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> Result<Self, OperatorError> {
        let settings = KafkaMessagingSettings::from_value(settings)?;
        Ok(Self {
            instance_id: uuid::Uuid::new_v4().simple().to_string(),
            settings,
            secrets,
            egress,
            artifacts,
            producers: Mutex::new(BTreeMap::new()),
            producer_initialization: Mutex::new(()),
            consumers: Mutex::new(BTreeMap::new()),
            consumer_initialization: Mutex::new(()),
            catalog: KafkaMessagingProvider::capability_catalog()
                .map_err(|_| KafkaMessagingError::configuration())?,
        })
    }

    fn inline_payload_size(value: &Value, max_bytes: usize) -> Result<usize, OperatorError> {
        let mut writer = BoundedSizeWriter {
            written: 0,
            limit: max_bytes,
            exceeded: false,
        };
        match serde_json::to_writer(&mut writer, value) {
            Ok(()) => Ok(writer.written),
            Err(_) if writer.exceeded => Err(KafkaMessagingError::payload_too_large()),
            Err(_) => Err(KafkaMessagingError::invalid_request()),
        }
    }

    pub fn into_capability_provider(
        self: Arc<Self>,
    ) -> Result<CapabilityInvokerProvider, ConnectorError> {
        CapabilityInvokerProvider::new(self.catalog.clone(), self)
    }

    async fn producer(&self, resource: &str) -> Result<ProducerPool, OperatorError> {
        let egress = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        if let Some(pool) = self.cached_pool(resource).await {
            pool.authorize_current_brokers(egress.as_ref()).await?;
            return Ok(pool);
        }
        let _initialization = self.producer_initialization.lock().await;
        if let Some(pool) = self.cached_pool(resource).await {
            pool.authorize_current_brokers(egress.as_ref()).await?;
            return Ok(pool);
        }
        let binding = self
            .settings
            .bindings
            .get(resource)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let context = KafkaClientContext::default();
        let mut client_config = self
            .client_config(binding, egress.as_ref(), &context)
            .await?;
        client_config
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("max.in.flight.requests.per.connection", "5")
            .set("allow.auto.create.topics", "false")
            .set(
                "message.max.bytes",
                binding.max_bytes.max(MIN_RDKAFKA_MESSAGE_BYTES).to_string(),
            )
            .set(
                "queue.buffering.max.messages",
                binding.max_in_flight.to_string(),
            )
            .set(
                "queue.buffering.max.kbytes",
                binding.max_in_flight_bytes.div_ceil(1024).to_string(),
            )
            .set(
                "message.timeout.ms",
                binding.delivery_timeout_ms.to_string(),
            );
        let producer: KafkaProducer = client_config
            .clone()
            .create_with_context(context.clone())
            .map_err(|_| KafkaMessagingError::configuration())?;
        let pool = ProducerPool {
            producer,
            context,
            in_flight: Arc::new(Semaphore::new(binding.max_in_flight)),
            queued_bytes: Arc::new(Semaphore::new(binding.max_in_flight_bytes)),
            round_robin: Arc::new(AtomicU64::new(0)),
            delivery_timeout_ms: binding.delivery_timeout_ms,
        };
        pool.authorize_current_brokers(egress.as_ref()).await?;
        let mut producers = self.producers.lock().await;
        if let Some(existing) = producers.get(resource) {
            return Ok(existing.clone());
        }
        producers.insert(resource.to_owned(), pool.clone());
        Ok(pool)
    }

    async fn cached_pool(&self, resource: &str) -> Option<ProducerPool> {
        self.producers.lock().await.get(resource).cloned()
    }

    async fn consumer_session(
        &self,
        resource: &str,
        subscription: &str,
    ) -> Result<Arc<ConsumerSession>, OperatorError> {
        let key = (resource.to_owned(), subscription.to_owned());
        let binding = self
            .settings
            .bindings
            .get(resource)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let subscription_binding = binding
            .subscriptions
            .get(subscription)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let egress = self
            .egress
            .snapshot_for_invocation()
            .unwrap_or_else(|| Arc::clone(&self.egress));
        let broker_timeout = Duration::from_millis(binding.delivery_timeout_ms);
        if let Some(session) = self.consumers.lock().await.get(&key).cloned() {
            Self::authorize_consumer_brokers(
                Arc::clone(&session.consumer),
                egress.as_ref(),
                &session.context,
                broker_timeout,
            )
            .await?;
            return Ok(session);
        }
        let _initialization = self.consumer_initialization.lock().await;
        if let Some(session) = self.consumers.lock().await.get(&key).cloned() {
            Self::authorize_consumer_brokers(
                Arc::clone(&session.consumer),
                egress.as_ref(),
                &session.context,
                broker_timeout,
            )
            .await?;
            return Ok(session);
        }
        let context = KafkaClientContext::default();
        let mut config = self
            .client_config(binding, egress.as_ref(), &context)
            .await?;
        config
            .set("group.id", &subscription_binding.group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .set(
                "message.max.bytes",
                binding
                    .max_consume_bytes
                    .max(MIN_RDKAFKA_MESSAGE_BYTES)
                    .to_string(),
            )
            .set(
                "fetch.max.bytes",
                binding
                    .max_consume_bytes
                    .max(MIN_RDKAFKA_MESSAGE_BYTES)
                    .to_string(),
            )
            .set(
                "max.partition.fetch.bytes",
                binding
                    .max_consume_bytes
                    .max(MIN_RDKAFKA_MESSAGE_BYTES)
                    .to_string(),
            );
        let consumer: KafkaStreamConsumer = config
            .create_with_context(context.clone())
            .map_err(|_| KafkaMessagingError::configuration())?;
        let consumer = Arc::new(consumer);
        Self::authorize_consumer_brokers(
            Arc::clone(&consumer),
            egress.as_ref(),
            &context,
            broker_timeout,
        )
        .await?;
        consumer
            .subscribe(&[&subscription_binding.topic])
            .map_err(|error| KafkaMessagingError::map_connect(&error))?;
        let session = Arc::new(ConsumerSession {
            id: uuid::Uuid::new_v4().simple().to_string(),
            resource: resource.to_owned(),
            subscription: subscription.to_owned(),
            consumer,
            context,
            state: Mutex::new(ConsumerState::new(
                binding.max_in_flight,
                binding.max_in_flight_bytes,
            )),
            window: Mutex::new(()),
            acknowledgements: Mutex::new(()),
            rewinds: Arc::new(RewindStatus::default()),
        });
        self.consumers
            .lock()
            .await
            .insert(key, Arc::clone(&session));
        Ok(session)
    }

    async fn authorize_consumer_brokers(
        consumer: Arc<KafkaStreamConsumer>,
        egress: &dyn EgressAuthorizer,
        context: &KafkaClientContext,
        timeout: Duration,
    ) -> Result<(), OperatorError> {
        let metadata_consumer = Arc::clone(&consumer);
        let metadata =
            TaskSpawnBlocking(move || metadata_consumer.client().fetch_metadata(None, timeout))
                .await
                .map_err(|_| KafkaMessagingError::timeout())?;
        let metadata = match metadata {
            Ok(metadata) => metadata,
            Err(error) => {
                if let Ok(Err(consumer_error)) =
                    TimeTimeout(Duration::from_secs(1), consumer.recv()).await
                    && KafkaMessagingError::is_authentication_failure(&consumer_error)
                {
                    return Err(KafkaMessagingError::auth());
                }
                return Err(KafkaMessagingError::map_connect(&error));
            }
        };
        if metadata.brokers().len() > MAX_KAFKA_BROKERS {
            return Err(KafkaMessagingError::egress());
        }
        let brokers = metadata
            .brokers()
            .iter()
            .map(|broker| (broker.host().to_owned(), broker.port()))
            .collect::<Vec<_>>();
        Self::authorize_brokers(egress, context, &brokers).await
    }

    async fn consume_window(&self, value: Value) -> Result<Value, OperatorError> {
        let config: ConsumeWindowConfig =
            from_value(value).map_err(|_| KafkaMessagingError::invalid_request())?;
        config.validate()?;
        let resource = self
            .settings
            .bindings
            .iter()
            .find(|(_, binding)| binding.subscriptions.contains_key(&config.subscription))
            .map(|(resource, _)| resource.as_str())
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let session = self
            .consumer_session(resource, &config.subscription)
            .await?;
        self.read_window(session, config).await
    }

    async fn read_window(
        &self,
        session: Arc<ConsumerSession>,
        config: ConsumeWindowConfig,
    ) -> Result<Value, OperatorError> {
        let _window = session.window.lock().await;
        session.rewinds.wait().await;
        let binding = self
            .settings
            .bindings
            .get(&session.resource)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        binding
            .subscriptions
            .get(&session.subscription)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let now = TimeInstant::now();
        let expired = session.state.lock().await.leases.expire(now);
        if !expired.is_empty() {
            let mut offsets = BTreeMap::<(String, i32), i64>::new();
            for record in expired {
                offsets
                    .entry((record.receipt.topic, record.receipt.partition))
                    .and_modify(|offset| *offset = (*offset).min(record.receipt.offset))
                    .or_insert(record.receipt.offset);
            }
            let consumer = Arc::clone(&session.consumer);
            let timeout = Duration::from_millis(binding.delivery_timeout_ms);
            TaskSpawnBlocking(move || {
                for ((topic, partition), offset) in offsets {
                    consumer
                        .seek(&topic, partition, Offset::Offset(offset), timeout)
                        .map_err(KafkaMessagingError::map_consume)?;
                }
                Ok::<_, OperatorError>(())
            })
            .await
            .map_err(|_| KafkaMessagingError::timeout())??;
        }
        let snapshot = {
            let state = session.state.lock().await;
            (state.leases.active_count(), state.leases.active_bytes())
        };
        if snapshot.0 >= binding.max_in_flight || snapshot.1 >= binding.max_in_flight_bytes {
            Self::pause_consumer(Arc::clone(&session.consumer)).await?;
            return Err(KafkaMessagingError::backpressure());
        }
        Self::resume_consumer(Arc::clone(&session.consumer)).await?;
        let mut rewind =
            ReadWindowGuard::new(Arc::clone(&session.consumer), Arc::clone(&session.rewinds));
        let mut raw_messages = Vec::with_capacity(config.max_messages.min(binding.max_in_flight));
        let mut overflow = None;
        let mut bytes = 0_usize;
        let deadline = TimeInstant::now() + Duration::from_millis(config.max_wait_ms);
        loop {
            if raw_messages.len() >= config.max_messages || bytes >= config.max_bytes {
                break;
            }
            let pending = session.state.lock().await.pending.take();
            let message = match pending {
                Some(message) => message,
                None => {
                    let remaining = deadline.saturating_duration_since(TimeInstant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    match TimeTimeout(remaining, session.consumer.recv()).await {
                        Ok(Ok(message)) => {
                            let raw = PendingMessage {
                                topic: message.topic().to_owned(),
                                partition: message.partition(),
                                offset: message.offset(),
                                payload: message.payload().unwrap_or_default().to_vec(),
                                headers: Self::message_headers(&message),
                            };
                            drop(message);
                            raw
                        }
                        Ok(Err(error)) => return Err(KafkaMessagingError::map_consume(error)),
                        Err(_) => break,
                    }
                }
            };
            rewind.track(&message);
            if message.payload.len() > binding.max_consume_bytes {
                if raw_messages.is_empty() {
                    let (topic, partition, offset) =
                        (message.topic.clone(), message.partition, message.offset);
                    session.state.lock().await.pending = Some(message);
                    rewind.untrack(&topic, partition, offset);
                    rewind.disarm();
                    return Err(KafkaMessagingError::payload_too_large());
                }
                overflow = Some(message);
                break;
            }
            let next_bytes = bytes.saturating_add(message.payload.len());
            if next_bytes > config.max_bytes {
                if raw_messages.is_empty() {
                    let (topic, partition, offset) =
                        (message.topic.clone(), message.partition, message.offset);
                    session.state.lock().await.pending = Some(message);
                    rewind.untrack(&topic, partition, offset);
                    rewind.disarm();
                    return Err(KafkaMessagingError::window_limit());
                }
                overflow = Some(message);
                break;
            }
            let (active, active_bytes) = {
                let state = session.state.lock().await;
                (state.leases.active_count(), state.leases.active_bytes())
            };
            if active.saturating_add(raw_messages.len()).saturating_add(1) > binding.max_in_flight
                || active_bytes
                    .saturating_add(bytes)
                    .saturating_add(message.payload.len())
                    > binding.max_in_flight_bytes
            {
                overflow = Some(message);
                Self::pause_consumer(Arc::clone(&session.consumer)).await?;
                if raw_messages.is_empty() {
                    let pending = overflow
                        .take()
                        .ok_or_else(KafkaMessagingError::configuration)?;
                    let (topic, partition, offset) =
                        (pending.topic.clone(), pending.partition, pending.offset);
                    session.state.lock().await.pending = Some(pending);
                    rewind.untrack(&topic, partition, offset);
                    rewind.disarm();
                    return Err(KafkaMessagingError::backpressure());
                }
                break;
            }
            bytes = next_bytes;
            raw_messages.push(message);
        }
        let lease_expiry = TimeInstant::now() + Duration::from_millis(config.lease_ms);
        let epoch_expiry = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .saturating_add(config.lease_ms as u128)
            .min(u64::MAX as u128) as u64;
        let mut window = Vec::with_capacity(raw_messages.len());
        let mut resolved_bytes = 0_usize;
        for raw in &raw_messages {
            let mut headers = raw.headers.clone();
            let marker = headers.remove("flektor-claim-check");
            if marker.as_deref().is_some_and(|value| value != "v1") {
                rewind.rewind().await;
                return Err(claim_check_unresolved_error());
            }
            let claim_config = binding.claim_checks.get(&raw.topic);
            let has_envelope = has_flektor_envelope(&raw.payload);
            let (payload_bytes, claim_checked) = if marker.is_some() || has_envelope {
                let Some(claim_config) = claim_config else {
                    rewind.rewind().await;
                    return Err(claim_check_unresolved_error());
                };
                let reference = match decode_flektor(&raw.payload) {
                    Ok(Some(reference)) => reference,
                    _ => {
                        rewind.rewind().await;
                        return Err(claim_check_unresolved_error());
                    }
                };
                let payload_bytes = match resolve_flektor_payload(
                    claim_config,
                    &raw.topic,
                    &reference,
                    self.secrets.as_ref(),
                    &self.egress,
                )
                .await
                {
                    Ok(payload_bytes) => payload_bytes,
                    Err(error) => {
                        rewind.rewind().await;
                        return Err(error);
                    }
                };
                (payload_bytes, true)
            } else {
                (raw.payload.clone(), false)
            };
            let resolved_limit = claim_config
                .map(|config| config.max_resolved_bytes)
                .unwrap_or(binding.max_consume_bytes)
                .min(binding.max_consume_bytes);
            if payload_bytes.len() > resolved_limit {
                rewind.rewind().await;
                return Err(if claim_checked {
                    claim_check_too_large_error()
                } else {
                    KafkaMessagingError::payload_too_large()
                });
            }
            resolved_bytes = resolved_bytes.saturating_add(payload_bytes.len());
            if resolved_bytes > config.max_bytes {
                rewind.rewind().await;
                return Err(KafkaMessagingError::window_limit());
            }
            let payload = match self
                .message_payload(&payload_bytes, binding.max_consume_bytes)
                .await
            {
                Ok(payload) => payload,
                Err(error) => {
                    rewind.rewind().await;
                    return Err(error);
                }
            };
            let receipt_id = format!(
                "{}:{}:{}",
                self.instance_id,
                session.id,
                uuid::Uuid::new_v4().simple()
            );
            let receipt = ConsumeReceipt {
                receipt_id,
                topic: raw.topic.clone(),
                partition: raw.partition,
                offset: raw.offset,
                lease_expires_at: epoch_expiry,
                delivery_id: format!(
                    "{}:{}:{}:{}",
                    config.subscription, raw.topic, raw.partition, raw.offset
                ),
                attempt: 0,
                ack: match config.ack_mode {
                    AckMode::Explicit => AckStrength::Strong,
                    AckMode::OnSuccess => AckStrength::Weak,
                },
            };
            window.push(WindowMessage {
                consumed: ConsumedMessage {
                    receipt,
                    payload,
                    headers,
                },
                expires_at: lease_expiry,
                payload_bytes: payload_bytes.len(),
            });
        }
        let active_bytes = session.state.lock().await.leases.active_bytes();
        if active_bytes.saturating_add(resolved_bytes) > binding.max_in_flight_bytes {
            rewind.rewind().await;
            return Err(KafkaMessagingError::backpressure());
        }
        {
            let mut state = session.state.lock().await;
            if !state.offsets.can_register(&raw_messages) {
                return Err(KafkaMessagingError::backpressure());
            }
            for item in &mut window {
                state
                    .offsets
                    .register(
                        &item.consumed.receipt.topic,
                        item.consumed.receipt.partition,
                        item.consumed.receipt.offset,
                    )
                    .map_err(|_| KafkaMessagingError::backpressure())?;
                state
                    .leases
                    .issue(
                        &config.subscription,
                        item.consumed.receipt.clone(),
                        item.expires_at,
                        item.payload_bytes,
                    )
                    .map_err(|_| KafkaMessagingError::backpressure())?;
                if let Some(active) = state.leases.receipt(&item.consumed.receipt.receipt_id) {
                    item.consumed.receipt.attempt = active.attempt;
                }
            }
            if let Some(pending) = overflow.take() {
                let topic = pending.topic.clone();
                let partition = pending.partition;
                let offset = pending.offset;
                state.pending = Some(pending);
                rewind.untrack(&topic, partition, offset);
            }
        }
        let output = json!({
            "messages": window.iter().map(|item| &item.consumed).collect::<Vec<_>>()
        });
        rewind.disarm();
        if config.ack_mode == AckMode::OnSuccess && !window.is_empty() {
            self.acknowledge_receipts(
                &session,
                &window
                    .iter()
                    .map(|item| item.consumed.receipt.clone())
                    .collect::<Vec<_>>(),
            )
            .await?;
        }
        if session.state.lock().await.leases.active_count() >= binding.max_in_flight {
            Self::pause_consumer(Arc::clone(&session.consumer)).await?;
        }
        Ok(output)
    }

    fn message_headers(message: &MessageBorrowedMessage<'_>) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        let mut names = BTreeSet::new();
        let mut total_bytes = 0_usize;
        if let Some(raw_headers) = message.headers() {
            for index in 0..raw_headers.count() {
                let header = raw_headers.get(index);
                let name = header.key;
                if name == "flektor-claim-check" {
                    if let Some(value) = header
                        .value
                        .filter(|value| value.len() <= 16)
                        .and_then(|value| StrFromUtf8(value).ok())
                        && !headers.contains_key(name)
                    {
                        headers.insert(name.to_owned(), value.to_owned());
                    }
                    continue;
                }
                if name.is_empty()
                    || name.len() > MAX_APPLICATION_HEADER_NAME_BYTES
                    || name.to_ascii_lowercase().starts_with("flektor-")
                    || !name.bytes().all(|byte| {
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
                    || !names.insert(name.to_ascii_lowercase())
                    || names.len() > MAX_APPLICATION_HEADERS
                {
                    continue;
                }
                if let Some(value) = header.value
                    && value.len() <= MAX_APPLICATION_HEADER_VALUE_BYTES
                    && let Some(next_total) = total_bytes
                        .checked_add(name.len())
                        .and_then(|bytes| bytes.checked_add(value.len()))
                    && next_total <= MAX_APPLICATION_HEADER_BYTES
                    && let Ok(value) = StrFromUtf8(value)
                {
                    total_bytes = next_total;
                    headers.insert(name.to_owned(), value.to_owned());
                }
            }
        }
        headers
    }

    async fn message_payload(
        &self,
        payload: &[u8],
        max_bytes: usize,
    ) -> Result<PayloadRef, OperatorError> {
        if payload.len() > max_bytes {
            return Err(KafkaMessagingError::payload_too_large());
        }
        if payload.len() <= INLINE_MAX_BYTES {
            if let Ok(value) = serde_json::from_slice::<Value>(payload) {
                return Ok(PayloadRef::Inline { value });
            }
            let encoded = json!({"encoding":"base64","data": BASE64.encode(payload)});
            if Self::inline_payload_size(&encoded, INLINE_MAX_BYTES).is_ok() {
                return Ok(PayloadRef::Inline { value: encoded });
            }
        }
        let store = self
            .artifacts
            .as_ref()
            .ok_or_else(KafkaMessagingError::artifact_unavailable)?;
        let mut hash = Sha256::new();
        hash.update(payload);
        let digest = format!("sha256:{}", hex::encode(hash.finalize()));
        let session = store
            .begin_upload(
                Some("application/octet-stream".into()),
                Some(payload.len() as u64),
            )
            .await
            .map_err(|_| KafkaMessagingError::artifact_unavailable())?;
        let mut upload = ArtifactUploadGuard::new(Arc::clone(store), session);
        if store.write_part(upload.session(), payload).await.is_err() {
            upload.abort().await;
            return Err(KafkaMessagingError::artifact_unavailable());
        }
        let reference = match store.finish_upload(upload.session(), Some(&digest)).await {
            Ok(reference) => {
                upload.disarm();
                reference
            }
            Err(_) => {
                upload.abort().await;
                return Err(KafkaMessagingError::artifact_unavailable());
            }
        };
        match &reference {
            PayloadRef::Artifact {
                digest: stored_digest,
                size_bytes,
                media_type,
                ..
            } if stored_digest == &digest
                && *size_bytes == payload.len() as u64
                && media_type.as_deref() == Some("application/octet-stream") =>
            {
                Ok(reference)
            }
            _ => Err(KafkaMessagingError::integrity()),
        }
    }

    async fn pause_consumer(consumer: Arc<KafkaStreamConsumer>) -> Result<(), OperatorError> {
        TaskSpawnBlocking(move || {
            let assignment = consumer
                .assignment()
                .map_err(KafkaMessagingError::map_consume)?;
            if assignment.count() > 0 {
                consumer
                    .pause(&assignment)
                    .map_err(KafkaMessagingError::map_consume)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| KafkaMessagingError::timeout())?
    }

    async fn resume_consumer(consumer: Arc<KafkaStreamConsumer>) -> Result<(), OperatorError> {
        TaskSpawnBlocking(move || {
            let assignment = consumer
                .assignment()
                .map_err(KafkaMessagingError::map_consume)?;
            if assignment.count() > 0 {
                consumer
                    .resume(&assignment)
                    .map_err(KafkaMessagingError::map_consume)?;
            }
            Ok(())
        })
        .await
        .map_err(|_| KafkaMessagingError::timeout())?
    }

    async fn acknowledge(&self, value: Value) -> Result<Value, OperatorError> {
        let config: AckConfig =
            from_value(value).map_err(|_| KafkaMessagingError::invalid_request())?;
        config.validate()?;
        let mut report = AckReport {
            acknowledged: 0,
            committed_offsets: Vec::new(),
        };
        for receipt in &config.receipts {
            let session = self.session_for_receipt(&receipt.receipt_id).await?;
            let offsets = self
                .acknowledge_receipts(&session, SliceFromRef(receipt))
                .await?;
            report.acknowledged += 1;
            for offset in offsets {
                if let Some(existing) = report.committed_offsets.iter_mut().find(|existing| {
                    existing.topic == offset.topic && existing.partition == offset.partition
                }) {
                    existing.next_offset = existing.next_offset.max(offset.next_offset);
                } else {
                    report.committed_offsets.push(offset);
                }
            }
        }
        serde_json::to_value(report).map_err(|_| KafkaMessagingError::invalid_request())
    }

    async fn session_for_receipt(
        &self,
        receipt_id: &str,
    ) -> Result<Arc<ConsumerSession>, OperatorError> {
        let mut parts = receipt_id.split(':');
        let instance_id = parts.next();
        let session_id = parts.next();
        if instance_id != Some(self.instance_id.as_str())
            || session_id.is_none()
            || parts.next().is_none()
        {
            return Err(KafkaMessagingError::lease_unknown());
        }
        self.consumers
            .lock()
            .await
            .values()
            .find(|session| session.id == session_id.unwrap_or_default())
            .cloned()
            .ok_or_else(KafkaMessagingError::lease_unknown)
    }

    async fn acknowledge_receipts(
        &self,
        session: &Arc<ConsumerSession>,
        receipts: &[ConsumeReceipt],
    ) -> Result<Vec<CommittedOffset>, OperatorError> {
        let _acknowledgements = session.acknowledgements.lock().await;
        let mut candidates = BTreeMap::<(String, i32), PartitionCommit>::new();
        {
            let mut state = session.state.lock().await;
            for receipt in receipts {
                let acknowledgement = state
                    .leases
                    .acknowledge(&receipt.receipt_id, TimeInstant::now())
                    .map_err(KafkaMessagingError::map_lease)?;
                match acknowledgement {
                    LeaseAcknowledgement::Active(active) if active == *receipt => {
                        state.leases.complete_ack(&receipt.receipt_id);
                    }
                    LeaseAcknowledgement::Active(_) => {
                        return Err(KafkaMessagingError::lease_unknown());
                    }
                    LeaseAcknowledgement::AlreadyAcknowledged => {}
                }
                if let Some(commit) =
                    state
                        .offsets
                        .acknowledge(&receipt.topic, receipt.partition, receipt.offset)
                {
                    candidates.insert((commit.topic.clone(), commit.partition), commit);
                }
            }
        }
        let mut committed = Vec::with_capacity(candidates.len());
        for (_, candidate) in candidates {
            let consumer = Arc::clone(&session.consumer);
            let commit = candidate.clone();
            let result = TaskSpawnBlocking(move || {
                let mut offsets = TopicPartitionList::new();
                offsets.add_partition_offset(
                    &commit.topic,
                    commit.partition,
                    Offset::Offset(commit.next_offset),
                )?;
                consumer.commit(&offsets, CommitMode::Sync)
            })
            .await
            .map_err(|_| KafkaMessagingError::timeout())?;
            if let Err(error) = result {
                let assignment = session.consumer.assignment();
                if assignment.as_ref().is_ok_and(|assignment| {
                    !assignment.elements().iter().any(|entry| {
                        entry.topic() == candidate.topic && entry.partition() == candidate.partition
                    })
                }) {
                    let mut state = session.state.lock().await;
                    state
                        .leases
                        .revoke_partition(&candidate.topic, candidate.partition);
                    for receipt in receipts.iter().filter(|receipt| {
                        receipt.topic == candidate.topic && receipt.partition == candidate.partition
                    }) {
                        state.leases.mark_rebalanced(&receipt.receipt_id);
                    }
                    return Err(KafkaMessagingError::rebalanced());
                }
                return Err(KafkaMessagingError::map_commit(&error));
            }
            let mut state = session.state.lock().await;
            state.offsets.commit_succeeded(&candidate);
            committed.push(CommittedOffset {
                topic: candidate.topic,
                partition: candidate.partition,
                next_offset: candidate.next_offset,
            });
        }
        Self::resume_consumer(Arc::clone(&session.consumer)).await?;
        Ok(committed)
    }

    async fn client_config(
        &self,
        binding: &KafkaBinding,
        egress: &dyn EgressAuthorizer,
        context: &KafkaClientContext,
    ) -> Result<ClientConfig, OperatorError> {
        let mut authorized = Vec::with_capacity(binding.bootstrap_servers.len());
        for server in &binding.bootstrap_servers {
            let (host, port) = KafkaBinding::parse_bootstrap_server(server)?;
            let url = Url::parse(&format!("kafka://{}:{port}/", Self::url_host(&host)))
                .map_err(|_| KafkaMessagingError::egress())?;
            let authorized_url = egress
                .authorize(EgressRequest::new(url, "CONNECT"))
                .await
                .map_err(|_| KafkaMessagingError::egress())?;
            context
                .pin(&host, port, authorized_url.addresses())
                .map_err(|_| KafkaMessagingError::egress())?;
            authorized.push(format!("{host}:{port}"));
        }
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", authorized.join(","))
            .set("allow.auto.create.topics", "false")
            .set("socket.timeout.ms", binding.delivery_timeout_ms.to_string())
            .set("broker.address.ttl", "0");
        match &binding.security {
            KafkaSecurity::Plaintext => {
                config.set("security.protocol", "plaintext");
            }
            KafkaSecurity::Tls { ca_pem_handle } => {
                config
                    .set("security.protocol", "ssl")
                    .set("ssl.endpoint.identification.algorithm", "https");
                if let Some(handle) = ca_pem_handle {
                    KafkaMessagingProvider::set_secret(
                        &mut config,
                        "ssl.ca.pem",
                        handle,
                        self.secrets.as_ref(),
                    )?;
                }
            }
            KafkaSecurity::SaslTls {
                mechanism,
                username_handle,
                password_handle,
                ca_pem_handle,
            } => {
                config
                    .set("security.protocol", "sasl_ssl")
                    .set("ssl.endpoint.identification.algorithm", "https")
                    .set("sasl.mechanism", mechanism.as_config());
                KafkaMessagingProvider::set_secret(
                    &mut config,
                    "sasl.username",
                    username_handle,
                    self.secrets.as_ref(),
                )?;
                KafkaMessagingProvider::set_secret(
                    &mut config,
                    "sasl.password",
                    password_handle,
                    self.secrets.as_ref(),
                )?;
                if let Some(handle) = ca_pem_handle {
                    KafkaMessagingProvider::set_secret(
                        &mut config,
                        "ssl.ca.pem",
                        handle,
                        self.secrets.as_ref(),
                    )?;
                }
            }
        }
        Ok(config)
    }

    async fn publish(&self, value: Value) -> Result<Value, OperatorError> {
        let result = if value.get("messages").is_some() {
            self.publish_batch_once(value).await
        } else {
            self.publish_once(value).await
        };
        let outcome = match &result {
            Ok(_) => "confirmed",
            Err(error) if error.code == "MESSAGING_OUTCOME_UNCERTAIN" => "uncertain",
            Err(error) if error.code == "MESSAGING_BACKPRESSURE" => "backpressure",
            Err(_) => "failed",
        };
        metrics::counter!(names::MESSAGING_PUBLISH_TOTAL, "outcome" => outcome).increment(1);
        result
    }

    async fn publish_once(&self, value: Value) -> Result<Value, OperatorError> {
        let mut request: PublishRequest =
            from_value(value).map_err(|_| KafkaMessagingError::invalid_request())?;
        request.validate()?;
        let binding = self
            .settings
            .bindings
            .get(&request.resource)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let pool = self.producer(&request.resource).await?;
        let in_flight = pool
            .in_flight
            .clone()
            .try_acquire_owned()
            .map_err(|_| KafkaMessagingError::backpressure())?;
        let partition_count = pool
            .validate_destination(request.destination.clone())
            .await?;
        request.partition = match request.partitioner {
            PublishPartitioner::KeyHash => None,
            PublishPartitioner::Explicit => request.partition,
            PublishPartitioner::RoundRobin => Some(
                (pool.round_robin.fetch_add(1, Ordering::Relaxed) % partition_count as u64) as i32,
            ),
        };
        if request
            .partition
            .is_some_and(|partition| partition >= partition_count)
        {
            return Err(KafkaMessagingError::invalid_request());
        }
        let claim_check = binding.claim_checks.get(&request.destination);
        let payload_limit = claim_check
            .map(|_| MAX_CLAIM_CHECK_BYTES)
            .unwrap_or(binding.max_bytes);
        let byte_hint = match &request.payload {
            PayloadRef::Inline { value } => KafkaMessagingProvider::inline_payload_size(
                value,
                payload_limit.min(MAX_CLAIM_CHECK_BYTES),
            )?,
            PayloadRef::Artifact { size_bytes, .. } => usize::try_from(*size_bytes)
                .map_err(|_| KafkaMessagingError::payload_too_large())?,
        };
        if byte_hint > payload_limit {
            return Err(KafkaMessagingError::payload_too_large());
        }
        let byte_permits = u32::try_from(byte_hint.max(1))
            .map_err(|_| KafkaMessagingError::payload_too_large())?;
        let bytes = pool
            .queued_bytes
            .clone()
            .try_acquire_many_owned(byte_permits)
            .map_err(|_| KafkaMessagingError::backpressure())?;
        let payload = self.payload_bytes(&request.payload, payload_limit).await?;
        let (payload, claim_checked) = match claim_check {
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
            return Err(KafkaMessagingError::payload_too_large());
        }
        if claim_checked {
            request
                .headers
                .insert("flektor-claim-check".into(), "v1".into());
        }
        match pool.publish(request, payload, in_flight, bytes).await {
            Err(error) if claim_checked => Err(claim_check_publish_after_upload(error)),
            result => result,
        }
    }

    async fn publish_batch_once(&self, value: Value) -> Result<Value, OperatorError> {
        let batch: PublishBatchRequest =
            from_value(value).map_err(|_| KafkaMessagingError::invalid_request())?;
        if batch.resource.trim().is_empty()
            || batch.resource.len() > 256
            || batch.messages.is_empty()
            || batch.messages.len() > MAX_BATCH_MESSAGES
        {
            return Err(KafkaMessagingError::invalid_request());
        }
        let mut requests = batch
            .messages
            .into_iter()
            .map(|message| message.into_request(&batch.resource))
            .collect::<Vec<_>>();
        for request in &requests {
            request.validate()?;
        }
        let binding = self
            .settings
            .bindings
            .get(&batch.resource)
            .ok_or_else(KafkaMessagingError::destination_not_found)?;
        let mut byte_weights = Vec::with_capacity(requests.len());
        let mut total_bytes = 0_usize;
        for request in &requests {
            let payload_limit = if binding.claim_checks.contains_key(&request.destination) {
                MAX_CLAIM_CHECK_BYTES
            } else {
                binding.max_bytes
            };
            let byte_hint = match &request.payload {
                PayloadRef::Inline { value } => KafkaMessagingProvider::inline_payload_size(
                    value,
                    payload_limit.min(MAX_CLAIM_CHECK_BYTES),
                )?,
                PayloadRef::Artifact { size_bytes, .. } => usize::try_from(*size_bytes)
                    .map_err(|_| KafkaMessagingError::payload_too_large())?,
            };
            if byte_hint > payload_limit {
                return Err(KafkaMessagingError::payload_too_large());
            }
            let weight = byte_hint.max(1);
            total_bytes = total_bytes
                .checked_add(weight)
                .ok_or_else(KafkaMessagingError::payload_too_large)?;
            if total_bytes > MAX_BATCH_BYTES {
                return Err(KafkaMessagingError::payload_too_large());
            }
            byte_weights.push(weight);
        }
        let pool = self.producer(&batch.resource).await?;
        let message_count =
            u32::try_from(requests.len()).map_err(|_| KafkaMessagingError::backpressure())?;
        let in_flight = pool
            .in_flight
            .clone()
            .try_acquire_many_owned(message_count)
            .map_err(|_| KafkaMessagingError::backpressure())?;
        let byte_count =
            u32::try_from(total_bytes).map_err(|_| KafkaMessagingError::backpressure())?;
        let bytes = pool
            .queued_bytes
            .clone()
            .try_acquire_many_owned(byte_count)
            .map_err(|_| KafkaMessagingError::backpressure())?;

        let mut partition_counts = BTreeMap::new();
        for request in &requests {
            if !partition_counts.contains_key(&request.destination) {
                let count = pool.validate_destination(request.destination.clone()).await;
                partition_counts.insert(request.destination.clone(), count);
            }
        }
        let mut preflight_failures = vec![None; requests.len()];
        for (index, request) in requests.iter_mut().enumerate() {
            let partition_count = match &partition_counts[&request.destination] {
                Ok(partition_count) => *partition_count,
                Err(error) => {
                    preflight_failures[index] = Some(error.clone());
                    continue;
                }
            };
            request.partition = match request.partitioner {
                PublishPartitioner::KeyHash => None,
                PublishPartitioner::Explicit => request.partition,
                PublishPartitioner::RoundRobin => Some(
                    (pool.round_robin.fetch_add(1, Ordering::Relaxed) % partition_count as u64)
                        as i32,
                ),
            };
            if request
                .partition
                .is_some_and(|partition| partition >= partition_count)
            {
                return Err(KafkaMessagingError::invalid_request());
            }
        }

        let mut payloads = Vec::with_capacity(requests.len());
        let mut claim_checked = vec![false; requests.len()];
        for (index, (request, byte_weight)) in requests.iter_mut().zip(byte_weights).enumerate() {
            let claim_config = binding.claim_checks.get(&request.destination);
            let payload_limit = claim_config
                .map(|_| MAX_CLAIM_CHECK_BYTES)
                .unwrap_or(binding.max_bytes);
            let payload = self.payload_bytes(&request.payload, payload_limit).await?;
            if payload.len() > payload_limit || payload.len() > byte_weight {
                return Err(KafkaMessagingError::payload_too_large());
            }
            let (payload, uploaded) = if preflight_failures[index].is_none() {
                match claim_config {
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
                }
            } else {
                (payload, false)
            };
            if payload.len() > binding.max_bytes {
                return Err(KafkaMessagingError::payload_too_large());
            }
            if uploaded {
                request
                    .headers
                    .insert("flektor-claim-check".into(), "v1".into());
                claim_checked[index] = true;
            }
            payloads.push(payload);
        }

        let mut output = pool
            .publish_batch(requests, payloads, preflight_failures, in_flight, bytes)
            .await?;
        if let Some(results) = output.get_mut("results").and_then(Value::as_array_mut) {
            for (index, result) in results.iter_mut().enumerate() {
                if !claim_checked.get(index).copied().unwrap_or(false)
                    || result.get("error").is_none()
                {
                    continue;
                }
                let error = claim_check_publish_after_upload(KafkaMessagingError::uncertain(
                    result
                        .get("effectKey")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                ));
                result["error"] = json!({
                    "code": error.code,
                    "message": error.message,
                    "kind": error.kind,
                });
            }
        }
        Ok(output)
    }

    async fn payload_bytes(
        &self,
        payload: &PayloadRef,
        max_bytes: usize,
    ) -> Result<Vec<u8>, OperatorError> {
        match payload {
            PayloadRef::Inline { value } => {
                let bytes = serde_json::to_vec(value)
                    .map_err(|_| KafkaMessagingError::invalid_request())?;
                if bytes.len() > max_bytes {
                    return Err(KafkaMessagingError::payload_too_large());
                }
                Ok(bytes)
            }
            PayloadRef::Artifact {
                reference,
                digest,
                size_bytes,
                ..
            } => {
                if *size_bytes > max_bytes as u64 {
                    return Err(KafkaMessagingError::payload_too_large());
                }
                let store = self
                    .artifacts
                    .as_ref()
                    .ok_or_else(KafkaMessagingError::invalid_request)?;
                let mut stream: ArtifactReadStream = store
                    .open_read(reference)
                    .await
                    .map_err(|_| KafkaMessagingError::invalid_request())?;
                let mut bytes = Vec::with_capacity(*size_bytes as usize);
                let mut hash = Sha256::new();
                while let Some(chunk) = stream
                    .try_next()
                    .await
                    .map_err(|_| KafkaMessagingError::invalid_request())?
                {
                    if bytes.len().saturating_add(chunk.len()) > max_bytes
                        || bytes.len().saturating_add(chunk.len()) > *size_bytes as usize
                    {
                        return Err(KafkaMessagingError::payload_too_large());
                    }
                    hash.update(&chunk);
                    bytes.extend_from_slice(&chunk);
                }
                if bytes.len() as u64 != *size_bytes
                    || format!("sha256:{}", hex::encode(hash.finalize())) != *digest
                {
                    return Err(KafkaMessagingError::integrity());
                }
                Ok(bytes)
            }
        }
    }
}

struct BoundedSizeWriter {
    written: usize,
    limit: usize,
    exceeded: bool,
}

struct ReadWindowGuard {
    consumer: Arc<KafkaStreamConsumer>,
    rewinds: Arc<RewindStatus>,
    offsets: BTreeSet<(String, i32, i64)>,
    armed: bool,
}

struct ArtifactUploadGuard {
    store: Arc<dyn StreamingArtifactStore>,
    session: UploadSession,
    armed: bool,
}

impl ArtifactUploadGuard {
    fn new(store: Arc<dyn StreamingArtifactStore>, session: UploadSession) -> Self {
        Self {
            store,
            session,
            armed: true,
        }
    }

    fn session(&self) -> &UploadSession {
        &self.session
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn abort(&mut self) {
        if self.armed {
            self.armed = false;
            let _ = self.store.abort_upload(&self.session).await;
        }
    }
}

impl Drop for ArtifactUploadGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        let store = Arc::clone(&self.store);
        let session = self.session.clone();
        runtime.spawn(async move {
            let _ = store.abort_upload(&session).await;
        });
    }
}

impl ReadWindowGuard {
    fn new(consumer: Arc<KafkaStreamConsumer>, rewinds: Arc<RewindStatus>) -> Self {
        Self {
            consumer,
            rewinds,
            offsets: BTreeSet::new(),
            armed: true,
        }
    }

    fn track(&mut self, message: &PendingMessage) {
        self.offsets
            .insert((message.topic.clone(), message.partition, message.offset));
    }

    fn untrack(&mut self, topic: &str, partition: i32, offset: i64) {
        self.offsets.remove(&(topic.to_owned(), partition, offset));
    }

    fn take_offsets(&mut self) -> BTreeMap<(String, i32), i64> {
        mem::take(&mut self.offsets).into_iter().fold(
            BTreeMap::new(),
            |mut offsets, (topic, partition, offset)| {
                offsets
                    .entry((topic, partition))
                    .and_modify(|minimum| *minimum = (*minimum).min(offset))
                    .or_insert(offset);
                offsets
            },
        )
    }

    fn disarm(&mut self) {
        self.armed = false;
        self.offsets.clear();
    }

    async fn rewind(&mut self) {
        if !self.armed || self.offsets.is_empty() {
            self.disarm();
            return;
        }
        self.armed = false;
        let consumer = Arc::clone(&self.consumer);
        let offsets = self.take_offsets();
        let _ = TaskSpawnBlocking(move || {
            for ((topic, partition), offset) in offsets {
                let _ = consumer.seek(
                    &topic,
                    partition,
                    Offset::Offset(offset),
                    Duration::from_secs(1),
                );
            }
        })
        .await;
    }
}

impl Drop for ReadWindowGuard {
    fn drop(&mut self) {
        if !self.armed || self.offsets.is_empty() {
            return;
        }
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        self.armed = false;
        let consumer = Arc::clone(&self.consumer);
        let rewinds = Arc::clone(&self.rewinds);
        let offsets = self.take_offsets();
        rewinds.begin();
        runtime.spawn_blocking(move || {
            for ((topic, partition), offset) in offsets {
                let _ = consumer.seek(
                    &topic,
                    partition,
                    Offset::Offset(offset),
                    Duration::from_secs(1),
                );
            }
            rewinds.finish();
        });
    }
}

impl Write for BoundedSizeWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.written.saturating_add(bytes.len()) > self.limit {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "serialized value exceeds its configured size limit",
            ));
        }
        self.written += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[async_trait]
impl CapabilityProvider for KafkaMessagingProvider {
    fn catalog(&self) -> &CapabilityProviderCatalog {
        &self.catalog
    }

    async fn invoke(&self, request: CapabilityInvocationRequest) -> Result<Value, OperatorError> {
        let expected_operation = match request.capability.as_str() {
            CAPABILITY => "publish",
            PUBLISH_BATCH_CAPABILITY => "publish_batch",
            CONSUME_CAPABILITY => "consume",
            ACK_CAPABILITY => "ack",
            _ => return Err(OperatorError::capability_missing(request.capability)),
        };
        if request.operation != expected_operation {
            return Err(OperatorError::capability_missing(request.capability));
        }
        let descriptor = self
            .catalog
            .capability(&request.capability)
            .ok_or_else(KafkaMessagingError::configuration)?;
        if request.descriptor_digest != descriptor.digest
            || request.request_schema_digest != descriptor.request_schema_digest
            || request.response_schema_digest != descriptor.response_schema_digest
        {
            return Err(OperatorError::capability_schema_incompatible(
                &request.capability,
            ));
        }
        match request.capability.as_str() {
            CAPABILITY | PUBLISH_BATCH_CAPABILITY => self.publish(request.input).await,
            CONSUME_CAPABILITY => self.consume_window(request.input).await,
            ACK_CAPABILITY => self.acknowledge(request.input).await,
            _ => Err(OperatorError::capability_missing(request.capability)),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for KafkaMessagingProvider {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        match capability {
            CAPABILITY | PUBLISH_BATCH_CAPABILITY => self.publish(input).await,
            CONSUME_CAPABILITY => self.consume_window(input).await,
            ACK_CAPABILITY => self.acknowledge(input).await,
            _ => Err(OperatorError::capability_missing(capability)),
        }
    }

    fn has_capability(&self, capability: &str) -> bool {
        matches!(
            capability,
            CAPABILITY | PUBLISH_BATCH_CAPABILITY | CONSUME_CAPABILITY | ACK_CAPABILITY
        )
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.catalog.capability(capability)
    }
}

impl PublishRequest {
    fn validate(&self) -> Result<(), OperatorError> {
        let mut header_names = BTreeSet::new();
        let header_bytes = self
            .headers
            .iter()
            .try_fold(0_usize, |total, (key, value)| {
                if !valid_application_header_name(key)
                    || value.len() > MAX_APPLICATION_HEADER_VALUE_BYTES
                    || !header_names.insert(key.to_ascii_lowercase())
                {
                    return None;
                }
                total.checked_add(key.len())?.checked_add(value.len())
            });
        if self.resource.trim().is_empty()
            || self.resource.len() > 256
            || !Self::valid_topic(&self.destination)
            || self.key.as_ref().is_some_and(|key| key.len() > 1024)
            || self.headers.len() > MAX_APPLICATION_HEADERS
            || header_bytes.is_none_or(|bytes| bytes > MAX_APPLICATION_HEADER_BYTES)
            || self.partition.is_some_and(|partition| partition < 0)
            || (self.partitioner == PublishPartitioner::Explicit) != self.partition.is_some()
            || !Self::valid_effect_key(&self.effect_key)
        {
            return Err(KafkaMessagingError::invalid_request());
        }
        if matches!(self.payload, PayloadRef::Artifact { .. }) {
            self.payload
                .validate()
                .map_err(|_| KafkaMessagingError::invalid_request())?;
        }
        Ok(())
    }

    fn valid_topic(topic: &str) -> bool {
        !topic.is_empty()
            && topic.len() <= 249
            && topic != "."
            && topic != ".."
            && topic
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    }

    fn valid_effect_key(key: &str) -> bool {
        let Some(digest) = key.strip_prefix("fx:v1:") else {
            return false;
        };
        digest.len() == 52
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || (b'2'..=b'7').contains(&byte))
    }
}

fn valid_application_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_APPLICATION_HEADER_NAME_BYTES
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

impl KafkaBinding {
    fn parse_bootstrap_server(server: &str) -> Result<(String, u16), OperatorError> {
        let url = Url::parse(&format!("kafka://{server}"))
            .map_err(|_| KafkaMessagingError::configuration())?;
        let host = url
            .host_str()
            .ok_or_else(KafkaMessagingError::configuration)?
            .to_owned();
        let port = url.port().ok_or_else(KafkaMessagingError::configuration)?;
        if host.is_empty()
            || port == 0
            || !url.username().is_empty()
            || url.password().is_some()
            || (!url.path().is_empty() && url.path() != "/")
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(KafkaMessagingError::configuration());
        }
        Ok((host, port))
    }
}

impl KafkaMessagingProvider {
    fn capability_catalog() -> Result<CapabilityProviderCatalog, ConnectorError> {
        #[derive(Deserialize)]
        struct DescriptorFile {
            capabilities: Vec<CapabilityDescriptor>,
        }
        let file: DescriptorFile = from_str(include_str!(
            "../../../../contracts/1.0.0/capability-descriptors.json"
        ))
        .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        let capabilities = file
            .capabilities
            .into_iter()
            .filter(|descriptor| {
                matches!(
                    descriptor.name.as_str(),
                    CAPABILITY | PUBLISH_BATCH_CAPABILITY | CONSUME_CAPABILITY | ACK_CAPABILITY
                )
            })
            .collect::<Vec<_>>();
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

    fn set_secret(
        config: &mut ClientConfig,
        key: &str,
        handle: &str,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<(), OperatorError> {
        let mut value = SecretHandle::parse(handle)?.resolve(secrets)?;
        let parsed = match StrFromUtf8(&value) {
            Ok(parsed) => parsed,
            Err(_) => {
                value.zeroize();
                return Err(KafkaMessagingError::auth());
            }
        };
        config.set(key, parsed);
        value.zeroize();
        Ok(())
    }

    async fn authorize_brokers(
        egress: &dyn EgressAuthorizer,
        context: &KafkaClientContext,
        brokers: &[(String, i32)],
    ) -> Result<(), OperatorError> {
        if brokers.len() > MAX_KAFKA_BROKERS {
            return Err(KafkaMessagingError::egress());
        }
        for (host, raw_port) in brokers {
            let port = u16::try_from(*raw_port).map_err(|_| KafkaMessagingError::egress())?;
            Self::authorize_broker(egress, context, host, port).await?;
        }
        Ok(())
    }

    async fn authorize_broker(
        egress: &dyn EgressAuthorizer,
        context: &KafkaClientContext,
        host: &str,
        port: u16,
    ) -> Result<(), OperatorError> {
        let url = Url::parse(&format!("kafka://{}:{port}/", Self::url_host(host)))
            .map_err(|_| KafkaMessagingError::egress())?;
        let authorized = egress
            .authorize(EgressRequest::new(url, "CONNECT"))
            .await
            .map_err(|_| KafkaMessagingError::egress())?;
        context
            .pin(host, port, authorized.addresses())
            .map_err(|_| KafkaMessagingError::egress())?;
        Ok(())
    }

    fn url_host(host: &str) -> String {
        match host.trim_matches(['[', ']']).parse::<IpAddr>() {
            Ok(IpAddr::V4(address)) => address.to_string(),
            Ok(IpAddr::V6(address)) => format!("[{address}]"),
            Err(_) => host.to_owned(),
        }
    }
}

struct KafkaMessagingError;

impl KafkaMessagingError {
    fn operator(
        code: &'static str,
        message: &'static str,
        kind: ConnectorErrorKind,
    ) -> OperatorError {
        OperatorError::new(code, message).with_kind(kind)
    }

    fn configuration() -> OperatorError {
        Self::operator(
            "MESSAGING_CONFIG_INVALID",
            "Kafka binding is invalid",
            ConnectorErrorKind::Configuration,
        )
    }

    fn invalid_request() -> OperatorError {
        Self::operator(
            "MESSAGING_INVALID_REQUEST",
            "Kafka messaging request is invalid",
            ConnectorErrorKind::Validation,
        )
    }

    fn auth() -> OperatorError {
        Self::operator(
            "MESSAGING_AUTH_FAILED",
            "Kafka authentication failed",
            ConnectorErrorKind::Authentication,
        )
    }

    fn authorization() -> OperatorError {
        Self::operator(
            "MESSAGING_AUTHORIZATION_DENIED",
            "Kafka resource was denied by ACL",
            ConnectorErrorKind::Authorization,
        )
    }

    fn destination_not_found() -> OperatorError {
        Self::operator(
            "MESSAGING_DESTINATION_NOT_FOUND",
            "Kafka destination does not exist",
            ConnectorErrorKind::NotFound,
        )
    }

    fn payload_too_large() -> OperatorError {
        Self::operator(
            "MESSAGING_PAYLOAD_TOO_LARGE",
            "Kafka payload exceeds the binding limit",
            ConnectorErrorKind::Validation,
        )
    }

    fn window_limit() -> OperatorError {
        Self::operator(
            "MESSAGING_WINDOW_LIMIT",
            "Kafka record exceeds the requested consume window",
            ConnectorErrorKind::Validation,
        )
    }

    fn artifact_unavailable() -> OperatorError {
        Self::operator(
            "MESSAGING_ARTIFACT_UNAVAILABLE",
            "Kafka payload artifact storage is unavailable",
            ConnectorErrorKind::Transient,
        )
    }

    fn backpressure() -> OperatorError {
        Self::operator(
            "MESSAGING_BACKPRESSURE",
            "Kafka in-flight capacity is exhausted",
            ConnectorErrorKind::RateLimited,
        )
        .with_retry_after_seconds(1)
    }

    fn timeout() -> OperatorError {
        Self::operator(
            "MESSAGING_TIMEOUT",
            "Kafka operation exceeded its deadline",
            ConnectorErrorKind::Timeout,
        )
        .with_retry_after_seconds(1)
    }

    fn uncertain(effect_key: &str) -> OperatorError {
        let mut error = Self::operator(
            "MESSAGING_OUTCOME_UNCERTAIN",
            "Kafka may have accepted the message; reconcile by effect key before retrying",
            ConnectorErrorKind::Conflict,
        );
        error.details.insert("effectKey".into(), json!(effect_key));
        error
    }

    fn uncertain_batch(effect_keys: &[String]) -> OperatorError {
        let mut error = Self::operator(
            "MESSAGING_OUTCOME_UNCERTAIN",
            "Kafka may have accepted batch messages; reconcile by effect key before retrying",
            ConnectorErrorKind::Conflict,
        );
        error
            .details
            .insert("effectKeys".into(), json!(effect_keys));
        error
    }

    fn uncertain_ack() -> OperatorError {
        Self::operator(
            "MESSAGING_OUTCOME_UNCERTAIN",
            "Kafka offset commit outcome is uncertain; retry the receipt",
            ConnectorErrorKind::Conflict,
        )
    }

    fn lease_expired() -> OperatorError {
        Self::operator(
            "MESSAGING_LEASE_EXPIRED",
            "Kafka consume receipt lease expired",
            ConnectorErrorKind::Conflict,
        )
    }

    fn lease_unknown() -> OperatorError {
        Self::operator(
            "MESSAGING_LEASE_UNKNOWN",
            "Kafka consume receipt is unknown to this Host process",
            ConnectorErrorKind::NotFound,
        )
    }

    fn rebalanced() -> OperatorError {
        Self::operator(
            "MESSAGING_REBALANCED",
            "Kafka partition assignment changed before ACK",
            ConnectorErrorKind::Conflict,
        )
    }

    fn map_lease(error: LeaseError) -> OperatorError {
        match error {
            LeaseError::Capacity => Self::backpressure(),
            LeaseError::Expired => Self::lease_expired(),
            LeaseError::Unknown => Self::lease_unknown(),
            LeaseError::Rebalanced => Self::rebalanced(),
        }
    }

    fn egress() -> OperatorError {
        Self::operator(
            "FLEKTOR.EGRESS.DENIED",
            "Kafka broker is denied by Host egress policy",
            ConnectorErrorKind::Policy,
        )
    }

    fn integrity() -> OperatorError {
        Self::operator(
            "MESSAGING_PAYLOAD_INTEGRITY",
            "Kafka artifact payload failed integrity validation",
            ConnectorErrorKind::Integrity,
        )
    }

    fn map_enqueue(error: &KafkaError) -> OperatorError {
        match Self::kafka_code(error) {
            Some(RDKafkaErrorCode::QueueFull) => Self::backpressure(),
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => Self::destination_not_found(),
            Some(RDKafkaErrorCode::TopicAuthorizationFailed) => Self::authorization(),
            Some(RDKafkaErrorCode::SaslAuthenticationFailed) => Self::auth(),
            Some(RDKafkaErrorCode::MessageSizeTooLarge) => Self::payload_too_large(),
            _ => Self::timeout(),
        }
    }

    fn map_connect(error: &KafkaError) -> OperatorError {
        match Self::kafka_code(error) {
            Some(RDKafkaErrorCode::SaslAuthenticationFailed) => Self::auth(),
            Some(RDKafkaErrorCode::TopicAuthorizationFailed) => Self::authorization(),
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => Self::destination_not_found(),
            Some(
                RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::BrokerNotAvailable
                | RDKafkaErrorCode::Resolve,
            ) => Self::timeout(),
            _ => Self::auth(),
        }
    }

    fn is_authentication_failure(error: &KafkaError) -> bool {
        matches!(
            error,
            KafkaError::Global(
                RDKafkaErrorCode::Authentication | RDKafkaErrorCode::SaslAuthenticationFailed
            ) | KafkaError::MessageConsumption(
                RDKafkaErrorCode::Authentication | RDKafkaErrorCode::SaslAuthenticationFailed
            )
        )
    }

    fn map_consume(error: KafkaError) -> OperatorError {
        match error {
            KafkaError::Rebalance(_) => Self::rebalanced(),
            KafkaError::ConsumerCommit(_) => Self::uncertain_ack(),
            error => Self::map_connect(&error),
        }
    }

    fn map_commit(error: &KafkaError) -> OperatorError {
        match error {
            KafkaError::ConsumerCommit(
                RDKafkaErrorCode::GroupAuthorizationFailed
                | RDKafkaErrorCode::TopicAuthorizationFailed,
            ) => Self::authorization(),
            KafkaError::ConsumerCommit(RDKafkaErrorCode::SaslAuthenticationFailed) => Self::auth(),
            KafkaError::Rebalance(_) => Self::rebalanced(),
            _ => Self::uncertain_ack(),
        }
    }

    fn map_delivery(error: &KafkaError, effect_key: &str) -> OperatorError {
        match Self::kafka_code(error) {
            Some(RDKafkaErrorCode::UnknownTopicOrPartition) => Self::destination_not_found(),
            Some(RDKafkaErrorCode::TopicAuthorizationFailed) => Self::authorization(),
            Some(RDKafkaErrorCode::SaslAuthenticationFailed) => Self::auth(),
            Some(RDKafkaErrorCode::MessageSizeTooLarge) => Self::payload_too_large(),
            _ => Self::uncertain(effect_key),
        }
    }

    fn kafka_code(error: &KafkaError) -> Option<RDKafkaErrorCode> {
        match error {
            KafkaError::MessageProduction(code)
            | KafkaError::Global(code)
            | KafkaError::AdminOp(code)
            | KafkaError::MetadataFetch(code) => Some(*code),
            _ => None,
        }
    }
}

impl ProducerPool {
    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(i64::MAX as u128) as i64
    }
}

#[cfg(test)]
#[path = "kafka_tests.rs"]
mod tests;
