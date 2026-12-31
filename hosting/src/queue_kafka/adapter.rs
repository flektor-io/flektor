use rdkafka::client::ClientContext as ClientClientContext;
use rdkafka::consumer::BaseConsumer as ConsumerBaseConsumer;
use rdkafka::consumer::ConsumerContext as ConsumerConsumerContext;
use rdkafka::consumer::Rebalance as ConsumerRebalance;
use std::collections::BTreeMap as CollectionsBTreeMap;
use std::str::from_utf8 as StrFromUtf8;
use std::{
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::runtime::Handle as RuntimeHandle;
use tokio_util::sync::CancellationToken as SyncCancellationToken;

use crate::storage_postgres_implementation::{LeasedPostgresJob, PostgresJobOutbox};
use async_trait::async_trait;
use chrono::Utc;
use flektor_contracts::domain::{context::NodeContext, error::CoreError, state::Job};
use flektor_contracts::ports::{
    DurableOutboxObservation, JobConsumer, JobControl, JobDelivery, JobQueue, QueueHealth,
    QueueHealthStatus, QueueMetric, QueueObservationPort, QueueObservationSnapshot, QueueState,
    QueueStateObservation, ResourceLifecycle,
};
use flektor_contracts::telemetry::Metrics;
use flektor_plugin_sdk::SecretHandleResolver;
use rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication},
    client::DefaultClientContext,
    consumer::{CommitMode, Consumer, StreamConsumer},
    error::{KafkaError, RDKafkaErrorCode},
    message::{Header, Message, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore},
    task,
    time::{self, Instant},
};
use zeroize::Zeroize;

use crate::queue_kafka::{
    offsets::{ContiguousCommit, OffsetTracker},
    options::{KafkaOptions, KafkaSaslMechanism, KafkaSecurity},
};

const RELAY_BATCH_LIMIT: usize = 256;
const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(2);
const RELAY_POLL_INTERVAL: Duration = Duration::from_millis(100);
const RELAY_FAILURE_BACKOFF: Duration = Duration::from_millis(500);
const GROUP_JOIN_GRACE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct KafkaJobQueue {
    outbox: PostgresJobOutbox,
    options: KafkaOptions,
    lifecycle: Arc<KafkaRelayLifecycle>,
}

pub struct KafkaJobConsumer {
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    options: KafkaOptions,
    outbox: PostgresJobOutbox,
    offsets: Arc<Mutex<OffsetTracker>>,
    offsets_changed: Arc<Notify>,
    receiver: Mutex<()>,
    slots: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    in_flight: Arc<AtomicUsize>,
    in_flight_bytes: Arc<AtomicUsize>,
}

pub struct OutboxRelay {
    outbox: PostgresJobOutbox,
    producer: FutureProducer,
    options: KafkaOptions,
    owner: String,
}

pub struct KafkaObservation {
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    outbox: PostgresJobOutbox,
    options: KafkaOptions,
    in_flight: Arc<AtomicUsize>,
    in_flight_bytes: Arc<AtomicUsize>,
}

pub struct KafkaQueueBundle {
    pub job_queue: Arc<KafkaJobQueue>,
    pub job_consumer: Arc<KafkaJobConsumer>,
    pub observation: Arc<KafkaObservation>,
    pub relay: Arc<OutboxRelay>,
}

struct RunningRelay {
    cancellation: SyncCancellationToken,
    task: task::JoinHandle<Result<(), CoreError>>,
}

struct KafkaRelayLifecycle {
    relay: Arc<OutboxRelay>,
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    running: StdMutex<Option<RunningRelay>>,
}

#[derive(Serialize, Deserialize)]
struct PublishedJob {
    job_id: String,
    job: Job,
}

struct FlowReservation {
    _slot: OwnedSemaphorePermit,
    _bytes: OwnedSemaphorePermit,
    in_flight: Arc<AtomicUsize>,
    in_flight_bytes: Arc<AtomicUsize>,
    bytes: usize,
}

struct KafkaJobControl {
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    outbox: PostgresJobOutbox,
    offsets: Arc<Mutex<OffsetTracker>>,
    offsets_changed: Arc<Notify>,
    topic: String,
    partition: i32,
    offset: i64,
    job_id: String,
    job: Job,
    assignment_generation: u64,
    reservation: Mutex<Option<FlowReservation>>,
    settled: Mutex<bool>,
}

#[derive(Default)]
pub(crate) struct KafkaConsumerContext {
    assignment_generation: AtomicU64,
    polled: AtomicBool,
    /// Since when a polling consumer has had no place in its group.
    unjoined_since: StdMutex<Option<Instant>>,
}

impl KafkaConsumerContext {
    /// Records that the consumer is outside its group, keeping the first instant.
    pub(crate) fn mark_unjoined(&self) {
        if let Ok(mut since) = self.unjoined_since.lock() {
            since.get_or_insert_with(Instant::now);
        }
    }

    /// Starts the join grace period at the first poll of the consumer.
    pub(crate) fn mark_first_poll(&self) {
        if !self.polled.swap(true, Ordering::AcqRel) {
            self.mark_unjoined();
        }
    }

    fn mark_joined(&self) {
        if let Ok(mut since) = self.unjoined_since.lock() {
            *since = None;
        }
    }

    /// Reports whether the consumer has failed to join its group for too long.
    pub(crate) fn is_unjoined(&self) -> bool {
        self.unjoined_since.lock().map_or(true, |since| {
            since.is_some_and(|since| since.elapsed() >= GROUP_JOIN_GRACE)
        })
    }
}

impl ClientClientContext for KafkaConsumerContext {}

impl ConsumerConsumerContext for KafkaConsumerContext {
    fn pre_rebalance(
        &self,
        _consumer: &ConsumerBaseConsumer<Self>,
        _rebalance: &ConsumerRebalance<'_>,
    ) {
        self.assignment_generation.fetch_add(1, Ordering::AcqRel);
    }

    fn post_rebalance(
        &self,
        _consumer: &ConsumerBaseConsumer<Self>,
        rebalance: &ConsumerRebalance<'_>,
    ) {
        match rebalance {
            ConsumerRebalance::Assign(_) => self.mark_joined(),
            ConsumerRebalance::Revoke(_) | ConsumerRebalance::Error(_) => self.mark_unjoined(),
        }
    }
}

impl KafkaQueueBundle {
    pub async fn connect(
        options: KafkaOptions,
        outbox: PostgresJobOutbox,
        secrets: &dyn SecretHandleResolver,
        owner: impl Into<String>,
    ) -> Result<Self, CoreError> {
        options
            .validate()
            .map_err(|_| Self::queue_error("Kafka configuration is invalid"))?;
        let owner = owner.into();
        if owner.is_empty() || owner.len() > 128 {
            return Err(Self::queue_error("Kafka relay identity is invalid"));
        }
        Self::ensure_topic(&options, secrets).await?;
        let producer = Self::producer(&options, secrets)?;
        let consumer = Arc::new(Self::consumer(&options, secrets)?);
        let observation = Arc::new(KafkaObservation {
            consumer: Arc::clone(&consumer),
            outbox: outbox.clone(),
            options: options.clone(),
            in_flight: Arc::new(AtomicUsize::new(0)),
            in_flight_bytes: Arc::new(AtomicUsize::new(0)),
        });
        let relay = Arc::new(OutboxRelay {
            outbox: outbox.clone(),
            producer,
            options: options.clone(),
            owner,
        });
        let lifecycle = Arc::new(KafkaRelayLifecycle {
            relay: Arc::clone(&relay),
            consumer: Arc::clone(&consumer),
            running: StdMutex::new(None),
        });
        let job_consumer = Arc::new(KafkaJobConsumer {
            consumer,
            options: options.clone(),
            outbox: outbox.clone(),
            offsets: Arc::new(Mutex::new(OffsetTracker::new(options.max_in_flight()))),
            offsets_changed: Arc::new(Notify::new()),
            receiver: Mutex::new(()),
            slots: Arc::new(Semaphore::new(options.max_in_flight())),
            bytes: Arc::new(Semaphore::new(options.max_in_flight_bytes())),
            in_flight: Arc::clone(&observation.in_flight),
            in_flight_bytes: Arc::clone(&observation.in_flight_bytes),
        });
        Ok(Self {
            job_queue: Arc::new(KafkaJobQueue {
                outbox: outbox.clone(),
                options: options.clone(),
                lifecycle,
            }),
            job_consumer,
            observation,
            relay,
        })
    }

    pub fn relay_resource(&self) -> Arc<dyn ResourceLifecycle> {
        Arc::clone(&self.job_queue.lifecycle) as Arc<dyn ResourceLifecycle>
    }

    pub(crate) async fn ensure_topic(
        options: &KafkaOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<(), CoreError> {
        let config = Self::client_config(options, secrets)?;
        let admin: AdminClient<DefaultClientContext> = config
            .create()
            .map_err(|_| Self::queue_error("Kafka admin client could not start"))?;
        let topology = options.topology();
        let retention_ms = topology.retention_ms.to_string();
        let maximum_bytes = options.max_message_bytes().to_string();
        let topic = NewTopic::new(
            options.topic(),
            topology.partitions,
            TopicReplication::Fixed(topology.replication_factor),
        )
        .set("retention.ms", &retention_ms)
        .set("max.message.bytes", &maximum_bytes);
        if !options.existing_topic() {
            let results = admin
                .create_topics(&[topic], &AdminOptions::new())
                .await
                .map_err(|_| Self::queue_error("Kafka topic topology could not be checked"))?;
            // A Host without the permission to create topics accepts one that already matches.
            if results.iter().any(|result| {
                result.as_ref().is_err_and(|(_, code)| {
                    !matches!(
                        code,
                        RDKafkaErrorCode::TopicAlreadyExists
                            | RDKafkaErrorCode::TopicAuthorizationFailed
                            | RDKafkaErrorCode::ClusterAuthorizationFailed
                            | RDKafkaErrorCode::PolicyViolation
                    )
                })
            }) {
                return Err(Self::queue_error("Kafka topic topology is unavailable"));
            }
        }
        let metadata_consumer: ConsumerBaseConsumer = config
            .create()
            .map_err(|_| Self::queue_error("Kafka metadata client could not start"))?;
        let metadata = metadata_consumer
            .fetch_metadata(Some(options.topic()), options.producer_timeout())
            .map_err(|_| Self::queue_error("Kafka topic metadata is unavailable"))?;
        let topic_metadata = metadata
            .topics()
            .iter()
            .find(|topic| topic.name() == options.topic())
            .ok_or_else(|| Self::queue_error("Kafka topic metadata is unavailable"))?;
        if topic_metadata.error().is_some() || topic_metadata.partitions().is_empty() {
            return Err(Self::queue_error("Kafka topic is unavailable"));
        }
        if options.existing_topic() {
            return Ok(());
        }
        if topic_metadata.partitions().len() != topology.partitions as usize
            || topic_metadata
                .partitions()
                .iter()
                .any(|partition| partition.replicas().len() < topology.replication_factor as usize)
        {
            return Err(Self::queue_error(
                "Kafka topic topology does not match configuration",
            ));
        }
        let resource = ResourceSpecifier::Topic(options.topic());
        let configs = admin
            .describe_configs([&resource], &AdminOptions::new())
            .await
            .map_err(|_| Self::queue_error("Kafka topic retention is unavailable"))?;
        let topic_config = configs
            .into_iter()
            .next()
            .and_then(Result::ok)
            .ok_or_else(|| Self::queue_error("Kafka topic retention is unavailable"))?;
        let retention_ms = topic_config
            .get("retention.ms")
            .and_then(|entry| entry.value.as_deref())
            .and_then(|value| value.parse::<u64>().ok());
        if retention_ms != Some(topology.retention_ms) {
            return Err(Self::queue_error(
                "Kafka topic retention does not match configuration",
            ));
        }
        Ok(())
    }

    fn producer(
        options: &KafkaOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<FutureProducer, CoreError> {
        let mut config = Self::client_config(options, secrets)?;
        config
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("max.in.flight.requests.per.connection", "5")
            .set("message.max.bytes", options.max_message_bytes().to_string())
            .set(
                "message.timeout.ms",
                options.producer_timeout().as_millis().to_string(),
            );
        config
            .create()
            .map_err(|_| Self::queue_error("Kafka producer could not start"))
    }

    pub(crate) fn consumer(
        options: &KafkaOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<StreamConsumer<KafkaConsumerContext>, CoreError> {
        let mut config = Self::client_config(options, secrets)?;
        config
            .set("group.id", options.group_id())
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("isolation.level", "read_committed")
            .set("auto.offset.reset", "earliest")
            .set(
                "max.partition.fetch.bytes",
                options.max_message_bytes().to_string(),
            )
            .set("fetch.max.bytes", options.max_in_flight_bytes().to_string());
        let consumer: StreamConsumer<KafkaConsumerContext> = config
            .create_with_context(KafkaConsumerContext::default())
            .map_err(|_| Self::queue_error("Kafka consumer could not start"))?;
        consumer
            .subscribe(&[options.topic()])
            .map_err(|_| Self::queue_error("Kafka consumer subscription failed"))?;
        Ok(consumer)
    }

    pub(crate) fn client_config(
        options: &KafkaOptions,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<ClientConfig, CoreError> {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", options.bootstrap_servers())
            .set(
                "socket.timeout.ms",
                options.producer_timeout().as_millis().to_string(),
            );
        match options.security() {
            KafkaSecurity::Plaintext => {
                config.set("security.protocol", "plaintext");
            }
            KafkaSecurity::Tls { ca_handle } => {
                config.set("security.protocol", "ssl");
                if let Some(handle) = ca_handle {
                    Self::set_secret(&mut config, "ssl.ca.pem", handle, secrets)?;
                }
            }
            KafkaSecurity::SaslTls {
                mechanism,
                secrets: handles,
                ca_handle,
            } => {
                config
                    .set("security.protocol", "sasl_ssl")
                    .set("sasl.mechanism", Self::sasl_mechanism(*mechanism));
                Self::set_secret(&mut config, "sasl.username", &handles.username, secrets)?;
                Self::set_secret(&mut config, "sasl.password", &handles.password, secrets)?;
                if let Some(handle) = ca_handle {
                    Self::set_secret(&mut config, "ssl.ca.pem", handle, secrets)?;
                }
            }
        }
        Ok(config)
    }

    fn set_secret(
        config: &mut ClientConfig,
        key: &str,
        handle: &str,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<(), CoreError> {
        let mut value = secrets
            .resolve(handle)
            .map_err(|_| Self::queue_error("Kafka secret handle could not be resolved"))?;
        let parsed = match StrFromUtf8(&value) {
            Ok(parsed) => parsed,
            Err(_) => {
                value.zeroize();
                return Err(Self::queue_error("Kafka secret value is invalid"));
            }
        };
        config.set(key, parsed);
        value.zeroize();
        Ok(())
    }

    const fn sasl_mechanism(mechanism: KafkaSaslMechanism) -> &'static str {
        mechanism.as_config()
    }

    pub(crate) fn queue_error(message: &str) -> CoreError {
        CoreError::Queue {
            reason: message.into(),
        }
    }
}

#[async_trait]
impl JobQueue for KafkaJobQueue {
    fn lifecycle_resource(&self) -> Option<Arc<dyn ResourceLifecycle>> {
        Some(Arc::clone(&self.lifecycle) as Arc<dyn ResourceLifecycle>)
    }

    async fn enqueue(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        self.validate_job(&job)?;
        self.outbox.enqueue(context, job, Duration::ZERO).await?;
        Ok(())
    }

    async fn enqueue_after(
        &self,
        context: &NodeContext,
        job: Job,
        delay: Duration,
    ) -> Result<(), CoreError> {
        self.validate_job(&job)?;
        self.outbox.enqueue(context, job, delay).await?;
        Ok(())
    }
}

impl KafkaJobQueue {
    fn validate_job(&self, job: &Job) -> Result<(), CoreError> {
        job.validate()?;
        let envelope = PublishedJob {
            job_id: format!("job:v1:{}", "0".repeat(64)),
            job: job.clone(),
        };
        let payload = serde_json::to_vec(&envelope)
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka job encoding failed"))?;
        if payload.len() > self.options.max_message_bytes() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka job exceeds its configured size limit",
            ));
        }
        Ok(())
    }
}

impl OutboxRelay {
    pub async fn run_once(&self, limit: usize) -> Result<usize, CoreError> {
        if limit == 0 || limit > RELAY_BATCH_LIMIT {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka relay batch is invalid",
            ));
        }
        let jobs = self
            .outbox
            .lease_pending(&self.owner, self.options.lease(), limit)
            .await?;
        let mut published = 0;
        for (index, leased) in jobs.iter().enumerate() {
            match self.publish(leased).await {
                Ok(()) => {
                    Metrics::kafka_relay_publish_observed(true);
                    published += 1;
                }
                Err(error) => {
                    Metrics::kafka_relay_publish_observed(false);
                    for pending in jobs.iter().skip(index) {
                        let _released = self
                            .outbox
                            .release_lease(&pending.job_id, &pending.lease_token)
                            .await;
                    }
                    return Err(error);
                }
            }
        }
        Ok(published)
    }

    pub async fn run_until_cancelled(
        &self,
        cancellation: SyncCancellationToken,
    ) -> Result<(), CoreError> {
        let mut interval = time::interval(RELAY_POLL_INTERVAL);
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => return Ok(()),
                _ = interval.tick() => {
                    if self.run_once(RELAY_BATCH_LIMIT).await.is_err() {
                        tokio::select! {
                            _ = cancellation.cancelled() => return Ok(()),
                            () = time::sleep(RELAY_FAILURE_BACKOFF) => {}
                        }
                    }
                }
            }
        }
    }

    async fn publish(&self, leased: &LeasedPostgresJob) -> Result<(), CoreError> {
        let envelope = PublishedJob {
            job_id: leased.job_id.clone(),
            job: leased.job.clone(),
        };
        let payload = serde_json::to_vec(&envelope)
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka job encoding failed"))?;
        if payload.len() > self.options.max_message_bytes() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka job exceeds its size limit",
            ));
        }
        let key = Self::partition_key(
            &leased.scope.organization_id,
            &leased.scope.project_id,
            &leased.scope.environment,
            &leased.job.execution.execution_id,
        );
        let header = OwnedHeaders::new().insert(Header {
            key: "flektor-job-id",
            value: Some(leased.job_id.as_bytes()),
        });
        let record = FutureRecord::to(self.options.topic())
            .key(&key)
            .payload(&payload)
            .headers(header);
        let delivery = time::timeout(
            self.options.producer_timeout(),
            self.producer.send(record, self.options.producer_timeout()),
        )
        .await
        .map_err(|_| KafkaQueueBundle::queue_error("Kafka job publish timed out"))?
        .map_err(|_| KafkaQueueBundle::queue_error("Kafka job publish failed"))?;
        self.outbox
            .confirm_published(
                &leased.job_id,
                &leased.lease_token,
                self.options.topic(),
                delivery.partition,
                delivery.offset,
            )
            .await
    }

    fn partition_key(
        organization: &str,
        project: &str,
        environment: &str,
        execution: &str,
    ) -> String {
        let mut hasher = Sha256::new();
        for part in [organization, project, environment, execution] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        hex::encode(hasher.finalize())
    }
}

#[async_trait]
impl ResourceLifecycle for KafkaRelayLifecycle {
    fn name(&self) -> &str {
        "kafka-job-outbox-relay"
    }

    fn start(&self) -> Result<(), CoreError> {
        let mut running = self
            .running
            .lock()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka relay lifecycle is unavailable"))?;
        if let Some(active) = running.as_ref() {
            if !active.task.is_finished() && !active.cancellation.is_cancelled() {
                return Ok(());
            }
            if !active.task.is_finished() {
                return Err(KafkaQueueBundle::queue_error(
                    "Kafka relay shutdown is still in progress",
                ));
            }
        }
        let runtime = RuntimeHandle::try_current()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka relay requires a Tokio runtime"))?;
        let cancellation = SyncCancellationToken::new();
        let relay = Arc::clone(&self.relay);
        let task_cancellation = cancellation.clone();
        *running = Some(RunningRelay {
            cancellation,
            task: runtime.spawn(async move { relay.run_until_cancelled(task_cancellation).await }),
        });
        Ok(())
    }

    fn quiesce(&self) {
        if let Ok(running) = self.running.lock()
            && let Some(running) = running.as_ref()
        {
            running.cancellation.cancel();
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        let running = self
            .running
            .lock()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka relay lifecycle is unavailable"))?;
        if running.as_ref().is_some_and(|running| {
            running.task.is_finished() && !running.cancellation.is_cancelled()
        }) {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka relay task stopped unexpectedly",
            ));
        }
        if self.consumer.context().is_unjoined() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka job consumer cannot join its group",
            ));
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let running = self
            .running
            .lock()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka relay lifecycle is unavailable"))?
            .take();
        let result = if let Some(mut running) = running {
            running.cancellation.cancel();
            match time::timeout(deadline, &mut running.task).await {
                Ok(Ok(Ok(()))) => Ok(()),
                Ok(Ok(Err(_))) | Ok(Err(_)) => {
                    Err(KafkaQueueBundle::queue_error("Kafka relay shutdown failed"))
                }
                Err(_) => {
                    running.task.abort();
                    Err(KafkaQueueBundle::queue_error(
                        "Kafka relay shutdown timed out",
                    ))
                }
            }
        } else {
            Ok(())
        };
        self.consumer.unsubscribe();
        result
    }
}

#[async_trait]
impl JobConsumer for KafkaJobConsumer {
    async fn receive_batch(
        &self,
        context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        let _receiver = self.receiver.lock().await;
        if self
            .consumer
            .assignment()
            .is_ok_and(|assignment| assignment.count() == 0)
        {
            // Cleared by the next assignment. A member without partitions keeps its assignment
            // callback, so it is not reported.
            self.consumer.context().mark_first_poll();
        }
        if limit == 0 || limit > self.options.max_in_flight() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka receive limit is invalid",
            ));
        }
        let deadline = context.execution.deadline_at.map(|deadline| {
            let remaining = deadline
                .signed_duration_since(context.authority_now())
                .to_std()
                .unwrap_or_default();
            Instant::now() + remaining
        });
        let mut deliveries = Vec::with_capacity(limit);
        while deliveries.len() < limit {
            let offsets_changed = self.offsets_changed.notified();
            if self.offsets.lock().await.entries() >= self.options.max_in_flight() {
                if let Ok(assignment) = self.consumer.assignment() {
                    let _paused = self.consumer.pause(&assignment);
                }
                if let Some(deadline) = deadline {
                    tokio::select! {
                        _ = context.cancellation.cancelled() => {
                            return if deliveries.is_empty() {
                                Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled"))
                            } else {
                                Ok(deliveries)
                            };
                        }
                        result = time::timeout_at(deadline, offsets_changed) => {
                            if result.is_err() {
                                return Err(KafkaQueueBundle::queue_error("Kafka receive deadline expired"));
                            }
                            continue;
                        }
                    }
                } else {
                    tokio::select! {
                        _ = context.cancellation.cancelled() => {
                            return if deliveries.is_empty() {
                                Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled"))
                            } else {
                                Ok(deliveries)
                            };
                        }
                        _ = offsets_changed => continue,
                    }
                }
            }
            if context.cancellation.is_cancelled() {
                return if deliveries.is_empty() {
                    Err(KafkaQueueBundle::queue_error(
                        "Kafka consumer was cancelled",
                    ))
                } else {
                    Ok(deliveries)
                };
            }
            let receive_timeout = deadline
                .map(|deadline| deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|| self.options.receive_timeout())
                .min(self.options.receive_timeout());
            if receive_timeout.is_zero() {
                return if deliveries.is_empty() {
                    Err(KafkaQueueBundle::queue_error(
                        "Kafka receive deadline expired",
                    ))
                } else {
                    Ok(deliveries)
                };
            }
            let message = tokio::select! {
                _ = context.cancellation.cancelled() => {
                    return if deliveries.is_empty() {
                        Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled"))
                    } else {
                        Ok(deliveries)
                    };
                }
                result = time::timeout(receive_timeout, self.consumer.recv()) => {
                    match result {
                        Ok(Ok(message)) => message.detach(),
                        Ok(Err(error)) if Self::is_retriable_receive_error(&error) => {
                            tokio::select! {
                                _ = context.cancellation.cancelled() => {
                                    return if deliveries.is_empty() {
                                        Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled"))
                                    } else {
                                        Ok(deliveries)
                                    };
                                }
                                _ = time::sleep(receive_timeout) => continue,
                            }
                        }
                        Ok(Err(_)) => {
                            return Err(KafkaQueueBundle::queue_error("Kafka receive failed"));
                        }
                        Err(_) if deadline.is_some_and(|deadline| Instant::now() >= deadline) => {
                            return if deliveries.is_empty() {
                                Err(KafkaQueueBundle::queue_error("Kafka receive deadline expired"))
                            } else {
                                Ok(deliveries)
                            };
                        }
                        Err(_) => break,
                    }
                }
            };
            let assignment_generation = self
                .consumer
                .context()
                .assignment_generation
                .load(Ordering::Acquire);
            let payload = message
                .payload()
                .ok_or_else(|| KafkaQueueBundle::queue_error("Kafka job message is invalid"))?;
            if payload.len() > self.options.max_message_bytes() {
                return Err(KafkaQueueBundle::queue_error(
                    "Kafka job exceeds its size limit",
                ));
            }
            let envelope: PublishedJob = serde_json::from_slice(payload)
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka job message is invalid"))?;
            envelope
                .job
                .validate()
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka job message is invalid"))?;
            let (slot, bytes) = self
                .reserve_capacity(
                    &context.cancellation,
                    deadline,
                    message.partition(),
                    payload.len(),
                )
                .await?;
            match self.offsets.lock().await.register(
                message.partition(),
                message.offset(),
                envelope.job_id.clone(),
            ) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(()) => {
                    return Err(KafkaQueueBundle::queue_error("Kafka offset window is full"));
                }
            }
            let reservation = FlowReservation {
                _slot: slot,
                _bytes: bytes,
                in_flight: Arc::clone(&self.in_flight),
                in_flight_bytes: Arc::clone(&self.in_flight_bytes),
                bytes: payload.len(),
            };
            self.in_flight.fetch_add(1, Ordering::Relaxed);
            self.in_flight_bytes
                .fetch_add(payload.len(), Ordering::Relaxed);
            let control: Arc<dyn JobControl> = Arc::new(KafkaJobControl {
                consumer: Arc::clone(&self.consumer),
                outbox: self.outbox.clone(),
                offsets: Arc::clone(&self.offsets),
                offsets_changed: Arc::clone(&self.offsets_changed),
                topic: self.options.topic().to_owned(),
                partition: message.partition(),
                offset: message.offset(),
                job_id: envelope.job_id,
                job: envelope.job.clone(),
                assignment_generation,
                reservation: Mutex::new(Some(reservation)),
                settled: Mutex::new(false),
            });
            deliveries.push(JobDelivery {
                job: envelope.job,
                control,
            });
        }
        Ok(deliveries)
    }
}

impl KafkaJobConsumer {
    pub(crate) fn is_retriable_receive_error(error: &KafkaError) -> bool {
        matches!(
            error.rdkafka_error_code(),
            Some(
                RDKafkaErrorCode::BrokerTransportFailure
                    | RDKafkaErrorCode::AllBrokersDown
                    | RDKafkaErrorCode::WaitingForCoordinator
                    | RDKafkaErrorCode::LeaderNotAvailable
                    | RDKafkaErrorCode::NotLeaderForPartition
                    | RDKafkaErrorCode::RequestTimedOut
                    | RDKafkaErrorCode::BrokerNotAvailable
                    | RDKafkaErrorCode::ReplicaNotAvailable
                    | RDKafkaErrorCode::NetworkException
                    | RDKafkaErrorCode::CoordinatorLoadInProgress
                    | RDKafkaErrorCode::CoordinatorNotAvailable
                    | RDKafkaErrorCode::NotCoordinator
                    | RDKafkaErrorCode::RebalanceInProgress
                    | RDKafkaErrorCode::IllegalGeneration
                    | RDKafkaErrorCode::UnknownMemberId
                    | RDKafkaErrorCode::PollExceeded
            )
        )
    }

    async fn reserve_capacity(
        &self,
        cancellation: &SyncCancellationToken,
        deadline: Option<Instant>,
        partition: i32,
        message_bytes: usize,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), CoreError> {
        let partitions = Self::partition_list(self.options.topic(), partition);
        if self.slots.available_permits() == 0 || self.bytes.available_permits() < message_bytes {
            self.consumer
                .pause(&partitions)
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka partition pause failed"))?;
        }
        let slot_future = async {
            match deadline {
                Some(deadline) => {
                    time::timeout_at(deadline, Arc::clone(&self.slots).acquire_owned())
                        .await
                        .map_err(|_| {
                            KafkaQueueBundle::queue_error("Kafka receive deadline expired")
                        })?
                        .map_err(|_| {
                            KafkaQueueBundle::queue_error("Kafka flow control is unavailable")
                        })
                }
                None => Arc::clone(&self.slots).acquire_owned().await.map_err(|_| {
                    KafkaQueueBundle::queue_error("Kafka flow control is unavailable")
                }),
            }
        };
        let slot = tokio::select! {
            _ = cancellation.cancelled() => return Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled")),
            result = slot_future => result?,
        };
        let bytes_future = async {
            match deadline {
                Some(deadline) => time::timeout_at(
                    deadline,
                    Arc::clone(&self.bytes).acquire_many_owned(message_bytes as u32),
                )
                .await
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka receive deadline expired"))?
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka byte budget is unavailable")),
                None => Arc::clone(&self.bytes)
                    .acquire_many_owned(message_bytes as u32)
                    .await
                    .map_err(|_| KafkaQueueBundle::queue_error("Kafka byte budget is unavailable")),
            }
        };
        let bytes = tokio::select! {
            _ = cancellation.cancelled() => return Err(KafkaQueueBundle::queue_error("Kafka consumer was cancelled")),
            result = bytes_future => result?,
        };
        if self.slots.available_permits() > 0 && self.bytes.available_permits() >= 1 {
            let _resumed = self.consumer.resume(&partitions);
        }
        Ok((slot, bytes))
    }

    fn partition_list(topic: &str, partition: i32) -> TopicPartitionList {
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(topic, partition);
        partitions
    }
}

#[async_trait]
impl JobControl for KafkaJobControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        let mut settled = self.settled.lock().await;
        if *settled {
            return Ok(());
        }
        self.validate_assignment().await?;
        self.outbox.acknowledge(&self.job_id).await?;
        self.commit_contiguous().await?;
        *settled = true;
        drop(settled);
        self.release_reservation().await;
        Ok(())
    }

    async fn retry(
        &self,
        context: &NodeContext,
        _error: &CoreError,
        delay: Duration,
    ) -> Result<(), CoreError> {
        let mut settled = self.settled.lock().await;
        if *settled {
            return Ok(());
        }
        self.validate_assignment().await?;
        self.outbox
            .enqueue_retry(context, &self.job_id, self.job.clone(), delay)
            .await?;
        self.commit_contiguous().await?;
        *settled = true;
        drop(settled);
        self.release_reservation().await;
        Ok(())
    }
}

impl KafkaJobControl {
    async fn validate_assignment(&self) -> Result<(), CoreError> {
        let generation = self
            .consumer
            .context()
            .assignment_generation
            .load(Ordering::Acquire);
        let lost = self.consumer.assignment_lost();
        let result = match self.consumer.assignment() {
            Ok(assignment) => Self::validate_assignment_state(
                generation,
                self.assignment_generation,
                lost,
                assignment
                    .find_partition(&self.topic, self.partition)
                    .is_some(),
            ),
            Err(_) => Err(KafkaQueueBundle::queue_error(
                "Kafka job assignment is unavailable",
            )),
        };
        if result.is_err() {
            self.offsets.lock().await.clear();
            self.offsets_changed.notify_waiters();
        }
        result
    }

    fn validate_assignment_state(
        current_generation: u64,
        expected_generation: u64,
        assignment_lost: bool,
        partition_assigned: bool,
    ) -> Result<(), CoreError> {
        if assignment_lost || !partition_assigned || current_generation != expected_generation {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka job assignment changed before acknowledgement",
            ));
        }
        Ok(())
    }

    async fn commit_contiguous(&self) -> Result<(), CoreError> {
        self.validate_assignment().await?;
        let mut offsets = self.offsets.lock().await;
        let Some(ContiguousCommit {
            next_offset,
            job_ids,
        }) = offsets.acknowledge(self.partition, self.offset)
        else {
            return Ok(());
        };
        let mut partitions = TopicPartitionList::new();
        partitions
            .add_partition_offset(&self.topic, self.partition, Offset::Offset(next_offset))
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka offset could not be committed"))?;
        let consumer = Arc::clone(&self.consumer);
        task::spawn_blocking(move || consumer.commit(&partitions, CommitMode::Sync))
            .await
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka offset commit failed"))?
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka offset commit failed"))?;
        offsets.commit_succeeded(self.partition, next_offset);
        self.offsets_changed.notify_one();
        drop(offsets);
        for job_id in job_ids {
            self.outbox.delete_acknowledged(&job_id).await?;
        }
        Ok(())
    }

    async fn release_reservation(&self) {
        let _released = self.reservation.lock().await.take();
        let assignment = self.consumer.assignment();
        if let Ok(assignment) = assignment {
            let _resumed = self.consumer.resume(&assignment);
        }
    }
}

impl Drop for FlowReservation {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.in_flight_bytes
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

#[async_trait]
impl QueueObservationPort for KafkaObservation {
    async fn observe_queue(
        &self,
        context: &NodeContext,
        _queue: &str,
    ) -> Result<QueueObservationSnapshot, CoreError> {
        let stats = self.outbox.stats().await?;
        let health = self.deep_health(context, "internal-jobs").await?;
        let in_flight = self.in_flight.load(Ordering::Relaxed) as u64;
        let in_flight_bytes = self.in_flight_bytes.load(Ordering::Relaxed) as u64;
        let lag = self.kafka_lag().await?;
        Metrics::kafka_queue_observed(
            lag,
            stats.unpublished,
            stats.unpublished_oldest_age_seconds,
            in_flight,
        );
        let states = vec![
            QueueStateObservation {
                state: QueueState::Ready,
                depth: lag,
                bytes: QueueMetric::unsupported(),
                oldest_age_seconds: QueueMetric::unsupported(),
            },
            QueueStateObservation {
                state: QueueState::Delayed,
                depth: stats.unpublished,
                bytes: QueueMetric::supported(stats.unpublished_bytes),
                oldest_age_seconds: stats
                    .unpublished_oldest_age_seconds
                    .map(QueueMetric::supported)
                    .unwrap_or_else(QueueMetric::unsupported),
            },
            QueueStateObservation {
                state: QueueState::Claimed,
                depth: in_flight,
                bytes: QueueMetric::supported(in_flight_bytes),
                oldest_age_seconds: QueueMetric::unsupported(),
            },
        ];
        let snapshot = QueueObservationSnapshot {
            queue: "internal-jobs".into(),
            provider: "kafka".into(),
            observed_at: context.now(),
            freshness_seconds: 0,
            states,
            health,
            labels: CollectionsBTreeMap::from([
                ("provider".into(), "kafka".into()),
                ("mode".into(), "internal".into()),
            ]),
        };
        snapshot.validate_labels()?;
        Ok(snapshot)
    }

    async fn deep_health(
        &self,
        _context: &NodeContext,
        _queue: &str,
    ) -> Result<QueueHealth, CoreError> {
        let consumer = Arc::clone(&self.consumer);
        let topic = self.options.topic().to_owned();
        let start = Instant::now();
        let healthy = task::spawn_blocking(move || {
            consumer
                .fetch_metadata(Some(&topic), OBSERVATION_TIMEOUT)
                .is_ok()
        })
        .await
        .unwrap_or(false);
        Metrics::kafka_broker_health_observed(healthy);
        Ok(QueueHealth {
            provider: "kafka".into(),
            status: if healthy {
                QueueHealthStatus::Healthy
            } else {
                QueueHealthStatus::Unavailable
            },
            ok: healthy,
            latency_ms: Some(start.elapsed().as_millis().min(u64::MAX as u128) as u64),
            last_success_at: healthy.then(Utc::now),
            reason: if healthy {
                "Kafka metadata probe succeeded".into()
            } else {
                "Kafka metadata probe failed".into()
            },
        })
    }

    async fn observe_durable_outboxes(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<DurableOutboxObservation>, CoreError> {
        self.outbox.durable_backlog_stats().await
    }
}

impl KafkaObservation {
    async fn kafka_lag(&self) -> Result<u64, CoreError> {
        let consumer = Arc::clone(&self.consumer);
        let topic = self.options.topic().to_owned();
        task::spawn_blocking(move || {
            let positions = consumer.position().ok()?;
            let mut lag = 0_u64;
            for position in positions.elements() {
                if position.topic() != topic {
                    continue;
                }
                let (low, high) = consumer
                    .fetch_watermarks(&topic, position.partition(), OBSERVATION_TIMEOUT)
                    .ok()?;
                let current = match position.offset() {
                    Offset::Offset(offset) => offset,
                    Offset::Beginning
                    | Offset::Invalid
                    | Offset::End
                    | Offset::Stored
                    | Offset::OffsetTail(_) => low,
                };
                lag = lag.saturating_add(high.saturating_sub(current.max(low)).max(0) as u64);
            }
            Some(lag)
        })
        .await
        .map_err(|_| KafkaQueueBundle::queue_error("Kafka lag observation failed"))?
        .ok_or_else(|| KafkaQueueBundle::queue_error("Kafka lag observation is unavailable"))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};

    use super::{KafkaJobControl, KafkaQueueBundle};
    use crate::queue_kafka::{KafkaOptions, KafkaSaslMechanism, KafkaSecretHandles, KafkaSecurity};

    struct RecordingSecretResolver(Mutex<Vec<String>>);

    impl SecretHandleResolver for RecordingSecretResolver {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            self.0
                .lock()
                .expect("secret handles lock")
                .push(handle.into());
            Ok(b"test-secret".to_vec())
        }
    }

    #[test]
    fn acknowledgement_requires_the_delivery_assignment_generation() {
        // Arrange
        let generation = 7;

        // Act
        let current =
            KafkaJobControl::validate_assignment_state(generation, generation, false, true);
        let stale =
            KafkaJobControl::validate_assignment_state(generation + 1, generation, false, true);

        // Assert
        assert!(current.is_ok());
        assert!(stale.is_err());
    }

    #[test]
    fn acknowledgement_rejects_lost_or_revoked_partitions() {
        // Arrange
        let generation = 3;

        // Act
        let lost = KafkaJobControl::validate_assignment_state(generation, generation, true, true);
        let revoked =
            KafkaJobControl::validate_assignment_state(generation, generation, false, false);

        // Assert
        assert!(lost.is_err());
        assert!(revoked.is_err());
    }

    #[test]
    fn kafka_ingress_configuration_resolves_its_own_credentials() {
        // Arrange
        let jobs = KafkaOptions::new("broker:9093", "internal-jobs", "jobs-workers").with_security(
            KafkaSecurity::SaslTls {
                mechanism: KafkaSaslMechanism::ScramSha256,
                secrets: KafkaSecretHandles {
                    username: "jobs/username".into(),
                    password: "jobs/password".into(),
                },
                ca_handle: Some("jobs/ca".into()),
            },
        );
        let ingress = KafkaOptions::new("broker:9093", "event-ingress", "ingress-workers")
            .with_security(KafkaSecurity::SaslTls {
                mechanism: KafkaSaslMechanism::ScramSha512,
                secrets: KafkaSecretHandles {
                    username: "ingress/username".into(),
                    password: "ingress/password".into(),
                },
                ca_handle: Some("ingress/ca".into()),
            });
        let secrets = RecordingSecretResolver(Mutex::new(Vec::new()));

        // Act
        let result = KafkaQueueBundle::client_config(&ingress, &secrets);

        // Assert
        let config = result.expect("authenticated Kafka client configuration");
        assert_ne!(jobs.topic(), ingress.topic());
        assert_ne!(jobs.group_id(), ingress.group_id());
        assert_eq!(config.get("security.protocol"), Some("sasl_ssl"));
        assert_eq!(config.get("sasl.mechanism"), Some("SCRAM-SHA-512"));
        assert_eq!(config.get("sasl.username"), Some("test-secret"));
        assert_eq!(config.get("sasl.password"), Some("test-secret"));
        assert_eq!(config.get("ssl.ca.pem"), Some("test-secret"));
        assert_eq!(
            secrets.0.lock().expect("secret handles lock").as_slice(),
            ["ingress/username", "ingress/password", "ingress/ca"]
        );
    }
}
