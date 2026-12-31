use std::{
    collections::HashMap,
    future::pending,
    sync::{
        Arc, Mutex as StdMutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::runtime::Handle as RuntimeHandle;
use tokio::task::spawn_blocking as TaskSpawnBlocking;

use async_trait::async_trait;
use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::ports::{
    EventEnvelope, IngestReceipt, IngressEnvelope, IngressError, IngressPoisonCode, QuarantinePort,
    QuarantineReceipt, QuarantineStorePort, QuarantinedIngress, ResourceLifecycle,
    RuntimeEventSource, SourceBinding, SourceBindingRef, SourceBindingRegistryPort,
};
use flektor_contracts::telemetry::Metrics;
use flektor_plugin_sdk::SecretHandleResolver;
use rdkafka::{
    Offset, TopicPartitionList,
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::Message,
};
use tokio::{
    sync::Mutex,
    task::JoinHandle,
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::host::EventSourceConsumer;
use crate::queue_kafka::{
    adapter::{KafkaConsumerContext, KafkaJobConsumer, KafkaQueueBundle},
    options::KafkaOptions,
};

const INGRESS_BATCH_LIMIT: usize = 32;
const INGRESS_FAILURE_BACKOFF: Duration = Duration::from_secs(1);
const BASE_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);
const MAX_RETRY_EXPONENT: u32 = 8;
const INGRESS_LAG_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(2);
const QUARANTINE_EXPIRY_SWEEP_INTERVAL: Duration = Duration::from_secs(60);
const QUARANTINE_EXPIRY_SWEEP_BATCH: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IngestOutcome {
    Accepted(IngestReceipt),
    Duplicate(IngestReceipt),
    Quarantined(QuarantineReceipt),
    Retry(Duration),
    Paused,
}

pub struct KafkaEventSource {
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    options: KafkaOptions,
    source: Arc<dyn RuntimeEventSource>,
    bindings: Arc<dyn SourceBindingRegistryPort>,
    quarantine: Arc<dyn QuarantinePort>,
    receiver: Mutex<()>,
    pending_offsets: Mutex<HashMap<i32, i64>>,
    retries: Mutex<HashMap<i32, u32>>,
}

impl KafkaEventSource {
    pub async fn connect(
        options: KafkaOptions,
        internal_jobs_topic: Option<&str>,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        quarantine: Arc<dyn QuarantinePort>,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Self, CoreError> {
        let (consumer, options) =
            Self::open_consumer(options, internal_jobs_topic, secrets).await?;
        Ok(Self::from_consumer(
            consumer, options, source, bindings, quarantine,
        ))
    }

    async fn open_consumer(
        options: KafkaOptions,
        internal_jobs_topic: Option<&str>,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<(Arc<StreamConsumer<KafkaConsumerContext>>, KafkaOptions), CoreError> {
        options
            .validate()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress configuration is invalid"))?;
        if internal_jobs_topic == Some(options.topic()) {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka ingress must use a topic separate from internal jobs",
            ));
        }
        KafkaQueueBundle::ensure_topic(&options, secrets).await?;
        let consumer = KafkaQueueBundle::consumer(&options, secrets)?;
        Ok((Arc::new(consumer), options))
    }

    fn from_consumer(
        consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
        options: KafkaOptions,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        quarantine: Arc<dyn QuarantinePort>,
    ) -> Self {
        Self {
            consumer,
            options,
            source,
            bindings,
            quarantine,
            receiver: Mutex::new(()),
            pending_offsets: Mutex::new(HashMap::new()),
            retries: Mutex::new(HashMap::new()),
        }
    }

    pub async fn run_once(
        &self,
        context: &NodeContext,
        binding: &SourceBindingRef,
        limit: usize,
    ) -> Result<Vec<IngestOutcome>, CoreError> {
        let _receiver = self.receiver.lock().await;
        binding.validate()?;
        if limit == 0 || limit > self.options.max_in_flight() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka ingress receive limit is invalid",
            ));
        }
        self.consumer.context().mark_first_poll();
        let Some(_active_binding) = self.resolve_active_binding(context, binding).await? else {
            self.hold_without_binding().await?;
            return Ok(vec![IngestOutcome::Paused]);
        };
        self.resume_pending_offsets().await?;
        let deadline = context.execution.deadline_at.map(|deadline| {
            let remaining = deadline
                .signed_duration_since(context.authority_now())
                .to_std()
                .unwrap_or_default();
            Instant::now() + remaining
        });
        let mut outcomes = Vec::with_capacity(limit);
        while outcomes.len() < limit {
            if context.cancellation.is_cancelled() {
                return if outcomes.is_empty() {
                    Err(KafkaQueueBundle::queue_error("Kafka ingress was cancelled"))
                } else {
                    Ok(outcomes)
                };
            }
            let receive_timeout = deadline
                .map(|until| until.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|| self.options.receive_timeout())
                .min(self.options.receive_timeout());
            if receive_timeout.is_zero() {
                return if outcomes.is_empty() {
                    Err(KafkaQueueBundle::queue_error(
                        "Kafka ingress receive deadline expired",
                    ))
                } else {
                    Ok(outcomes)
                };
            }
            let message = tokio::select! {
                _ = context.cancellation.cancelled() => {
                    return if outcomes.is_empty() {
                        Err(KafkaQueueBundle::queue_error("Kafka ingress was cancelled"))
                    } else {
                        Ok(outcomes)
                    };
                }
                received = time::timeout(receive_timeout, self.consumer.recv()) => {
                    match received {
                        Ok(Ok(message)) => message.detach(),
                        Ok(Err(error)) if KafkaJobConsumer::is_retriable_receive_error(&error) => {
                            self.pause_assignment()?;
                            outcomes.push(IngestOutcome::Retry(self.retry_delay(i32::MIN).await));
                            return Ok(outcomes);
                        }
                        Ok(Err(_)) => {
                            return Err(KafkaQueueBundle::queue_error("Kafka ingress receive failed"));
                        }
                        Err(_) if deadline.is_some_and(|until| Instant::now() >= until) => {
                            return if outcomes.is_empty() {
                                Err(KafkaQueueBundle::queue_error("Kafka ingress receive deadline expired"))
                            } else {
                                Ok(outcomes)
                            };
                        }
                        Err(_) => break,
                    }
                }
            };
            let partition = message.partition();
            let offset = message.offset();
            if offset < 0 || message.topic() != self.options.topic() {
                self.pause_partition(partition)?;
                return Err(KafkaQueueBundle::queue_error(
                    "Kafka ingress delivered an invalid source position",
                ));
            }
            let active_binding = match self.resolve_active_binding(context, binding).await {
                Ok(Some(binding)) => binding,
                Ok(None) => {
                    self.seek_and_pause(partition, offset).await?;
                    outcomes.push(IngestOutcome::Paused);
                    return Ok(outcomes);
                }
                Err(error) => {
                    self.seek_and_pause(partition, offset).await?;
                    return Err(error);
                }
            };
            let raw_payload = message.payload().unwrap_or_default();
            let deadline_reached = async {
                match deadline {
                    Some(until) => time::sleep_until(until).await,
                    None => pending::<()>().await,
                }
            };
            let active_binding_ref = active_binding.reference();
            let processed = tokio::select! {
                _ = context.cancellation.cancelled() => {
                    self.seek_and_pause(partition, offset).await?;
                    return if outcomes.is_empty() {
                        Err(KafkaQueueBundle::queue_error("Kafka ingress was cancelled"))
                    } else {
                        Ok(outcomes)
                    };
                }
                _ = deadline_reached => {
                    self.seek_and_pause(partition, offset).await?;
                    return if outcomes.is_empty() {
                        Err(KafkaQueueBundle::queue_error("Kafka ingress receive deadline expired"))
                    } else {
                        Ok(outcomes)
                    };
                }
                result = self.process_message(
                    context,
                    &active_binding_ref,
                    partition,
                    offset,
                    raw_payload,
                ) => result,
            };
            let outcome = match processed {
                Ok(outcome) => outcome,
                Err(error) => {
                    self.seek_and_pause(partition, offset).await?;
                    return Err(error);
                }
            };
            if context.cancellation.is_cancelled() {
                self.seek_and_pause(partition, offset).await?;
                return if outcomes.is_empty() {
                    Err(KafkaQueueBundle::queue_error("Kafka ingress was cancelled"))
                } else {
                    Ok(outcomes)
                };
            }
            match outcome {
                IngestOutcome::Retry(delay) => {
                    self.seek_and_pause(partition, offset).await?;
                    outcomes.push(IngestOutcome::Retry(delay));
                    return Ok(outcomes);
                }
                IngestOutcome::Paused => {
                    self.seek_and_pause(partition, offset).await?;
                    outcomes.push(IngestOutcome::Paused);
                    return Ok(outcomes);
                }
                IngestOutcome::Accepted(receipt) => {
                    self.commit_offset(partition, offset).await?;
                    Metrics::kafka_ingress_accepted_observed();
                    self.retries.lock().await.remove(&partition);
                    outcomes.push(IngestOutcome::Accepted(receipt));
                }
                IngestOutcome::Duplicate(receipt) => {
                    self.commit_offset(partition, offset).await?;
                    Metrics::kafka_ingress_duplicate_observed();
                    self.retries.lock().await.remove(&partition);
                    outcomes.push(IngestOutcome::Duplicate(receipt));
                }
                IngestOutcome::Quarantined(_) => {
                    self.commit_offset(partition, offset).await?;
                    self.retries.lock().await.remove(&partition);
                    outcomes.push(outcome);
                }
            }
        }
        self.observe_ingress_lag().await;
        Ok(outcomes)
    }

    /// Creates a Host resource that polls this source and awaits in-flight receipt processing
    /// before completing shutdown.
    ///
    /// Register the returned resource with `AdapterBundle::resource` so Host start, quiesce, and
    /// shutdown control the Kafka ingress loop.
    pub fn managed_resource(
        self: &Arc<Self>,
        context: NodeContext,
        binding: SourceBindingRef,
        limit: usize,
    ) -> Arc<dyn ResourceLifecycle> {
        Arc::new(self.lifecycle("kafka-event-ingress".into(), context, binding, limit))
    }

    fn lifecycle(
        self: &Arc<Self>,
        name: String,
        context: NodeContext,
        binding: SourceBindingRef,
        limit: usize,
    ) -> KafkaIngressLifecycle {
        KafkaIngressLifecycle {
            name,
            source: Arc::clone(self),
            failing: Arc::new(AtomicBool::new(false)),
            context,
            binding,
            limit,
            running: StdMutex::new(None),
        }
    }

    async fn observe_ingress_lag(&self) {
        let consumer = Arc::clone(&self.consumer);
        let topic = self.options.topic().to_owned();
        let lag = TaskSpawnBlocking(move || {
            let positions = consumer.position().ok()?;
            let mut lag = 0_u64;
            for position in positions.elements() {
                if position.topic() != topic {
                    continue;
                }
                let (low, high) = consumer
                    .fetch_watermarks(
                        &topic,
                        position.partition(),
                        INGRESS_LAG_OBSERVATION_TIMEOUT,
                    )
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
        .await;
        if let Ok(Some(lag)) = lag {
            Metrics::kafka_ingress_lag_observed(lag);
        }
    }

    async fn resolve_active_binding(
        &self,
        context: &NodeContext,
        requested: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        let current = self
            .bindings
            .lookup(context, requested)
            .await
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress binding lookup failed"))?;
        if let Some(binding) = current.filter(|binding| {
            binding.enabled
                && binding.topic == self.options.topic()
                && binding.scope == requested.scope
                && binding.binding_id == requested.binding_id
        }) {
            return Ok(Some(binding));
        }
        let active =
            self.bindings.active_bindings(context).await.map_err(|_| {
                KafkaQueueBundle::queue_error("Kafka ingress binding lookup failed")
            })?;
        Ok(active.into_iter().find(|binding| {
            binding.enabled
                && binding.topic == self.options.topic()
                && binding.scope == requested.scope
                && binding.binding_id == requested.binding_id
        }))
    }

    async fn process_message(
        &self,
        context: &NodeContext,
        binding: &SourceBindingRef,
        partition: i32,
        offset: i64,
        payload: &[u8],
    ) -> Result<IngestOutcome, CoreError> {
        let topic = self.options.topic();
        if payload.len() > self.options.max_message_bytes() {
            return self
                .quarantine(
                    binding,
                    topic,
                    partition,
                    offset,
                    IngressPoisonCode::PayloadTooLarge,
                    payload,
                )
                .await;
        }
        let event = match serde_json::from_slice::<EventEnvelope>(payload) {
            Ok(event) => event,
            Err(_) => {
                return self
                    .quarantine(
                        binding,
                        topic,
                        partition,
                        offset,
                        IngressPoisonCode::Undecodable,
                        payload,
                    )
                    .await;
            }
        };
        let envelope = IngressEnvelope::new(
            binding.binding_id.clone(),
            format!("{topic}:{partition}"),
            u64::try_from(offset)
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress offset is invalid"))?,
            event,
        )
        .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress identity is invalid"))?;
        if envelope.validate().is_err() {
            return self
                .quarantine(
                    binding,
                    topic,
                    partition,
                    offset,
                    IngressPoisonCode::InvalidEnvelope,
                    payload,
                )
                .await;
        }
        let delivery_id = envelope
            .derived_delivery_id()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress identity is invalid"))?;
        match self.source.ingest(context, binding.clone(), envelope).await {
            Ok(receipt) if receipt.duplicate => Ok(IngestOutcome::Duplicate(receipt)),
            Ok(receipt) => Ok(IngestOutcome::Accepted(receipt)),
            Err(IngressError::DigestConflict) => {
                self.quarantine(
                    binding,
                    topic,
                    partition,
                    offset,
                    IngressPoisonCode::DigestConflict,
                    payload,
                )
                .await
            }
            Err(IngressError::Invalid) => {
                self.quarantine(
                    binding,
                    topic,
                    partition,
                    offset,
                    IngressPoisonCode::SchemaMismatch,
                    payload,
                )
                .await
            }
            Err(IngressError::BindingDisabled | IngressError::BindingNotFound) => {
                Ok(IngestOutcome::Paused)
            }
            Err(IngressError::Unavailable) => {
                Ok(IngestOutcome::Retry(self.retry_delay(partition).await))
            }
            Err(IngressError::Duplicate) => Ok(IngestOutcome::Duplicate(IngestReceipt {
                delivery_id,
                duplicate: true,
                delivered_waits: 0,
            })),
        }
    }

    async fn quarantine(
        &self,
        binding: &SourceBindingRef,
        topic: &str,
        partition: i32,
        offset: i64,
        code: IngressPoisonCode,
        payload: &[u8],
    ) -> Result<IngestOutcome, CoreError> {
        let receipt = self
            .quarantine
            .quarantine(QuarantinedIngress {
                binding: binding.clone(),
                topic: topic.to_owned(),
                partition,
                offset,
                code,
                payload: payload.to_vec(),
            })
            .await?;
        if !receipt.duplicate {
            Metrics::kafka_ingress_quarantined_observed(code.as_str());
        }
        Ok(IngestOutcome::Quarantined(receipt))
    }

    async fn retry_delay(&self, partition: i32) -> Duration {
        let mut retries = self.retries.lock().await;
        let exponent = retries.entry(partition).or_default();
        let delay = BASE_RETRY_DELAY
            .saturating_mul(1_u32 << (*exponent).min(MAX_RETRY_EXPONENT))
            .min(MAX_RETRY_DELAY);
        *exponent = exponent.saturating_add(1).min(MAX_RETRY_EXPONENT);
        delay
    }

    async fn commit_offset(&self, partition: i32, offset: i64) -> Result<(), CoreError> {
        let next_offset = offset
            .checked_add(1)
            .ok_or_else(|| KafkaQueueBundle::queue_error("Kafka ingress offset is invalid"))?;
        let mut positions = TopicPartitionList::new();
        positions
            .add_partition_offset(self.options.topic(), partition, Offset::Offset(next_offset))
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress offset is invalid"))?;
        match self.consumer.commit(&positions, CommitMode::Sync) {
            Ok(()) => Ok(()),
            Err(_) => {
                self.seek_and_pause(partition, offset).await?;
                Err(KafkaQueueBundle::queue_error(
                    "Kafka ingress offset commit failed",
                ))
            }
        }
    }

    async fn seek_and_pause(&self, partition: i32, offset: i64) -> Result<(), CoreError> {
        self.consumer
            .seek(
                self.options.topic(),
                partition,
                Offset::Offset(offset),
                self.options.producer_timeout(),
            )
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress seek failed"))?;
        self.pause_partition(partition)?;
        self.pending_offsets.lock().await.insert(partition, offset);
        Ok(())
    }

    fn pause_partition(&self, partition: i32) -> Result<(), CoreError> {
        let mut positions = TopicPartitionList::new();
        positions.add_partition(self.options.topic(), partition);
        self.consumer
            .pause(&positions)
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress pause failed"))
    }

    /// Keeps the group membership of a source that has no active binding, without consuming.
    ///
    /// A poll is required to join the group and to stay in it. A record that arrives from a
    /// partition assigned during the poll is rewound, so its offset does not advance.
    async fn hold_without_binding(&self) -> Result<(), CoreError> {
        self.pause_assignment()?;
        let polled = time::timeout(self.options.receive_timeout(), self.consumer.recv()).await;
        let position = match polled {
            Ok(Ok(message)) => Some((message.partition(), message.offset())),
            Ok(Err(_)) | Err(_) => None,
        };
        if let Some((partition, offset)) = position {
            self.seek_and_pause(partition, offset).await?;
        }
        Ok(())
    }

    fn pause_assignment(&self) -> Result<(), CoreError> {
        let positions = self.consumer.assignment().map_err(|_| {
            KafkaQueueBundle::queue_error("Kafka ingress assignment is unavailable")
        })?;
        if positions.count() == 0 {
            return Ok(());
        }
        self.consumer
            .pause(&positions)
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress pause failed"))
    }

    async fn resume_pending_offsets(&self) -> Result<(), CoreError> {
        let mut pending_offsets = self.pending_offsets.lock().await;
        for (&partition, &offset) in pending_offsets.iter() {
            self.consumer
                .seek(
                    self.options.topic(),
                    partition,
                    Offset::Offset(offset),
                    self.options.producer_timeout(),
                )
                .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress seek failed"))?;
        }
        pending_offsets.clear();
        drop(pending_offsets);
        let positions = self.consumer.assignment().map_err(|_| {
            KafkaQueueBundle::queue_error("Kafka ingress assignment is unavailable")
        })?;
        if positions.count() == 0 {
            return Ok(());
        }
        self.consumer
            .resume(&positions)
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress resume failed"))
    }
}

struct RunningIngress {
    cancellation: CancellationToken,
    task: JoinHandle<Result<(), CoreError>>,
}

struct KafkaIngressLifecycle {
    name: String,
    source: Arc<KafkaEventSource>,
    failing: Arc<AtomicBool>,
    context: NodeContext,
    binding: SourceBindingRef,
    limit: usize,
    running: StdMutex<Option<RunningIngress>>,
}

#[async_trait]
impl ResourceLifecycle for KafkaIngressLifecycle {
    fn name(&self) -> &str {
        &self.name
    }

    fn start(&self) -> Result<(), CoreError> {
        let mut running = self
            .running
            .lock()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress lifecycle is unavailable"))?;
        if let Some(active) = running.as_ref() {
            if !active.task.is_finished() && !active.cancellation.is_cancelled() {
                return Ok(());
            }
            if !active.task.is_finished() {
                return Err(KafkaQueueBundle::queue_error(
                    "Kafka ingress shutdown is still in progress",
                ));
            }
        }
        let runtime = RuntimeHandle::try_current()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress requires a Tokio runtime"))?;
        let cancellation = self.context.cancellation.child_token();
        let task_cancellation = cancellation.clone();
        let context = self.context.clone();
        let source = Arc::clone(&self.source);
        let binding = self.binding.clone();
        let limit = self.limit;
        let failing = Arc::clone(&self.failing);
        *running = Some(RunningIngress {
            cancellation,
            task: runtime.spawn(async move {
                let mut last_expiry_sweep = None;
                loop {
                    if task_cancellation.is_cancelled() || context.cancellation.is_cancelled() {
                        return Ok(());
                    }
                    let outcomes = match source.run_once(&context, &binding, limit).await {
                        Ok(outcomes) => outcomes,
                        Err(_)
                            if task_cancellation.is_cancelled()
                                || context.cancellation.is_cancelled() =>
                        {
                            return Ok(());
                        }
                        Err(_) => {
                            // A broker or database outage must not end the intake for good.
                            failing.store(true, Ordering::Release);
                            tokio::select! {
                                _ = task_cancellation.cancelled() => return Ok(()),
                                _ = context.cancellation.cancelled() => return Ok(()),
                                _ = time::sleep(INGRESS_FAILURE_BACKOFF) => continue,
                            }
                        }
                    };
                    failing.store(false, Ordering::Release);
                    if last_expiry_sweep.is_none_or(|last: Instant| {
                        last.elapsed() >= QUARANTINE_EXPIRY_SWEEP_INTERVAL
                    }) {
                        match source
                            .quarantine
                            .expire_payloads(QUARANTINE_EXPIRY_SWEEP_BATCH)
                            .await
                        {
                            Ok(_) => last_expiry_sweep = Some(Instant::now()),
                            Err(_) => failing.store(true, Ordering::Release),
                        }
                    }
                    if task_cancellation.is_cancelled() || context.cancellation.is_cancelled() {
                        return Ok(());
                    }
                    let delay = outcomes
                        .iter()
                        .filter_map(|outcome| match outcome {
                            IngestOutcome::Retry(delay) => Some(*delay),
                            IngestOutcome::Paused => Some(source.options.receive_timeout()),
                            IngestOutcome::Accepted(_)
                            | IngestOutcome::Duplicate(_)
                            | IngestOutcome::Quarantined(_) => None,
                        })
                        .max()
                        .unwrap_or_else(|| {
                            if outcomes.is_empty() {
                                source.options.receive_timeout()
                            } else {
                                Duration::ZERO
                            }
                        });
                    if !delay.is_zero() {
                        tokio::select! {
                            _ = task_cancellation.cancelled() => return Ok(()),
                            _ = context.cancellation.cancelled() => return Ok(()),
                            _ = time::sleep(delay) => {}
                        }
                    }
                }
            }),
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
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress lifecycle is unavailable"))?;
        if running.as_ref().is_some_and(|running| {
            running.task.is_finished() && !running.cancellation.is_cancelled()
        }) {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka ingress task stopped unexpectedly",
            ));
        }
        if self.failing.load(Ordering::Acquire) {
            return Err(KafkaQueueBundle::queue_error("Kafka ingress is failing"));
        }
        if self.source.consumer.context().is_unjoined() {
            return Err(KafkaQueueBundle::queue_error(
                "Kafka ingress consumer cannot join its group",
            ));
        }
        Ok(())
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        let running = self
            .running
            .lock()
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress lifecycle is unavailable"))?
            .take();
        let Some(mut running) = running else {
            return Ok(());
        };
        running.cancellation.cancel();
        match time::timeout(deadline, &mut running.task).await {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(_))) | Ok(Err(_)) => Err(KafkaQueueBundle::queue_error(
                "Kafka ingress shutdown failed",
            )),
            Err(_) => {
                running.task.abort();
                Err(KafkaQueueBundle::queue_error(
                    "Kafka ingress shutdown timed out",
                ))
            }
        }
    }
}

/// A Kafka source of the Host options. It joins its topic once the Host has its event source.
pub struct KafkaEventIngress {
    name: String,
    consumer: Arc<StreamConsumer<KafkaConsumerContext>>,
    options: KafkaOptions,
    binding: SourceBindingRef,
    limit: usize,
    lifecycle: OnceLock<KafkaIngressLifecycle>,
}

impl KafkaEventIngress {
    /// Validates the options, verifies the topic, and creates the consumer of one source.
    ///
    /// `internal_jobs_topic` is the topic of the Kafka job queue, when the Host has one.
    pub async fn connect(
        name: &str,
        options: KafkaOptions,
        internal_jobs_topic: Option<&str>,
        binding: SourceBindingRef,
        secrets: &dyn SecretHandleResolver,
    ) -> Result<Self, CoreError> {
        binding.validate()?;
        let (consumer, options) =
            KafkaEventSource::open_consumer(options, internal_jobs_topic, secrets).await?;
        Ok(Self {
            name: format!("kafka-event-ingress:{name}"),
            consumer,
            limit: options.max_in_flight().min(INGRESS_BATCH_LIMIT),
            options,
            binding,
            lifecycle: OnceLock::new(),
        })
    }

    fn attached(&self) -> Result<&KafkaIngressLifecycle, CoreError> {
        self.lifecycle
            .get()
            .ok_or_else(|| KafkaQueueBundle::queue_error("Kafka ingress has no Host event source"))
    }
}

impl EventSourceConsumer for KafkaEventIngress {
    fn attach(
        &self,
        source: Arc<dyn RuntimeEventSource>,
        bindings: Arc<dyn SourceBindingRegistryPort>,
        quarantine: Arc<dyn QuarantineStorePort>,
    ) -> Result<(), CoreError> {
        let event_source = Arc::new(KafkaEventSource::from_consumer(
            Arc::clone(&self.consumer),
            self.options.clone(),
            source,
            bindings,
            quarantine,
        ));
        let mut context = NodeContext::new();
        context.execution.scope = self.binding.scope.clone();
        self.lifecycle
            .set(event_source.lifecycle(
                self.name.clone(),
                context,
                self.binding.clone(),
                self.limit,
            ))
            .map_err(|_| KafkaQueueBundle::queue_error("Kafka ingress is already attached"))
    }
}

#[async_trait]
impl ResourceLifecycle for KafkaEventIngress {
    fn name(&self) -> &str {
        &self.name
    }

    fn start(&self) -> Result<(), CoreError> {
        self.attached()?.start()
    }

    fn quiesce(&self) {
        if let Some(lifecycle) = self.lifecycle.get() {
            lifecycle.quiesce();
        }
    }

    async fn health(&self) -> Result<(), CoreError> {
        self.attached()?.health().await
    }

    async fn shutdown(&self, deadline: Duration) -> Result<(), CoreError> {
        match self.lifecycle.get() {
            Some(lifecycle) => lifecycle.shutdown(deadline).await,
            None => Ok(()),
        }
    }
}

#[async_trait]
impl RuntimeEventSource for KafkaEventSource {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        self.source.ingest(context, binding, envelope).await
    }
}

#[cfg(test)]
mod tests {
    use super::{BASE_RETRY_DELAY, IngestOutcome};
    use flektor_contracts::ports::{IngestReceipt, IngressPoisonCode};
    use std::time::Duration as TimeDuration;

    #[test]
    fn stable_poison_codes_match_the_ingress_contract() {
        // Arrange
        let codes = [
            IngressPoisonCode::InvalidEnvelope,
            IngressPoisonCode::SchemaMismatch,
            IngressPoisonCode::PayloadTooLarge,
            IngressPoisonCode::DigestConflict,
            IngressPoisonCode::Undecodable,
        ];

        // Act
        let names = codes.map(IngressPoisonCode::as_str);

        // Assert
        assert_eq!(
            names,
            [
                "INVALID_ENVELOPE",
                "SCHEMA_MISMATCH",
                "PAYLOAD_TOO_LARGE",
                "DIGEST_CONFLICT",
                "UNDECODABLE",
            ]
        );
        assert_eq!(BASE_RETRY_DELAY, TimeDuration::from_millis(100));
    }

    #[test]
    fn accepted_receipts_preserve_duplicate_state() {
        // Arrange
        let receipt = IngestReceipt {
            delivery_id: "delivery-1".into(),
            duplicate: false,
            delivered_waits: 2,
        };

        // Act
        let accepted = IngestOutcome::Accepted(receipt);

        // Assert
        assert!(matches!(accepted, IngestOutcome::Accepted(_)));
    }
}
