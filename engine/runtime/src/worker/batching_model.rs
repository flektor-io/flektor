use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::Instant as TimeInstant;
use tokio::time::timeout_at as TimeTimeoutAt;

use crate::contracts::ports::{JobConsumer, JobControl, JobDelivery};
use crate::domain::context::{
    DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId,
};
use crate::domain::error::CoreError;
use crate::domain::state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION};
use async_trait::async_trait;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::domain::node::NodeDefinition;
use crate::policy::admission::{AdmissionConfig, AdmissionController, ResourceRequest};

#[derive(Clone, Debug)]
pub struct BatchingModelOptions {
    pub receive_limit: usize,
    pub concurrency: usize,
    pub delivery_retry_delay: Duration,
    pub shutdown_grace: Duration,
    pub max_batches: Option<usize>,
    pub max_empty_receives: Option<usize>,
}

impl Default for BatchingModelOptions {
    fn default() -> Self {
        Self {
            receive_limit: 1,
            concurrency: 4,
            delivery_retry_delay: Duration::from_millis(1),
            shutdown_grace: Duration::from_secs(5),
            max_batches: None,
            max_empty_receives: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchingModelOutcome {
    pub batches: usize,
    pub empty_receives: usize,
    pub deliveries_received: usize,
    pub deliveries_acked: usize,
    pub deliveries_retried: usize,
    pub deliveries_returned: usize,
    pub in_flight_peak: usize,
    pub drained: usize,
    pub aborted: usize,
    pub batch_sizes: Vec<usize>,
}

#[derive(Default)]
struct ModelCounters {
    batches: AtomicUsize,
    empty_receives: AtomicUsize,
    deliveries_received: AtomicUsize,
    deliveries_acked: AtomicUsize,
    deliveries_retried: AtomicUsize,
    deliveries_returned: AtomicUsize,
    in_flight: AtomicUsize,
    in_flight_peak: AtomicUsize,
    batch_sizes: Mutex<Vec<usize>>,
}

pub struct BatchingModel<C> {
    consumer: Arc<C>,
    admission: Arc<AdmissionController>,
    options: BatchingModelOptions,
    counters: Arc<ModelCounters>,
}

impl<C> BatchingModel<C>
where
    C: JobConsumer + 'static,
{
    pub fn new(consumer: Arc<C>, options: BatchingModelOptions) -> Result<Arc<Self>, CoreError> {
        if options.receive_limit == 0 {
            return Err(CoreError::Queue {
                reason: "batching model receive_limit must be positive".into(),
            });
        }
        if options.concurrency == 0 {
            return Err(CoreError::Queue {
                reason: "batching model concurrency must be positive".into(),
            });
        }
        let admission = AdmissionController::new(AdmissionConfig::fixed(options.concurrency))
            .map_err(|error| CoreError::Message {
                message: error.into(),
            })?;
        Ok(Arc::new(Self {
            consumer,
            admission,
            options,
            counters: Arc::new(ModelCounters::default()),
        }))
    }

    pub fn set_concurrency(&self, concurrency: usize) -> usize {
        self.admission.set_limit(concurrency)
    }

    pub fn permits_in_use(&self) -> usize {
        self.admission.permits_in_use()
    }

    pub async fn run<F, H>(
        &self,
        context: &NodeContext,
        cancellation: CancellationToken,
        handler: F,
    ) -> Result<BatchingModelOutcome, CoreError>
    where
        F: Fn(Job) -> H + Clone + Send + Sync + 'static,
        H: Future<Output = Result<(), CoreError>> + Send + 'static,
    {
        let mut joins: JoinSet<Result<(), CoreError>> = JoinSet::new();
        let mut empty_streak = 0usize;
        loop {
            if cancellation.is_cancelled() {
                break;
            }
            if self
                .options
                .max_batches
                .is_some_and(|max| self.counters.batches.load(Ordering::Relaxed) >= max)
            {
                break;
            }

            while let Some(joined) = joins.try_join_next() {
                let task = joined.map_err(|_error| CoreError::Queue {
                    reason: format!("batch handler task failed: {error}", error = "<redacted>"),
                })?;
                task?;
            }

            // Admission happens before receive_batch. This keeps a provider from leasing more
            // deliveries than the worker can process while it waits for permits.
            let batch_limit = self.options.receive_limit.min(self.admission.limit());
            let mut permits = Vec::with_capacity(batch_limit);
            let mut cancelled_before_receive = false;
            for _ in 0..batch_limit {
                let Some(permit) = self
                    .admission
                    .acquire(&cancellation, ResourceRequest::default())
                    .await
                else {
                    cancelled_before_receive = true;
                    break;
                };
                permits.push(permit);
            }
            if cancelled_before_receive {
                drop(permits);
                break;
            }

            let received = self.consumer.receive_batch(context, batch_limit).await?;
            self.counters.batches.fetch_add(1, Ordering::Relaxed);
            self.counters
                .batch_sizes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(received.len());
            if received.is_empty() {
                empty_streak += 1;
                self.counters.empty_receives.fetch_add(1, Ordering::Relaxed);
                drop(permits);
                if self
                    .options
                    .max_empty_receives
                    .is_some_and(|max| empty_streak >= max)
                {
                    break;
                }
                TaskYieldNow().await;
                continue;
            }
            empty_streak = 0;
            for delivery in received {
                let Some(permit) = permits.pop() else {
                    let retry_error = CoreError::Message {
                        message: "provider returned more deliveries than were admitted".into(),
                    };
                    delivery
                        .control
                        .retry(context, &retry_error, self.options.delivery_retry_delay)
                        .await?;
                    self.counters
                        .deliveries_returned
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                };
                self.counters
                    .deliveries_received
                    .fetch_add(1, Ordering::Relaxed);
                self.counters.in_flight.fetch_add(1, Ordering::Relaxed);
                self.counters.in_flight_peak.fetch_max(
                    self.counters.in_flight.load(Ordering::Relaxed),
                    Ordering::Relaxed,
                );
                let handler = handler.clone();
                let control = delivery.control;
                let job = delivery.job;
                let context = context.clone();
                let retry_delay = self.options.delivery_retry_delay;
                let counters = self.counters.clone();
                joins.spawn(async move {
                    let _permit = permit;
                    let result = match handler(job).await {
                        Ok(()) => match control.ack(&context).await {
                            Ok(()) => {
                                counters.deliveries_acked.fetch_add(1, Ordering::Relaxed);
                                Ok(())
                            }
                            Err(error) => {
                                counters.deliveries_retried.fetch_add(1, Ordering::Relaxed);
                                control.retry(&context, &error, retry_delay).await
                            }
                        },
                        Err(error) => {
                            counters.deliveries_retried.fetch_add(1, Ordering::Relaxed);
                            control.retry(&context, &error, retry_delay).await
                        }
                    };
                    counters.in_flight.fetch_sub(1, Ordering::Relaxed);
                    result
                });
            }
            drop(permits);
        }

        let mut drained = 0usize;
        let mut first_error = None;
        let shutdown_deadline = TimeInstant::now() + self.options.shutdown_grace;
        let timed_out = {
            let drain = async {
                while let Some(joined) = joins.join_next().await {
                    drained += 1;
                    match joined {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                        Err(_error) => {
                            if first_error.is_none() {
                                first_error = Some(CoreError::Queue {
                                    reason: format!(
                                        "batch handler task failed: {error}",
                                        error = "<redacted>"
                                    ),
                                });
                            }
                        }
                    }
                }
            };
            TimeTimeoutAt(shutdown_deadline, drain).await.is_err()
        };
        let aborted = if timed_out {
            let remaining = joins.len();
            joins.abort_all();
            while joins.join_next().await.is_some() {}
            remaining
        } else {
            0
        };

        if let Some(error) = first_error {
            return Err(error);
        }

        Ok(BatchingModelOutcome {
            batches: self.counters.batches.load(Ordering::Relaxed),
            empty_receives: self.counters.empty_receives.load(Ordering::Relaxed),
            deliveries_received: self.counters.deliveries_received.load(Ordering::Relaxed),
            deliveries_acked: self.counters.deliveries_acked.load(Ordering::Relaxed),
            deliveries_retried: self.counters.deliveries_retried.load(Ordering::Relaxed),
            deliveries_returned: self.counters.deliveries_returned.load(Ordering::Relaxed),
            in_flight_peak: self.counters.in_flight_peak.load(Ordering::Relaxed),
            drained,
            aborted,
            batch_sizes: self
                .counters
                .batch_sizes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
        })
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: fixture execution."
)]
pub fn fixture_job(id: u64) -> Job {
    Job {
        schema_version: NORMALIZED_SCHEMA_VERSION,
        execution: ExecutionRef::new(format!("fixture-exec-{id}"), "run-0")
            .expect("fixture execution"),
        invocation_id: InvocationId::new(format!("fixture-invocation-{id}"))
            .expect("fixture invocation"),
        namespace: String::new(),
        environment: String::new(),
        enqueued_at: None,
        generation: 0,
        definition_hash: DefinitionHash::legacy_empty(),
        transition_id: TransitionId::new(format!("fixture-transition-{id}"))
            .expect("fixture transition"),
        node: JobNodeRef::try_from(NodeDefinition {
            id: format!("fixture-node-{id}"),
            ..NodeDefinition::default()
        })
        .expect("fixture node"),
        kind: JobKind::Run,
    }
}

pub struct FixtureConsumer {
    self_weak: Weak<FixtureConsumer>,
    jobs: Mutex<VecDeque<Job>>,
    over_return: AtomicUsize,
    fail_next_receives: AtomicUsize,
    receive_calls: AtomicUsize,
    empty_receives: AtomicUsize,
    deliveries_granted: AtomicUsize,
    acknowledgements: AtomicUsize,
    retries: AtomicUsize,
    revoked: Mutex<Vec<String>>,
}

impl FixtureConsumer {
    pub fn new(jobs: Vec<Job>) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            self_weak: weak.clone(),
            jobs: Mutex::new(jobs.into()),
            over_return: AtomicUsize::new(0),
            fail_next_receives: AtomicUsize::new(0),
            receive_calls: AtomicUsize::new(0),
            empty_receives: AtomicUsize::new(0),
            deliveries_granted: AtomicUsize::new(0),
            acknowledgements: AtomicUsize::new(0),
            retries: AtomicUsize::new(0),
            revoked: Mutex::new(Vec::new()),
        })
    }

    pub fn with_over_return(self: &Arc<Self>, over_return: usize) -> Arc<Self> {
        self.over_return.store(over_return, Ordering::Relaxed);
        self.clone()
    }

    pub fn fail_next_receives(self: &Arc<Self>, count: usize) -> Arc<Self> {
        self.fail_next_receives.store(count, Ordering::Relaxed);
        self.clone()
    }

    pub fn revoke_lease(&self, delivery_id: &str) {
        self.revoked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(delivery_id.to_owned());
    }

    pub fn lease_revoked(&self, delivery_id: &str) -> bool {
        self.revoked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&delivery_id.to_owned())
    }

    pub fn receive_calls(&self) -> usize {
        self.receive_calls.load(Ordering::Relaxed)
    }

    pub fn empty_receives(&self) -> usize {
        self.empty_receives.load(Ordering::Relaxed)
    }

    pub fn deliveries_granted(&self) -> usize {
        self.deliveries_granted.load(Ordering::Relaxed)
    }

    pub fn acknowledgements(&self) -> usize {
        self.acknowledgements.load(Ordering::Relaxed)
    }

    pub fn retries(&self) -> usize {
        self.retries.load(Ordering::Relaxed)
    }

    pub fn outstanding(&self) -> usize {
        self.jobs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

#[async_trait]
impl JobConsumer for FixtureConsumer {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: fixture consumer stays alive for its deliveries."
    )]
    async fn receive_batch(
        &self,
        _context: &NodeContext,
        limit: usize,
    ) -> Result<Vec<JobDelivery>, CoreError> {
        self.receive_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_next_receives.load(Ordering::Relaxed) > 0 {
            self.fail_next_receives.fetch_sub(1, Ordering::Relaxed);
            return Err(CoreError::Queue {
                reason: "fixture consumer failed".into(),
            });
        }
        let mut jobs = self.jobs.lock().unwrap_or_else(PoisonError::into_inner);
        let available = jobs.len();
        let requested = limit
            .saturating_add(self.over_return.load(Ordering::Relaxed))
            .min(available);
        let mut deliveries = Vec::with_capacity(requested);
        for _ in 0..requested {
            let Some(job) = jobs.pop_front() else {
                break;
            };
            let delivery_id = format!(
                "fixture-delivery-{}",
                self.deliveries_granted.load(Ordering::Relaxed)
            );
            self.deliveries_granted.fetch_add(1, Ordering::Relaxed);
            let consumer = self
                .self_weak
                .upgrade()
                .expect("fixture consumer stays alive for its deliveries");
            deliveries.push(JobDelivery {
                control: Arc::new(FixtureDeliveryControl {
                    consumer,
                    delivery_id,
                    job: Some(job.clone()),
                }),
                job,
            });
        }
        if requested == 0 {
            self.empty_receives.fetch_add(1, Ordering::Relaxed);
        }
        Ok(deliveries)
    }
}

pub struct FixtureDeliveryControl {
    consumer: Arc<FixtureConsumer>,
    delivery_id: String,
    job: Option<Job>,
}

#[async_trait]
impl JobControl for FixtureDeliveryControl {
    async fn ack(&self, _context: &NodeContext) -> Result<(), CoreError> {
        if self.consumer.lease_revoked(&self.delivery_id) {
            return Err(CoreError::Queue {
                reason: "fixture delivery lease expired before acknowledgement".into(),
            });
        }
        self.consumer
            .acknowledgements
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retry(
        &self,
        _context: &NodeContext,
        _error: &CoreError,
        _delay: Duration,
    ) -> Result<(), CoreError> {
        if let Some(job) = &self.job {
            self.consumer
                .jobs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push_back(job.clone());
        }
        self.consumer.retries.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::future::Ready as StdFutureReady;
    use std::future::ready as StdFutureReadyAlias;
    use std::sync::Mutex as SyncMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::task::yield_now as TaskYieldNow;

    use crate::worker::batching_model::{
        BatchingModel, BatchingModelOptions, FixtureConsumer, fixture_job,
    };

    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::state::Job;

    use std::sync::Arc;
    use std::time::Duration;

    use tokio_util::sync::CancellationToken;

    fn consumer(jobs: usize) -> Arc<FixtureConsumer> {
        FixtureConsumer::new((0..jobs).map(|id| fixture_job(id as u64)).collect())
    }

    fn immediate()
    -> impl Fn(Job) -> StdFutureReady<Result<(), CoreError>> + Clone + Send + Sync + 'static {
        |_| StdFutureReadyAlias(Ok(()))
    }

    #[tokio::test]
    async fn every_delivery_is_processed_exactly_once_at_every_requested_limit() {
        for limit in [1usize, 4, 8, 32] {
            // Arrange
            let consumer = consumer(65);
            let model = BatchingModel::new(
                consumer.clone(),
                BatchingModelOptions {
                    receive_limit: limit,
                    concurrency: 32,
                    max_empty_receives: Some(1),
                    ..BatchingModelOptions::default()
                },
            )
            .expect("model");

            // Act
            let outcome = model
                .run(&NodeContext::new(), CancellationToken::new(), immediate())
                .await
                .expect("run");

            // Assert
            assert_eq!(outcome.deliveries_received, 65, "limit {limit}");
            assert_eq!(outcome.deliveries_acked, 65, "limit {limit}");
            assert_eq!(outcome.deliveries_retried, 0, "limit {limit}");
            assert_eq!(outcome.aborted, 0, "limit {limit}");
            assert_eq!(consumer.deliveries_granted(), 65, "limit {limit}");
            assert_eq!(consumer.acknowledgements(), 65, "limit {limit}");
            assert_eq!(consumer.retries(), 0, "limit {limit}");
            assert!(
                outcome.batch_sizes.iter().all(|size| *size <= limit),
                "no batch exceeds the requested limit"
            );
        }
    }

    #[tokio::test]
    async fn empty_polling_is_recorded_without_consuming_deliveries() {
        // Arrange
        let consumer = consumer(3);
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 4,
                concurrency: 1,
                max_batches: Some(8),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");

        // Act
        let outcome = model
            .run(&NodeContext::new(), CancellationToken::new(), immediate())
            .await
            .expect("run");

        // Assert
        assert_eq!(outcome.deliveries_received, 3);
        assert_eq!(outcome.batches, 8);
        assert_eq!(outcome.empty_receives, 5);
        assert_eq!(consumer.empty_receives(), 5);
    }

    #[tokio::test]
    async fn partial_batches_preserve_identity() {
        // Arrange
        let consumer = consumer(10);
        let seen = Arc::new(SyncMutex::new(Vec::new()));
        let seen_for_handler = seen.clone();
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 8,
                concurrency: 8,
                max_batches: Some(2),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let handler = move |job: Job| {
            let seen = seen_for_handler.clone();
            async move {
                seen.lock()
                    .expect("seen lock")
                    .push(job.invocation_id.to_string());
                Ok(())
            }
        };

        // Act
        let outcome = model
            .run(&NodeContext::new(), CancellationToken::new(), handler)
            .await
            .expect("run");

        // Assert
        assert_eq!(outcome.batch_sizes, vec![8, 2]);
        let seen = seen.lock().expect("seen lock");
        let mut expected: Vec<String> = (0..10)
            .map(|id| format!("fixture-invocation-{id}"))
            .collect();
        let mut actual = seen.clone();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
        assert_eq!(consumer.deliveries_granted(), 10);
    }

    #[tokio::test]
    async fn admission_saturation_bounds_in_flight_work() {
        // Arrange
        let consumer = consumer(3);
        let release = CancellationToken::new();
        let release_for_handler = release.clone();
        let started = Arc::new(AtomicUsize::new(0));
        let started_for_handler = started.clone();
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 3,
                concurrency: 1,
                max_batches: Some(1),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let handler = move |_job: Job| {
            started_for_handler.fetch_add(1, Ordering::SeqCst);
            let release = release_for_handler.clone();
            async move {
                release.cancelled().await;
                Ok(())
            }
        };
        let run_model = model.clone();
        let run = tokio::spawn(async move {
            run_model
                .run(&NodeContext::new(), CancellationToken::new(), handler)
                .await
        });
        while model.permits_in_use() < 1 {
            TaskYieldNow().await;
        }

        // Act
        let saturated = started.load(Ordering::SeqCst);
        let in_flight = model.permits_in_use();
        release.cancel();

        // Assert
        let outcome = run.await.expect("run task").expect("run");
        assert_eq!(saturated, 1);
        assert_eq!(in_flight, 1);
        assert_eq!(outcome.deliveries_acked, 1);
        assert_eq!(outcome.in_flight_peak, 1);
    }

    #[tokio::test]
    async fn cancellation_returns_unprocessed_deliveries_and_drains_in_flight() {
        // Arrange
        let consumer = consumer(6).with_over_return(1);
        let cancelled = CancellationToken::new();
        let released = CancellationToken::new();
        let released_for_handler = released.clone();
        let handler = move |_job: Job| {
            let released = released_for_handler.clone();
            async move {
                released.cancelled().await;
                Ok(())
            }
        };
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 1,
                concurrency: 1,
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let run_model = model.clone();
        let run_cancellation = cancelled.clone();
        let run = tokio::spawn(async move {
            run_model
                .run(&NodeContext::new(), run_cancellation, handler)
                .await
        });
        while model.permits_in_use() < 1 {
            TaskYieldNow().await;
        }

        // Act
        cancelled.cancel();
        released.cancel();

        // Assert
        let outcome = run.await.expect("run task").expect("run");
        assert_eq!(outcome.deliveries_received, 1);
        assert_eq!(outcome.deliveries_returned, 1);
        assert_eq!(outcome.deliveries_acked, 1);
        assert_eq!(outcome.deliveries_retried, 0);
        assert_eq!(outcome.aborted, 0);
        assert_eq!(
            consumer.outstanding(),
            5,
            "the returned delivery joins the unreceived jobs"
        );
        assert_eq!(
            consumer.retries(),
            1,
            "the returned delivery is queued again"
        );
    }

    #[tokio::test]
    async fn handler_errors_retry_until_success_without_dropping() {
        // Arrange
        let consumer = consumer(2);
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_for_handler = attempts.clone();
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 1,
                concurrency: 2,
                max_batches: Some(32),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let handler = move |_job: Job| {
            let attempts = attempts_for_handler.clone();
            async move {
                if attempts.fetch_add(1, Ordering::SeqCst).is_multiple_of(2) {
                    Err(CoreError::Queue {
                        reason: "fixture handler failure".into(),
                    })
                } else {
                    Ok(())
                }
            }
        };

        // Act
        let outcome = model
            .run(&NodeContext::new(), CancellationToken::new(), handler)
            .await
            .expect("run");

        // Assert
        assert_eq!(outcome.deliveries_acked, 2);
        assert_eq!(outcome.deliveries_retried, 2);
        assert_eq!(outcome.deliveries_returned, 0);
        assert_eq!(
            outcome.deliveries_received,
            outcome.deliveries_acked + outcome.deliveries_retried
        );
        assert_eq!(consumer.retries(), 2);
        assert_eq!(consumer.outstanding(), 0);
    }

    #[tokio::test]
    async fn an_expired_lease_is_renewed_through_redelivery() {
        // Arrange
        let consumer = consumer(2);
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 1,
                concurrency: 1,
                max_batches: Some(16),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let revoke_next = Arc::new(AtomicUsize::new(1));
        let consumer_for_handler = consumer.clone();
        let revoke_for_handler = revoke_next.clone();
        let handler = move |_job: Job| {
            let consumer = consumer_for_handler.clone();
            let revoke = revoke_for_handler.clone();
            async move {
                if revoke.load(Ordering::SeqCst) > 0 {
                    revoke.fetch_sub(1, Ordering::SeqCst);
                    consumer.revoke_lease(&format!(
                        "fixture-delivery-{}",
                        consumer
                            .deliveries_granted
                            .load(Ordering::SeqCst)
                            .saturating_sub(1)
                    ));
                }
                Ok(())
            }
        };

        // Act
        let outcome = model
            .run(&NodeContext::new(), CancellationToken::new(), handler)
            .await
            .expect("run");

        // Assert
        assert_eq!(outcome.deliveries_acked, 2);
        assert_eq!(outcome.deliveries_retried, 1);
        assert_eq!(consumer.retries(), 1);
        assert_eq!(consumer.acknowledgements(), 2);
        assert_eq!(consumer.outstanding(), 0);
    }

    #[tokio::test]
    async fn a_consumer_error_fails_the_model_like_the_worker_loop() {
        // Arrange
        let consumer = consumer(4).fail_next_receives(1);
        let model = BatchingModel::new(
            consumer,
            BatchingModelOptions {
                receive_limit: 4,
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");

        // Act
        let error = model
            .run(&NodeContext::new(), CancellationToken::new(), immediate())
            .await
            .expect_err("consumer error must fail the run");

        // Assert
        assert!(error.to_string().contains("<redacted>"));
    }

    #[tokio::test]
    async fn a_provider_over_return_is_processed_without_dropping_a_delivery() {
        // Arrange
        let consumer = consumer(5).with_over_return(3);
        let model = BatchingModel::new(
            consumer.clone(),
            BatchingModelOptions {
                receive_limit: 2,
                concurrency: 2,
                max_empty_receives: Some(1),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");

        // Act
        let outcome = model
            .run(&NodeContext::new(), CancellationToken::new(), immediate())
            .await
            .expect("run");

        // Assert
        assert_eq!(outcome.batch_sizes, vec![5, 3, 1, 0]);
        assert_eq!(outcome.deliveries_received, 5);
        assert_eq!(outcome.deliveries_acked, 5);
        assert_eq!(outcome.deliveries_returned, 4);
        assert_eq!(consumer.deliveries_granted(), 9);
        assert_eq!(consumer.retries(), 4);
        assert_eq!(consumer.outstanding(), 0);
    }

    #[tokio::test]
    async fn drain_completes_in_flight_work_before_returning() {
        // Arrange
        let consumer = consumer(4);
        let release = CancellationToken::new();
        let release_for_handler = release.clone();
        let handler = move |_job: Job| {
            let release = release_for_handler.clone();
            async move {
                release.cancelled().await;
                Ok(())
            }
        };
        let model = BatchingModel::new(
            consumer,
            BatchingModelOptions {
                receive_limit: 4,
                concurrency: 4,
                shutdown_grace: Duration::from_secs(5),
                max_batches: Some(1),
                ..BatchingModelOptions::default()
            },
        )
        .expect("model");
        let run_model = model.clone();
        let run = tokio::spawn(async move {
            run_model
                .run(&NodeContext::new(), CancellationToken::new(), handler)
                .await
        });
        while model.permits_in_use() < 4 {
            TaskYieldNow().await;
        }

        // Act
        release.cancel();

        // Assert
        let outcome = run.await.expect("run task").expect("run");
        assert_eq!(outcome.deliveries_acked, 4);
        assert_eq!(outcome.drained, 4);
        assert_eq!(outcome.aborted, 0);
    }
}
