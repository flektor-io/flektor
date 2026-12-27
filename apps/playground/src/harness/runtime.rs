use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use flektor_contracts::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
use flektor_contracts::domain::state::{ExecutionView, Job, JobKind};
use flektor_contracts::domain::utils::JsonMap;
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::ports::{ExecutionEvent, ExecutionJournalStore, JobConsumer, RuntimePorts};
use flektor_core::application::operators::BuiltinOperators;
use flektor_runtime::execution::{
    DurableOptions, ExecutionKernel, ExecutionResult, KernelContext, Signal, TestIdGen,
};
use flektor_runtime::internal::{StartOptions, WakeReason};
use flektor_runtime::local::volatile::{
    VolatileBlobStore, VolatileCache, VolatileClock, VolatileEventBus, VolatileExecutionStore,
    VolatileHumanTaskStore, VolatileJobQueue, VolatileLockPort, VolatilePromiseStore,
    VolatileRegistry, VolatileScheduler, VolatileStateStore,
};
use tokio_util::sync::CancellationToken;

use crate::harness::FIXED_SEED;

pub struct RuntimeHarness {
    pub clock: Arc<VolatileClock>,
    pub queue: Arc<VolatileJobQueue>,
    pub store: Arc<VolatileExecutionStore>,
    pub state: Arc<VolatileStateStore>,
    pub events: Arc<VolatileEventBus>,
    pub promises: Arc<VolatilePromiseStore>,
    pub human_tasks: Arc<VolatileHumanTaskStore>,
    pub locks: Arc<VolatileLockPort>,
    pub cache: Arc<VolatileCache>,
    pub id_generator: Arc<TestIdGen>,
    pub context: NodeContext,
    pub kernel: ExecutionKernel,
}

impl RuntimeHarness {
    pub fn new() -> Result<Self, String> {
        let clock = Arc::new(VolatileClock::at(
            DateTime::parse_from_rfc3339("2023-11-14T22:13:20Z")
                .map_err(|error| error.to_string())?
                .with_timezone(&Utc),
        ));
        let queue = VolatileJobQueue::new(128);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let state = VolatileStateStore::new();
        let events = VolatileEventBus::new(queue.clone());
        let promises = VolatilePromiseStore::new_with_queue(queue.clone(), Some(clock.clone()));
        let human_tasks =
            VolatileHumanTaskStore::new_with_queue(queue.clone(), Some(clock.clone()));
        let locks = VolatileLockPort::new(queue.clone());
        let blobs = VolatileBlobStore::new();
        let scheduler = VolatileScheduler::new(queue.clone(), Some(clock.clone()));
        let cache = VolatileCache::new(None);
        let id_generator = Arc::new(TestIdGen::default());
        let builtin = BuiltinOperators::with_builtins().map_err(|error| error.to_string())?;
        let registry = VolatileRegistry::new(Some(Arc::new(builtin)), HashMap::new());

        let mut ports = RuntimePorts {
            cache: Some(cache.clone()),
            lock: Some(locks.clone()),
            scheduler: Some(scheduler.clone()),
            state: Some(state.clone()),
            events: Some(events.clone()),
            promises: Some(promises.clone()),
            human_tasks: Some(human_tasks.clone()),
            blob_store: Some(blobs.clone()),
            ..RuntimePorts::default()
        };
        ports.available_extensions.insert("playground".into());

        let context = NodeContext {
            cancellation: CancellationToken::new(),
            control_receipt: None,
            executor_slot: None,
            execution: ExecutionContext {
                workflow_id: "playground".into(),
                version: "1.0.0".into(),
                namespace: "demo".into(),
                environment: "test".into(),
                random_seed: Some(FIXED_SEED),
                ..ExecutionContext::default()
            },
            clock: clock.clone(),
        };
        let kernel = ExecutionKernel::durable(DurableOptions {
            store: store.clone(),
            queue: queue.clone(),
            registry: registry.clone(),
            cache: Some(cache.clone()),
            clock: Some(clock.clone()),
            id_generator: Some(id_generator.clone()),
            ports: ports.clone(),
            claim_lease: Duration::from_secs(30),
            owner_id: "playground-worker".into(),
            planner: Default::default(),
        })
        .map_err(|error| error.to_string())?;
        Ok(Self {
            clock,
            queue,
            store,
            state,
            events,
            promises,
            human_tasks,
            locks,
            cache,
            id_generator,
            context,
            kernel,
        })
    }

    pub fn document(&self, workflow_id: &str, nodes: &str) -> Result<WorkflowDocument, String> {
        let value = format!(
            r#"{{"api_version":"1.0.0","workflow":{{"id":"{workflow_id}","entry":["start"],"event_schema":{{"type":"object"}}}},"nodes":[{nodes}]}}"#
        );
        WorkflowDocument::from_json_str(&value).map_err(|error| error.to_string())
    }

    pub async fn start(
        &self,
        definition: WorkflowDocument,
        event: JsonMap,
        context: JsonMap,
    ) -> Result<ExecutionResult, String> {
        self.start_with_options(definition, event, context, StartOptions::default())
            .await
    }

    pub async fn start_with_options(
        &self,
        definition: WorkflowDocument,
        event: JsonMap,
        context: JsonMap,
        options: StartOptions,
    ) -> Result<ExecutionResult, String> {
        self.kernel
            .apply(KernelContext::start(
                &self.context,
                Signal::Start {
                    definition,
                    event,
                    context,
                    options: Box::new(options),
                },
            ))
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn drain(&self) -> Result<Vec<ExecutionResult>, String> {
        let deliveries = self
            .queue
            .receive_batch(&self.context, 128)
            .await
            .map_err(|error| error.to_string())?;
        let mut results = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            let execution = delivery.job.execution.clone();
            let result = self
                .kernel
                .apply(KernelContext::new(
                    &self.context,
                    execution,
                    Signal::Run { job: delivery.job },
                ))
                .await
                .map_err(|error| error.to_string())?;
            delivery
                .control
                .ack(&self.context)
                .await
                .map_err(|error| error.to_string())?;
            results.push(result);
        }
        Ok(results)
    }

    pub async fn wake(&self, job: Job, reason: WakeReason) -> Result<ExecutionResult, String> {
        let execution = job.execution.clone();
        let payload = match &job.kind {
            JobKind::Wake { payload, .. } => payload.clone(),
            _ => Default::default(),
        };
        self.kernel
            .apply(KernelContext::new(
                &self.context,
                execution,
                Signal::Wake {
                    job,
                    reason,
                    payload,
                },
            ))
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn snapshot(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<ExecutionView>, String> {
        self.kernel
            .load(&self.context, execution)
            .await
            .map_err(|error| error.to_string())
    }

    pub async fn events(&self, execution: &ExecutionRef) -> Result<Vec<ExecutionEvent>, String> {
        self.store
            .replay_events(&self.context, execution)
            .await
            .map_err(|error| error.to_string())
    }

    pub fn outbox(&self) -> usize {
        self.store.pending_outbox()
    }

    pub async fn contractual_hashes(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<String>, String> {
        let snapshot = self
            .snapshot(execution)
            .await?
            .ok_or_else(|| "execution snapshot not found".to_string())?;
        let mut hashes = vec![snapshot.definition_hash.to_string()];
        hashes.extend(
            self.events(execution)
                .await?
                .into_iter()
                .map(|event| event.transition_id.to_string()),
        );
        Ok(hashes)
    }

    pub fn queued_jobs(&self) -> usize {
        self.queue.pending()
    }

    pub fn scheduled_timers(&self) -> usize {
        self.queue.scheduled_count()
    }
}
