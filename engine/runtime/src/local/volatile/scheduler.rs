use super::*;

pub struct VolatileScheduler {
    queue: Arc<VolatileJobQueue>,
    clock: Arc<dyn Clock>,
    ids: AtomicU64,
}

impl VolatileScheduler {
    pub fn new(queue: Arc<VolatileJobQueue>, clock: Option<Arc<dyn Clock>>) -> Arc<Self> {
        Arc::new(Self {
            queue,
            clock: clock.unwrap_or_else(|| Arc::new(SystemClock)),
            ids: AtomicU64::new(0),
        })
    }
}

#[async_trait]
impl SchedulerAdapter for VolatileScheduler {
    async fn schedule(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        request: ScheduleRequest,
    ) -> Result<String, CoreError> {
        let id = format!("schedule-{}", self.ids.fetch_add(1, Ordering::Relaxed));
        let wake_at = request.wake_at;
        let job = Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: request.execution,
            invocation_id: InvocationId::new(request.invocation_id)?,
            namespace: String::new(),
            environment: String::new(),
            enqueued_at: Some(self.clock.now()),
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(id.clone())?,
            node: JobNodeRef::try_from(request.node)?,
            kind: JobKind::Wake {
                reason: WakeReason::Timer,
                payload: WakePayload::from_event(request.payload),
            },
        };
        self.queue.enqueue_scheduled(job, wake_at).await?;
        Ok(id)
    }

    async fn cancel(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _schedule_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}
