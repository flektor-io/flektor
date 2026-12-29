use super::*;

pub struct VolatileEventBus {
    queue: Arc<VolatileJobQueue>,
    ids: AtomicU64,
    waits: Mutex<BTreeMap<(String, String), EventWaitRequest>>,
}

impl VolatileEventBus {
    pub fn new(queue: Arc<VolatileJobQueue>) -> Arc<Self> {
        Arc::new(Self {
            queue,
            ids: AtomicU64::new(0),
            waits: Mutex::new(BTreeMap::new()),
        })
    }

    pub async fn deliver(
        &self,
        context: &NodeContext,
        name: &str,
        correlation_id: &str,
        payload: JsonMap,
    ) -> Result<(), CoreError> {
        let request = self
            .waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(name.to_owned(), correlation_id.to_owned()))
            .cloned();
        let (execution, invocation_id, node, event_name, correlation_digest) =
            if let Some(request) = request.as_ref() {
                (
                    request.execution.clone(),
                    InvocationId::new(&request.invocation_id)?,
                    JobNodeRef::try_from(&request.node)?,
                    request.event_name.clone(),
                    SubscriptionKind::correlation_digest(&request.correlation_key),
                )
            } else {
                (
                    context.execution.execution.clone(),
                    InvocationId::new(&context.execution.invocation_id)?,
                    JobNodeRef::named("event")?,
                    name.to_owned(),
                    SubscriptionKind::correlation_digest(correlation_id),
                )
            };
        self.queue
            .enqueue(
                context,
                Job {
                    schema_version: NORMALIZED_SCHEMA_VERSION,
                    execution,
                    invocation_id,
                    namespace: String::new(),
                    environment: String::new(),
                    enqueued_at: Some(Utc::now()),
                    generation: 0,
                    definition_hash: DefinitionHash::legacy_empty(),
                    transition_id: TransitionId::new(format!(
                        "event-delivery-{}",
                        self.ids.fetch_add(1, Ordering::Relaxed)
                    ))?,
                    node,
                    kind: JobKind::Wake {
                        reason: WakeReason::Event,
                        payload: WakePayload {
                            event_name: Some(event_name),
                            correlation_digest: Some(correlation_digest),
                            ..WakePayload::from_event(payload)
                        },
                    },
                },
            )
            .await
    }
}

#[async_trait]
impl EventPort for VolatileEventBus {
    async fn wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _name: &str,
        _correlation_id: &str,
        _timeout: Duration,
    ) -> Result<JsonMap, CoreError> {
        Ok(JsonMap::new())
    }

    async fn register_wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        request: EventWaitRequest,
    ) -> Result<String, CoreError> {
        self.waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                (request.event_name.clone(), request.correlation_key.clone()),
                request,
            );
        Ok(format!(
            "event-wait-{}",
            self.ids.fetch_add(1, Ordering::Relaxed)
        ))
    }

    async fn cancel_wait(
        &self,
        _context: &NodeContext,
        _resource: Option<&str>,
        _wait_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }
}
