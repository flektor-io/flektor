use crate::telemetry::Metrics;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, RwLock, Weak};

use crate::config::DEFAULT_REDACTION_PLAN_CAPACITY;
use crate::contracts::durable::ExecutionCommandPort;
use crate::contracts::durable_migration::{
    DurableMigrationPreview, DurableMigrationReceipt, DurableMigrationRegistry,
};
use crate::contracts::durable_record::DurableExecution;
use crate::contracts::durable_signals::{
    HandlerKey, HandlerRegistry, QueryRequest, QueryResult, SignalReceipt, SignalRequest,
    UpdateCompletion, UpdateReceipt, UpdateRequest, UpdateResult, UpdateStatus,
};
use crate::contracts::durable_types::{
    ContinueAsNewRequest, DEFAULT_CHECKPOINT_INLINE_BYTES, DEFAULT_MAX_SIGNAL_INBOX,
    DurableCheckpoint, DurableControlEvent, DurableControlMessage, DurableJson, HeartbeatReceipt,
    HeartbeatRequest,
};
use crate::contracts::ports::{BlobInput, BlobStorePort};
use crate::domain::context::{ExecutionRef, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::runtime::Idempotency;
use crate::domain::workflow::{
    MessageHandlerContext, MessageHandlerDefinition, MessageHandlerKind, WorkflowDocument,
};
use crate::durable::schedule::{ScheduleDefinition, ScheduleOccurrence};
use crate::durable::store::DurableExecutionStore;
use crate::policy::redaction::RedactionPlan;
use async_trait::async_trait;
use serde_json::Value;

type WorkflowDefinitionKey = (String, String);

struct WorkflowDefinitionEntry {
    document: Arc<WorkflowDocument>,
    redaction_plan: Arc<RedactionPlan>,
}

type WorkflowDefinitionMap = HashMap<WorkflowDefinitionKey, WorkflowDefinitionEntry>;

struct ExecutionRedactionPlanCache {
    entries: HashMap<ExecutionRef, (WorkflowDefinitionKey, Arc<RedactionPlan>)>,
    order: VecDeque<ExecutionRef>,
    capacity: usize,
}

impl ExecutionRedactionPlanCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: HashMap::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
            capacity: capacity.max(1),
        }
    }

    fn get(&mut self, execution: &ExecutionRef) -> Option<Arc<RedactionPlan>> {
        let plan = self
            .entries
            .get(execution)
            .map(|(_, plan)| Arc::clone(plan))?;
        self.touch(execution.clone());
        Some(plan)
    }

    fn insert(
        &mut self,
        execution: ExecutionRef,
        definition: WorkflowDefinitionKey,
        plan: Arc<RedactionPlan>,
    ) {
        self.remove_order(&execution);
        self.entries.insert(execution.clone(), (definition, plan));
        self.order.push_back(execution);
        self.evict_overflow();
    }

    fn retain(
        &mut self,
        mut predicate: impl FnMut(&ExecutionRef, &(WorkflowDefinitionKey, Arc<RedactionPlan>)) -> bool,
    ) {
        self.entries
            .retain(|execution, entry| predicate(execution, entry));
        self.order
            .retain(|execution| self.entries.contains_key(execution));
    }

    fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity.max(1);
        self.evict_overflow();
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn touch(&mut self, execution: ExecutionRef) {
        self.remove_order(&execution);
        self.order.push_back(execution);
    }

    fn remove_order(&mut self, execution: &ExecutionRef) {
        if let Some(index) = self
            .order
            .iter()
            .position(|candidate| candidate == execution)
        {
            self.order.remove(index);
        }
    }

    fn evict_overflow(&mut self) {
        while self.entries.len() > self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }
}

struct RedactionPlanCacheRegistryState {
    capacity: usize,
    caches: Vec<Weak<RwLock<ExecutionRedactionPlanCache>>>,
}

pub(crate) struct RedactionPlanCacheRegistry;

impl RedactionPlanCacheRegistry {
    fn state() -> &'static Mutex<RedactionPlanCacheRegistryState> {
        static STATE: OnceLock<Mutex<RedactionPlanCacheRegistryState>> = OnceLock::new();
        STATE.get_or_init(|| {
            Mutex::new(RedactionPlanCacheRegistryState {
                capacity: DEFAULT_REDACTION_PLAN_CAPACITY,
                caches: Vec::new(),
            })
        })
    }

    fn register(cache: &Arc<RwLock<ExecutionRedactionPlanCache>>) {
        let mut state = Self::state().lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .set_capacity(state.capacity);
        state.caches.retain(|cache| cache.strong_count() > 0);
        state.caches.push(Arc::downgrade(cache));
    }

    pub(crate) fn set_capacity(capacity: usize) {
        let caches = {
            let mut state = Self::state().lock().unwrap_or_else(PoisonError::into_inner);
            state.capacity = capacity.max(1);
            let mut caches = Vec::with_capacity(state.caches.len());
            state.caches.retain(|cache| {
                if let Some(cache) = cache.upgrade() {
                    caches.push(cache);
                    true
                } else {
                    false
                }
            });
            caches
        };
        for cache in caches {
            cache
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .set_capacity(capacity);
        }
    }
}

pub struct DurableCommandRouter<S> {
    store: Arc<S>,
    handlers: Arc<HandlerRegistry>,
    blob_store: Option<Arc<dyn BlobStorePort>>,
    checkpoint_inline_bytes: usize,
    max_signal_inbox: usize,
    context: NodeContext,
    migration_registry: DurableMigrationRegistry,
    definitions: Arc<RwLock<WorkflowDefinitionMap>>,
    execution_redaction_plans: Arc<RwLock<ExecutionRedactionPlanCache>>,
}

impl<S: DurableExecutionStore> DurableCommandRouter<S> {
    pub fn new(store: Arc<S>, handlers: Arc<HandlerRegistry>) -> Self {
        let execution_redaction_plans = Arc::new(RwLock::new(ExecutionRedactionPlanCache::new(
            DEFAULT_REDACTION_PLAN_CAPACITY,
        )));
        RedactionPlanCacheRegistry::register(&execution_redaction_plans);
        Self {
            store,
            handlers,
            blob_store: None,
            checkpoint_inline_bytes: DEFAULT_CHECKPOINT_INLINE_BYTES,
            max_signal_inbox: DEFAULT_MAX_SIGNAL_INBOX,
            context: NodeContext::default(),
            migration_registry: DurableMigrationRegistry::default(),
            definitions: Arc::new(RwLock::new(HashMap::new())),
            execution_redaction_plans,
        }
    }

    pub fn with_blob_store(mut self, blob_store: Arc<dyn BlobStorePort>) -> Self {
        self.blob_store = Some(blob_store);
        self
    }

    pub fn with_checkpoint_inline_bytes(mut self, bytes: usize) -> Self {
        self.checkpoint_inline_bytes = bytes.max(1);
        self
    }

    pub fn with_max_signal_inbox(mut self, max: usize) -> Self {
        self.max_signal_inbox = max.max(1);
        self
    }

    pub fn with_context(mut self, context: NodeContext) -> Self {
        self.context = context;
        self
    }

    pub fn with_migration_registry(mut self, registry: DurableMigrationRegistry) -> Self {
        self.migration_registry = registry;
        self
    }

    pub fn with_workflow_definition(
        self,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
        document: Arc<WorkflowDocument>,
    ) -> Self {
        self.register_workflow_definition(workflow_id, version, document);
        self
    }

    pub fn register_workflow_definition(
        &self,
        workflow_id: impl Into<String>,
        version: impl Into<String>,
        document: Arc<WorkflowDocument>,
    ) {
        let key = (workflow_id.into(), version.into());
        let redaction_plan = Arc::new(RedactionPlan::for_document(&document));
        self.definitions
            .write()
            .unwrap_or_else(|error| error.into_inner())
            .insert(
                key.clone(),
                WorkflowDefinitionEntry {
                    document,
                    redaction_plan,
                },
            );
        // Plans are tied to workflow identity and version. Replacement must
        // evict cached plans so later records cannot reuse stale redaction.
        self.execution_redaction_plans
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, (definition_key, _)| definition_key != &key);
    }

    fn document_for_execution(
        &self,
        execution: &DurableExecution,
    ) -> Option<Arc<WorkflowDocument>> {
        if let Some(document) = self
            .definitions
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(&(execution.workflow_id.clone(), execution.version.clone()))
            .map(|entry| Arc::clone(&entry.document))
        {
            return Some(document);
        }
        if let Ok(document) = serde_json::from_value::<WorkflowDocument>(execution.metadata.clone())
        {
            return Some(Arc::new(document));
        }
        execution
            .metadata
            .get("definition")
            .cloned()
            .and_then(|definition| serde_json::from_value::<WorkflowDocument>(definition).ok())
            .map(Arc::new)
    }

    fn handler_context<'a>(
        execution: &'a DurableExecution,
        payload: &'a Value,
    ) -> MessageHandlerContext<'a> {
        MessageHandlerContext {
            payload,
            event: &execution.event,
            context: &execution.context,
            variables: &execution.variables,
            metadata: &execution.metadata,
        }
    }

    fn lookup_execution_redaction_plan(
        &self,
        execution: &ExecutionRef,
    ) -> Option<Arc<RedactionPlan>> {
        self.execution_redaction_plans
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .get(execution)
    }

    fn cache_execution_redaction_plan(
        &self,
        execution: &DurableExecution,
        plan: Arc<RedactionPlan>,
    ) -> Arc<RedactionPlan> {
        self.execution_redaction_plans
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                execution.execution.clone(),
                (execution.workflow_id.clone(), execution.version.clone()),
                Arc::clone(&plan),
            );
        plan
    }

    fn redaction_plan_for_execution(&self, execution: &DurableExecution) -> Arc<RedactionPlan> {
        let registered = self
            .definitions
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get(&(execution.workflow_id.clone(), execution.version.clone()))
            .map(|entry| Arc::clone(&entry.redaction_plan));
        if let Some(plan) = registered {
            return self.cache_execution_redaction_plan(execution, plan);
        }
        if let Some(document) = self.document_for_execution(execution) {
            return self.cache_execution_redaction_plan(
                execution,
                Arc::new(RedactionPlan::for_document(&document)),
            );
        }
        self.cache_execution_redaction_plan(execution, RedactionPlan::shared_default())
    }

    pub async fn preview_migration(
        &self,
        execution: &ExecutionRef,
    ) -> Result<DurableMigrationPreview, CoreError> {
        let snapshot = self
            .store
            .durable_load(&self.context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        snapshot
            .migration_plan_with(&self.migration_registry)
            .map(|plan| plan.preview().clone())
    }

    pub async fn migrate(
        &self,
        execution: &ExecutionRef,
    ) -> Result<DurableMigrationReceipt, CoreError> {
        let snapshot = self
            .store
            .durable_load(&self.context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let plan = snapshot.migration_plan_with(&self.migration_registry)?;
        let preview = plan.preview().clone();
        let migrated = plan.commit();
        if preview.is_noop() {
            return Ok(DurableMigrationReceipt {
                execution: migrated,
                preview,
                committed: false,
            });
        }
        let expected_revision = snapshot.revision;
        let execution = self
            .store
            .durable_migrate(&self.context, migrated, expected_revision)
            .await?;
        Ok(DurableMigrationReceipt {
            execution,
            preview,
            committed: true,
        })
    }

    pub async fn register(
        &self,
        execution: DurableExecution,
    ) -> Result<DurableExecution, CoreError> {
        Ok(self
            .store
            .durable_create(&self.context, execution, Idempotency::None, None)
            .await?
            .view)
    }

    pub async fn process_update(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        let Some(snapshot) = self.store.durable_load(&self.context, execution).await? else {
            return Err(CoreError::ExecutionNotFound);
        };
        let Some(update) = snapshot.updates.get(update_id).cloned() else {
            return Ok(None);
        };
        if !matches!(update.status, UpdateStatus::Accepted) {
            return Ok(Some(UpdateResult {
                update_id: update.update_id,
                status: update.status,
                result: update.result,
                error: update.error,
            }));
        }
        let key = HandlerKey::new(
            snapshot.workflow_id.clone(),
            snapshot.version.clone(),
            update.operation.clone(),
        );
        let completion = if let Some(document) = self.document_for_execution(&snapshot) {
            let handler = document
                .handler(&update.operation, MessageHandlerKind::Update)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            let context = Self::handler_context(&snapshot, &update.payload);
            match handler.update(&context) {
                Ok(update) => UpdateCompletion {
                    result: Ok(update.result),
                    event: update.event,
                    context: update.context,
                    variables: update.variables,
                    metadata: update.metadata,
                },
                Err(error) => UpdateCompletion {
                    result: Err(error.to_string()),
                    event: None,
                    context: None,
                    variables: None,
                    metadata: None,
                },
            }
        } else {
            let handler = self
                .handlers
                .update(&key)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            match handler.execute(&snapshot, &update.payload) {
                Ok(completion) => completion,
                Err(error) => UpdateCompletion {
                    result: Err(error.to_string()),
                    event: None,
                    context: None,
                    variables: None,
                    metadata: None,
                },
            }
        };
        let result = self
            .store
            .durable_complete_update(&self.context, execution, update_id, completion)
            .await?;
        Metrics::durable_update(match result.status {
            UpdateStatus::Accepted => "accepted",
            UpdateStatus::Completed => "completed",
            UpdateStatus::Failed => "failed",
        });
        Ok(Some(result))
    }

    async fn checkpoint(
        &self,
        request: &HeartbeatRequest,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        let Some(value) = request.checkpoint.as_ref() else {
            return Ok(None);
        };
        let plan = if let Some(plan) = self.lookup_execution_redaction_plan(&request.execution) {
            plan
        } else {
            let snapshot = self
                .store
                .durable_load(&self.context, &request.execution)
                .await?;
            snapshot
                .as_ref()
                .map(|execution| self.redaction_plan_for_execution(execution))
                .unwrap_or_else(RedactionPlan::shared_default)
        };
        let redacted = plan.redact_cow(value);
        let bytes = serde_json::to_vec(&redacted).map_err(|_error| CoreError::Message {
            message: format!(
                "serialize heartbeat checkpoint: {error}",
                error = "<redacted>"
            ),
        })?;
        if bytes.len() <= self.checkpoint_inline_bytes {
            return Ok(Some(DurableCheckpoint {
                invocation_id: request.invocation_id.clone(),
                attempt: request.attempt,
                fencing_token: request.fencing_token.clone(),
                recorded_at: request.recorded_at,
                inline: Some(redacted.into_owned()),
                blob: None,
            }));
        }
        drop(redacted);
        let blob_store =
            self.blob_store
                .as_ref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "blob_store for large checkpoint".into(),
                })?;
        let reference = blob_store
            .put_if_absent(&self.context, BlobInput::json(bytes))
            .await?;
        Ok(Some(DurableCheckpoint {
            invocation_id: request.invocation_id.clone(),
            attempt: request.attempt,
            fencing_token: request.fencing_token.clone(),
            recorded_at: request.recorded_at,
            inline: None,
            blob: Some(reference),
        }))
    }

    pub async fn close_children(
        &self,
        parent: &ExecutionRef,
        terminal_status: &str,
    ) -> Result<usize, CoreError> {
        parent.validate()?;
        let changed = self
            .store
            .durable_close_children(&self.context, parent, terminal_status)
            .await?;
        Metrics::durable_child("closed");
        Ok(changed)
    }

    pub async fn schedule_occurrence(
        &self,
        schedule: ScheduleDefinition,
        occurrence: ScheduleOccurrence,
    ) -> Result<bool, CoreError> {
        schedule.validate()?;
        occurrence.validate_for(&schedule)?;
        self.store
            .durable_schedule_occurrence(
                &self.context,
                &schedule.schedule_id,
                occurrence.occurrence_at,
            )
            .await
    }

    pub async fn start_scheduled(
        &self,
        schedule: ScheduleDefinition,
        occurrence: ScheduleOccurrence,
        execution: DurableExecution,
    ) -> Result<Option<DurableExecution>, CoreError> {
        schedule.validate()?;
        occurrence.validate_for(&schedule)?;
        execution.validate()?;
        self.store
            .durable_start_scheduled(
                &self.context,
                &schedule.schedule_id,
                occurrence.occurrence_at,
                execution,
            )
            .await
    }
}

#[async_trait]
impl<S: DurableExecutionStore> ExecutionCommandPort for DurableCommandRouter<S> {
    async fn signal(&self, request: SignalRequest) -> Result<SignalReceipt, CoreError> {
        SignalRequest::validate_signal(&request)?;
        let snapshot = self
            .store
            .durable_load(&self.context, &request.execution)
            .await?
            .ok_or(CoreError::MessageTargetNotFound)?;
        if snapshot.terminal() {
            return Err(CoreError::MessageTargetTerminal);
        }
        let key = HandlerKey::new(
            snapshot.workflow_id.clone(),
            snapshot.version.clone(),
            request.name.clone(),
        );
        let mut request = request;
        if let Some(document) = self.document_for_execution(&snapshot) {
            let handler = document
                .handler(&request.name, MessageHandlerKind::Signal)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            let MessageHandlerDefinition::Signal { node, .. } = handler else {
                return Err(CoreError::MessageHandlerUnavailable);
            };
            request.handler_node = Some(node.clone());
        } else if request.handler_node.is_none() && !self.handlers.signal_declared(&key) {
            return Err(CoreError::MessageHandlerUnavailable);
        }
        let receipt = self
            .store
            .durable_signal(&self.context, request, self.max_signal_inbox)
            .await?;
        Metrics::durable_message(
            "signal",
            if receipt.duplicate {
                "duplicate"
            } else {
                "accepted"
            },
        );
        Ok(receipt)
    }

    async fn query(&self, request: QueryRequest) -> Result<QueryResult, CoreError> {
        request.execution.validate()?;
        if request.operation.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "query operation is required".into(),
            });
        }
        let snapshot = self
            .store
            .durable_load(&self.context, &request.execution)
            .await?
            .ok_or(CoreError::MessageTargetNotFound)?;
        let key = HandlerKey::new(&snapshot.workflow_id, &snapshot.version, request.operation);
        let result = if let Some(document) = self.document_for_execution(&snapshot) {
            let handler = document
                .handler(&key.operation, MessageHandlerKind::Query)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            let context = Self::handler_context(&snapshot, &request.payload);
            handler.query_result(&context)?
        } else {
            let handler = self
                .handlers
                .query(&key)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            handler.execute(&snapshot, &request.payload)?
        };
        Ok(QueryResult {
            value: self.redaction_plan_for_execution(&snapshot).redact(&result),
            observed_revision: snapshot.revision,
        })
    }

    async fn update(&self, request: UpdateRequest) -> Result<UpdateReceipt, CoreError> {
        request.execution.validate()?;
        if request.update_id.trim().is_empty() || request.operation.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "update_id and update operation are required".into(),
            });
        }
        let snapshot = self
            .store
            .durable_load(&self.context, &request.execution)
            .await?
            .ok_or(CoreError::MessageTargetNotFound)?;
        if let Some(existing) = snapshot.updates.get(&request.update_id) {
            if existing.operation != request.operation
                || existing.payload != DurableJson::redact_json(&request.payload)
            {
                return Err(CoreError::MessageIdempotencyConflict);
            }
            let receipt = UpdateReceipt {
                update_id: existing.update_id.clone(),
                status: existing.status.clone(),
                duplicate: true,
                accepted_at: existing.accepted_at,
                revision: existing.accepted_revision,
            };
            let key = HandlerKey::new(
                snapshot.workflow_id.clone(),
                snapshot.version.clone(),
                request.operation.clone(),
            );
            let handler_available =
                self.document_for_execution(&snapshot)
                    .is_some_and(|document| {
                        document
                            .handler(&request.operation, MessageHandlerKind::Update)
                            .is_some()
                    })
                    || self.handlers.update(&key).is_some();
            let pending = matches!(existing.status, UpdateStatus::Accepted);
            if pending && handler_available {
                self.process_update(&request.execution, &request.update_id)
                    .await?;
            }
            return Ok(receipt);
        }
        if snapshot.terminal() {
            return Err(CoreError::MessageTargetTerminal);
        }
        let key = HandlerKey::new(&snapshot.workflow_id, &snapshot.version, &request.operation);
        if let Some(document) = self.document_for_execution(&snapshot) {
            let handler = document
                .handler(&request.operation, MessageHandlerKind::Update)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            let context = Self::handler_context(&snapshot, &request.payload);
            handler.update(&context)?;
        } else {
            let handler = self
                .handlers
                .update(&key)
                .ok_or(CoreError::MessageHandlerUnavailable)?;
            handler.validate(&snapshot, &request.payload)?;
        }
        let receipt = self
            .store
            .durable_accept_update(&self.context, request)
            .await?;
        if matches!(receipt.status, UpdateStatus::Accepted) {
            self.process_update(&snapshot.execution, &receipt.update_id)
                .await?;
        }
        Metrics::durable_update(match receipt.status {
            UpdateStatus::Accepted => "accepted",
            UpdateStatus::Completed => "completed",
            UpdateStatus::Failed => "failed",
        });
        Ok(receipt)
    }

    async fn update_result(
        &self,
        execution: &ExecutionRef,
        update_id: &str,
    ) -> Result<Option<UpdateResult>, CoreError> {
        let Some(snapshot) = self.store.durable_load(&self.context, execution).await? else {
            return Ok(None);
        };
        if snapshot
            .updates
            .get(update_id)
            .is_some_and(|update| matches!(update.status, UpdateStatus::Accepted))
        {
            self.process_update(execution, update_id).await?;
        }
        let Some(snapshot) = self.store.durable_load(&self.context, execution).await? else {
            return Ok(None);
        };
        Ok(snapshot.updates.get(update_id).map(|update| UpdateResult {
            update_id: update.update_id.clone(),
            status: update.status.clone(),
            result: update.result.clone(),
            error: update.error.clone(),
        }))
    }

    async fn checkpoint(
        &self,
        execution: &ExecutionRef,
        invocation_id: &str,
    ) -> Result<Option<DurableCheckpoint>, CoreError> {
        self.store
            .durable_load_checkpoint(&self.context, execution, invocation_id)
            .await
    }

    async fn drain_control_outbox(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlMessage>, CoreError> {
        self.store
            .durable_drain_control_outbox(&self.context, execution)
            .await
    }

    async fn control_events(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Vec<DurableControlEvent>, CoreError> {
        self.store
            .durable_control_events(&self.context, execution)
            .await
    }

    async fn record_heartbeat(
        &self,
        request: HeartbeatRequest,
    ) -> Result<HeartbeatReceipt, CoreError> {
        request.execution.validate()?;
        let checkpoint = self.checkpoint(&request).await?;
        let receipt = self
            .store
            .durable_record_heartbeat(&self.context, request, checkpoint)
            .await?;
        Metrics::durable_checkpoint(
            receipt
                .checkpoint
                .as_ref()
                .is_some_and(|checkpoint| checkpoint.blob.is_some()),
        );
        Ok(receipt)
    }

    async fn continue_as_new(
        &self,
        request: ContinueAsNewRequest,
    ) -> Result<ExecutionRef, CoreError> {
        request.current.validate()?;
        if request.next_run_id.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "next_run_id is required".into(),
            });
        }
        let next = self
            .store
            .durable_continue_as_new(&self.context, request)
            .await?;
        Metrics::durable_continuation();
        Ok(next.execution)
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::durable_migration::{DurableMigrationError, DurableMigrationRegistry};
    use crate::contracts::durable_record::DurableExecutionInput;
    use crate::contracts::durable_signals::{QueryHandler, UpdateHandler, UpdateRecord};
    use crate::contracts::durable_types::DurableInvocationReceipt;
    use crate::domain::state::FencingToken;

    use super::{ExecutionRedactionPlanCache, RedactionPlan};
    use crate::contracts::durable_signals::UpdateCompletion;
    use crate::contracts::durable_types::ChildWorkflowRequest;
    use crate::contracts::ports::InvocationOutcome;
    use crate::domain::context::ExecutionRef;
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::runtime::{Idempotency, RequestFingerprint};
    use crate::domain::workflow::{MessageHandlerDefinition, ValueExpression, WorkflowDocument};
    use crate::durable::router::{
        Arc, ContinueAsNewRequest, CoreError, DurableCheckpoint, DurableCommandRouter,
        DurableControlMessage, DurableExecution, DurableExecutionStore, ExecutionCommandPort,
        HandlerKey, HandlerRegistry, HeartbeatReceipt, HeartbeatRequest, NodeContext, QueryRequest,
        ScheduleDefinition, ScheduleOccurrence, SignalReceipt, SignalRequest, UpdateReceipt,
        UpdateRequest, UpdateResult, UpdateStatus, async_trait,
    };
    use crate::local::volatile::VolatileBlobStore;
    use chrono::Utc;
    use serde_json::{Value, json};
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct Store {
        record: Mutex<Option<DurableExecution>>,
        closed_children: Mutex<bool>,
        scheduled: Mutex<bool>,
        completion_status: Mutex<Option<UpdateStatus>>,
        migrations: Mutex<Vec<(u64, DurableExecution)>>,
        signals: Mutex<Vec<SignalRequest>>,
        durable_loads: AtomicUsize,
        update_accepts: AtomicUsize,
    }

    #[async_trait]
    impl DurableExecutionStore for Store {
        async fn durable_create(
            &self,
            _context: &NodeContext,
            execution: DurableExecution,
            _idempotency: Idempotency,
            _fingerprint: Option<RequestFingerprint>,
        ) -> Result<DurableInvocationReceipt, CoreError> {
            *self.record.lock().unwrap() = Some(execution.clone());
            Ok(DurableInvocationReceipt {
                execution: execution.execution.clone(),
                outcome: InvocationOutcome::Created,
                view: execution,
            })
        }

        async fn durable_load(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Option<DurableExecution>, CoreError> {
            self.durable_loads.fetch_add(1, Ordering::Relaxed);
            Ok(self.record.lock().unwrap().clone())
        }

        async fn durable_migrate(
            &self,
            _context: &NodeContext,
            execution: DurableExecution,
            expected_revision: u64,
        ) -> Result<DurableExecution, CoreError> {
            self.migrations
                .lock()
                .unwrap()
                .push((expected_revision, execution.clone()));
            *self.record.lock().unwrap() = Some(execution.clone());
            Ok(execution)
        }

        async fn durable_drain_control_outbox(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
        ) -> Result<Vec<DurableControlMessage>, CoreError> {
            Ok(vec![DurableControlMessage::Signal {
                request_id: "signal-1".into(),
                name: "refresh".into(),
                sequence: 1,
                handler_node: None,
            }])
        }

        async fn durable_signal(
            &self,
            _context: &NodeContext,
            request: SignalRequest,
            _max_inbox: usize,
        ) -> Result<SignalReceipt, CoreError> {
            self.signals.lock().unwrap().push(request.clone());
            Ok(SignalReceipt {
                request_id: request.request_id,
                accepted: true,
                duplicate: false,
                sequence: 1,
                accepted_at: Utc::now(),
                revision: 1,
                value: None,
            })
        }

        async fn durable_accept_update(
            &self,
            _context: &NodeContext,
            request: UpdateRequest,
        ) -> Result<UpdateReceipt, CoreError> {
            self.update_accepts.fetch_add(1, Ordering::Relaxed);
            Ok(UpdateReceipt {
                update_id: request.update_id,
                status: UpdateStatus::Accepted,
                duplicate: false,
                accepted_at: Utc::now(),
                revision: 1,
            })
        }

        async fn durable_complete_update(
            &self,
            _context: &NodeContext,
            _execution: &ExecutionRef,
            update_id: &str,
            completion: UpdateCompletion,
        ) -> Result<UpdateResult, CoreError> {
            let (status, result, error) = match (
                self.completion_status.lock().unwrap().clone(),
                completion.result,
            ) {
                (Some(status), Ok(value)) => (status, Some(value), None),
                (Some(status), Err(error)) => (status, None, Some(error)),
                (None, Ok(value)) => (UpdateStatus::Completed, Some(value), None),
                (None, Err(error)) => (UpdateStatus::Failed, None, Some(error)),
            };
            Ok(UpdateResult {
                update_id: update_id.into(),
                status,
                result,
                error,
            })
        }

        async fn durable_record_heartbeat(
            &self,
            _context: &NodeContext,
            _request: HeartbeatRequest,
            checkpoint: Option<DurableCheckpoint>,
        ) -> Result<HeartbeatReceipt, CoreError> {
            Ok(HeartbeatReceipt {
                accepted: true,
                checkpoint,
            })
        }

        async fn durable_start_child(
            &self,
            _context: &NodeContext,
            request: ChildWorkflowRequest,
        ) -> Result<DurableExecution, CoreError> {
            DurableExecution::new_with_feature_decisions(DurableExecutionInput {
                execution: request.child,
                workflow_id: request.workflow_id,
                version: request.version,
                event: request.event,
                context: request.context,
                variables: request.variables,
                metadata: request.metadata,
                feature_decision_catalog_digest: request.feature_decision_catalog_digest,
                feature_decision_snapshot: request.feature_decision_snapshot,
            })
        }

        async fn durable_continue_as_new(
            &self,
            _context: &NodeContext,
            request: ContinueAsNewRequest,
        ) -> Result<DurableExecution, CoreError> {
            let execution = ExecutionRef::new(request.current.execution_id, request.next_run_id)?;
            DurableExecution::new_with_feature_decisions(DurableExecutionInput {
                execution,
                workflow_id: "workflow".into(),
                version: "1.0.0".into(),
                event: request.event,
                context: request.context,
                variables: request.variables,
                metadata: request.metadata,
                feature_decision_catalog_digest: request.feature_decision_catalog_digest,
                feature_decision_snapshot: request.feature_decision_snapshot,
            })
        }

        async fn durable_close_children(
            &self,
            _context: &NodeContext,
            _parent: &ExecutionRef,
            _terminal_status: &str,
        ) -> Result<usize, CoreError> {
            *self.closed_children.lock().unwrap() = true;
            Ok(2)
        }

        async fn durable_schedule_occurrence(
            &self,
            _context: &NodeContext,
            _schedule_id: &str,
            _occurrence_at: chrono::DateTime<chrono::Utc>,
        ) -> Result<bool, CoreError> {
            *self.scheduled.lock().unwrap() = true;
            Ok(true)
        }

        async fn durable_start_scheduled(
            &self,
            _context: &NodeContext,
            _schedule_id: &str,
            _occurrence_at: chrono::DateTime<chrono::Utc>,
            execution: DurableExecution,
        ) -> Result<Option<DurableExecution>, CoreError> {
            Ok(Some(execution))
        }
    }

    struct Query;

    impl QueryHandler for Query {
        fn execute(
            &self,
            _snapshot: &DurableExecution,
            payload: &Value,
        ) -> Result<Value, CoreError> {
            Ok(payload.clone())
        }
    }

    struct Update;

    impl UpdateHandler for Update {
        fn validate(
            &self,
            _snapshot: &DurableExecution,
            _payload: &Value,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        fn execute(
            &self,
            _snapshot: &DurableExecution,
            _payload: &Value,
        ) -> Result<UpdateCompletion, CoreError> {
            Ok(UpdateCompletion {
                result: Ok(json!({"updated": true})),
                event: None,
                context: None,
                variables: None,
                metadata: None,
            })
        }
    }

    struct RejectingUpdate;

    impl UpdateHandler for RejectingUpdate {
        fn validate(
            &self,
            _snapshot: &DurableExecution,
            _payload: &Value,
        ) -> Result<(), CoreError> {
            Err(CoreError::PolicyRejected {
                reason: "update rejected".into(),
            })
        }

        fn execute(
            &self,
            _snapshot: &DurableExecution,
            _payload: &Value,
        ) -> Result<UpdateCompletion, CoreError> {
            Err(CoreError::PolicyRejected {
                reason: "update rejected".into(),
            })
        }
    }

    fn execution() -> ExecutionRef {
        ExecutionRef::new("router", "run-0").unwrap()
    }

    fn record(status: &str) -> DurableExecution {
        let mut record = DurableExecution::new(
            execution(),
            "workflow",
            "1.0.0",
            json!({"input": true}),
            json!({}),
            json!({}),
            json!({}),
        )
        .unwrap();
        record.status = status.into();
        record
    }

    fn migrate_v1_to_v2(
        mut record: DurableExecution,
    ) -> Result<DurableExecution, DurableMigrationError> {
        record.schema_version = 2;
        record.metadata = json!({"migrated": true});
        Ok(record)
    }

    fn router(store: Arc<Store>, terminal: bool) -> DurableCommandRouter<Store> {
        let mut handlers = HandlerRegistry::new();
        handlers.register_signal(HandlerKey::new("workflow", "1.0.0", "refresh"));
        handlers.register_query(HandlerKey::new("workflow", "1.0.0", "inspect"), Query);
        handlers.register_update(HandlerKey::new("workflow", "1.0.0", "set"), Update);
        *store.record.lock().unwrap() =
            Some(record(if terminal { "completed" } else { "running" }));
        DurableCommandRouter::new(store, Arc::new(handlers))
    }

    #[tokio::test]
    async fn router_previews_and_commits_a_host_side_migration_once() {
        let store = Arc::new(Store::default());
        let registry = DurableMigrationRegistry::new(1, 1, 2)
            .unwrap()
            .register(1, migrate_v1_to_v2)
            .unwrap();
        let router = router(store.clone(), false).with_migration_registry(registry);

        let preview = router.preview_migration(&execution()).await.unwrap();
        assert_eq!(preview.from_version, 1);
        assert_eq!(preview.to_version, 2);
        assert!(preview.can_rollback);
        assert!(store.migrations.lock().unwrap().is_empty());

        let receipt = router.migrate(&execution()).await.unwrap();
        assert!(receipt.committed);
        assert_eq!(receipt.execution.schema_version, 2);
        assert_eq!(store.migrations.lock().unwrap().len(), 1);
        assert_eq!(store.migrations.lock().unwrap()[0].0, 0);

        let second = router.migrate(&execution()).await.unwrap();
        assert!(!second.committed);
        assert!(second.preview.is_noop());
        assert_eq!(store.migrations.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn router_command_paths_do_not_migrate_inside_execution_flow() {
        let store = Arc::new(Store::default());
        let registry = DurableMigrationRegistry::new(1, 1, 2)
            .unwrap()
            .register(1, migrate_v1_to_v2)
            .unwrap();
        let router = router(store.clone(), true).with_migration_registry(registry);

        let result = router
            .query(QueryRequest {
                execution: execution(),
                operation: "inspect".into(),
                payload: json!({"read": true}),
            })
            .await
            .unwrap();

        assert_eq!(result.value, json!({"read": true}));
        assert!(store.migrations.lock().unwrap().is_empty());
    }

    fn schedule() -> ScheduleDefinition {
        ScheduleDefinition {
            schedule_id: "schedule-1".into(),
            workflow_id: "workflow".into(),
            version: "1.0.0".into(),
            cron_utc: "0 * * * *".into(),
            overlap: Default::default(),
            max_backfill: 1,
            skip_if_succeeded: false,
            spec: None,
        }
    }

    fn occurrence() -> ScheduleOccurrence {
        ScheduleOccurrence {
            schedule_id: "schedule-1".into(),
            occurrence_at: Utc::now(),
            explicit_backfill: false,
        }
    }

    #[tokio::test]
    async fn router_delegates_commands_and_redacts_or_offloads_checkpoints() {
        // Arrange
        let store = Arc::new(Store::default());
        let router = router(store.clone(), false)
            .with_checkpoint_inline_bytes(8)
            .with_max_signal_inbox(2)
            .with_context(NodeContext::default());
        let exec = execution();

        // Act
        let signal = router
            .signal(SignalRequest {
                execution: exec.clone(),
                request_id: "signal-1".into(),
                name: "refresh".into(),
                payload: json!({"token": "hidden"}),
                ..SignalRequest::default()
            })
            .await
            .unwrap();
        let revision_before_query = store.record.lock().unwrap().as_ref().unwrap().revision;
        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .updates
            .insert(
                "update-1".into(),
                UpdateRecord {
                    update_id: "update-1".into(),
                    operation: "set".into(),
                    payload: json!({"value": 1}),
                    status: UpdateStatus::Accepted,
                    accepted_at: Utc::now(),
                    accepted_revision: 1,
                    completed_at: None,
                    result: None,
                    error: None,
                },
            );
        let query = router
            .query(QueryRequest {
                execution: exec.clone(),
                operation: "inspect".into(),
                payload: json!({"ok": true}),
            })
            .await
            .unwrap();
        let revision_after_query = store.record.lock().unwrap().as_ref().unwrap().revision;
        let update = router
            .update(UpdateRequest {
                execution: exec.clone(),
                update_id: "update-1".into(),
                operation: "set".into(),
                payload: json!({"value": 1}),
            })
            .await
            .unwrap();
        let processed = router.process_update(&exec, "update-1").await.unwrap();
        let result = router.update_result(&exec, "update-1").await.unwrap();
        let heartbeat = router
            .record_heartbeat(HeartbeatRequest {
                execution: exec.clone(),
                invocation_id: "invocation-1".into(),
                owner_id: "worker-1".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 1,
                checkpoint: Some(json!({"token": "hidden", "value": "large"})),
                recorded_at: Utc::now(),
            })
            .await;
        let outbox = router.drain_control_outbox(&exec).await.unwrap();
        let events = router.control_events(&exec).await.unwrap();

        // Assert
        assert!(signal.accepted);
        assert_eq!(query.value, json!({"ok": true}));
        assert_eq!(query.observed_revision, revision_before_query);
        assert_eq!(revision_after_query, revision_before_query);
        assert!(matches!(update.status, UpdateStatus::Accepted));
        assert!(matches!(processed.unwrap().status, UpdateStatus::Completed));
        assert!(matches!(result.unwrap().status, UpdateStatus::Accepted));
        assert!(matches!(
            heartbeat,
            Err(CoreError::AdapterNotConfigured { .. })
        ));
        assert_eq!(outbox.len(), 1);
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn graph_signal_uses_the_declared_workflow_wait_node() {
        let store = Arc::new(Store::default());
        *store.record.lock().unwrap() = Some(record("running"));
        let mut document = WorkflowDocument::default();
        document.workflow.id = "workflow".into();
        document.nodes.push(NodeDefinition {
            id: "wait".into(),
            operation: Operation::WaitEvent,
            ..Default::default()
        });
        document.handlers.push(MessageHandlerDefinition::Signal {
            name: "refresh".into(),
            node: "wait".into(),
            payload: ValueExpression::Path("$.payload".into()),
        });
        let router =
            DurableCommandRouter::new(Arc::clone(&store), Arc::new(HandlerRegistry::new()))
                .with_workflow_definition("workflow", "1.0.0", Arc::new(document));

        let receipt = router
            .signal(SignalRequest {
                execution: execution(),
                request_id: "signal-1".into(),
                name: "refresh".into(),
                payload: json!({"orderId": "o-17"}),
                ..SignalRequest::default()
            })
            .await
            .expect("declared Graph signal is accepted");
        let requests = store.signals.lock().unwrap();

        assert!(receipt.accepted);
        assert_eq!(requests[0].handler_node.as_deref(), Some("wait"));
    }

    #[tokio::test]
    async fn router_uses_a_blob_store_for_large_checkpoints_and_delegates_lifecycle() {
        // Arrange
        let store = Arc::new(Store::default());
        let blobs = VolatileBlobStore::new();
        let router = router(store.clone(), false)
            .with_checkpoint_inline_bytes(1)
            .with_blob_store(blobs.clone());
        let exec = execution();
        let next = exec.clone();
        let execution_record = record("running");

        // Act
        let heartbeat = router
            .record_heartbeat(HeartbeatRequest {
                execution: exec.clone(),
                invocation_id: "invocation-1".into(),
                owner_id: "worker-1".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 1,
                checkpoint: Some(json!({"value": "large checkpoint"})),
                recorded_at: Utc::now(),
            })
            .await
            .unwrap();
        let closed = router.close_children(&exec, "cancelled").await.unwrap();
        let scheduled = router
            .schedule_occurrence(schedule(), occurrence())
            .await
            .unwrap();
        let started = router
            .start_scheduled(schedule(), occurrence(), execution_record.clone())
            .await
            .unwrap();
        let continued = router
            .continue_as_new(ContinueAsNewRequest {
                current: exec.clone(),
                next_run_id: "run-1".into(),
                event: json!({}),
                context: json!({}),
                variables: json!({}),
                feature_decision_catalog_digest: Default::default(),
                feature_decision_snapshot: Default::default(),
                metadata: json!({}),
            })
            .await
            .unwrap();

        // Assert
        assert!(heartbeat.checkpoint.unwrap().blob.is_some());
        assert_eq!(blobs.len(), 1);
        assert_eq!(closed, 2);
        assert!(scheduled);
        assert_eq!(started.unwrap().execution, execution_record.execution);
        assert_eq!(continued.run_id.as_ref(), "run-1");
        assert!(*store.closed_children.lock().unwrap());
        assert!(*store.scheduled.lock().unwrap());
        assert_eq!(next, exec);
    }

    #[tokio::test]
    async fn router_rejects_invalid_commands_and_missing_handlers_or_records() {
        // Arrange
        let store = Arc::new(Store::default());
        let router = router(store, false);
        let exec = execution();

        // Act
        let bad_signal = router
            .signal(SignalRequest {
                execution: exec.clone(),
                request_id: String::new(),
                name: String::new(),
                payload: Value::Null,
                ..SignalRequest::default()
            })
            .await;
        let bad_query = router
            .query(QueryRequest {
                execution: exec.clone(),
                operation: String::new(),
                payload: Value::Null,
            })
            .await;
        let missing_query = router
            .query(QueryRequest {
                execution: exec.clone(),
                operation: "missing".into(),
                payload: Value::Null,
            })
            .await;
        let missing_update = router
            .update(UpdateRequest {
                execution: exec.clone(),
                update_id: String::new(),
                operation: String::new(),
                payload: Value::Null,
            })
            .await;
        let no_update = router.process_update(&exec, "missing").await.unwrap();
        let no_record = router.update_result(&exec, "missing").await.unwrap();
        let bad_continue = router
            .continue_as_new(ContinueAsNewRequest {
                current: exec,
                next_run_id: String::new(),
                event: Value::Null,
                context: Value::Null,
                variables: Value::Null,
                feature_decision_catalog_digest: Default::default(),
                feature_decision_snapshot: Default::default(),
                metadata: Value::Null,
            })
            .await;

        // Assert
        assert!(bad_signal.is_err());
        assert!(bad_query.is_err());
        assert!(matches!(
            missing_query,
            Err(CoreError::MessageHandlerUnavailable)
        ));
        assert!(missing_update.is_err());
        assert!(no_update.is_none());
        assert!(no_record.is_none());
        assert!(bad_continue.is_err());
    }

    #[tokio::test]
    async fn rejected_update_is_not_persisted_and_can_be_retried() {
        // Arrange
        let store = Arc::new(Store::default());
        *store.record.lock().unwrap() = Some(record("running"));
        let mut handlers = HandlerRegistry::new();
        handlers.register_update(HandlerKey::new("workflow", "1.0.0", "set"), RejectingUpdate);
        let router = DurableCommandRouter::new(Arc::clone(&store), Arc::new(handlers));
        let request = UpdateRequest {
            execution: execution(),
            update_id: "retryable-update".into(),
            operation: "set".into(),
            payload: json!({"value": 1}),
        };

        // Act
        let rejected = router.update(request.clone()).await;
        let result = router
            .update_result(&execution(), "retryable-update")
            .await
            .unwrap();
        let accepted_before_retry = store.update_accepts.load(Ordering::Relaxed);
        let mut handlers = HandlerRegistry::new();
        handlers.register_update(HandlerKey::new("workflow", "1.0.0", "set"), Update);
        let retry_router = DurableCommandRouter::new(Arc::clone(&store), Arc::new(handlers));
        let retried = retry_router.update(request).await.unwrap();

        // Assert
        assert!(matches!(rejected, Err(CoreError::PolicyRejected { .. })));
        assert_eq!(accepted_before_retry, 0);
        assert!(result.is_none());
        assert!(matches!(retried.status, UpdateStatus::Accepted));
        assert!(!retried.duplicate);
        assert_eq!(store.update_accepts.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn update_retries_return_the_original_receipt_before_handler_lookup() {
        // Arrange
        let store = Arc::new(Store::default());
        let router = router(store.clone(), false);
        let accepted_at = Utc::now();
        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .expect("execution record")
            .updates
            .insert(
                "same-key".into(),
                UpdateRecord {
                    update_id: "same-key".into(),
                    operation: "not-registered".into(),
                    payload: json!({"value": 1}),
                    status: UpdateStatus::Accepted,
                    accepted_at,
                    accepted_revision: 9,
                    completed_at: None,
                    result: None,
                    error: None,
                },
            );

        // Act
        let duplicate = router
            .update(UpdateRequest {
                execution: execution(),
                update_id: "same-key".into(),
                operation: "not-registered".into(),
                payload: json!({"value": 1}),
            })
            .await;
        let conflict = router
            .update(UpdateRequest {
                execution: execution(),
                update_id: "same-key".into(),
                operation: "not-registered".into(),
                payload: json!({"value": 2}),
            })
            .await;
        let acceptance_calls = store.update_accepts.load(Ordering::Relaxed);

        // Assert
        let duplicate = duplicate.expect("same request returns its original receipt");
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.accepted_at, accepted_at);
        assert_eq!(duplicate.revision, 9);
        assert!(matches!(
            conflict,
            Err(CoreError::MessageIdempotencyConflict)
        ));
        assert_eq!(acceptance_calls, 0);
    }

    #[tokio::test]
    async fn router_covers_registration_inline_checkpoint_and_update_lifecycle_edges() {
        let store = Arc::new(Store::default());
        let test_router = router(store.clone(), true).with_checkpoint_inline_bytes(4096);
        let exec = execution();
        let registered = test_router
            .register(record("running"))
            .await
            .expect("register");
        assert_eq!(registered.execution, exec);

        let inline = test_router
            .record_heartbeat(HeartbeatRequest {
                execution: exec.clone(),
                invocation_id: "inline-invocation".into(),
                owner_id: "worker".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 2,
                checkpoint: Some(json!({"value": "small"})),
                recorded_at: Utc::now(),
            })
            .await
            .expect("inline heartbeat");
        assert!(
            inline
                .checkpoint
                .as_ref()
                .is_some_and(|checkpoint| checkpoint.inline.is_some())
        );
        assert!(
            ExecutionCommandPort::checkpoint(&test_router, &exec, "missing")
                .await
                .expect("checkpoint lookup")
                .is_none()
        );

        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .expect("record")
            .updates
            .insert(
                "completed".into(),
                UpdateRecord {
                    update_id: "completed".into(),
                    operation: "set".into(),
                    payload: json!({}),
                    status: UpdateStatus::Completed,
                    accepted_at: Utc::now(),
                    accepted_revision: 1,
                    completed_at: Some(Utc::now()),
                    result: Some(json!(true)),
                    error: None,
                },
            );
        assert!(matches!(
            test_router
                .process_update(&exec, "completed")
                .await
                .expect("completed update")
                .expect("result")
                .status,
            UpdateStatus::Completed
        ));
        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .expect("record")
            .updates
            .insert(
                "unknown".into(),
                UpdateRecord {
                    update_id: "unknown".into(),
                    operation: "unknown".into(),
                    payload: json!({}),
                    status: UpdateStatus::Accepted,
                    accepted_at: Utc::now(),
                    accepted_revision: 1,
                    completed_at: None,
                    result: None,
                    error: None,
                },
            );
        let missing_handler = test_router
            .process_update(&exec, "unknown")
            .await
            .expect_err("missing handler");
        assert!(matches!(
            missing_handler,
            CoreError::MessageHandlerUnavailable
        ));

        let no_record_store = Arc::new(Store::default());
        let no_record_test_router = router(no_record_store, true);
        *no_record_test_router.store.record.lock().unwrap() = None;
        assert!(matches!(
            no_record_test_router.process_update(&exec, "id").await,
            Err(CoreError::ExecutionNotFound)
        ));
        assert_eq!(
            no_record_test_router
                .close_children(&exec, "completed")
                .await
                .expect("close children"),
            2
        );
    }

    #[tokio::test]
    async fn router_records_empty_checkpoints_and_exposes_each_update_status() {
        let store = Arc::new(Store::default());
        let test_router = router(store.clone(), false);
        let exec = execution();
        let request = UpdateRecord {
            update_id: "failed".into(),
            operation: "set".into(),
            payload: json!({}),
            status: UpdateStatus::Accepted,
            accepted_at: Utc::now(),
            accepted_revision: 1,
            completed_at: None,
            result: None,
            error: None,
        };
        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .updates
            .insert(request.update_id.clone(), request);
        *store.completion_status.lock().unwrap() = Some(UpdateStatus::Failed);
        let failed = test_router
            .process_update(&exec, "failed")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(failed.status, UpdateStatus::Failed));

        let accepted = UpdateRecord {
            update_id: "accepted".into(),
            operation: "set".into(),
            payload: json!({}),
            status: UpdateStatus::Accepted,
            accepted_at: Utc::now(),
            accepted_revision: 1,
            completed_at: None,
            result: None,
            error: None,
        };
        store
            .record
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .updates
            .insert(accepted.update_id.clone(), accepted);
        *store.completion_status.lock().unwrap() = Some(UpdateStatus::Accepted);
        let accepted = test_router
            .process_update(&exec, "accepted")
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(accepted.status, UpdateStatus::Accepted));

        let heartbeat = test_router
            .record_heartbeat(HeartbeatRequest {
                execution: exec.clone(),
                invocation_id: "empty-checkpoint".into(),
                owner_id: "worker".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 1,
                checkpoint: None,
                recorded_at: Utc::now(),
            })
            .await
            .unwrap();
        assert!(heartbeat.checkpoint.is_none());

        let empty = Arc::new(Store::default());
        let empty_router = router(empty, false);
        *empty_router.store.record.lock().unwrap() = None;
        assert!(matches!(
            empty_router.process_update(&exec, "missing").await,
            Err(CoreError::ExecutionNotFound)
        ));
        assert!(
            empty_router
                .update_result(&exec, "missing")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn router_redacts_query_and_checkpoint_using_registered_definition() {
        // Arrange
        let store = Arc::new(Store::default());
        let mut document = WorkflowDocument::default();
        document.workflow.id = "workflow".into();
        document.workflow.sensitive_data = vec!["customer_ssn".into()];
        document.handlers.push(MessageHandlerDefinition::Query {
            name: "inspect".into(),
            result: ValueExpression::Path("$.payload".into()),
        });
        let test_router =
            router(store, false).with_workflow_definition("workflow", "1.0.0", Arc::new(document));
        let exec = execution();

        // Act
        let query = test_router
            .query(QueryRequest {
                execution: exec.clone(),
                operation: "inspect".into(),
                payload: json!({
                    "customer_ssn": "123-45-6789",
                    "visible": "ok",
                    "token": "also-secret",
                }),
            })
            .await
            .unwrap();
        let heartbeat = test_router
            .record_heartbeat(HeartbeatRequest {
                execution: exec,
                invocation_id: "redacted-checkpoint".into(),
                owner_id: "worker".into(),
                fencing_token: FencingToken::INITIAL,
                attempt: 1,
                checkpoint: Some(json!({
                    "customer_ssn": "123-45-6789",
                    "visible": "ok",
                })),
                recorded_at: Utc::now(),
            })
            .await
            .unwrap();

        // Assert
        assert_eq!(
            query.value,
            json!({
                "customer_ssn": "••••",
                "visible": "ok",
                "token": "••••",
            })
        );
        assert_eq!(
            heartbeat.checkpoint.unwrap().inline.unwrap(),
            json!({
                "customer_ssn": "••••",
                "visible": "ok",
            })
        );
    }

    #[tokio::test]
    async fn router_reuses_the_heartbeat_redaction_plan_after_the_first_load() {
        // Arrange
        let store = Arc::new(Store::default());
        let mut document = WorkflowDocument::default();
        document.workflow.id = "workflow".into();
        document.workflow.sensitive_data = vec!["customer_ssn".into()];
        let test_router = router(store.clone(), false).with_workflow_definition(
            "workflow",
            "1.0.0",
            Arc::new(document),
        );
        let execution = execution();
        let request = || HeartbeatRequest {
            execution: execution.clone(),
            invocation_id: "redaction-cache-heartbeat".into(),
            owner_id: "worker".into(),
            fencing_token: FencingToken::INITIAL,
            attempt: 1,
            checkpoint: Some(json!({
                "customer_ssn": "123-45-6789",
                "visible": "ok",
            })),
            recorded_at: Utc::now(),
        };

        // Act
        let first = test_router.record_heartbeat(request()).await.unwrap();
        let second = test_router.record_heartbeat(request()).await.unwrap();
        let first_checkpoint = first.checkpoint.unwrap();
        let second_checkpoint = second.checkpoint.unwrap();

        // Assert
        assert_eq!(store.durable_loads.load(Ordering::Relaxed), 1);
        assert_eq!(first_checkpoint.inline, second_checkpoint.inline);
        assert_eq!(
            first_checkpoint.inline.unwrap(),
            json!({
                "customer_ssn": "••••",
                "visible": "ok",
            })
        );
    }

    #[test]
    fn redaction_plan_cache_applies_capacity_with_lru_eviction() {
        // Arrange
        let mut cache = ExecutionRedactionPlanCache::new(2);
        let first = ExecutionRef::new("first", "run-0").expect("first execution");
        let second = ExecutionRef::new("second", "run-0").expect("second execution");
        let plan = RedactionPlan::shared_default();
        cache.insert(
            first.clone(),
            ("workflow".into(), "1.0.0".into()),
            Arc::clone(&plan),
        );
        cache.insert(
            second.clone(),
            ("workflow".into(), "1.0.0".into()),
            Arc::clone(&plan),
        );

        // Act
        let first_plan = cache.get(&first);
        cache.set_capacity(1);

        // Assert
        assert!(first_plan.is_some());
        assert_eq!(cache.len(), 1);
        assert!(cache.get(&first).is_some());
        assert!(cache.get(&second).is_none());
    }

    #[tokio::test]
    async fn replacing_a_definition_invalidates_cached_heartbeat_redaction() {
        // Arrange
        let store = Arc::new(Store::default());
        let mut first_document = WorkflowDocument::default();
        first_document.workflow.id = "workflow".into();
        first_document.workflow.sensitive_data = vec!["customer_ssn".into()];
        let test_router = router(store.clone(), false).with_workflow_definition(
            "workflow",
            "1.0.0",
            Arc::new(first_document),
        );
        let execution = execution();
        let request = || HeartbeatRequest {
            execution: execution.clone(),
            invocation_id: "redaction-cache-replacement".into(),
            owner_id: "worker".into(),
            fencing_token: FencingToken::INITIAL,
            attempt: 1,
            checkpoint: Some(json!({
                "customer_ssn": "123-45-6789",
                "visible": "ok",
            })),
            recorded_at: Utc::now(),
        };

        // Act
        let first = test_router.record_heartbeat(request()).await.unwrap();
        let mut second_document = WorkflowDocument::default();
        second_document.workflow.id = "workflow".into();
        second_document.workflow.sensitive_data = vec!["visible".into()];
        test_router.register_workflow_definition("workflow", "1.0.0", Arc::new(second_document));
        let second = test_router.record_heartbeat(request()).await.unwrap();

        // Assert
        assert_eq!(store.durable_loads.load(Ordering::Relaxed), 2);
        assert_eq!(
            first.checkpoint.unwrap().inline.unwrap(),
            json!({
                "customer_ssn": "••••",
                "visible": "ok",
            })
        );
        assert_eq!(
            second.checkpoint.unwrap().inline.unwrap(),
            json!({
                "customer_ssn": "123-45-6789",
                "visible": "••••",
            })
        );
    }
}
