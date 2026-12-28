use crate::application::domain_expressions::SourceBindingExpressionValidator;
use crate::application::domain_expressions::ValueExpressionEvaluation;
use crate::contracts::ports::{
    DueBatch, EventEnvelope, EventIngressPort, EventIngressRequest, EventIngressScope,
    ExecutionStore, IngestReceipt, IngressEnvelope, IngressError, RuntimeEventSource,
    SourceBinding, SourceBindingRef, SourceBindingRegistryPort, SourceBindingTarget,
    SourceIngressIdentity,
};
use crate::domain::context::{
    EntityAccess, EntityKey, InvocationTarget, NodeContext, ProductScope, Scope,
};
use crate::domain::error::CoreError;
use crate::domain::utils::{Component, JsonMap};
use crate::domain::workflow::{ClosedBatch, SourceBindingRecord, SourceBindingStatus};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as SyncMutex;
use tokio::sync::OwnedMutexGuard as SyncOwnedMutexGuard;

#[async_trait]
pub trait SourceTriggerPort: Send + Sync {
    async fn start(
        &self,
        context: &NodeContext,
        binding: &SourceBinding,
        envelope: &IngressEnvelope,
    ) -> Result<(), CoreError>;

    async fn start_closed_batch(
        &self,
        _context: &NodeContext,
        _scope: &ProductScope,
        _batch: &ClosedBatch,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "closed batch trigger delivery".into(),
        })
    }

    async fn command(
        &self,
        _context: &NodeContext,
        _binding: &SourceBinding,
        _envelope: &IngressEnvelope,
        _target: InvocationTarget,
        _input: Value,
        _command_id: String,
    ) -> Result<(), CoreError> {
        Err(CoreError::AdapterNotConfigured {
            adapter: "entity command source trigger".into(),
        })
    }
}

pub struct DurableSourceBindingRegistry {
    store: Arc<dyn ExecutionStore>,
}

impl DurableSourceBindingRegistry {
    pub fn new(store: Arc<dyn ExecutionStore>) -> Arc<Self> {
        Arc::new(Self { store })
    }
}

#[async_trait]
impl SourceBindingRegistryPort for DurableSourceBindingRegistry {
    async fn register(
        &self,
        _context: &NodeContext,
        binding: SourceBinding,
    ) -> Result<SourceBinding, CoreError> {
        SourceBindingExpressionValidator::validate(&binding)?;
        binding.validate()?;
        let record = self
            .store
            .register_source_binding(SourceBindingRecord::new(binding))
            .await?;
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        Ok(record.binding)
    }

    async fn lookup(
        &self,
        _context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBinding>, CoreError> {
        binding.validate()?;
        let Some(record) = self.store.lookup_source_binding(binding).await? else {
            return Ok(None);
        };
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        Ok(Some(record.binding))
    }

    async fn lookup_record(
        &self,
        _context: &NodeContext,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        binding.validate()?;
        let Some(record) = self.store.lookup_source_binding(binding).await? else {
            return Ok(None);
        };
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        Ok(Some(record))
    }

    async fn set_status(
        &self,
        _context: &NodeContext,
        binding: &SourceBindingRef,
        status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        binding.validate()?;
        let record = self
            .store
            .set_source_binding_status(binding, status)
            .await?;
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        Ok(record)
    }

    async fn active_bindings(
        &self,
        context: &NodeContext,
    ) -> Result<Vec<SourceBinding>, CoreError> {
        let records = self.store.list_source_bindings(context).await?;
        let mut bindings = Vec::with_capacity(records.len());
        for record in records {
            record.validate().map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
            if record.status() == SourceBindingStatus::Active {
                bindings.push(record.binding);
            }
        }
        bindings.sort_by(|left, right| {
            left.scope
                .cmp(&right.scope)
                .then_with(|| left.binding_id.cmp(&right.binding_id))
        });
        Ok(bindings)
    }
}

pub struct ReferenceEventSource {
    registry: Arc<dyn SourceBindingRegistryPort>,
    ingress: Arc<dyn EventIngressPort>,
    trigger: Option<Arc<dyn SourceTriggerPort>>,
    partitions: Mutex<BTreeMap<String, Arc<SyncMutex<()>>>>,
    completed: Mutex<CollectionsBTreeSet<String>>,
}

impl ReferenceEventSource {
    pub fn new(
        registry: Arc<dyn SourceBindingRegistryPort>,
        ingress: Arc<dyn EventIngressPort>,
        trigger: Option<Arc<dyn SourceTriggerPort>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            ingress,
            trigger,
            partitions: Mutex::new(BTreeMap::new()),
            completed: Mutex::new(CollectionsBTreeSet::new()),
        })
    }

    async fn partition_guard(&self, key: String) -> Result<SyncOwnedMutexGuard<()>, IngressError> {
        let lock = {
            let mut partitions = self
                .partitions
                .lock()
                .map_err(|_| IngressError::Unavailable)?;
            partitions
                .entry(key)
                .or_insert_with(|| Arc::new(SyncMutex::new(())))
                .clone()
        };
        Ok(lock.lock_owned().await)
    }

    fn ingress_request(
        binding: &SourceBinding,
        envelope: &IngressEnvelope,
        event: EventEnvelope,
    ) -> Result<EventIngressRequest, IngressError> {
        let delivery_id = envelope.effective_delivery_id()?;
        let event_id = if event.event_id.is_empty() {
            delivery_id
        } else {
            event.event_id.clone()
        };
        let catalog_digest = match &binding.target {
            SourceBindingTarget::EventWait { catalog_digest, .. } => Some(catalog_digest.clone()),
            SourceBindingTarget::WorkflowTrigger { .. }
            | SourceBindingTarget::EntityCommand { .. } => None,
        };
        Ok(EventIngressRequest {
            scope: EventIngressScope {
                namespace: binding.scope.project_id.clone(),
                environment: binding.scope.environment.clone(),
            },
            event: EventEnvelope {
                event_id,
                scope: Some(binding.scope.clone()),
                ..event
            },
            target_execution: None,
            target_node: None,
            source_identity: Self::source_identity(envelope)?,
            event_catalog_digest: catalog_digest,
        })
    }

    fn trigger_marker_request(
        binding: &SourceBinding,
        envelope: &IngressEnvelope,
    ) -> Result<EventIngressRequest, IngressError> {
        let delivery_id = envelope.effective_delivery_id()?;
        let payload = if envelope.has_external_delivery_id()? {
            let event_digest =
                Component::fingerprint(&envelope.event).map_err(|_| IngressError::Invalid)?;
            JsonMap::from_iter([("deliveryDigest".into(), Value::String(event_digest))])
        } else {
            JsonMap::new()
        };
        let event_id = Component::fingerprint(&(
            binding.scope.canonical_key(),
            &binding.binding_id,
            &delivery_id,
        ))
        .map_err(|_| IngressError::Invalid)?;
        Ok(EventIngressRequest {
            scope: EventIngressScope {
                namespace: binding.scope.project_id.clone(),
                environment: binding.scope.environment.clone(),
            },
            event: EventEnvelope {
                event_type: "__flektor_source_trigger_delivery".into(),
                event_id,
                payload,
                scope: Some(binding.scope.clone()),
                ..EventEnvelope::default()
            },
            target_execution: None,
            target_node: None,
            source_identity: Self::source_identity(envelope)?,
            event_catalog_digest: None,
        })
    }

    fn target_key(
        binding: &SourceBinding,
        envelope: &IngressEnvelope,
    ) -> Result<String, IngressError> {
        if envelope.has_external_delivery_id()? {
            return Ok(format!(
                "{}\0{}",
                binding.scope.canonical_key(),
                binding.binding_id
            ));
        }
        Ok(format!(
            "{}\0{}\0{}\0{}",
            binding.scope.canonical_key(),
            binding.binding_id,
            envelope.partition_key,
            envelope.source_id
        ))
    }

    fn completed_key(binding: &SourceBinding, delivery_id: &str) -> String {
        format!(
            "{}\0{}\0{delivery_id}",
            binding.scope.canonical_key(),
            binding.binding_id
        )
    }

    /// External delivery IDs identify events without claiming a broker partition position.
    fn source_identity(
        envelope: &IngressEnvelope,
    ) -> Result<Option<SourceIngressIdentity>, IngressError> {
        Ok(
            (!envelope.has_external_delivery_id()?).then(|| SourceIngressIdentity {
                source_id: envelope.source_id.clone(),
                partition_key: envelope.partition_key.clone(),
                sequence: envelope.sequence,
            }),
        )
    }

    fn ingress_error(error: &CoreError) -> IngressError {
        match error {
            CoreError::ExecutionConflict
            | CoreError::IdempotencyConflict { .. }
            | CoreError::MessageIdempotencyConflict => IngressError::DigestConflict,
            CoreError::InvalidCommand { .. } => IngressError::Invalid,
            _ => IngressError::Unavailable,
        }
    }
}

#[async_trait]
impl RuntimeEventSource for ReferenceEventSource {
    async fn ingest(
        &self,
        context: &NodeContext,
        binding_ref: SourceBindingRef,
        envelope: IngressEnvelope,
    ) -> Result<IngestReceipt, IngressError> {
        envelope.validate()?;
        binding_ref.validate().map_err(|_| IngressError::Invalid)?;
        let binding = self
            .registry
            .lookup(context, &binding_ref)
            .await
            .map_err(|_| IngressError::Unavailable)?
            .ok_or(IngressError::BindingNotFound)?;
        if !binding.enabled {
            return Err(IngressError::BindingDisabled);
        }
        let _partition = self
            .partition_guard(Self::target_key(&binding, &envelope)?)
            .await?;
        let delivery_id = envelope.effective_delivery_id()?;
        match &binding.target {
            SourceBindingTarget::EventWait {
                event_name,
                correlation_key,
                ..
            } => {
                if envelope.event.event_type != *event_name
                    || (!envelope.event.correlation_key.is_empty()
                        && envelope.event.correlation_key != *correlation_key)
                {
                    return Err(IngressError::Invalid);
                }
                let mut event = envelope.event.clone();
                if event.correlation_key.is_empty() {
                    event.correlation_key = correlation_key.clone();
                }
                let receipt = self
                    .ingress
                    .publish(context, Self::ingress_request(&binding, &envelope, event)?)
                    .await
                    .map_err(|error| Self::ingress_error(&error))?;
                Ok(IngestReceipt {
                    delivery_id,
                    duplicate: receipt.duplicate,
                    delivered_waits: receipt.delivered_waits.min(u32::MAX as u64) as u32,
                })
            }
            SourceBindingTarget::WorkflowTrigger { .. } => {
                let completed = (!envelope.has_external_delivery_id()?)
                    .then(|| Self::completed_key(&binding, &delivery_id));
                if let Some(key) = &completed
                    && self
                        .completed
                        .lock()
                        .map_err(|_| IngressError::Unavailable)?
                        .contains(key)
                {
                    return Ok(IngestReceipt {
                        delivery_id,
                        duplicate: true,
                        delivered_waits: 0,
                    });
                }
                let trigger = self.trigger.as_ref().ok_or(IngressError::Unavailable)?;
                trigger
                    .start(context, &binding, &envelope)
                    .await
                    .map_err(|error| Self::ingress_error(&error))?;
                if let Some(key) = completed {
                    self.completed
                        .lock()
                        .map_err(|_| IngressError::Unavailable)?
                        .insert(key);
                }
                let marker = self
                    .ingress
                    .publish(context, Self::trigger_marker_request(&binding, &envelope)?)
                    .await
                    .map_err(|error| Self::ingress_error(&error))?;
                Ok(IngestReceipt {
                    delivery_id,
                    duplicate: marker.duplicate,
                    delivered_waits: 0,
                })
            }
            SourceBindingTarget::EntityCommand {
                organization_id,
                project_id,
                namespace,
                environment,
                service,
                handler,
                key,
            } => {
                let completed = (!envelope.has_external_delivery_id()?)
                    .then(|| Self::completed_key(&binding, &delivery_id));
                if let Some(key) = &completed
                    && self
                        .completed
                        .lock()
                        .map_err(|_| IngressError::Unavailable)?
                        .contains(key)
                {
                    return Ok(IngestReceipt {
                        delivery_id,
                        duplicate: true,
                        delivered_waits: 0,
                    });
                }
                let target_key = key
                    .evaluate_string(&source_trigger_event(&envelope)?, "entity_command.key")
                    .map_err(|_| IngressError::Invalid)?;
                let target = InvocationTarget::Entity {
                    organization_id: organization_id.clone(),
                    project_id: project_id.clone(),
                    environment: environment.clone(),
                    service: service.clone(),
                    key: EntityKey::new(target_key).map_err(|_| IngressError::Invalid)?,
                    handler: handler.clone(),
                    access: EntityAccess::Exclusive,
                    scope: Some(Scope::new(namespace.clone()).map_err(|_| IngressError::Invalid)?),
                };
                let trigger = self.trigger.as_ref().ok_or(IngressError::Unavailable)?;
                let input = envelope.event.payload.clone().into_iter().collect();
                trigger
                    .command(
                        context,
                        &binding,
                        &envelope,
                        target,
                        Value::Object(input),
                        format!("source-command:{delivery_id}"),
                    )
                    .await
                    .map_err(|error| Self::ingress_error(&error))?;
                if let Some(key) = completed {
                    self.completed
                        .lock()
                        .map_err(|_| IngressError::Unavailable)?
                        .insert(key);
                }
                let duplicate = if envelope.has_external_delivery_id()? {
                    self.ingress
                        .publish(context, Self::trigger_marker_request(&binding, &envelope)?)
                        .await
                        .map_err(|error| Self::ingress_error(&error))?
                        .duplicate
                } else {
                    false
                };
                Ok(IngestReceipt {
                    delivery_id,
                    duplicate,
                    delivered_waits: 0,
                })
            }
        }
    }

    async fn deliver_closed_batch(
        &self,
        context: &NodeContext,
        delivery: DueBatch,
    ) -> Result<IngestReceipt, IngressError> {
        delivery
            .batch
            .validate()
            .map_err(|_| IngressError::Invalid)?;
        let trigger = self.trigger.as_ref().ok_or(IngressError::Unavailable)?;
        trigger
            .start_closed_batch(context, &delivery.scope, &delivery.batch)
            .await
            .map_err(|_| IngressError::Unavailable)?;
        Ok(IngestReceipt {
            delivery_id: delivery.batch.batch_id,
            duplicate: false,
            delivered_waits: 0,
        })
    }
}

pub fn source_trigger_event(envelope: &IngressEnvelope) -> Result<Value, IngressError> {
    let delivery_id = envelope.effective_delivery_id()?;
    let request_id = if envelope.event.event_id.is_empty() {
        delivery_id.clone()
    } else {
        envelope.event.event_id.clone()
    };
    Ok(json!({
        "event": envelope.event.event_type,
        "event_id": request_id,
        "request_id": request_id,
        "payload": Value::Object(envelope.event.payload.clone()),
        "source": {
            "source_id": envelope.source_id,
            "partition_key": envelope.partition_key,
            "sequence": envelope.sequence,
            "delivery_id": delivery_id,
        },
    }))
}

pub fn source_trigger_context(binding: &SourceBinding) -> JsonMap {
    JsonMap::from_iter([
        (
            "sourceKind".into(),
            Value::String(binding.source_kind.clone()),
        ),
        ("topic".into(), Value::String(binding.topic.clone())),
    ])
}

#[cfg(test)]
mod tests {
    use crate::clock::SystemClock;
    use crate::contracts::ports::{
        DueBatch, EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressReceipt,
        EventIngressRequest, IngressEnvelope, IngressError, RuntimeEventSource,
        SourceBindingRegistryPort,
    };
    use crate::domain::context::{InvocationTarget, NodeContext, ProductScope};
    use crate::domain::error::CoreError;
    use crate::domain::utils::{Component, JsonMap};
    use crate::domain::workflow::{BatchWindow, SourceBinding, SourceBindingTarget};
    use crate::domain::workflow::{ClosedBatch, SourceBindingStatus, ValueExpression};
    use crate::event_ingress::DurableEventBroker;
    use crate::local::volatile::{VolatileExecutionStore, VolatileJobQueue};
    use crate::source_ingress::{
        DurableSourceBindingRegistry, ReferenceEventSource, SourceTriggerPort,
    };
    use async_trait::async_trait;
    use serde_json::{Value, json};
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};

    #[test]
    fn durable_source_identity_conflicts_are_classified_for_quarantine() {
        // Arrange
        let error = CoreError::ExecutionConflict;

        // Act
        let classified = ReferenceEventSource::ingress_error(&error);

        // Assert
        assert_eq!(classified, IngressError::DigestConflict);
    }

    #[test]
    fn durable_start_idempotency_conflicts_are_classified_as_digest_conflicts() {
        // Arrange
        let error = CoreError::IdempotencyConflict {
            execution_id: "execution-1".into(),
            existing: "existing-fingerprint".into(),
            received: "received-fingerprint".into(),
        };

        // Act
        let classified = ReferenceEventSource::ingress_error(&error);

        // Assert
        assert_eq!(classified, IngressError::DigestConflict);
    }

    #[test]
    fn durable_entity_command_idempotency_conflicts_are_digest_conflicts() {
        // Arrange
        let error = CoreError::MessageIdempotencyConflict;

        // Act
        let classified = ReferenceEventSource::ingress_error(&error);

        // Assert
        assert_eq!(classified, IngressError::DigestConflict);
    }

    #[test]
    fn invalid_durable_events_are_classified_as_permanent_input_errors() {
        // Arrange
        let error = CoreError::InvalidCommand {
            reason: "payload rejected".into(),
        };

        // Act
        let classified = ReferenceEventSource::ingress_error(&error);

        // Assert
        assert_eq!(classified, IngressError::Invalid);
    }

    #[test]
    fn external_trigger_receipt_marker_fingerprints_the_original_event() {
        // Arrange
        let binding = binding(
            SourceBindingTarget::WorkflowTrigger {
                trigger_id: "orders-trigger".into(),
            },
            1,
        );
        let delivery_id = format!("sha256:{}", "a".repeat(64));
        let mut first = envelope(0, &delivery_id);
        first = first
            .with_delivery_id(delivery_id.clone())
            .expect("canonical delivery identity");
        let mut changed = first.clone();
        changed.event.payload.insert("order".into(), json!(2));

        // Act
        let first_marker =
            ReferenceEventSource::trigger_marker_request(&binding, &first).expect("marker");
        let changed_marker =
            ReferenceEventSource::trigger_marker_request(&binding, &changed).expect("marker");

        // Assert
        assert_eq!(
            first_marker.event.payload.get("deliveryDigest"),
            Some(&Value::String(
                Component::fingerprint(&first.event).expect("event payload is canonicalizable"),
            ))
        );
        assert_ne!(
            first_marker.event.payload.get("deliveryDigest"),
            changed_marker.event.payload.get("deliveryDigest")
        );
        assert_eq!(first_marker.scope.namespace, binding.scope.project_id);
        assert!(!first_marker.scope.namespace.contains('\0'));
        assert_ne!(first_marker.event.event_id, delivery_id);
        assert_eq!(first_marker.event.event_id, changed_marker.event.event_id);
        assert!(!first_marker.event.payload.contains_key("order"));
        assert!(first_marker.source_identity.is_none());
    }

    struct RecordingIngress {
        requests: Mutex<Vec<EventIngressRequest>>,
        seen: Mutex<BTreeSet<(String, String, u64, String)>>,
    }

    impl RecordingIngress {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                requests: Mutex::new(Vec::new()),
                seen: Mutex::new(BTreeSet::new()),
            })
        }
    }

    #[async_trait]
    impl EventIngressPort for RecordingIngress {
        async fn publish(
            &self,
            _context: &NodeContext,
            request: EventIngressRequest,
        ) -> Result<EventIngressReceipt, CoreError> {
            let identity = request.source_identity.as_ref().map_or_else(
                || {
                    (
                        String::new(),
                        String::new(),
                        0,
                        request.event.event_id.clone(),
                    )
                },
                |identity| {
                    (
                        identity.source_id.clone(),
                        identity.partition_key.clone(),
                        identity.sequence,
                        request.event.event_id.clone(),
                    )
                },
            );
            let duplicate = request.event.event_id.is_empty()
                || self
                    .seen
                    .lock()
                    .expect("seen lock")
                    .replace(identity)
                    .is_some();
            self.requests
                .lock()
                .expect("request lock")
                .push(request.clone());
            Ok(EventIngressReceipt {
                event_id: request.event.event_id,
                delivered_waits: u64::from(!duplicate),
                duplicate,
            })
        }

        async fn recover(&self, _context: &NodeContext) -> Result<usize, CoreError> {
            Ok(0)
        }
    }

    struct RecordingTrigger {
        sequences: Mutex<Vec<u64>>,
        batches: Mutex<Vec<String>>,
        commands: Mutex<Vec<(InvocationTarget, Value, String)>>,
    }

    impl RecordingTrigger {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                sequences: Mutex::new(Vec::new()),
                batches: Mutex::new(Vec::new()),
                commands: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl SourceTriggerPort for RecordingTrigger {
        async fn start(
            &self,
            _context: &NodeContext,
            _binding: &SourceBinding,
            envelope: &IngressEnvelope,
        ) -> Result<(), CoreError> {
            self.sequences
                .lock()
                .expect("sequence lock")
                .push(envelope.sequence);
            Ok(())
        }

        async fn start_closed_batch(
            &self,
            _context: &NodeContext,
            _scope: &ProductScope,
            batch: &ClosedBatch,
        ) -> Result<(), CoreError> {
            self.batches
                .lock()
                .expect("batch lock")
                .push(batch.batch_id.clone());
            Ok(())
        }

        async fn command(
            &self,
            _context: &NodeContext,
            _binding: &SourceBinding,
            _envelope: &IngressEnvelope,
            target: InvocationTarget,
            input: Value,
            command_id: String,
        ) -> Result<(), CoreError> {
            self.commands
                .lock()
                .expect("command lock")
                .push((target, input, command_id));
            Ok(())
        }
    }

    fn binding(target: SourceBindingTarget, revision: u64) -> SourceBinding {
        SourceBinding {
            scope: Default::default(),
            binding_id: "orders".into(),
            source_kind: "queue".into(),
            topic: "orders".into(),
            revision,
            target,
            enabled: true,
        }
    }

    fn envelope(sequence: u64, event_id: &str) -> IngressEnvelope {
        IngressEnvelope::new(
            "orders",
            "customer-1",
            sequence,
            EventEnvelope {
                event_type: "order.created".into(),
                event_id: event_id.into(),
                payload: JsonMap::from_iter([("order".into(), serde_json::json!(sequence))]),
                ..EventEnvelope::default()
            },
        )
        .expect("test ingress identity")
    }

    async fn source(
        binding: SourceBinding,
        ingress: Arc<RecordingIngress>,
        trigger: Option<Arc<RecordingTrigger>>,
    ) -> (Arc<ReferenceEventSource>, SourceBinding) {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableSourceBindingRegistry::new(store);
        let binding = registry
            .register(&NodeContext::new(), binding)
            .await
            .expect("binding");
        let source = ReferenceEventSource::new(
            registry,
            ingress,
            trigger.map(|trigger| trigger as Arc<dyn SourceTriggerPort>),
        );
        (source, binding)
    }

    #[tokio::test]
    async fn event_wait_ingress_preserves_identity_and_binding_correlation() {
        let ingress = RecordingIngress::new();
        let (source, binding) = source(
            binding(
                SourceBindingTarget::EventWait {
                    event_name: "order.created".into(),
                    correlation_key: "customer-1".into(),
                    catalog_digest: format!("sha256:{}", "a".repeat(64)),
                },
                1,
            ),
            ingress.clone(),
            None,
        )
        .await;
        let mut message = envelope(7, "event-7");
        message.event.correlation_key.clear();

        let receipt = source
            .ingest(&NodeContext::new(), binding.reference(), message)
            .await
            .expect("ingest");
        let request = ingress.requests.lock().expect("request lock")[0].clone();

        assert!(!receipt.duplicate);
        assert_eq!(request.event.correlation_key, "customer-1");
        assert_eq!(request.event.event_id, "event-7");
        assert_eq!(request.event.scope, Some(binding.scope));
        assert_eq!(
            request.source_identity.expect("source identity").sequence,
            7
        );
        assert_eq!(
            request.event_catalog_digest,
            Some(format!("sha256:{}", "a".repeat(64)))
        );
    }

    #[tokio::test]
    async fn external_deliveries_share_bounded_binding_state_without_broker_positions() {
        // Arrange
        let ingress = RecordingIngress::new();
        let (source, binding) = source(
            binding(
                SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                1,
            ),
            ingress.clone(),
            Some(RecordingTrigger::new()),
        )
        .await;
        let first_id = format!("sha256:{}", "a".repeat(64));
        let second_id = format!("sha256:{}", "b".repeat(64));
        let mut first = envelope(0, &first_id);
        first.partition_key.clone_from(&binding.binding_id);
        first.source_id = "urn:source:first".into();
        let first = first.with_delivery_id(first_id).expect("first identity");
        let mut second = envelope(0, &second_id);
        second.partition_key.clone_from(&binding.binding_id);
        second.source_id = "urn:source:second".into();
        let second = second.with_delivery_id(second_id).expect("second identity");

        // Act
        let first_receipt = source
            .ingest(&NodeContext::new(), binding.reference(), first.clone())
            .await
            .expect("first delivery");
        let second_receipt = source
            .ingest(&NodeContext::new(), binding.reference(), second)
            .await
            .expect("second delivery");
        let repeated = source
            .ingest(&NodeContext::new(), binding.reference(), first)
            .await
            .expect("repeated delivery");

        // Assert
        assert!(!first_receipt.duplicate);
        assert!(!second_receipt.duplicate);
        assert!(repeated.duplicate);
        assert!(
            ingress
                .requests
                .lock()
                .expect("requests")
                .iter()
                .all(|request| request.source_identity.is_none())
        );
        assert_eq!(source.partitions.lock().expect("partitions").len(), 1);
        assert!(source.completed.lock().expect("completed").is_empty());
    }

    #[tokio::test]
    async fn durable_ingress_deduplicates_source_identity_and_event_id() {
        let queue = VolatileJobQueue::new(8);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let clock = Arc::new(SystemClock);
        let broker =
            DurableEventBroker::new(store.clone(), queue, clock, EventDeliveryPolicy::default());
        let registry = DurableSourceBindingRegistry::new(store);
        let binding = registry
            .register(
                &NodeContext::new(),
                binding(
                    SourceBindingTarget::EventWait {
                        event_name: "order.created".into(),
                        correlation_key: "customer-1".into(),
                        catalog_digest: format!("sha256:{}", "a".repeat(64)),
                    },
                    1,
                ),
            )
            .await
            .expect("binding");
        let source = ReferenceEventSource::new(registry, broker, None);

        let first = source
            .ingest(
                &NodeContext::new(),
                binding.reference(),
                envelope(1, "event-1"),
            )
            .await
            .expect("first ingest");
        let same_source_position = source
            .ingest(
                &NodeContext::new(),
                binding.reference(),
                envelope(1, "event-2"),
            )
            .await
            .expect("same source position");
        let same_event_id = source
            .ingest(
                &NodeContext::new(),
                binding.reference(),
                envelope(2, "event-1"),
            )
            .await
            .expect("same event id");

        assert!(!first.duplicate);
        assert!(same_source_position.duplicate);
        assert!(same_event_id.duplicate);
    }

    #[tokio::test]
    async fn trigger_redelivery_does_not_call_the_trigger_twice() {
        let ingress = RecordingIngress::new();
        let trigger = RecordingTrigger::new();
        let (source, binding) = source(
            binding(
                SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                1,
            ),
            ingress,
            Some(trigger.clone()),
        )
        .await;
        let message = envelope(7, "event-7");

        let first = source
            .ingest(&NodeContext::new(), binding.reference(), message.clone())
            .await
            .expect("first ingest");
        let second = source
            .ingest(&NodeContext::new(), binding.reference(), message)
            .await
            .expect("redelivery");

        assert!(!first.duplicate);
        assert!(second.duplicate);
        assert_eq!(
            trigger.sequences.lock().expect("sequence lock").as_slice(),
            &[7]
        );
    }

    #[tokio::test]
    async fn organizations_with_the_same_binding_and_delivery_each_start_their_trigger() {
        // Arrange
        let queue = VolatileJobQueue::new(8);
        let store = VolatileExecutionStore::new(Some(queue.clone()));
        let broker = DurableEventBroker::new(
            store.clone(),
            queue,
            Arc::new(SystemClock),
            EventDeliveryPolicy::default(),
        );
        let registry = DurableSourceBindingRegistry::new(store);
        let trigger = RecordingTrigger::new();
        let source = ReferenceEventSource::new(registry.clone(), broker, Some(trigger.clone()));
        let mut duplicates = Vec::new();

        // Act
        for organization in ["org-a", "org-b"] {
            let mut binding = binding(
                SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                1,
            );
            binding.scope = ProductScope::new(organization, "project", "prod").expect("scope");
            let binding = registry
                .register(&NodeContext::new(), binding)
                .await
                .expect("binding");
            for _ in 0..2 {
                let receipt = source
                    .ingest(
                        &NodeContext::new(),
                        binding.reference(),
                        envelope(7, "event-7"),
                    )
                    .await
                    .expect("ingest");
                duplicates.push(receipt.duplicate);
            }
        }

        // Assert
        assert_eq!(duplicates, [false, true, false, true]);
        assert_eq!(
            trigger.sequences.lock().expect("sequence lock").as_slice(),
            &[7, 7]
        );
    }

    #[tokio::test]
    async fn disabling_a_binding_rejects_new_ingress_without_removing_admitted_events() {
        // Arrange
        let context = NodeContext::new();
        let ingress = RecordingIngress::new();
        let store = VolatileExecutionStore::new(None);
        let registry = DurableSourceBindingRegistry::new(store.clone());
        let binding = registry
            .register(
                &context,
                binding(
                    SourceBindingTarget::EventWait {
                        event_name: "order.created".into(),
                        correlation_key: "customer-1".into(),
                        catalog_digest: format!("sha256:{}", "a".repeat(64)),
                    },
                    1,
                ),
            )
            .await
            .expect("register binding");
        let reader = DurableSourceBindingRegistry::new(store);
        let source = ReferenceEventSource::new(reader, ingress.clone(), None);
        let admitted = source
            .ingest(&context, binding.reference(), envelope(1, "event-1"))
            .await
            .expect("admit first event");

        // Act
        let disabled = registry
            .set_status(
                &context,
                &binding.reference(),
                SourceBindingStatus::Disabled,
            )
            .await
            .expect("disable binding");
        let rejected = source
            .ingest(
                &context,
                disabled.binding.reference(),
                envelope(2, "event-2"),
            )
            .await;

        // Assert
        assert!(!admitted.duplicate);
        assert_eq!(disabled.status(), SourceBindingStatus::Disabled);
        assert_eq!(rejected, Err(IngressError::BindingDisabled));
        assert_eq!(
            IngressError::BindingDisabled.code(),
            "SOURCE_BINDING_DISABLED"
        );
        assert_eq!(ingress.requests.lock().expect("requests").len(), 1);
    }

    #[tokio::test]
    async fn entity_command_bindings_evaluate_keys_and_deduplicate_redelivery() {
        let ingress = RecordingIngress::new();
        let trigger = RecordingTrigger::new();
        let (source, binding) = source(
            binding(
                SourceBindingTarget::EntityCommand {
                    organization_id: "org".into(),
                    project_id: "commerce".into(),
                    namespace: "production".into(),
                    environment: "production".into(),
                    service: "inventory".into(),
                    handler: "reserve".into(),
                    key: ValueExpression::Path("$.payload.sku".into()),
                },
                1,
            ),
            ingress,
            Some(trigger.clone()),
        )
        .await;
        let mut message = envelope(7, "event-7");
        message.event.payload.insert("sku".into(), json!("sku-1"));

        let first = source
            .ingest(&NodeContext::new(), binding.reference(), message.clone())
            .await
            .expect("first command");
        let second = source
            .ingest(&NodeContext::new(), binding.reference(), message)
            .await
            .expect("redelivered command");
        let commands = trigger.commands.lock().expect("command lock");

        assert!(!first.duplicate);
        assert!(second.duplicate);
        assert_eq!(commands.len(), 1);
        assert_eq!(
            commands[0].2,
            format!("source-command:{}", first.delivery_id)
        );
        assert_eq!(
            commands[0].0.canonical(),
            "entity:org/commerce/production/inventory/sku-1#reserve:exclusive"
        );
    }

    #[tokio::test]
    async fn trigger_ingress_serializes_messages_within_a_partition() {
        let ingress = RecordingIngress::new();
        let trigger = RecordingTrigger::new();
        let (source, binding) = source(
            binding(
                SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                1,
            ),
            ingress,
            Some(trigger.clone()),
        )
        .await;

        let context = NodeContext::new();
        let first = source.ingest(&context, binding.reference(), envelope(1, "event-1"));
        let second = source.ingest(&context, binding.reference(), envelope(2, "event-2"));
        let (first, second) = tokio::join!(first, second);

        assert!(first.is_ok());
        assert!(second.is_ok());
        assert_eq!(
            trigger.sequences.lock().expect("sequence lock").as_slice(),
            &[1, 2]
        );
    }

    #[tokio::test]
    async fn closed_batches_are_delivered_to_the_trigger_port() {
        let ingress = RecordingIngress::new();
        let trigger = RecordingTrigger::new();
        let (source, _binding) = source(
            binding(
                SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "orders-trigger".into(),
                },
                1,
            ),
            ingress,
            Some(trigger.clone()),
        )
        .await;
        let mut window =
            BatchWindow::new("orders-trigger", "customer-1", 2, 1_000).expect("window");
        window
            .admit("event-1", serde_json::json!({"id": 1}), chrono::Utc::now())
            .expect("first");
        window
            .admit("event-2", serde_json::json!({"id": 2}), chrono::Utc::now())
            .expect("second");
        let batch = window.close().expect("close").expect("batch");

        let receipt = source
            .deliver_closed_batch(
                &NodeContext::new(),
                DueBatch {
                    scope: Default::default(),
                    batch,
                },
            )
            .await
            .expect("delivery");

        assert!(!receipt.duplicate);
        assert_eq!(trigger.batches.lock().expect("batch lock").len(), 1);
        assert_eq!(
            receipt.delivery_id,
            trigger.batches.lock().expect("batch lock")[0]
        );
    }

    #[tokio::test]
    async fn a_binding_revision_is_immutable_and_replacement_is_monotonic() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableSourceBindingRegistry::new(store);
        let first = binding(
            SourceBindingTarget::EventWait {
                event_name: "order.created".into(),
                correlation_key: "customer-1".into(),
                catalog_digest: format!("sha256:{}", "a".repeat(64)),
            },
            1,
        );
        registry
            .register(&NodeContext::new(), first.clone())
            .await
            .expect("first binding");
        let mut conflicting = first.clone();
        conflicting.topic = "other-orders".into();
        let conflict = registry.register(&NodeContext::new(), conflicting).await;
        let replacement = registry
            .register(&NodeContext::new(), binding(first.target, 2))
            .await;

        assert!(conflict.is_err());
        assert!(replacement.is_ok());
    }
}
