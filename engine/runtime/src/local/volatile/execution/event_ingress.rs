use super::*;
use crate::domain::workflow::WorkflowProgram;
use crate::engine::{CANCEL_ON_MARKER, CANCEL_ON_MATCH_MARKER};

impl VolatileExecutionStore {
    /// Whether the event names the one wait it is for, so no correlation key has to select it.
    fn addresses_one_wait(request: &EventIngressRequest) -> bool {
        request.target_execution.is_some() && request.target_node.is_some()
    }

    /// Whether an event may reach `scope`; one without an organization reaches the whole project.
    fn published_for(request: &EventIngressRequest, scope: &ProductScope) -> bool {
        request
            .event
            .scope
            .as_ref()
            .is_none_or(|publisher| publisher.organization_id == scope.organization_id)
    }

    fn publishing_organization(request: &EventIngressRequest) -> Option<String> {
        request
            .event
            .scope
            .as_ref()
            .map(|publisher| publisher.organization_id.clone())
    }
}

#[async_trait]
impl ExecutionEventIngressStore for VolatileExecutionStore {
    fn supports_event_delivery(&self) -> bool {
        self.event_delivery_enabled.load(Ordering::Relaxed)
    }

    fn supports_event_ingress(&self) -> bool {
        true
    }

    async fn persist_event_ingress(
        &self,
        _context: &NodeContext,
        request: EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<EventIngressPlan, CoreError> {
        let key = (
            request.scope.namespace.clone(),
            request.scope.environment.clone(),
            Self::publishing_organization(&request),
            request.event.event_id.clone(),
        );
        let mut ingress = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let expired = ingress
            .events
            .iter()
            .filter(|(_, event)| event.expires_at <= now)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in expired {
            if let Some(event) = ingress.events.remove(&key)
                && let Some(identity) = event.request.source_identity
            {
                ingress.source_keys.remove(&(
                    identity.source_id,
                    identity.partition_key,
                    key.0,
                    key.1,
                    key.2,
                    identity.sequence,
                ));
            }
        }
        let source_key = request.source_identity.as_ref().map(|identity| {
            (
                identity.source_id.clone(),
                identity.partition_key.clone(),
                request.scope.namespace.clone(),
                request.scope.environment.clone(),
                Self::publishing_organization(&request),
                identity.sequence,
            )
        });
        if ingress.events.contains_key(&key)
            || source_key
                .as_ref()
                .is_some_and(|source_key| ingress.source_keys.contains(source_key))
        {
            return Ok(EventIngressPlan {
                duplicate: true,
                wakes: Vec::new(),
            });
        }

        let mut wakes = Vec::new();
        let mut wake_error = None;
        self.views.for_each(|view| {
            if wake_error.is_some() {
                return;
            }
            if view.status.is_terminal()
                || view.metadata.namespace != request.scope.namespace
                || view.metadata.environment != request.scope.environment
                || !Self::published_for(&request, &view.metadata.scope)
                || request
                    .target_execution
                    .as_ref()
                    .is_some_and(|target| target != &view.execution)
            {
                return;
            }
            let subscriptions = view.state.subscriptions();
            for subscription in subscriptions.entries() {
                if request
                    .target_node
                    .as_deref()
                    .is_some_and(|target| target != subscription.node)
                {
                    continue;
                }
                let Some((node_id, wait_id, cancel_on)) = matching_subscription(
                    subscription,
                    &request.event.event_type,
                    (!Self::addresses_one_wait(&request))
                        .then_some(request.event.correlation_key.as_str()),
                    now,
                ) else {
                    continue;
                };
                let Some(node) = view
                    .definition
                    .nodes
                    .iter()
                    .find(|node| node.id == node_id)
                    .cloned()
                    .or_else(|| {
                        cancel_on.then(|| NodeDefinition {
                            id: node_id.clone(),
                            operation: Operation::Mapping,
                            ..NodeDefinition::default()
                        })
                    })
                else {
                    continue;
                };
                let mut wake_node = node;
                if cancel_on {
                    wake_node.id.clone_from(&subscription.node);
                    wake_node
                        .input
                        .insert(CANCEL_ON_MARKER.into(), Value::Bool(true));
                    if let Some(match_expression) = subscription.registration.get("match") {
                        wake_node
                            .input
                            .insert(CANCEL_ON_MATCH_MARKER.into(), match_expression.clone());
                    }
                }
                let wake = match ingress_wake(&IngressWakeInput {
                    request: &request,
                    event_id: &request.event.event_id,
                    execution: &view.execution,
                    invocation_id: &subscription.invocation_id,
                    node: &wake_node,
                    wait_id: &wait_id,
                    definition_hash: &view.definition_hash,
                    generation: view.generation,
                    now,
                    expires_at,
                    cancel_on,
                }) {
                    Ok(wake) => wake,
                    Err(error) => {
                        wake_error = Some(error);
                        return;
                    }
                };
                wakes.push(wake);
            }
        });
        if let Some(error) = wake_error {
            return Err(error);
        }
        for wake in &wakes {
            ingress.wakes.insert(
                wake.delivery_id.clone(),
                VolatileEventIngressWake {
                    wake: wake.clone(),
                    state: VolatileEventIngressWakeState::Pending,
                },
            );
        }
        ingress.events.insert(
            key,
            VolatileEventIngressEvent {
                request,
                expires_at,
                buffered: wakes.is_empty(),
            },
        );
        if let Some(source_key) = source_key {
            ingress.source_keys.insert(source_key);
        }
        Ok(EventIngressPlan {
            duplicate: false,
            wakes,
        })
    }

    async fn validate_event_ingress(
        &self,
        _context: &NodeContext,
        request: &EventIngressRequest,
    ) -> Result<(), CoreError> {
        let mut catalogs = self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .registrations()
            .into_iter()
            .filter(|registration| {
                registration.scope.project_id == request.scope.namespace
                    && registration.scope.environment == request.scope.environment
                    && Self::published_for(request, &registration.scope)
            })
            .filter_map(|registration| match registration.program {
                WorkflowProgram::Graph { document } => document.event_catalog,
                WorkflowProgram::Extension { .. } => None,
            })
            .collect::<Vec<_>>();
        self.views.for_each(|view| {
            if view.metadata.namespace == request.scope.namespace
                && view.metadata.environment == request.scope.environment
                && Self::published_for(request, &view.metadata.scope)
                && let Some(catalog) = view.definition.event_catalog.as_ref()
            {
                catalogs.push(catalog.clone());
            }
        });
        let matching_catalogs = catalogs
            .iter()
            .filter(|snapshot| {
                snapshot
                    .catalog
                    .definition(&request.event.event_type)
                    .is_some()
            })
            .collect::<Vec<_>>();
        if let Some(expected_digest) = request.event_catalog_digest.as_deref()
            && !matching_catalogs.is_empty()
            && !matching_catalogs
                .iter()
                .any(|snapshot| snapshot.digest == expected_digest)
        {
            return Err(CoreError::InvalidCommand {
                reason: format!(
                    "event catalog digest does not match event {}",
                    request.event.event_type
                ),
            });
        }
        for snapshot in matching_catalogs {
            if request
                .event_catalog_digest
                .as_deref()
                .is_none_or(|digest| digest == snapshot.digest)
            {
                snapshot
                    .validate_payload(&request.event.event_type, &request.event.payload)
                    .map_err(|error| CoreError::InvalidCommand {
                        reason: error.to_string(),
                    })?;
            }
        }
        Ok(())
    }

    async fn register_event_ingress_wait(
        &self,
        context: &NodeContext,
        request: EventWaitRequest,
        wait_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        let namespace = context.execution.namespace.clone();
        let environment = context.execution.environment.clone();
        let view_metadata = self.views.inspect(&request.execution, |view| {
            (
                view.definition_hash.clone(),
                view.generation,
                view.definition.event_catalog.clone(),
                view.metadata.scope.clone(),
            )
        });
        if let Some((_, _, Some(snapshot), _)) = &view_metadata {
            snapshot
                .catalog
                .validate_binding(&request.event_name)
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
        }
        let mut ingress = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let candidates = ingress
            .events
            .iter()
            .filter(|(_, event)| {
                event.buffered
                    && event.expires_at > now
                    && event.request.scope.namespace == namespace
                    && event.request.scope.environment == environment
                    && view_metadata
                        .as_ref()
                        .is_none_or(|(_, _, _, scope)| Self::published_for(&event.request, scope))
                    && event
                        .request
                        .target_execution
                        .as_ref()
                        .is_none_or(|target| target == &request.execution)
                    && event
                        .request
                        .target_node
                        .as_deref()
                        .is_none_or(|target| target == request.node_id)
                    && event.request.event.event_type == request.event_name
                    && view_metadata
                        .as_ref()
                        .and_then(|(_, _, snapshot, _)| snapshot.as_ref())
                        .is_none_or(|snapshot| {
                            event.request.event_catalog_digest.as_deref().is_none()
                                || event.request.event_catalog_digest.as_deref()
                                    == Some(snapshot.digest.as_str())
                        })
                    && (request
                        .node
                        .input
                        .get(CANCEL_ON_MARKER)
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                        || Self::addresses_one_wait(&event.request)
                        || event.request.event.correlation_key == request.correlation_key)
            })
            .map(|(key, event)| (key.clone(), event.request.clone(), event.expires_at))
            .collect::<Vec<_>>();
        let mut wakes = Vec::new();
        for (key, event, expires_at) in candidates {
            let cancel_on = request
                .node
                .input
                .get(CANCEL_ON_MARKER)
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let wake = ingress_wake(&IngressWakeInput {
                request: &event,
                event_id: &event.event.event_id,
                execution: &request.execution,
                invocation_id: &request.invocation_id,
                node: &request.node,
                wait_id,
                definition_hash: view_metadata
                    .as_ref()
                    .map_or("", |(definition_hash, _, _, _)| definition_hash),
                generation: view_metadata
                    .as_ref()
                    .map_or(0, |(_, generation, _, _)| *generation),
                now,
                expires_at,
                cancel_on,
            })?;
            ingress.wakes.insert(
                wake.delivery_id.clone(),
                VolatileEventIngressWake {
                    wake: wake.clone(),
                    state: VolatileEventIngressWakeState::Pending,
                },
            );
            if let Some(stored) = ingress.events.get_mut(&key) {
                stored.buffered = false;
            }
            wakes.push(wake);
        }
        Ok(wakes)
    }

    async fn lease_event_ingress_wakes(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        lease_for: Duration,
        limit: usize,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        let leased_until =
            now + ChronoDuration::from_std(lease_for).unwrap_or_else(|_| ChronoDuration::zero());
        let mut ingress = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let ids = ingress
            .wakes
            .iter()
            .filter(|(_, wake)| match wake.state {
                VolatileEventIngressWakeState::Pending => true,
                VolatileEventIngressWakeState::Leased(deadline) => deadline <= now,
                VolatileEventIngressWakeState::Delivered => false,
            })
            .take(limit)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let mut wakes = Vec::with_capacity(ids.len());
        for id in ids {
            let wake = ingress.wakes.get_mut(&id).expect("leased wake");
            wake.state = VolatileEventIngressWakeState::Leased(leased_until);
            wakes.push(wake.wake.clone());
        }
        Ok(wakes)
    }

    async fn settle_event_ingress_wake(
        &self,
        _context: &NodeContext,
        delivery_id: &str,
    ) -> Result<(), CoreError> {
        if let Some(wake) = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .wakes
            .get_mut(delivery_id)
        {
            wake.state = VolatileEventIngressWakeState::Delivered;
        }
        Ok(())
    }

    async fn expire_event_ingress(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
    ) -> Result<usize, CoreError> {
        let mut ingress = self
            .event_ingress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let expired = ingress
            .events
            .iter()
            .filter(|(_, event)| event.expires_at <= now)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in &expired {
            if let Some(event) = ingress.events.remove(key)
                && let Some(identity) = event.request.source_identity
            {
                ingress.source_keys.remove(&(
                    identity.source_id,
                    identity.partition_key,
                    key.0.clone(),
                    key.1.clone(),
                    key.2.clone(),
                    identity.sequence,
                ));
            }
        }
        Ok(expired.len())
    }

    async fn enqueue_event_deliveries(
        &self,
        _context: &NodeContext,
        deliveries: Vec<EventDelivery>,
    ) -> Result<(), CoreError> {
        if self.event_delivery_fails.load(Ordering::Relaxed) {
            return Err(CoreError::Queue {
                reason: "event delivery failure".into(),
            });
        }
        let mut stored = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for delivery in deliveries {
            stored
                .entry(delivery.event.execution.clone())
                .or_default()
                .insert(delivery.delivery_id.clone(), delivery);
        }
        Ok(())
    }

    async fn lease_event_deliveries(
        &self,
        _context: &NodeContext,
        now: DateTime<Utc>,
        lease_for: Duration,
        limit: usize,
    ) -> Result<Vec<EventDelivery>, CoreError> {
        let until = now
            .checked_add_signed(ChronoDuration::from_std(lease_for).unwrap_or_default())
            .unwrap_or(now);
        let mut stored = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut leased = Vec::new();
        for records in stored.values_mut() {
            for delivery in records.values_mut() {
                if delivery.status == EventDeliveryStatus::Pending
                    && delivery.next_attempt_at.is_none_or(|at| at <= now)
                    && leased.len() < limit
                {
                    delivery.status = EventDeliveryStatus::Leased;
                    delivery.attempt = delivery.attempt.saturating_add(1);
                    delivery.leased_until = Some(until);
                    leased.push(delivery.clone());
                }
            }
        }
        Ok(leased)
    }

    async fn settle_event_delivery(
        &self,
        _context: &NodeContext,
        delivery: EventDelivery,
    ) -> Result<(), CoreError> {
        let drained = delivery.status == EventDeliveryStatus::Delivered
            && !self.holds_execution_view(&delivery.event.execution);
        let mut deliveries = self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if drained {
            if let Some(records) = deliveries.get_mut(&delivery.event.execution) {
                records.remove(&delivery.delivery_id);
                if records.is_empty() {
                    deliveries.remove(&delivery.event.execution);
                }
            }
        } else {
            deliveries
                .entry(delivery.event.execution.clone())
                .or_default()
                .insert(delivery.delivery_id.clone(), delivery);
        }
        Ok(())
    }

    async fn dead_lettered_events(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<EventDelivery>, CoreError> {
        Ok(self
            .deliveries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .flat_map(BTreeMap::values)
            .filter(|delivery| delivery.status == EventDeliveryStatus::DeadLettered)
            .cloned()
            .collect())
    }
}
