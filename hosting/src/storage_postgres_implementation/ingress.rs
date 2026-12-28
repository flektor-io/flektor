use crate::storage_postgres_implementation::PostgresModule;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_contracts::domain::node::{Operation, WakeReason};
use flektor_contracts::domain::{
    context::{DefinitionHash, ExecutionRef, InvocationId, NodeContext, TransitionId},
    error::CoreError,
    node::{EventSubscription, NodeDefinition, SubscriptionKind},
    state::{
        ExecutionView, ExtensionWakePayload, Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION,
        StateMapExt, WakePayload,
    },
    utils::{Component, JsonMap, Version},
    workflow::{EventCatalogSnapshot, SourceBindingRecord, SourceBindingRef, SourceBindingStatus},
};
use flektor_contracts::durable_signals::SignalRequest;
use flektor_contracts::ports::{
    EventIngressPlan, EventIngressRequest, EventIngressWake, EventWaitRequest,
};
use serde_json::{Value, json};
use sqlx::{PgConnection, Row, types::Json};

use crate::storage_postgres_implementation::PostgresStorage;
use crate::storage_postgres_implementation::query_keys::BindKeys;

pub const MAX_EVENT_INGRESS_WAKE_BATCH: usize = 4096;

fn source_binding_key(scope_key: &str, binding_id: &str) -> String {
    format!("source-binding:{scope_key}:{binding_id}")
}

fn source_key(request: &EventIngressRequest) -> Result<Option<String>, CoreError> {
    request
        .source_identity
        .as_ref()
        .map(|identity| {
            Ok(Component::fingerprint(&(
                &request.scope.namespace,
                &request.scope.environment,
                &identity.source_id,
                &identity.partition_key,
                identity.sequence,
            ))?)
        })
        .transpose()
}

fn event_request_digest(request: &EventIngressRequest) -> Result<String, CoreError> {
    Ok(Component::fingerprint(request)?)
}

/// Organization that published the event; `None` when the publisher did not state it.
fn event_organization(request: &EventIngressRequest) -> Option<&str> {
    request
        .event
        .scope
        .as_ref()
        .map(|scope| scope.organization_id.as_str())
}

/// Organization in the stored identity of the event; empty when the publisher did not state it.
fn event_organization_key(request: &EventIngressRequest) -> &str {
    event_organization(request).unwrap_or_default()
}

fn subscription_wait_id(subscription: &EventSubscription) -> String {
    subscription
        .registration
        .get("waitId")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(&subscription.invocation_id)
        .to_owned()
}

/// Whether the event names the one wait it is for, so no correlation key has to select it.
fn addresses_one_wait(request: &EventIngressRequest) -> bool {
    request.target_execution.is_some() && request.target_node.is_some()
}

fn matching_subscription(
    subscription: &EventSubscription,
    event_name: &str,
    correlation_key: Option<&str>,
    now: DateTime<Utc>,
) -> Option<(String, String, bool)> {
    if !subscription.state.is_active() || subscription.is_expired_at(now) {
        return None;
    }
    let SubscriptionKind::Event {
        event_name: registered_name,
        ..
    } = &subscription.kind
    else {
        return None;
    };
    let matches = match correlation_key {
        Some(key) => subscription.kind.matches_event(event_name, key),
        None => registered_name == event_name,
    };
    if !matches {
        return None;
    }
    let cancel_on = subscription
        .registration
        .get("kind")
        .and_then(Value::as_str)
        == Some("cancel_on");
    let node_id = subscription
        .registration
        .get("nodeId")
        .and_then(Value::as_str)
        .unwrap_or(&subscription.node)
        .to_owned();
    Some((node_id, subscription_wait_id(subscription), cancel_on))
}

struct EventIngressWakeContext<'a> {
    execution: &'a ExecutionRef,
    invocation_id: &'a str,
    node: &'a NodeDefinition,
    wait_id: &'a str,
    definition_hash: &'a str,
    generation: i64,
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    cancel_on: bool,
}

fn event_ingress_wake(
    request: &EventIngressRequest,
    event_id: &str,
    context: &EventIngressWakeContext<'_>,
) -> Result<EventIngressWake, CoreError> {
    let delivery_id = Component::fingerprint(&(
        &request.scope.namespace,
        &request.scope.environment,
        event_id,
        context.execution,
        context.wait_id,
        context.expires_at.timestamp_millis(),
    ))?;
    let payload = WakePayload {
        event_name: Some(request.event.event_type.clone()),
        correlation_digest: Some(SubscriptionKind::correlation_digest(
            &request.event.correlation_key,
        )),
        event: request.event.payload.clone(),
        ..WakePayload::default()
    };
    Ok(EventIngressWake {
        delivery_id: format!("event-wake-{delivery_id}"),
        job: Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: context.execution.clone(),
            invocation_id: InvocationId::new(context.invocation_id)?,
            namespace: request.scope.namespace.clone(),
            environment: request.scope.environment.clone(),
            enqueued_at: Some(context.now),
            generation: context.generation,
            definition_hash: DefinitionHash::new(context.definition_hash)?,
            transition_id: TransitionId::new(format!("event-wake-{delivery_id}"))?,
            node: JobNodeRef::try_from(context.node)?,
            kind: if context.cancel_on {
                JobKind::CancelOn { payload }
            } else {
                JobKind::Wake {
                    reason: WakeReason::Event,
                    payload,
                }
            },
        },
    })
}

/// Builds the wake that hands a signal to the open activation of a workflow extension.
fn extension_signal_wake(
    view: &ExecutionView,
    signal: &SignalRequest,
    request: &EventIngressRequest,
    now: DateTime<Utc>,
) -> Result<EventIngressWake, CoreError> {
    let program = view
        .program
        .as_ref()
        .ok_or(CoreError::MessageHandlerUnavailable)?;
    let node = signal
        .handler_node
        .as_deref()
        .and_then(|node| {
            view.definition
                .nodes
                .iter()
                .find(|candidate| candidate.id == node)
        })
        .ok_or(CoreError::MessageHandlerUnavailable)?;
    let invocation_id = view
        .pending_invocations
        .get(&node.id)
        .ok_or(CoreError::ExecutionConflict)?;
    let extension_version =
        view.metadata
            .version
            .parse::<Version>()
            .map_err(|_| CoreError::InvalidCommand {
                reason: "workflow version is invalid".into(),
            })?;
    let delivery_id = format!(
        "event-wake-{}",
        Component::fingerprint(&(
            &request.scope.namespace,
            &request.scope.environment,
            &request.event.event_id,
            &view.execution,
        ))?
    );
    let message = json!({
        "kind": "signal",
        "name": signal.name,
        "payload": request.event.payload,
    });
    Ok(EventIngressWake {
        delivery_id: delivery_id.clone(),
        job: Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: view.execution.clone(),
            invocation_id: InvocationId::new(invocation_id.as_str())?,
            namespace: request.scope.namespace.clone(),
            environment: request.scope.environment.clone(),
            enqueued_at: Some(now),
            generation: view.generation,
            definition_hash: view.definition_hash.clone(),
            transition_id: TransitionId::new(delivery_id)?,
            node: JobNodeRef::try_from(node)?,
            kind: JobKind::ExtensionWake {
                extension_id: program.owner_key.clone(),
                extension_version,
                reason: WakeReason::Event,
                payload: ExtensionWakePayload {
                    signal_topic: signal.name.clone(),
                    correlation_digest: SubscriptionKind::correlation_digest(
                        &request.event.correlation_key,
                    ),
                    payload: JsonMap::from_iter([("__flektorMessage".into(), message)]),
                },
            },
        },
    })
}

impl PostgresStorage {
    pub(crate) async fn register_source_binding_pg(
        &self,
        record: SourceBindingRecord,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.require_module(PostgresModule::Events)?;
        record
            .validate()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let binding = &record.binding;
        let scope = &binding.scope;
        let scope_key = scope.canonical_key();
        let lock_key = source_binding_key(&scope_key, &binding.binding_id);
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(lock_key)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        let existing = sqlx::query(
            "SELECT record_json FROM flektor_source_bindings
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND binding_id = $4 FOR UPDATE",
        )
        .bind_scope(scope)
        .bind(&binding.binding_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        if let Some(row) = existing {
            let existing: SourceBindingRecord = Self::decode(
                row.try_get::<Json<Value>, _>("record_json")
                    .map_err(Self::core_sqlx)?
                    .0,
            )?;
            if existing.binding == record.binding
                && existing.schema_version == record.schema_version
            {
                transaction.commit().await.map_err(Self::core_sqlx)?;
                return Ok(existing);
            }
            record.binding.can_replace(&existing.binding)?;
            sqlx::query(
                "UPDATE flektor_source_bindings
                 SET revision = $1, enabled = $2, record_json = $3, updated_at = $4
                 WHERE organization_id = $5 AND project_id = $6 AND environment = $7
                   AND binding_id = $8",
            )
            .bind(i64::try_from(binding.revision).map_err(|_| CoreError::ExecutionConflict)?)
            .bind(binding.enabled)
            .bind(Json(Self::encode(&record)?))
            .bind(Utc::now())
            .bind_scope(scope)
            .bind(&binding.binding_id)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        } else {
            sqlx::query(
                "INSERT INTO flektor_source_bindings
                    (organization_id, project_id, environment, binding_id, revision,
                     enabled, record_json, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind_scope(scope)
            .bind(&binding.binding_id)
            .bind(i64::try_from(binding.revision).map_err(|_| CoreError::ExecutionConflict)?)
            .bind(binding.enabled)
            .bind(Json(Self::encode(&record)?))
            .bind(Utc::now())
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        }
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(record)
    }

    pub(crate) async fn set_source_binding_status_pg(
        &self,
        binding_ref: &SourceBindingRef,
        status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        self.require_module(PostgresModule::Events)?;
        binding_ref.validate()?;
        let scope = &binding_ref.scope;
        let lock_key = source_binding_key(&scope.canonical_key(), &binding_ref.binding_id);
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(lock_key)
            .execute(&mut *transaction)
            .await
            .map_err(Self::core_sqlx)?;
        let row = sqlx::query(
            "SELECT record_json FROM flektor_source_bindings
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND binding_id = $4 FOR UPDATE",
        )
        .bind_scope(scope)
        .bind(&binding_ref.binding_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?
        .ok_or(CoreError::ExecutionConflict)?;
        let record: SourceBindingRecord = Self::decode(
            row.try_get::<Json<Value>, _>("record_json")
                .map_err(Self::core_sqlx)?
                .0,
        )?;
        let mut updated = record;
        updated.transition_status(binding_ref.revision, status)?;
        if updated.binding.revision == binding_ref.revision {
            transaction.commit().await.map_err(Self::core_sqlx)?;
            return Ok(updated);
        }
        sqlx::query(
            "UPDATE flektor_source_bindings
             SET revision = $1, enabled = $2, record_json = $3, updated_at = $4
             WHERE organization_id = $5 AND project_id = $6 AND environment = $7
               AND binding_id = $8",
        )
        .bind(i64::try_from(updated.binding.revision).map_err(|_| CoreError::ExecutionConflict)?)
        .bind(updated.binding.enabled)
        .bind(Json(Self::encode(&updated)?))
        .bind(Utc::now())
        .bind_scope(scope)
        .bind(&binding_ref.binding_id)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(updated)
    }

    pub(crate) async fn lookup_source_binding_pg(
        &self,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        if !self.options().modules().contains(PostgresModule::Events) {
            return Ok(None);
        }
        binding.validate()?;
        let row = sqlx::query(
            "SELECT record_json FROM flektor_source_bindings
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
               AND binding_id = $4 AND revision = $5",
        )
        .bind_scope(&binding.scope)
        .bind(&binding.binding_id)
        .bind(i64::try_from(binding.revision).map_err(|_| CoreError::ExecutionConflict)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        row.map(|row| {
            Self::decode(
                row.try_get::<Json<Value>, _>("record_json")
                    .map_err(Self::core_sqlx)?
                    .0,
            )
        })
        .transpose()
    }

    pub(crate) async fn list_source_bindings_pg(
        &self,
        context: &NodeContext,
    ) -> Result<Vec<SourceBindingRecord>, CoreError> {
        if !self.options().modules().contains(PostgresModule::Events) {
            return Ok(Vec::new());
        }
        let scope = &context.execution.scope;
        scope.validate()?;
        let rows = sqlx::query(
            "SELECT record_json FROM flektor_source_bindings
             WHERE organization_id = $1 AND project_id = $2 AND environment = $3
             ORDER BY binding_id",
        )
        .bind_scope(scope)
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        rows.into_iter()
            .map(|row| {
                Self::decode(
                    row.try_get::<Json<Value>, _>("record_json")
                        .map_err(Self::core_sqlx)?
                        .0,
                )
            })
            .collect()
    }

    pub(crate) async fn validate_event_ingress_pg(
        &self,
        request: &EventIngressRequest,
    ) -> Result<(), CoreError> {
        if request.scope.namespace.trim().is_empty()
            || request.scope.environment.trim().is_empty()
            || request.event.event_id.trim().is_empty()
            || request.event.event_type.trim().is_empty()
            || request.source_identity.as_ref().is_some_and(|identity| {
                identity.source_id.trim().is_empty() || identity.partition_key.trim().is_empty()
            })
        {
            return Err(CoreError::InvalidCommand {
                reason: "event ingress identity is invalid".into(),
            });
        }
        if let Some(target) = &request.target_execution {
            target.validate()?;
        }
        if let Some(node) = request.target_node.as_deref() {
            Component::validate(node, "event target node")?;
        }
        let rows = sqlx::query(
            "SELECT definition_json->'event_catalog' AS event_catalog
             FROM flektor_executions
             WHERE project_id = $1 AND environment = $2
               AND ($4::TEXT IS NULL OR organization_id = $4)
               AND definition_json ? 'event_catalog'
               AND definition_json #> '{event_catalog,catalog,events}'
                   @> jsonb_build_object($3::text, '{}'::jsonb)",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(&request.event.event_type)
        .bind(event_organization(request))
        .fetch_all(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        let mut matching_catalog_found = false;
        let mut matching_digest_found = false;
        for row in rows {
            let snapshot: EventCatalogSnapshot = Self::decode(
                row.try_get::<Json<Value>, _>("event_catalog")
                    .map_err(Self::core_sqlx)?
                    .0,
            )?;
            matching_catalog_found = true;
            if request
                .event_catalog_digest
                .as_deref()
                .is_none_or(|digest| digest == snapshot.digest)
            {
                matching_digest_found = true;
                snapshot
                    .validate_payload(&request.event.event_type, &request.event.payload)
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "event payload does not match the registered catalog".into(),
                    })?;
            }
        }
        if request.event_catalog_digest.is_some()
            && matching_catalog_found
            && !matching_digest_found
        {
            return Err(CoreError::InvalidCommand {
                reason: "event catalog digest does not match the registered catalog".into(),
            });
        }
        Ok(())
    }

    pub(crate) async fn persist_event_ingress_pg(
        &self,
        request: EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<EventIngressPlan, CoreError> {
        self.validate_event_ingress_pg(&request).await?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let plan = self
            .persist_event_on(&mut transaction, &request, now, expires_at)
            .await?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(plan)
    }

    /// Stores a validated event and the wakes of the waits that it matches.
    pub(crate) async fn persist_event_on(
        &self,
        connection: &mut PgConnection,
        request: &EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<EventIngressPlan, CoreError> {
        if !Self::insert_event_on(&mut *connection, request, now, expires_at).await? {
            return Ok(EventIngressPlan {
                duplicate: true,
                wakes: Vec::new(),
            });
        }
        let target = request.target_execution.as_ref();
        let rows = sqlx::query(
            "SELECT view_json, definition_json FROM flektor_executions
             WHERE project_id = $1 AND environment = $2
               AND ($3::TEXT IS NULL OR (execution_id = $3 AND run_id = $4))
               AND ($5::TEXT IS NULL OR organization_id = $5)
               AND status NOT IN
                   ('succeeded', 'compensated', 'failed', 'cancelled', 'short_circuited')",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(target.map(|target| target.execution_id.as_str()))
        .bind(target.map(|target| target.run_id.as_str()))
        .bind(event_organization(request))
        .fetch_all(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?;
        let mut wakes = Vec::new();
        for row in rows {
            let view = self.restore_row(&row)?;
            if view.metadata.namespace != request.scope.namespace
                || view.metadata.environment != request.scope.environment
                || request
                    .target_execution
                    .as_ref()
                    .is_some_and(|target| target != &view.execution)
            {
                continue;
            }
            for subscription in view.state.subscriptions().entries() {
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
                    (!addresses_one_wait(request))
                        .then_some(request.event.correlation_key.as_str()),
                    now,
                ) else {
                    continue;
                };
                if request
                    .event_catalog_digest
                    .as_deref()
                    .is_some_and(|expected| {
                        view.definition
                            .event_catalog
                            .as_ref()
                            .is_some_and(|snapshot| snapshot.digest != expected)
                    })
                {
                    continue;
                }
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
                    wake_node
                        .input
                        .insert("__flektor_cancel_on".into(), Value::Bool(true));
                    if let Some(match_expression) = subscription.registration.get("match") {
                        wake_node
                            .input
                            .insert("__flektor_cancel_on_match".into(), match_expression.clone());
                    }
                }
                let wake = event_ingress_wake(
                    request,
                    &request.event.event_id,
                    &EventIngressWakeContext {
                        execution: &view.execution,
                        invocation_id: &subscription.invocation_id,
                        node: &wake_node,
                        wait_id: &wait_id,
                        definition_hash: &view.definition_hash,
                        generation: view.generation,
                        now,
                        expires_at,
                        cancel_on,
                    },
                )?;
                if Self::insert_wake_on(&mut *connection, request, &wake).await? {
                    wakes.push(wake);
                }
            }
        }
        if !wakes.is_empty() {
            Self::mark_event_delivered_on(connection, request).await?;
        }
        Ok(EventIngressPlan {
            duplicate: false,
            wakes,
        })
    }

    /// Stores an event as buffered. Returns `false` when the same event is already stored.
    async fn insert_event_on(
        connection: &mut PgConnection,
        request: &EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<bool, CoreError> {
        if expires_at < now {
            return Err(CoreError::InvalidCommand {
                reason: "event ingress expiry precedes its admission time".into(),
            });
        }
        let source_key = source_key(request)?;
        let request_digest = event_request_digest(request)?;
        let request_json = Self::encode(request)?;
        sqlx::query(
            "DELETE FROM flektor_event_ingress_wakes
             WHERE namespace = $1 AND environment = $2 AND state = 'delivered'
               AND (organization_id, event_id) IN (
                 SELECT organization_id, event_id FROM flektor_event_ingress_events
                 WHERE namespace = $1 AND environment = $2 AND expires_at <= $3
               )",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?;
        sqlx::query(
            "DELETE FROM flektor_event_ingress_events
             WHERE namespace = $1 AND environment = $2 AND expires_at <= $3",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(now)
        .execute(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?;
        let inserted = sqlx::query(
            "INSERT INTO flektor_event_ingress_events
                (namespace, environment, event_id, source_key, request_digest,
                 request_json, expires_at, buffered, organization_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE, $8)
             ON CONFLICT DO NOTHING",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(&request.event.event_id)
        .bind(&source_key)
        .bind(&request_digest)
        .bind(Json(request_json))
        .bind(expires_at)
        .bind(event_organization_key(request))
        .execute(&mut *connection)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        if inserted == 0 {
            let existing = sqlx::query_scalar::<_, String>(
                "SELECT request_digest FROM flektor_event_ingress_events
                 WHERE namespace = $1 AND environment = $2 AND organization_id = $5
                   AND (event_id = $3 OR source_key = $4)
                 LIMIT 1 FOR UPDATE",
            )
            .bind(&request.scope.namespace)
            .bind(&request.scope.environment)
            .bind(&request.event.event_id)
            .bind(source_key.as_deref())
            .bind(event_organization_key(request))
            .fetch_optional(&mut *connection)
            .await
            .map_err(Self::core_sqlx)?;
            let Some(existing) = existing else {
                return Err(CoreError::ExecutionConflict);
            };
            if existing != request_digest {
                return Err(CoreError::ExecutionConflict);
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Stores a pending wake. Returns `false` when the same delivery is already stored.
    async fn insert_wake_on(
        connection: &mut PgConnection,
        request: &EventIngressRequest,
        wake: &EventIngressWake,
    ) -> Result<bool, CoreError> {
        let inserted = sqlx::query(
            "INSERT INTO flektor_event_ingress_wakes
                (delivery_id, namespace, environment, event_id, wake_json, state,
                 organization_id)
             VALUES ($1, $2, $3, $4, $5, 'pending', $6)
             ON CONFLICT (delivery_id) DO NOTHING",
        )
        .bind(&wake.delivery_id)
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(&request.event.event_id)
        .bind(Json(Self::encode(wake)?))
        .bind(event_organization_key(request))
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?
        .rows_affected();
        Ok(inserted == 1)
    }

    async fn mark_event_delivered_on(
        connection: &mut PgConnection,
        request: &EventIngressRequest,
    ) -> Result<(), CoreError> {
        sqlx::query(
            "UPDATE flektor_event_ingress_events SET buffered = FALSE
             WHERE namespace = $1 AND environment = $2 AND event_id = $3
               AND organization_id = $4",
        )
        .bind(&request.scope.namespace)
        .bind(&request.scope.environment)
        .bind(&request.event.event_id)
        .bind(event_organization_key(request))
        .execute(connection)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    /// Stores the event of a signal to a workflow extension and the wake of its open activation.
    pub(crate) async fn persist_extension_signal_on(
        connection: &mut PgConnection,
        view: &ExecutionView,
        signal: &SignalRequest,
        request: &EventIngressRequest,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<EventIngressWake, CoreError> {
        let wake = extension_signal_wake(view, signal, request, now)?;
        if !Self::insert_event_on(&mut *connection, request, now, expires_at).await?
            || !Self::insert_wake_on(&mut *connection, request, &wake).await?
        {
            return Err(CoreError::ExecutionConflict);
        }
        Self::mark_event_delivered_on(connection, request).await?;
        Ok(wake)
    }

    pub(crate) async fn register_event_ingress_wait_pg(
        &self,
        request: EventWaitRequest,
        wait_id: &str,
        now: DateTime<Utc>,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        Component::validate(wait_id, "event wait id")?;
        request.execution.validate()?;
        Component::validate(&request.invocation_id, "event wait invocation id")?;
        Component::validate(&request.node_id, "event wait node id")?;
        Component::validate(&request.event_name, "event wait name")?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let Some(view) = self
            .load_view_on(&mut transaction, &request.execution, false)
            .await?
        else {
            return Err(CoreError::ExecutionNotFound);
        };
        if let Some(snapshot) = &view.definition.event_catalog {
            snapshot
                .catalog
                .validate_binding(&request.event_name)
                .map_err(|_| CoreError::InvalidCommand {
                    reason: "event wait is not in the registered catalog".into(),
                })?;
        }
        let cancel_on = request
            .node
            .input
            .get("__flektor_cancel_on")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let rows = if cancel_on {
            sqlx::query(
                "SELECT event_id, request_json, expires_at
                 FROM flektor_event_ingress_events
                 WHERE namespace = $1 AND environment = $2 AND buffered
                   AND expires_at > $3
                   AND request_json #>> '{event,eventType}' = $4
                   AND organization_id IN ('', $5)
                 ORDER BY event_id",
            )
            .bind(&view.metadata.namespace)
            .bind(&view.metadata.environment)
            .bind(now)
            .bind(&request.event_name)
            .bind(&view.metadata.scope.organization_id)
            .fetch_all(&mut *transaction)
            .await
        } else {
            sqlx::query(
                "SELECT event_id, request_json, expires_at
                 FROM flektor_event_ingress_events
                 WHERE namespace = $1 AND environment = $2 AND buffered
                   AND expires_at > $3
                   AND request_json #>> '{event,eventType}' = $4
                   AND (request_json #>> '{event,correlationKey}' = $5
                        OR request_json ->> 'targetNode' = $7)
                   AND organization_id IN ('', $6)
                 ORDER BY event_id",
            )
            .bind(&view.metadata.namespace)
            .bind(&view.metadata.environment)
            .bind(now)
            .bind(&request.event_name)
            .bind(&request.correlation_key)
            .bind(&view.metadata.scope.organization_id)
            .bind(&request.node_id)
            .fetch_all(&mut *transaction)
            .await
        }
        .map_err(Self::core_sqlx)?;
        let mut wakes = Vec::new();
        for row in rows {
            let event_id: String = row.try_get("event_id").map_err(Self::core_sqlx)?;
            let event_request: EventIngressRequest = Self::decode(
                row.try_get::<Json<Value>, _>("request_json")
                    .map_err(Self::core_sqlx)?
                    .0,
            )?;
            let expires_at: DateTime<Utc> = row.try_get("expires_at").map_err(Self::core_sqlx)?;
            if event_request
                .target_execution
                .as_ref()
                .is_some_and(|target| target != &request.execution)
                || event_request
                    .target_node
                    .as_deref()
                    .is_some_and(|target| target != request.node_id)
                || event_request.event.event_type != request.event_name
                || (!cancel_on
                    && !addresses_one_wait(&event_request)
                    && event_request.event.correlation_key != request.correlation_key)
                || event_request
                    .event_catalog_digest
                    .as_deref()
                    .is_some_and(|expected| {
                        view.definition
                            .event_catalog
                            .as_ref()
                            .is_some_and(|snapshot| snapshot.digest != expected)
                    })
            {
                continue;
            }
            let wake = event_ingress_wake(
                &event_request,
                &event_id,
                &EventIngressWakeContext {
                    execution: &request.execution,
                    invocation_id: &request.invocation_id,
                    node: &request.node,
                    wait_id,
                    definition_hash: &view.definition_hash,
                    generation: view.generation,
                    now,
                    expires_at,
                    cancel_on,
                },
            )?;
            if Self::insert_wake_on(&mut transaction, &event_request, &wake).await? {
                Self::mark_event_delivered_on(&mut transaction, &event_request).await?;
                wakes.push(wake);
            }
        }
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(wakes)
    }

    pub(crate) async fn lease_event_ingress_wakes_pg(
        &self,
        now: DateTime<Utc>,
        lease_for: Duration,
        limit: usize,
    ) -> Result<Vec<EventIngressWake>, CoreError> {
        if lease_for.is_zero() || limit == 0 {
            return Ok(Vec::new());
        }
        let lease_for =
            ChronoDuration::from_std(lease_for).map_err(|_| CoreError::InvalidCommand {
                reason: "event wake lease is invalid".into(),
            })?;
        let lease_expires_at =
            now.checked_add_signed(lease_for)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "event wake lease is invalid".into(),
                })?;
        let limit = i64::try_from(limit.min(MAX_EVENT_INGRESS_WAKE_BATCH)).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "event wake batch is invalid".into(),
            }
        })?;
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        let rows = sqlx::query(
            "WITH due AS (
                SELECT delivery_id FROM flektor_event_ingress_wakes
                WHERE state = 'pending'
                   OR (state = 'leased' AND lease_expires_at <= $1)
                ORDER BY delivery_id LIMIT $2 FOR UPDATE SKIP LOCKED
             )
             UPDATE flektor_event_ingress_wakes AS wakes
             SET state = 'leased', lease_expires_at = $3
             FROM due WHERE wakes.delivery_id = due.delivery_id
             RETURNING wakes.wake_json",
        )
        .bind(now)
        .bind(limit)
        .bind(lease_expires_at)
        .fetch_all(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        let wakes = rows
            .into_iter()
            .map(|row| {
                Self::decode(
                    row.try_get::<Json<Value>, _>("wake_json")
                        .map_err(Self::core_sqlx)?
                        .0,
                )
            })
            .collect::<Result<Vec<_>, CoreError>>()?;
        transaction.commit().await.map_err(Self::core_sqlx)?;
        Ok(wakes)
    }

    pub(crate) async fn settle_event_ingress_wake_pg(
        &self,
        delivery_id: &str,
    ) -> Result<(), CoreError> {
        Component::validate(delivery_id, "event wake delivery id")?;
        sqlx::query(
            "UPDATE flektor_event_ingress_wakes
             SET state = 'delivered', lease_expires_at = NULL
             WHERE delivery_id = $1 AND state != 'delivered'",
        )
        .bind(delivery_id)
        .execute(&self.pool)
        .await
        .map_err(Self::core_sqlx)?;
        Ok(())
    }

    pub(crate) async fn expire_event_ingress_pg(
        &self,
        now: DateTime<Utc>,
    ) -> Result<usize, CoreError> {
        let mut transaction = self.pool.begin().await.map_err(Self::core_sqlx)?;
        sqlx::query(
            "DELETE FROM flektor_event_ingress_wakes
             WHERE state = 'delivered'
               AND (namespace, environment, organization_id, event_id) IN (
                 SELECT namespace, environment, organization_id, event_id
                 FROM flektor_event_ingress_events WHERE expires_at <= $1
               )",
        )
        .bind(now)
        .execute(&mut *transaction)
        .await
        .map_err(Self::core_sqlx)?;
        let expired =
            sqlx::query("DELETE FROM flektor_event_ingress_events WHERE expires_at <= $1")
                .bind(now)
                .execute(&mut *transaction)
                .await
                .map_err(Self::core_sqlx)?
                .rows_affected();
        transaction.commit().await.map_err(Self::core_sqlx)?;
        usize::try_from(expired).map_err(|_| CoreError::ExecutionConflict)
    }
}

#[cfg(test)]
mod tests {
    use flektor_contracts::domain::context::ProductScope;

    use super::source_binding_key;

    #[test]
    fn source_binding_advisory_lock_identity_includes_the_scope() {
        // Arrange
        let first_scope = ProductScope::new("org-a", "project", "prod").expect("scope A");
        let second_scope = ProductScope::new("org-b", "project", "prod").expect("scope B");

        // Act
        let first = source_binding_key(&first_scope.canonical_key(), "binding");
        let second = source_binding_key(&second_scope.canonical_key(), "binding");

        // Assert
        assert_ne!(first, second);
    }
}
