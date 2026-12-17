//! Shared transport serialization and decoding for typed remote ports.

use crate::contracts::configuration::ResolvedSecret;
use crate::contracts::port_bridge::{PortBridgeRequest, PortBridgeTransport};
use crate::contracts::ports::{
    EngineMembershipError, EventEnvelope, EventWaitRequest, ExecutionEvent, ExecutionEventPage,
    LogLevel, LogRecord, MetricRecord, NormalizedTransition, TransitionCommit, WorkerHello,
};
use crate::domain::context::{
    Capability, NodeContext, Scope, WorkerDescriptor, WorkerSelector, WorkerState,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::{Idempotency, SecretString};
use crate::domain::state::{
    ExecutionView, FencingToken, Job, NodeClaim, StateEntry, StateHydration, StateKey, StateLookup,
    StateMutation, StateNamespace, StateOperation, StateScope,
};
use crate::domain::utils::{Version, VersionRange};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

pub(super) fn map_engine_membership_error(error: CoreError) -> EngineMembershipError {
    let message = error.to_string();
    match error {
        CoreError::ExecutionConflict | CoreError::InvalidFencing => {
            EngineMembershipError::Conflict(message)
        }
        CoreError::Message { message } | CoreError::Store { reason: message }
            if message.to_ascii_lowercase().contains("stale") =>
        {
            EngineMembershipError::StaleEpoch
        }
        CoreError::Message { message } | CoreError::Store { reason: message }
            if message.to_ascii_lowercase().contains("conflict") =>
        {
            EngineMembershipError::Conflict(message)
        }
        CoreError::AdapterNotConfigured { .. } => EngineMembershipError::Unavailable,
        _ => EngineMembershipError::Unavailable,
    }
}

pub(super) async fn invoke_engine_membership(
    transport: &Arc<dyn PortBridgeTransport>,
    context: &NodeContext,
    operation: &str,
    args: Value,
) -> Result<Value, EngineMembershipError> {
    invoke(transport, context, "engineMembership", operation, args)
        .await
        .map_err(map_engine_membership_error)
}

pub(super) fn decode_engine_membership<T: DeserializeOwned>(
    value: Value,
) -> Result<T, EngineMembershipError> {
    from_value(value).map_err(map_engine_membership_error)
}

pub(super) fn decode_worker_descriptors(value: Value) -> Result<Vec<WorkerDescriptor>, CoreError> {
    value
        .as_array()
        .ok_or_else(|| CoreError::Store {
            reason: "remote placement response is not an array".into(),
        })?
        .iter()
        .cloned()
        .map(worker_descriptor_from_wire)
        .collect()
}

pub(super) fn worker_descriptor_from_wire(value: Value) -> Result<WorkerDescriptor, CoreError> {
    let worker_id = value
        .get("workerId")
        .or_else(|| value.get("worker_id"))
        .and_then(Value::as_str)
        .ok_or_else(|| CoreError::Store {
            reason: "remote worker has no workerId".into(),
        })?
        .to_owned();
    let protocol = value
        .get("protocolRange")
        .or_else(|| value.get("protocol_range"))
        .cloned()
        .unwrap_or_else(|| json!({"min": 1, "max": 1}));
    let min = protocol
        .get("min")
        .and_then(Value::as_u64)
        .or_else(|| {
            protocol
                .get("min")
                .and_then(|v| v.get("major"))
                .and_then(Value::as_u64)
        })
        .unwrap_or(1);
    let max = protocol
        .get("max")
        .and_then(Value::as_u64)
        .or_else(|| {
            protocol
                .get("max")
                .and_then(|v| v.get("major"))
                .and_then(Value::as_u64)
        })
        .unwrap_or(min);
    let capabilities = value
        .get("capabilities")
        .and_then(Value::as_array)
        .unwrap_or(&Vec::new())
        .iter()
        .filter_map(Value::as_str)
        .map(Capability::new)
        .collect::<Result<_, _>>()?;
    let last_observed_at = value
        .get("lastObservedAt")
        .or_else(|| value.get("last_observed_at"))
        .and_then(Value::as_i64)
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let state = match value.get("state").and_then(Value::as_str) {
        Some("draining") => WorkerState::Draining,
        Some("stale") => WorkerState::Stale,
        Some("unavailable") => WorkerState::Unavailable,
        _ => WorkerState::Active,
    };
    let descriptor = WorkerDescriptor {
        worker_id,
        generation: value.get("generation").and_then(Value::as_u64).unwrap_or(1),
        build_id: value
            .get("buildId")
            .or_else(|| value.get("build_id"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        available_slots: value
            .get("availableSlots")
            .or_else(|| value.get("available_slots"))
            .and_then(Value::as_u64)
            .and_then(|slots| u32::try_from(slots).ok())
            .unwrap_or_default(),
        active_leases: value
            .get("activeLeases")
            .or_else(|| value.get("active_leases"))
            .and_then(Value::as_u64)
            .and_then(|leases| u32::try_from(leases).ok())
            .unwrap_or_default(),
        labels: from_value(value.get("labels").cloned().unwrap_or_else(|| json!({})))?,
        capabilities,
        ports: value
            .get("ports")
            .or_else(|| value.get("availablePorts"))
            .and_then(Value::as_array)
            .unwrap_or(&Vec::new())
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        protocol_range: VersionRange::new(
            Version::new(min, 0, 0),
            Version::new(max.saturating_add(1), 0, 0),
        ),
        scopes: value
            .get("scopes")
            .and_then(Value::as_array)
            .unwrap_or(&Vec::new())
            .iter()
            .filter_map(Value::as_str)
            .map(Scope::new)
            .collect::<Result<BTreeSet<_>, _>>()?,
        capacity_class: value
            .get("capacityClass")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_owned(),
        engine_instance_id: value
            .get("engineInstanceId")
            .or_else(|| value.get("engine_instance_id"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        engine_epoch: value
            .get("engineEpoch")
            .or_else(|| value.get("engine_epoch"))
            .and_then(Value::as_u64),
        last_observed_at,
        state,
    };
    descriptor.validate()?;
    Ok(descriptor)
}

pub(super) fn selector_wire(selector: &WorkerSelector) -> Value {
    json!({
        "labels": selector.required_labels,
        "requiredCapabilities": selector.required_capabilities.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "requiredPorts": selector.required_ports,
    })
}

pub(super) fn worker_descriptor_wire(descriptor: &WorkerDescriptor) -> Value {
    json!({
        "workerId": descriptor.worker_id,
        "buildId": descriptor.build_id,
        "generation": descriptor.generation,
        "protocolRange": {
            "min": descriptor.protocol_range.min.major,
            "max": descriptor.protocol_range.max_exclusive.major.saturating_sub(1),
        },
        "queues": ["default"],
        "capabilities": descriptor.capabilities.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "ports": descriptor.ports,
        "labels": descriptor.labels,
        "availableSlots": descriptor.available_slots,
        "activeLeases": descriptor.active_leases,
        "maxSlots": descriptor.available_slots,
        "draining": descriptor.state == WorkerState::Draining,
        "engineInstanceId": descriptor.engine_instance_id,
        "engineEpoch": descriptor.engine_epoch,
    })
}

pub(super) fn worker_hello_wire(hello: &WorkerHello, scopes: &BTreeSet<Scope>) -> Value {
    json!({
        "workerId": hello.worker_id,
        "buildId": hello.build_id,
        "protocolRange": {
            "min": hello.protocol_min,
            "max": hello.protocol_max,
        },
        "queues": hello.queues,
        "capabilities": hello.capabilities,
        "ports": hello.ports,
        "scopes": scopes.iter().map(ToString::to_string).collect::<Vec<_>>(),
        "operatorManifests": hello.operator_manifests,
        "workflowManifests": hello.workflow_manifests,
        "availableSlots": hello.available_slots,
        "activeLeases": hello.reconnect_manifest.len(),
        "maxSlots": hello.available_slots,
        "draining": hello.draining,
    })
}

pub(super) fn worker_hello_wire_for_engine(
    hello: &WorkerHello,
    scopes: &BTreeSet<Scope>,
    engine_instance_id: &str,
    engine_epoch: u64,
) -> Value {
    let mut payload = worker_hello_wire(hello, scopes);
    if let Some(fields) = payload.as_object_mut() {
        fields.insert("engineInstanceId".into(), json!(engine_instance_id));
        fields.insert("engineEpoch".into(), json!(engine_epoch));
    }
    payload
}

pub(super) async fn invoke(
    transport: &Arc<dyn PortBridgeTransport>,
    context: &NodeContext,
    port: &str,
    operation: &str,
    args: Value,
) -> Result<Value, CoreError> {
    if context.is_cancelled() {
        return Err(CoreError::Message {
            message: "remote port call was cancelled".into(),
        });
    }
    transport
        .invoke(PortBridgeRequest::new(context, port, operation, args))
        .await
}

pub(super) async fn invoke_unit(
    transport: &Arc<dyn PortBridgeTransport>,
    context: &NodeContext,
    port: &str,
    operation: &str,
    args: Value,
) -> Result<(), CoreError> {
    invoke(transport, context, port, operation, args)
        .await
        .map(|_| ())
}

pub(super) fn from_value<T: DeserializeOwned>(value: Value) -> Result<T, CoreError> {
    serde_json::from_value(value).map_err(|_| CoreError::Store {
        reason: "decode remote port response failed".into(),
    })
}

pub(super) fn serialize_error(_error: serde_json::Error) -> CoreError {
    CoreError::Store {
        reason: format!("encode remote port request: {error}", error = "<redacted>"),
    }
}

pub(super) fn decode_resolved_secrets(value: Value) -> Result<Vec<ResolvedSecret>, CoreError> {
    value
        .as_array()
        .ok_or_else(|| CoreError::Store {
            reason: "remote profile response is not an array".into(),
        })?
        .iter()
        .map(|entry| {
            Ok(ResolvedSecret {
                target_name: entry
                    .get("targetName")
                    .or_else(|| entry.get("target_name"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| CoreError::Store {
                        reason: "remote secret has no target name".into(),
                    })?
                    .to_owned(),
                value: SecretString::new(entry.get("value").and_then(Value::as_str).ok_or_else(
                    || CoreError::Store {
                        reason: "remote secret has no value".into(),
                    },
                )?),
            })
        })
        .collect()
}

pub(super) fn idempotency_string(value: &Idempotency) -> Option<String> {
    value.key().map(ToString::to_string)
}

pub(super) fn decode_execution_view(value: Value) -> Result<ExecutionView, CoreError> {
    let mut raw = value
        .get("data")
        .and_then(|data| data.get("__flektorRustView"))
        .cloned()
        .unwrap_or(value);
    let embedded_definition = raw
        .as_object_mut()
        .and_then(|object| object.remove("__flektorDefinition"));
    let mut view: ExecutionView = from_value(raw)?;
    if let Some(definition) = embedded_definition {
        view.definition = Arc::new(from_value(definition)?);
    }
    Ok(view)
}

pub(super) fn decode_execution_events(value: Value) -> Result<Vec<ExecutionEvent>, CoreError> {
    value
        .as_array()
        .ok_or_else(|| CoreError::Store {
            reason: "remote replay response is not an array".into(),
        })?
        .iter()
        .map(decode_execution_event)
        .collect()
}

pub(super) fn decode_execution_event_page(value: Value) -> Result<ExecutionEventPage, CoreError> {
    let events = decode_execution_events(
        value
            .get("events")
            .cloned()
            .unwrap_or(Value::Array(Vec::new())),
    )?;
    Ok(ExecutionEventPage {
        events,
        next_sequence: value.get("nextSequence").and_then(Value::as_u64),
        available_from: value.get("availableFrom").and_then(Value::as_u64),
    })
}

pub(super) fn decode_execution_event(value: &Value) -> Result<ExecutionEvent, CoreError> {
    let sequence = value
        .get("sequence")
        .and_then(Value::as_u64)
        .ok_or_else(|| CoreError::Store {
            reason: "remote replay event has no sequence".into(),
        })?;
    let raw = value
        .get("event")
        .and_then(|event| event.get("payload"))
        .and_then(|payload| payload.get("__flektorRustExecutionEvent"))
        .cloned()
        .ok_or_else(|| CoreError::Store {
            reason: "remote replay event has no Rust event payload".into(),
        })?;
    let mut event: ExecutionEvent = from_value(raw)?;
    event.sequence = sequence;
    Ok(event)
}

pub(super) fn commit_result(value: Value, mut view: ExecutionView) -> TransitionCommit {
    view.revision = value
        .get("revision")
        .and_then(Value::as_i64)
        .unwrap_or(view.revision + 1);
    TransitionCommit {
        view,
        committed: !value
            .get("duplicate")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }
}

pub(super) fn transition_wire(transition: &NormalizedTransition<()>) -> Result<Value, CoreError> {
    Ok(json!({
        "transitionId": transition.transition_id,
        "execution": transition.execution,
        "invocationId": transition.invocation_id,
        "fencingToken": transition.fencing_token,
        "engineInstanceId": transition.engine_instance_id,
        "engineEpoch": transition.engine_epoch,
        "expectedRevision": transition.expected_revision,
        "view": ts_view(&transition.view)?,
        "jobs": transition.jobs.iter().map(job_wire).collect::<Vec<_>>(),
        "events": transition
            .events
            .iter()
            .map(|event| event_wire(event, transition))
            .collect::<Vec<_>>(),
        "value": Value::Null,
    }))
}

pub(super) fn rust_view(view: &ExecutionView) -> Result<Value, CoreError> {
    let mut raw = serde_json::to_value(view).map_err(|_error| CoreError::Store {
        reason: "remote execution view could not be encoded".into(),
    })?;
    if view
        .program
        .as_ref()
        .is_some_and(|program| program.owner_key != "graph")
    {
        let definition =
            serde_json::to_value(view.definition.as_ref()).map_err(|_error| CoreError::Store {
                reason: "extension workflow projection could not be encoded".into(),
            })?;
        raw.as_object_mut()
            .ok_or_else(|| CoreError::Store {
                reason: "remote execution view is not an object".into(),
            })?
            .insert("__flektorDefinition".into(), definition);
    }
    Ok(raw)
}

pub(super) fn ts_view(view: &ExecutionView) -> Result<Value, CoreError> {
    let raw = rust_view(view)?;
    Ok(json!({
        "execution": view.execution,
        "revision": view.revision,
        "status": serde_json::to_value(view.status).unwrap_or_else(|_| Value::String("running".into())),
        "data": { "__flektorRustView": raw },
        "timeline": [],
    }))
}

pub(super) fn event_wire(event: &EventEnvelope, transition: &NormalizedTransition<()>) -> Value {
    let mut payload = event.payload.clone();
    payload.insert(
        "__flektorRustEventEnvelope".into(),
        serde_json::to_value(event).unwrap_or(Value::Null),
    );
    payload.insert(
        "__flektorRustExecutionEvent".into(),
        json!({
            "eventSchemaVersion": 1,
            "sequence": 0,
            "transitionId": transition.transition_id,
            "execution": transition.execution,
            "generation": transition.view.generation,
            "revision": transition.expected_revision + 1,
            "kind": event.event_type,
            "at": event.occurred_at.unwrap_or_else(Utc::now),
            "after": transition.view,
        }),
    );
    Value::Object(payload)
}

pub(super) fn job_wire(job: &Job) -> Value {
    json!({
        "id": job_queue_id(job),
        "queue": "default",
        "payload": serde_json::to_value(job).unwrap_or(Value::Null),
        "scheduledAt": job.enqueued_at.map(|value| value.timestamp_millis()),
        "metadata": {
            "executionId": job.execution.execution_id,
            "runId": job.execution.run_id,
            "invocationId": job.invocation_id,
            "transitionId": job.transition_id,
        },
    })
}

fn job_queue_id(job: &Job) -> String {
    [
        job.execution.execution_id.as_str(),
        job.execution.run_id.as_str(),
        job.transition_id.as_str(),
        job.invocation_id.as_str(),
        job.node.id.as_str(),
    ]
    .join("|")
}

pub(super) fn decode_claim(value: Value) -> Result<NodeClaim, CoreError> {
    let token = value
        .get("fencingToken")
        .and_then(Value::as_str)
        .and_then(|token| token.parse::<u64>().ok())
        .unwrap_or_default();
    Ok(NodeClaim {
        execution: from_value(value.get("execution").cloned().unwrap_or(Value::Null))?,
        node: from_value(
            value
                .get("node")
                .cloned()
                .unwrap_or(Value::String(String::new())),
        )?,
        invocation_id: from_value(
            value
                .get("invocationId")
                .cloned()
                .unwrap_or(Value::String(String::new())),
        )?,
        generation: value
            .get("generation")
            .and_then(Value::as_i64)
            .unwrap_or_default(),
        owner_id: from_value(
            value
                .get("ownerId")
                .cloned()
                .unwrap_or(Value::String(String::new())),
        )?,
        engine_instance_id: value
            .get("engineInstanceId")
            .and_then(Value::as_str)
            .map(str::to_owned),
        engine_epoch: value.get("engineEpoch").and_then(Value::as_u64),
        fencing_token: FencingToken(token),
        expires_at: millis_date(
            value
                .get("expiresAt")
                .and_then(Value::as_i64)
                .unwrap_or_default(),
        )?,
    })
}

pub(super) fn scope_wire(scope: &StateScope) -> Value {
    match scope {
        StateScope::Execution(execution) | StateScope::RootExecution(execution) => json!({
            "kind": "execution",
            "id": execution.canonical(),
        }),
        StateScope::Entity(entity) => json!({ "kind": "tenant", "id": entity.canonical() }),
        StateScope::Workflow(scope) => json!({
            "kind": "workflow",
            "id": format!("{}/{}/{}", scope.namespace, scope.environment, scope.workflow_id),
        }),
        StateScope::Namespace(scope) => json!({
            "kind": "tenant",
            "id": format!("{}/{}/{}", scope.namespace, scope.environment, scope.name),
        }),
    }
}

pub(super) fn hydration_wire(hydration: StateHydration) -> &'static str {
    match hydration {
        StateHydration::Eager => "eager",
        StateHydration::Bounded { .. } | StateHydration::KeysOnly => "lazy",
    }
}

pub(super) fn mutation_wire(mutation: &StateMutation) -> Value {
    json!({
        "scope": scope_wire(&mutation.scope),
        "operations": mutation.operations.iter().map(|operation| match operation {
            StateOperation::Set { key, value, .. } => json!({ "kind": "set", "key": key.to_string(), "value": value }),
            StateOperation::Patch { key, patch, .. } => json!({ "kind": "set", "key": key.to_string(), "value": patch }),
            StateOperation::Clear { key, .. } => json!({ "kind": "delete", "key": key.to_string() }),
            StateOperation::ClearAll { namespace } => json!({
                "kind": "delete",
                "key": match namespace {
                    StateNamespace::User => "user".into(),
                    StateNamespace::Engine => "engine".into(),
                    StateNamespace::Extension { id } => format!("extension:{id}"),
                },
            }),
        }).collect::<Vec<_>>(),
        "fencingToken": mutation.fencing_token,
    })
}

pub(super) fn decode_state_entries(
    value: Value,
    context: &NodeContext,
) -> Result<Vec<(StateKey, StateEntry)>, CoreError> {
    value
        .as_array()
        .ok_or_else(|| CoreError::Store {
            reason: "remote state entries are not an array".into(),
        })?
        .iter()
        .map(|entry| {
            let key =
                parse_state_key(entry.get("key").and_then(Value::as_str).ok_or_else(|| {
                    CoreError::Store {
                        reason: "remote state entry has no key".into(),
                    }
                })?)?;
            Ok((
                key,
                StateEntry {
                    value: entry.get("value").cloned().unwrap_or(Value::Null),
                    revision: entry
                        .get("revision")
                        .and_then(Value::as_i64)
                        .unwrap_or_default(),
                    updated_at: context.now(),
                },
            ))
        })
        .collect()
}

pub(super) fn decode_state_lookup(
    value: Value,
    context: &NodeContext,
) -> Result<StateLookup, CoreError> {
    if value.is_null() {
        return Ok(None);
    }
    Ok(Some(StateEntry {
        value: value.get("value").cloned().unwrap_or(Value::Null),
        revision: value
            .get("revision")
            .and_then(Value::as_i64)
            .unwrap_or_default(),
        updated_at: context.now(),
    }))
}

pub(super) fn parse_state_key(value: &str) -> Result<StateKey, CoreError> {
    if let Some(name) = value.strip_prefix("user:") {
        return StateKey::user(name);
    }
    if let Some(name) = value.strip_prefix("engine:") {
        return StateKey::engine(name);
    }
    if let Some(value) = value.strip_prefix("extension:") {
        let (id, name) = value.split_once('/').ok_or_else(|| CoreError::Store {
            reason: "invalid extension state key".into(),
        })?;
        return StateKey::extension(id, name);
    }
    StateKey::user(value)
}

pub(super) fn job_control_wire(delivery_id: String) -> Value {
    json!({ "deliveryId": delivery_id })
}

pub(super) fn event_wait_wire(request: &EventWaitRequest) -> Value {
    json!({
        "executionId": request.execution.execution_id,
        "invocationId": request.invocation_id,
        "nodeId": request.node_id,
        "node": request.node,
        "eventName": request.event_name,
        "correlationKey": request.correlation_key,
        "timeoutMs": request.timeout.as_millis(),
        "payload": request.payload,
    })
}

pub(super) fn log_wire(record: &LogRecord) -> Value {
    json!({
        "level": match record.level {
            LogLevel::Trace | LogLevel::Debug => "debug",
            LogLevel::Info => "info",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        },
        "message": record.message,
        "fields": record.fields,
        "timestamp": record.occurred_at.timestamp_millis(),
        "workflowId": record.execution.execution_id,
        "invocationId": record.invocation_id,
    })
}

pub(super) fn metric_wire(record: &MetricRecord) -> Value {
    json!({
        "name": record.name,
        "value": record.value,
        "unit": record.unit,
        "fields": record.fields,
    })
}

pub(super) fn millis_date(value: i64) -> Result<DateTime<Utc>, CoreError> {
    DateTime::from_timestamp_millis(value).ok_or_else(|| CoreError::Store {
        reason: format!("invalid remote timestamp: {value}", value = "<redacted>"),
    })
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{DefinitionHash, ExecutionRef, InvocationId, TransitionId};
    use crate::domain::node::{NodeDefinition, WakeReason};
    use crate::domain::state::{Job, JobKind, JobNodeRef, NORMALIZED_SCHEMA_VERSION, WakePayload};
    use crate::domain::utils::Version;

    use super::job_wire;

    fn job(kind: JobKind, transition_id: &str) -> Job {
        Job {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            execution: ExecutionRef::new("execution", "run-0").expect("execution ref"),
            invocation_id: InvocationId::new("invocation").expect("invocation id"),
            namespace: String::new(),
            environment: String::new(),
            enqueued_at: None,
            generation: 0,
            definition_hash: DefinitionHash::legacy_empty(),
            transition_id: TransitionId::new(transition_id).expect("transition id"),
            node: JobNodeRef::try_from(NodeDefinition {
                id: "__flektor_workflow_extension".into(),
                ..NodeDefinition::default()
            })
            .expect("job node ref"),
            kind,
        }
    }

    #[test]
    fn remote_job_queue_identity_distinguishes_timer_and_extension_wake() {
        let timer = job(
            JobKind::Wake {
                reason: WakeReason::Timer,
                payload: WakePayload::default(),
            },
            "timer-transition",
        );
        let extension = job(
            JobKind::ExtensionWake {
                extension_id: "code".into(),
                extension_version: Version::new(1, 0, 0),
                reason: WakeReason::Timer,
                payload: Default::default(),
            },
            "extension-transition",
        );

        let timer_wire = job_wire(&timer);
        let extension_wire = job_wire(&extension);

        assert_ne!(timer_wire["id"], extension_wire["id"]);
        assert_eq!(
            extension_wire["id"],
            "execution|run-0|extension-transition|invocation|__flektor_workflow_extension"
        );
    }
}
