//! Converts runtime-control JSON and protobuf values to placement contracts.

use crate::engine_core::internal::{Capability, CoreError, Scope, VersionRange, WorkerDescriptor};
use crate::transport_impl::flektor_runtime_control_v1::JsonReply;
use chrono::{DateTime, Utc};
use prost_types::value::Kind;
use prost_types::{ListValue, Struct, Value};
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue, json};
use std::collections::BTreeMap;
use tonic::metadata::Ascii as MetadataAscii;
use tonic::metadata::MetadataValue;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireWorkerDescriptor {
    worker_id: String,
    generation: u64,
    #[serde(default)]
    build_id: String,
    #[serde(default)]
    available_slots: u32,
    #[serde(default)]
    active_leases: u32,
    state: String,
    #[serde(default)]
    labels: BTreeMap<String, String>,
    #[serde(default)]
    capabilities: Vec<String>,
    #[serde(default)]
    ports: Vec<String>,
    #[serde(default)]
    protocol_range: JsonValue,
    #[serde(default)]
    scopes: Vec<String>,
    #[serde(default = "default_capacity_class")]
    capacity_class: String,
    #[serde(default)]
    engine_instance_id: Option<String>,
    #[serde(default)]
    engine_epoch: Option<u64>,
    last_heartbeat_at: String,
}

pub(super) fn descriptor_from_json(value: &JsonValue) -> Result<WorkerDescriptor, CoreError> {
    let wire: WireWorkerDescriptor = serde_json::from_value(value.clone())
        .map_err(|error| invalid_payload(format!("invalid worker descriptor: {error}")))?;
    let state = serde_json::from_value(JsonValue::String(wire.state))
        .map_err(|error| invalid_payload(format!("invalid worker state: {error}")))?;
    let protocol_range = if wire.protocol_range.is_null()
        || (wire.protocol_range.is_object()
            && wire.protocol_range.as_object().is_some_and(Map::is_empty))
    {
        VersionRange::default()
    } else {
        serde_json::from_value(wire.protocol_range)
            .map_err(|error| invalid_payload(format!("invalid worker protocol range: {error}")))?
    };
    let capabilities = wire
        .capabilities
        .into_iter()
        .map(Capability::new)
        .collect::<Result<_, _>>()?;
    let scopes = wire
        .scopes
        .into_iter()
        .map(Scope::new)
        .collect::<Result<_, _>>()?;
    let last_observed_at = wire
        .last_heartbeat_at
        .parse::<DateTime<Utc>>()
        .map_err(|error| invalid_payload(format!("invalid worker heartbeat timestamp: {error}")))?;
    let descriptor = WorkerDescriptor {
        worker_id: wire.worker_id,
        generation: wire.generation,
        build_id: wire.build_id,
        available_slots: wire.available_slots,
        active_leases: wire.active_leases,
        labels: wire.labels,
        capabilities,
        ports: wire.ports.into_iter().collect(),
        protocol_range,
        scopes,
        capacity_class: wire.capacity_class,
        engine_instance_id: wire.engine_instance_id,
        engine_epoch: wire.engine_epoch,
        last_observed_at,
        state,
    };
    descriptor.validate()?;
    Ok(descriptor)
}

pub(super) fn default_capacity_class() -> String {
    "default".into()
}

pub(super) fn decode_mutation(
    operation: &str,
    reply: JsonReply,
) -> Result<(JsonValue, String), CoreError> {
    let payload = decode_reply(operation, reply)?;
    let worker = payload
        .get("worker")
        .cloned()
        .ok_or_else(|| invalid_payload(format!("{operation} payload.worker is required")))?;
    let fencing_token = payload
        .get("fencingToken")
        .and_then(JsonValue::as_str)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| invalid_payload(format!("{operation} payload.fencingToken is required")))?;
    Ok((worker, fencing_token.to_owned()))
}

pub(super) fn decode_reply(operation: &str, reply: JsonReply) -> Result<JsonValue, CoreError> {
    if !reply.error_code.is_empty() {
        if reply.error_code.contains("FENC") || reply.error_code.contains("STALE") {
            return Err(CoreError::InvalidFencing);
        }
        return Err(CoreError::Store {
            reason: format!(
                "runtime-control {operation} failed: {} {}",
                reply.error_code, "<redacted>"
            ),
        });
    }
    let payload = reply
        .payload
        .ok_or_else(|| invalid_payload(format!("{operation} reply.payload is required")))?;
    struct_to_json(payload)
}

pub(super) fn transport_error(operation: &str, error: &tonic::Status) -> CoreError {
    match error.code() {
        tonic::Code::NotFound => CoreError::ExecutionNotFound,
        tonic::Code::Aborted => CoreError::InvalidFencing,
        _ => CoreError::Store {
            reason: format!("runtime-control {operation} failed: {}", "<redacted>"),
        },
    }
}

pub(super) fn invalid_payload(message: impl Into<String>) -> CoreError {
    CoreError::InvalidCommand {
        reason: message.into(),
    }
}

pub(super) fn metadata_value(value: &str) -> Result<MetadataValue<MetadataAscii>, CoreError> {
    MetadataValue::try_from(value).map_err(|_| CoreError::InvalidCommand {
        reason: "runtime-control metadata is invalid".into(),
    })
}

pub(crate) fn json_to_struct(value: JsonValue) -> Result<Struct, CoreError> {
    let JsonValue::Object(fields) = value else {
        return Err(invalid_payload(
            "runtime-control request must be a JSON object",
        ));
    };
    Ok(Struct {
        fields: fields
            .into_iter()
            .map(|(key, value)| Ok((key, json_to_value(value)?)))
            .collect::<Result<_, CoreError>>()?,
    })
}

pub(super) fn json_to_value(value: JsonValue) -> Result<Value, CoreError> {
    let kind = match value {
        JsonValue::Null => Kind::NullValue(0),
        JsonValue::Bool(value) => Kind::BoolValue(value),
        JsonValue::Number(value) => {
            Kind::NumberValue(value.as_f64().ok_or_else(|| {
                invalid_payload("runtime-control JSON number is outside f64 range")
            })?)
        }
        JsonValue::String(value) => Kind::StringValue(value),
        JsonValue::Array(values) => Kind::ListValue(ListValue {
            values: values
                .into_iter()
                .map(json_to_value)
                .collect::<Result<_, _>>()?,
        }),
        JsonValue::Object(values) => Kind::StructValue(json_to_struct(JsonValue::Object(values))?),
    };
    Ok(Value { kind: Some(kind) })
}

pub(crate) fn struct_to_json(value: Struct) -> Result<JsonValue, CoreError> {
    value
        .fields
        .into_iter()
        .map(|(key, value)| Ok((key, value_to_json(value)?)))
        .collect::<Result<Map<String, JsonValue>, CoreError>>()
        .map(JsonValue::Object)
}

pub(super) fn value_to_json(value: Value) -> Result<JsonValue, CoreError> {
    match value.kind {
        Some(Kind::NullValue(_)) | None => Ok(JsonValue::Null),
        Some(Kind::NumberValue(value)) => Ok(json!(value)),
        Some(Kind::StringValue(value)) => Ok(JsonValue::String(value)),
        Some(Kind::BoolValue(value)) => Ok(JsonValue::Bool(value)),
        Some(Kind::StructValue(value)) => struct_to_json(value),
        Some(Kind::ListValue(value)) => value
            .values
            .into_iter()
            .map(value_to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(JsonValue::Array),
    }
}
