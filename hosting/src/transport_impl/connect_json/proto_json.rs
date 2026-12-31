//! Strict protobuf JSON validation for Connect JSON requests.

use prost_types::field_descriptor_proto::Label as FieldDescriptorProtoLabel;
use std::any::type_name as AnyTypeName;
use std::collections::HashMap;
use std::sync::OnceLock;

use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use prost::Message;
use prost_types::{
    DescriptorProto, EnumDescriptorProto, FieldDescriptorProto, FileDescriptorProto,
    FileDescriptorSet, field_descriptor_proto::Type,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

#[cfg(flektor_embedded)]
const DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("OUT_DIR"),
    "/flektor_engine_v1_descriptor.bin"
));
#[cfg(not(flektor_embedded))]
const DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(
    env!("OUT_DIR"),
    "/flektor_engine_v1_descriptor.bin"
));
const MAX_MESSAGE_DEPTH: usize = 64;
const MAX_SAFE_JSON_INTEGER: u64 = 9_007_199_254_740_991;

#[derive(Default)]
struct SchemaIndex {
    methods: HashMap<String, MethodSchema>,
    messages: HashMap<String, DescriptorProto>,
    enums: HashMap<String, EnumDescriptorProto>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct MethodSchema {
    input_type: String,
    output_type: String,
}

#[derive(Clone, Copy)]
enum RequestError {
    ObjectRequired,
    UnknownField,
    InvalidType,
    OutOfRange,
    InvalidEnum,
    MultipleOneofFields,
    ScopeRequired,
    SchemaUnavailable,
}

impl RequestError {
    fn response(self) -> (StatusCode, String) {
        let message = match self {
            Self::ObjectRequired => "request must be a protobuf JSON object",
            Self::UnknownField => "request contains an unknown or non-canonical field",
            Self::InvalidType => "request field has an invalid protobuf JSON type",
            Self::OutOfRange => "request number is outside the protobuf field range",
            Self::InvalidEnum => "request contains an unknown enum value",
            Self::MultipleOneofFields => "request sets multiple fields in a oneof",
            Self::ScopeRequired => "request scope must be explicit and complete",
            Self::SchemaUnavailable => "protobuf request schema is unavailable",
        };
        let status = if matches!(self, Self::SchemaUnavailable) {
            StatusCode::INTERNAL_SERVER_ERROR
        } else {
            StatusCode::BAD_REQUEST
        };
        (status, message.to_owned())
    }
}

static SCHEMA_INDEX: OnceLock<Option<SchemaIndex>> = OnceLock::new();

pub(super) fn validate_request(path: &str, value: &Value) -> Result<(), (StatusCode, String)> {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()
        .ok_or_else(|| RequestError::SchemaUnavailable.response())?;
    let Some(method) = index.methods.get(path) else {
        return Ok(());
    };
    validate_message(index, &method.input_type, value, 0).map_err(RequestError::response)
}

pub(super) fn method_matches_types(path: &str, request_type: &str, response_type: &str) -> bool {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref();
    let Some(method) = index.and_then(|index| index.methods.get(path)) else {
        return false;
    };
    protobuf_message_name(request_type).as_deref() == Some(method.input_type.as_str())
        && protobuf_message_name(response_type).as_deref() == Some(method.output_type.as_str())
}

pub(super) fn decode_request<T: DeserializeOwned>(
    value: &Value,
) -> Result<T, (StatusCode, String)> {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()
        .ok_or_else(|| RequestError::SchemaUnavailable.response())?;
    let message_name = protobuf_message_name(AnyTypeName::<T>())
        .ok_or_else(|| RequestError::SchemaUnavailable.response())?;
    let value =
        serde_request_message(index, &message_name, value, 0).map_err(RequestError::response)?;
    serde_json::from_value(value).map_err(|_| RequestError::InvalidType.response())
}

pub(super) fn decode_request_with_empty_message_fields<T: DeserializeOwned>(
    value: &Value,
    fields: &[&str],
) -> Result<T, (StatusCode, String)> {
    decode_request_with_defaults(value, fields, &[])
}

pub(super) fn decode_request_with_defaults<T: DeserializeOwned>(
    value: &Value,
    empty_message_fields: &[&str],
    non_empty_string_fields: &[(&str, &str)],
) -> Result<T, (StatusCode, String)> {
    let Some(object) = value.as_object() else {
        return decode_request(value);
    };
    let needs_message_defaults = empty_message_fields
        .iter()
        .any(|field| object.get(*field).is_none_or(Value::is_null));
    let needs_string_defaults = non_empty_string_fields.iter().any(|(field, _)| {
        object
            .get(*field)
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    });
    if !needs_message_defaults && !needs_string_defaults {
        return decode_request(value);
    }
    let mut normalized = value.clone();
    let object = normalized
        .as_object_mut()
        .ok_or_else(|| RequestError::ObjectRequired.response())?;
    for field in empty_message_fields {
        if object.get(*field).is_none_or(Value::is_null) {
            object.insert((*field).to_owned(), Value::Object(Default::default()));
        }
    }
    for (field, fallback) in non_empty_string_fields {
        if object
            .get(*field)
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            object.insert((*field).to_owned(), Value::String((*fallback).to_owned()));
        }
    }
    decode_request(&normalized)
}

#[cfg(test)]
pub(super) fn enum_number(path: &str, field_name: &str, value: &Value) -> Option<i32> {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()?;
    let method = index.methods.get(path)?;
    let message = index.messages.get(&method.input_type)?;
    let field = message
        .field
        .iter()
        .find(|field| field_json_name(field) == field_name)?;
    let enum_name = field.type_name.as_deref()?.trim_start_matches('.');
    let enum_value = value.as_str()?;
    index
        .enums
        .get(enum_name)?
        .value
        .iter()
        .find(|variant| variant.name.as_deref() == Some(enum_value))?
        .number
}

#[cfg(test)]
pub(super) fn method_schema(path: &str) -> Option<(&str, &str)> {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()?;
    let method = index.methods.get(path)?;
    Some((&method.input_type, &method.output_type))
}

pub(super) fn canonicalize_response(rust_type_name: &str, value: &Value) -> Option<Value> {
    let index = SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()?;
    let full_name = protobuf_message_name(rust_type_name)?;
    canonicalize_message(index, &full_name, value, 0)
}

pub(super) fn protobuf_message_name(rust_type_name: &str) -> Option<String> {
    let parts = rust_type_name.split("::").collect::<Vec<_>>();
    let message_name = parts.last()?;
    if parts
        .windows(3)
        .any(|parts| parts == ["flektor", "code", "v1"])
    {
        return Some(qualified("flektor.code.v1", message_name));
    }
    let module = parts.iter().rev().find(|part| {
        matches!(
            **part,
            "flektor_control_v1"
                | "flektor_engine_v1"
                | "flektor_code_v1"
                | "flektor_workflow_api_v1"
        )
    })?;
    let package = match *module {
        "flektor_control_v1" => "flektor.control.v1",
        "flektor_engine_v1" => "flektor.engine.v1",
        "flektor_code_v1" => "flektor.code.v1",
        "flektor_workflow_api_v1" => "flektor.api.v1", // gitleaks:allow (protobuf package name)
        _ => return None,
    };
    Some(qualified(package, message_name))
}

fn serde_request_message(
    index: &SchemaIndex,
    message_name: &str,
    value: &Value,
    depth: usize,
) -> Result<Value, RequestError> {
    if depth >= MAX_MESSAGE_DEPTH {
        return Err(RequestError::InvalidType);
    }
    let object = value.as_object().ok_or(RequestError::ObjectRequired)?;
    let descriptor = index
        .messages
        .get(message_name)
        .ok_or(RequestError::SchemaUnavailable)?;
    let mut result = serde_json::Map::new();
    let mut oneofs = HashMap::<usize, serde_json::Map<String, Value>>::new();

    for (json_name, raw_value) in object {
        if raw_value.is_null() {
            continue;
        }
        let field = descriptor
            .field
            .iter()
            .find(|field| field_json_name(field) == json_name.as_str())
            .ok_or(RequestError::UnknownField)?;
        let field_name = field
            .name
            .as_deref()
            .ok_or(RequestError::SchemaUnavailable)?;
        let converted = serde_request_field(index, field, raw_value, depth + 1)?;
        if field.proto3_optional != Some(true)
            && let Some(oneof_index) = field.oneof_index
        {
            let oneof_index =
                usize::try_from(oneof_index).map_err(|_| RequestError::SchemaUnavailable)?;
            let variant_name = proto_name_to_pascal(field_name);
            let variant = oneofs.entry(oneof_index).or_default();
            if variant.insert(variant_name, converted).is_some() {
                return Err(RequestError::MultipleOneofFields);
            }
        } else {
            result.insert(field_name.to_owned(), converted);
        }
    }

    for (oneof_index, variant) in oneofs {
        let oneof = descriptor
            .oneof_decl
            .get(oneof_index)
            .ok_or(RequestError::SchemaUnavailable)?;
        let name = oneof
            .name
            .as_deref()
            .ok_or(RequestError::SchemaUnavailable)?;
        result.insert(name.to_owned(), Value::Object(variant));
    }

    for field in &descriptor.field {
        let Some(name) = field.name.as_deref() else {
            return Err(RequestError::SchemaUnavailable);
        };
        if result.contains_key(name)
            || field.proto3_optional == Some(true)
            || field.oneof_index.is_some()
            // A singular message stays absent. A repeated one is an empty list.
            || (field.r#type() == Type::Message
                && field.label() != FieldDescriptorProtoLabel::Repeated)
        {
            continue;
        }
        result.insert(name.to_owned(), serde_default(index, field)?);
    }

    Ok(Value::Object(result))
}

fn serde_request_field(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: &Value,
    depth: usize,
) -> Result<Value, RequestError> {
    if let Some(entry) = map_entry(index, field) {
        let values = value.as_object().ok_or(RequestError::InvalidType)?;
        let value_field = entry
            .field
            .iter()
            .find(|field| field.number == Some(2))
            .ok_or(RequestError::SchemaUnavailable)?;
        let mut result = serde_json::Map::new();
        for (key, value) in values {
            result.insert(
                key.clone(),
                serde_request_single(index, value_field, value, depth + 1)?,
            );
        }
        return Ok(Value::Object(result));
    }
    if field.label() == FieldDescriptorProtoLabel::Repeated {
        let values = value.as_array().ok_or(RequestError::InvalidType)?;
        return values
            .iter()
            .map(|value| serde_request_single(index, field, value, depth + 1))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }
    serde_request_single(index, field, value, depth)
}

fn serde_request_single(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: &Value,
    depth: usize,
) -> Result<Value, RequestError> {
    if depth >= MAX_MESSAGE_DEPTH {
        return Err(RequestError::InvalidType);
    }
    match field.r#type() {
        Type::Bytes => {
            let encoded = value.as_str().ok_or(RequestError::InvalidType)?;
            let bytes = STANDARD
                .decode(encoded)
                .map_err(|_| RequestError::InvalidType)?;
            Ok(Value::Array(
                bytes
                    .into_iter()
                    .map(|byte| Value::from(u64::from(byte)))
                    .collect(),
            ))
        }
        Type::Int64 | Type::Sint64 | Type::Sfixed64 => {
            if let Some(encoded) = value.as_str() {
                let integer = encoded
                    .parse::<i64>()
                    .map_err(|_| RequestError::OutOfRange)?;
                Ok(Value::from(integer))
            } else {
                value
                    .as_i64()
                    .map(Value::from)
                    .ok_or(RequestError::InvalidType)
            }
        }
        Type::Uint64 | Type::Fixed64 => {
            if let Some(encoded) = value.as_str() {
                let integer = encoded
                    .parse::<u64>()
                    .map_err(|_| RequestError::OutOfRange)?;
                Ok(Value::from(integer))
            } else {
                value
                    .as_u64()
                    .map(Value::from)
                    .ok_or(RequestError::InvalidType)
            }
        }
        Type::Enum => {
            let enum_name = field
                .type_name
                .as_deref()
                .ok_or(RequestError::SchemaUnavailable)?
                .trim_start_matches('.');
            let enum_value = value.as_str().ok_or(RequestError::InvalidType)?;
            let number = index
                .enums
                .get(enum_name)
                .ok_or(RequestError::SchemaUnavailable)?
                .value
                .iter()
                .find(|variant| variant.name.as_deref() == Some(enum_value))
                .and_then(|variant| variant.number)
                .ok_or(RequestError::InvalidEnum)?;
            Ok(Value::from(number))
        }
        Type::Message => {
            let message_name = field
                .type_name
                .as_deref()
                .ok_or(RequestError::SchemaUnavailable)?
                .trim_start_matches('.');
            serde_request_message(index, message_name, value, depth)
        }
        Type::Group => Err(RequestError::InvalidType),
        _ => Ok(value.clone()),
    }
}

fn serde_default(index: &SchemaIndex, field: &FieldDescriptorProto) -> Result<Value, RequestError> {
    if map_entry(index, field).is_some() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    if field.label() == FieldDescriptorProtoLabel::Repeated {
        return Ok(Value::Array(Vec::new()));
    }
    match field.r#type() {
        Type::Double | Type::Float => Ok(Value::from(0.0)),
        Type::Int64
        | Type::Sint64
        | Type::Sfixed64
        | Type::Int32
        | Type::Sint32
        | Type::Sfixed32 => Ok(Value::from(0)),
        Type::Uint64 | Type::Fixed64 | Type::Uint32 | Type::Fixed32 => Ok(Value::from(0)),
        Type::Bool => Ok(Value::Bool(false)),
        Type::String => Ok(Value::String(String::new())),
        Type::Bytes => Ok(Value::Array(Vec::new())),
        Type::Enum => Ok(Value::from(0)),
        Type::Message | Type::Group => Err(RequestError::SchemaUnavailable),
    }
}

#[cfg(test)]
pub(super) fn control_method_paths() -> Vec<String> {
    SCHEMA_INDEX
        .get_or_init(|| {
            FileDescriptorSet::decode(DESCRIPTOR_SET)
                .ok()
                .map(SchemaIndex::from)
        })
        .as_ref()
        .into_iter()
        .flat_map(|index| index.methods.keys())
        .filter(|path| path.starts_with("/flektor.control.v1.ControlService/"))
        .cloned()
        .collect()
}

impl From<FileDescriptorSet> for SchemaIndex {
    fn from(descriptor_set: FileDescriptorSet) -> Self {
        let mut index = Self::default();
        for file in &descriptor_set.file {
            index.add_file(file);
        }
        index
    }
}

impl SchemaIndex {
    fn add_file(&mut self, file: &FileDescriptorProto) {
        let package = file.package.as_deref().unwrap_or_default();
        for descriptor in &file.message_type {
            self.add_message(package, descriptor);
        }
        for descriptor in &file.enum_type {
            self.add_enum(package, descriptor);
        }
        for service in &file.service {
            let Some(service_name) = service.name.as_deref() else {
                continue;
            };
            let service_path = qualified(package, service_name);
            for method in &service.method {
                let (Some(method_name), Some(input_type)) =
                    (method.name.as_deref(), method.input_type.as_deref())
                else {
                    continue;
                };
                let Some(output_type) = method.output_type.as_deref() else {
                    continue;
                };
                self.methods.insert(
                    format!("/{service_path}/{method_name}"),
                    MethodSchema {
                        input_type: input_type.trim_start_matches('.').to_owned(),
                        output_type: output_type.trim_start_matches('.').to_owned(),
                    },
                );
            }
        }
    }

    fn add_message(&mut self, parent: &str, descriptor: &DescriptorProto) {
        let Some(name) = descriptor.name.as_deref() else {
            return;
        };
        let full_name = qualified(parent, name);
        self.messages.insert(full_name.clone(), descriptor.clone());
        for descriptor in &descriptor.nested_type {
            self.add_message(&full_name, descriptor);
        }
        for descriptor in &descriptor.enum_type {
            self.add_enum(&full_name, descriptor);
        }
    }

    fn add_enum(&mut self, parent: &str, descriptor: &EnumDescriptorProto) {
        let Some(name) = descriptor.name.as_deref() else {
            return;
        };
        self.enums
            .insert(qualified(parent, name), descriptor.clone());
    }
}

fn qualified(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}.{name}")
    }
}

fn validate_message(
    index: &SchemaIndex,
    message_name: &str,
    value: &Value,
    depth: usize,
) -> Result<(), RequestError> {
    if depth >= MAX_MESSAGE_DEPTH {
        return Err(RequestError::InvalidType);
    }
    let object = value.as_object().ok_or(RequestError::ObjectRequired)?;
    let descriptor = index
        .messages
        .get(message_name)
        .ok_or(RequestError::SchemaUnavailable)?;
    let mut oneof_counts: HashMap<&str, usize> = HashMap::new();

    for (json_name, field_value) in object {
        let field = descriptor
            .field
            .iter()
            .find(|field| field_json_name(field) == json_name.as_str())
            .ok_or(RequestError::UnknownField)?;
        if !field_value.is_null()
            && let Some(oneof_name) = oneof_name(descriptor, field)
        {
            let count = oneof_counts.entry(oneof_name).or_default();
            *count += 1;
            if *count > 1 {
                return Err(RequestError::MultipleOneofFields);
            }
        }
        validate_field(index, field, field_value, depth + 1)?;
    }

    for field in &descriptor.field {
        if field_json_name(field) == "scope" {
            validate_explicit_scope(index, field, object.get("scope"))?;
        }
    }
    Ok(())
}

fn canonicalize_message(
    index: &SchemaIndex,
    message_name: &str,
    value: &Value,
    depth: usize,
) -> Option<Value> {
    if depth >= MAX_MESSAGE_DEPTH {
        return None;
    }
    let object = value.as_object()?;
    let descriptor = index.messages.get(message_name)?;
    let mut result = serde_json::Map::new();

    for (raw_name, raw_value) in object {
        let Some(field) = descriptor
            .field
            .iter()
            .find(|field| field.name.as_deref() == Some(raw_name.as_str()))
        else {
            let Some(oneof_index) = descriptor
                .oneof_decl
                .iter()
                .position(|oneof| oneof.name.as_deref() == Some(raw_name.as_str()))
            else {
                continue;
            };
            let Some(variant_value) = raw_value.as_object() else {
                continue;
            };
            for (variant, payload) in variant_value {
                let Some(oneof_field) = descriptor.field.iter().find(|candidate| {
                    candidate.oneof_index == i32::try_from(oneof_index).ok()
                        && candidate
                            .name
                            .as_deref()
                            .is_some_and(|name| proto_name_to_pascal(name) == *variant)
                }) else {
                    continue;
                };
                if payload.is_null() {
                    continue;
                }
                result.insert(
                    field_json_name(oneof_field),
                    canonicalize_field(index, oneof_field, payload.clone(), depth + 1)?,
                );
            }
            continue;
        };
        if raw_value.is_null() {
            continue;
        }
        result.insert(
            field_json_name(field),
            canonicalize_field(index, field, raw_value.clone(), depth + 1)?,
        );
    }
    Some(Value::Object(result))
}

fn canonicalize_field(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: Value,
    depth: usize,
) -> Option<Value> {
    if value.is_null() {
        return Some(Value::Null);
    }
    if let Some(entry) = map_entry(index, field) {
        let values = value.as_object()?;
        let value_field = entry.field.iter().find(|field| field.number == Some(2))?;
        let mut result = serde_json::Map::new();
        for (key, value) in values {
            result.insert(
                key.clone(),
                canonicalize_field(index, value_field, value.clone(), depth + 1)?,
            );
        }
        return Some(Value::Object(result));
    }
    if field.label() == FieldDescriptorProtoLabel::Repeated {
        return Some(Value::Array(
            value
                .as_array()?
                .iter()
                .cloned()
                .map(|value| canonicalize_single(index, field, value, depth + 1))
                .collect::<Option<Vec<_>>>()?,
        ));
    }
    canonicalize_single(index, field, value, depth)
}

fn canonicalize_single(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: Value,
    depth: usize,
) -> Option<Value> {
    if value.is_null() {
        return Some(Value::Null);
    }
    match field.r#type() {
        Type::Bytes => {
            let bytes = value
                .as_array()?
                .iter()
                .map(|byte| byte.as_u64().and_then(|byte| u8::try_from(byte).ok()))
                .collect::<Option<Vec<_>>>()?;
            Some(Value::String(STANDARD.encode(bytes)))
        }
        Type::Int64 | Type::Sint64 | Type::Sfixed64 => {
            if let Some(encoded) = value.as_str() {
                return Some(Value::String(encoded.to_owned()));
            }
            value
                .as_i64()
                .map(|integer| Value::String(integer.to_string()))
        }
        Type::Uint64 | Type::Fixed64 => {
            if let Some(encoded) = value.as_str() {
                return Some(Value::String(encoded.to_owned()));
            }
            value
                .as_u64()
                .map(|integer| Value::String(integer.to_string()))
        }
        Type::Enum => {
            let enum_name = field.type_name.as_deref()?.trim_start_matches('.');
            let descriptor = index.enums.get(enum_name)?;
            let number = value.as_i64()?;
            match descriptor
                .value
                .iter()
                .find(|variant| variant.number == i32::try_from(number).ok())
                .and_then(|variant| variant.name.as_ref())
            {
                Some(name) => Some(Value::String(name.clone())),
                None => Some(value),
            }
        }
        Type::Message => {
            let name = field.type_name.as_deref()?.trim_start_matches('.');
            canonicalize_message(index, name, &value, depth)
        }
        Type::Group => None,
        _ => Some(value),
    }
}

fn proto_name_to_pascal(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    let mut uppercase = true;
    for character in name.chars() {
        if character == '_' {
            uppercase = true;
        } else if uppercase {
            result.extend(character.to_uppercase());
            uppercase = false;
        } else {
            result.push(character);
        }
    }
    result
}

fn validate_explicit_scope(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: Option<&Value>,
) -> Result<(), RequestError> {
    let scope = value
        .and_then(Value::as_object)
        .ok_or(RequestError::ScopeRequired)?;
    let type_name = field
        .type_name
        .as_deref()
        .ok_or(RequestError::SchemaUnavailable)?
        .trim_start_matches('.');
    let descriptor = index
        .messages
        .get(type_name)
        .ok_or(RequestError::SchemaUnavailable)?;
    for scope_field in &descriptor.field {
        let name = field_json_name(scope_field);
        let Some(value) = scope.get(&name).and_then(Value::as_str) else {
            return Err(RequestError::ScopeRequired);
        };
        if value.is_empty() {
            return Err(RequestError::ScopeRequired);
        }
    }
    Ok(())
}

fn oneof_name<'a>(
    descriptor: &'a DescriptorProto,
    field: &FieldDescriptorProto,
) -> Option<&'a str> {
    let index = usize::try_from(field.oneof_index?).ok()?;
    descriptor.oneof_decl.get(index)?.name.as_deref()
}

fn field_json_name(field: &FieldDescriptorProto) -> String {
    field
        .json_name
        .clone()
        .or_else(|| field.name.as_deref().map(proto_name_to_json))
        .unwrap_or_default()
}

fn proto_name_to_json(name: &str) -> String {
    let mut result = String::with_capacity(name.len());
    let mut uppercase = false;
    for character in name.chars() {
        if character == '_' {
            uppercase = true;
        } else if uppercase {
            result.extend(character.to_uppercase());
            uppercase = false;
        } else {
            result.push(character);
        }
    }
    result
}

fn validate_field(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: &Value,
    depth: usize,
) -> Result<(), RequestError> {
    if value.is_null() {
        return Ok(());
    }
    if let Some(map_entry) = map_entry(index, field) {
        let values = value.as_object().ok_or(RequestError::InvalidType)?;
        let value_field = map_entry
            .field
            .iter()
            .find(|entry| entry.number == Some(2))
            .ok_or(RequestError::SchemaUnavailable)?;
        for (key, item) in values {
            validate_map_key(index, map_entry, key)?;
            validate_single(index, value_field, item, depth + 1)?;
        }
        return Ok(());
    }
    if field.label() == FieldDescriptorProtoLabel::Repeated {
        let values = value.as_array().ok_or(RequestError::InvalidType)?;
        for item in values {
            validate_single(index, field, item, depth + 1)?;
        }
        return Ok(());
    }
    validate_single(index, field, value, depth + 1)
}

fn map_entry<'a>(
    index: &'a SchemaIndex,
    field: &FieldDescriptorProto,
) -> Option<&'a DescriptorProto> {
    if field.label() != FieldDescriptorProtoLabel::Repeated || field.r#type() != Type::Message {
        return None;
    }
    let name = field.type_name.as_deref()?.trim_start_matches('.');
    let descriptor = index.messages.get(name)?;
    descriptor
        .options
        .as_ref()
        .is_some_and(|options| options.map_entry == Some(true))
        .then_some(descriptor)
}

fn validate_map_key(
    _index: &SchemaIndex,
    entry: &DescriptorProto,
    key: &str,
) -> Result<(), RequestError> {
    let field = entry
        .field
        .iter()
        .find(|field| field.number == Some(1))
        .ok_or(RequestError::SchemaUnavailable)?;
    match field.r#type() {
        Type::String => Ok(()),
        Type::Bool if matches!(key, "true" | "false") => Ok(()),
        Type::Int32 | Type::Sint32 | Type::Sfixed32 => parse_canonical_signed::<i32>(key),
        Type::Uint32 | Type::Fixed32 => parse_canonical_unsigned::<u32>(key),
        Type::Int64 | Type::Sint64 | Type::Sfixed64 => parse_canonical_signed::<i64>(key),
        Type::Uint64 | Type::Fixed64 => parse_canonical_unsigned::<u64>(key),
        _ => Err(RequestError::SchemaUnavailable),
    }
}

fn validate_single(
    index: &SchemaIndex,
    field: &FieldDescriptorProto,
    value: &Value,
    depth: usize,
) -> Result<(), RequestError> {
    if value.is_null() {
        return Ok(());
    }
    match field.r#type() {
        Type::Double | Type::Float => value.as_f64().map(|_| ()).ok_or(RequestError::InvalidType),
        Type::Int32 | Type::Sint32 | Type::Sfixed32 => value
            .as_i64()
            .ok_or(RequestError::InvalidType)?
            .try_into()
            .map(|_: i32| ())
            .map_err(|_| RequestError::OutOfRange),
        Type::Uint32 | Type::Fixed32 => value
            .as_u64()
            .ok_or(RequestError::InvalidType)?
            .try_into()
            .map(|_: u32| ())
            .map_err(|_| RequestError::OutOfRange),
        Type::Int64 | Type::Sint64 | Type::Sfixed64 => {
            if let Some(encoded) = value.as_str() {
                return parse_canonical_signed::<i64>(encoded);
            }
            let integer = value.as_i64().ok_or(RequestError::InvalidType)?;
            if integer.unsigned_abs() <= MAX_SAFE_JSON_INTEGER {
                Ok(())
            } else {
                Err(RequestError::OutOfRange)
            }
        }
        Type::Uint64 | Type::Fixed64 => {
            if let Some(encoded) = value.as_str() {
                return parse_canonical_unsigned::<u64>(encoded);
            }
            let integer = value.as_u64().ok_or(RequestError::InvalidType)?;
            if integer <= MAX_SAFE_JSON_INTEGER {
                Ok(())
            } else {
                Err(RequestError::OutOfRange)
            }
        }
        Type::Bool => value.as_bool().map(|_| ()).ok_or(RequestError::InvalidType),
        Type::String => value.as_str().map(|_| ()).ok_or(RequestError::InvalidType),
        Type::Bytes => value
            .as_str()
            .ok_or(RequestError::InvalidType)
            .and_then(|encoded| {
                STANDARD
                    .decode(encoded)
                    .map(|_| ())
                    .map_err(|_| RequestError::InvalidType)
            }),
        Type::Message => {
            let name = field
                .type_name
                .as_deref()
                .ok_or(RequestError::SchemaUnavailable)?
                .trim_start_matches('.');
            validate_message(index, name, value, depth)
        }
        Type::Enum => {
            let name = field
                .type_name
                .as_deref()
                .ok_or(RequestError::SchemaUnavailable)?
                .trim_start_matches('.');
            let enum_name = value.as_str().ok_or(RequestError::InvalidType)?;
            let descriptor = index
                .enums
                .get(name)
                .ok_or(RequestError::SchemaUnavailable)?;
            if descriptor
                .value
                .iter()
                .any(|variant| variant.name.as_deref() == Some(enum_name))
            {
                Ok(())
            } else {
                Err(RequestError::InvalidEnum)
            }
        }
        Type::Group => Err(RequestError::InvalidType),
    }
}

trait ParseCanonical: Sized {
    fn parse_canonical(value: &str) -> Option<Self>;
}

macro_rules! canonical_integer {
    ($type:ty) => {
        impl ParseCanonical for $type {
            fn parse_canonical(value: &str) -> Option<Self> {
                let parsed = value.parse::<Self>().ok()?;
                (parsed.to_string() == value).then_some(parsed)
            }
        }
    };
}

canonical_integer!(i32);
canonical_integer!(u32);
canonical_integer!(i64);
canonical_integer!(u64);

fn parse_canonical_signed<T: ParseCanonical>(value: &str) -> Result<(), RequestError> {
    T::parse_canonical(value)
        .map(|_| ())
        .ok_or(RequestError::OutOfRange)
}

fn parse_canonical_unsigned<T: ParseCanonical>(value: &str) -> Result<(), RequestError> {
    T::parse_canonical(value)
        .map(|_| ())
        .ok_or(RequestError::OutOfRange)
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use serde_json::json;

    use super::{decode_request, decode_request_with_defaults, enum_number, validate_request};
    #[cfg(feature = "code")]
    use crate::transport_impl::flektor_code_v1 as code;
    use crate::transport_impl::flektor_control_v1 as control;

    const LIST_TIMELINE: &str = "/flektor.control.v1.ControlService/ListTimeline";
    const SUBMIT_CONTROL: &str = "/flektor.control.v1.ControlService/SubmitControl";

    #[test]
    fn connect_json_accepts_canonical_nested_oneof_and_rejects_case_value_wrapper() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        let canonical = json!({
            "scope": scope,
            "execution": {"executionId": "execution-1", "runId": "run-1"},
            "action": {"pause": {}}
        });
        assert_eq!(validate_request(SUBMIT_CONTROL, &canonical), Ok(()));

        let wrapper = json!({
            "scope": scope,
            "execution": {"executionId": "execution-1", "runId": "run-1"},
            "action": {"action": {"case": "pause", "value": {}}}
        });
        assert_eq!(
            validate_request(SUBMIT_CONTROL, &wrapper),
            Err((
                StatusCode::BAD_REQUEST,
                "request contains an unknown or non-canonical field".to_owned()
            ))
        );
    }

    #[test]
    fn connect_json_requires_an_explicit_complete_scope() {
        assert_eq!(
            validate_request(LIST_TIMELINE, &json!({"pageSize": 2})),
            Err((
                StatusCode::BAD_REQUEST,
                "request scope must be explicit and complete".to_owned()
            ))
        );
    }

    #[test]
    fn connect_json_rejects_alternate_casing_and_unknown_fields() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        for request in [
            json!({"scope": scope, "page_size": 2}),
            json!({"scope": scope, "pageSize": 2, "unexpected": true}),
        ] {
            assert_eq!(
                validate_request(LIST_TIMELINE, &request),
                Err((
                    StatusCode::BAD_REQUEST,
                    "request contains an unknown or non-canonical field".to_owned()
                ))
            );
        }
    }

    #[test]
    fn connect_json_rejects_numbers_outside_the_protobuf_range() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        assert_eq!(
            validate_request(
                LIST_TIMELINE,
                &json!({"scope": scope, "pageSize": 4294967296_u64})
            ),
            Err((
                StatusCode::BAD_REQUEST,
                "request number is outside the protobuf field range".to_owned()
            ))
        );
    }

    #[test]
    fn connect_json_accepts_canonical_camel_case_and_proto3_uint32() {
        let request = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "pageSize": 4294967295_u64,
            "nodeIds": ["node-a"],
            "eventKinds": ["started"]
        });
        assert_eq!(validate_request(LIST_TIMELINE, &request), Ok(()));
    }

    #[test]
    fn connect_json_resolves_canonical_enum_names_to_protobuf_values() {
        assert_eq!(
            enum_number(
                "/flektor.control.v1.ControlService/GetScheduleReceipt",
                "receiptKind",
                &json!("SCHEDULE_RECEIPT_KIND_OCCURRENCES")
            ),
            Some(2)
        );
        assert_eq!(
            enum_number(
                "/flektor.control.v1.ControlService/ListSchedules",
                "status",
                &json!("SCHEDULE_STATUS_PAUSED")
            ),
            Some(2)
        );
        assert_eq!(
            enum_number(
                "/flektor.control.v1.ControlService/GetScheduleReceipt",
                "receiptKind",
                &json!("OCCURRENCES")
            ),
            None
        );
    }

    #[test]
    fn connect_json_accepts_safe_int64_numbers_and_decimal_strings() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        let execution = json!({"executionId": "execution-1"});
        for cursor in [json!(9_007_199_254_740_991_u64), json!("9007199254740991")] {
            assert_eq!(
                validate_request(
                    "/flektor.control.v1.ControlService/WatchExecution",
                    &json!({
                        "scope": scope.clone(),
                        "execution": execution.clone(),
                        "afterCursor": cursor
                    })
                ),
                Ok(())
            );
        }
    }

    #[test]
    fn serde_request_mapping_decodes_proto3_fields_and_defaults() {
        let value = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "pageSize": 2,
            "execution": {"executionId": "execution-1"},
            "nodeIds": ["node-a"],
            "eventKinds": ["started"]
        });
        assert_eq!(validate_request(LIST_TIMELINE, &value), Ok(()));

        let request = decode_request::<control::ListTimelineRequest>(&value)
            .expect("canonical request maps to the generated protobuf message");
        assert_eq!(request.scope.expect("scope").project, "acme");
        assert_eq!(request.execution.expect("execution").run_id, "");
        assert_eq!(request.page_size, 2);
        assert_eq!(request.node_ids, ["node-a"]);
        assert_eq!(request.event_kinds, ["started"]);
    }

    #[test]
    fn a_schedule_trigger_without_a_revision_stays_without_one() {
        // Arrange
        let value = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "scheduleId": "report",
            "triggerId": "manual",
            "commandId": "manual"
        });

        // Act
        let request =
            decode_request::<control::TriggerScheduleRequest>(&value).expect("trigger request");

        // Assert
        assert_eq!(request.expected_revision, None);
    }

    #[test]
    fn serde_request_mapping_decodes_enums_oneofs_bytes_and_int64_strings() {
        let query = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "filter": {
                "attributes": [{
                    "name": "region",
                    "operator": "ATTRIBUTE_OPERATOR_EQUAL",
                    "keyword": "west"
                }]
            },
            "order": {
                "key": "EXECUTION_ORDER_KEY_STARTED_AT",
                "direction": "ORDER_DIRECTION_ASCENDING"
            }
        });
        let query = decode_request::<control::QueryExecutionsRequest>(&query)
            .expect("canonical enums and oneofs map to generated protobuf fields");
        assert_eq!(query.page_size, 0);
        let order = query.order.expect("order");
        assert_eq!(order.key, 2);
        assert_eq!(order.direction, 1);
        let attribute = &query.filter.expect("filter").attributes[0];
        assert_eq!(attribute.operator, 1);
        assert_eq!(
            attribute.value,
            Some(control::attribute_term::Value::Keyword("west".into()))
        );

        let event = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "eventId": "event-1",
            "eventName": "updated",
            "payloadJson": "AP+A"
        });
        let event = decode_request::<control::PublishEventRequest>(&event)
            .expect("base64 bytes decode to the protobuf byte field");
        assert_eq!(event.payload_json, [0, 255, 128]);

        let migration = json!({
            "scope": {"organization": "acme", "project": "acme", "environment": "prod"},
            "expectedRevision": "9007199254740993"
        });
        let migration = decode_request::<control::ApplyMigrationRequest>(&migration)
            .expect("canonical int64 string decodes without precision loss");
        assert_eq!(migration.expected_revision, 9_007_199_254_740_993_i64);
    }

    #[test]
    fn serde_request_mapping_covers_flat_control_requests() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        let list_executions = json!({
            "scope": scope,
            "pageSize": 25,
            "pageToken": "next",
            "workflowId": "billing",
            "statuses": ["RUNNING"]
        });
        assert_eq!(
            validate_request(
                "/flektor.control.v1.ControlService/ListExecutions",
                &list_executions
            ),
            Ok(())
        );
        let list_executions = decode_request::<control::ListExecutionsRequest>(&list_executions)
            .expect("canonical list request");
        assert_eq!(list_executions.page_size, 25);
        assert_eq!(list_executions.page_token, "next");
        assert_eq!(list_executions.statuses, ["RUNNING"]);

        let migration_receipt = json!({
            "scope": scope,
            "migrationId": "migration-1",
            "commandId": "command-1"
        });
        let migration_receipt =
            decode_request::<control::GetMigrationReceiptRequest>(&migration_receipt)
                .expect("canonical optional execution remains absent");
        assert!(migration_receipt.execution.is_none());
        assert_eq!(migration_receipt.migration_id, "migration-1");

        let create_schedule = json!({
            "scope": scope,
            "scheduleId": "daily",
            "workflowId": "billing",
            "target": {"version": "1.0.0"},
            "specJson": "e30=",
            "commandId": "command-2"
        });
        assert_eq!(
            validate_request(
                "/flektor.control.v1.ControlService/CreateSchedule",
                &create_schedule
            ),
            Ok(())
        );
        let create_schedule = decode_request::<control::CreateScheduleRequest>(&create_schedule)
            .expect("canonical schedule bytes map to generated request");
        assert_eq!(create_schedule.spec_json, b"{}");

        let list_schedules = json!({
            "scope": scope,
            "pageSize": 7,
            "status": "SCHEDULE_STATUS_PAUSED"
        });
        let list_schedules = decode_request::<control::ListSchedulesRequest>(&list_schedules)
            .expect("canonical enum maps to generated request");
        assert_eq!(list_schedules.page_size, 7);
        assert_eq!(list_schedules.status, 2);

        let change_state = json!({
            "scope": scope,
            "scheduleId": "daily",
            "expectedRevision": "9007199254740993",
            "commandId": "command-3",
            "catchUpMode": "SCHEDULE_CATCH_UP_MODE_BOUNDED",
            "catchUpCount": 4
        });
        let change_state = decode_request::<control::ChangeScheduleStateRequest>(&change_state)
            .expect("canonical schedule state request");
        assert_eq!(change_state.expected_revision, 9_007_199_254_740_993);
        assert_eq!(change_state.catch_up_count, 4);
        assert_eq!(change_state.catch_up_mode, 1);

        let batch_control = json!({
            "scope": scope,
            "batchId": "batch-1",
            "commandId": "command-4",
            "expectedRevision": "18446744073709551615"
        });
        let batch_control = decode_request::<control::BatchControlRequest>(&batch_control)
            .expect("canonical uint64 string maps without narrowing");
        assert_eq!(batch_control.expected_revision, u64::MAX);
    }

    #[test]
    fn serde_request_defaults_preserve_gateway_message_and_string_fallbacks() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        let signal = json!({"scope": scope, "name": "ready"});
        let signal = decode_request_with_defaults::<control::SendSignalRequest>(
            &signal,
            &["execution"],
            &[("contentType", "application/json")],
        )
        .expect("gateway defaults map to the generated request");
        assert_eq!(signal.content_type, "application/json");
        assert_eq!(signal.execution.expect("empty execution").execution_id, "");

        let restart = json!({"scope": scope});
        let restart = decode_request_with_defaults::<control::RestartAsNewRequest>(
            &restart,
            &["execution"],
            &[("commandId", "sdk-gateway-restart")],
        )
        .expect("gateway command default maps to the generated request");
        assert_eq!(restart.command_id, "sdk-gateway-restart");
        assert!(restart.derive.is_none());
        assert_eq!(restart.execution.expect("empty execution").run_id, "");

        #[cfg(feature = "code")]
        {
            let code_request = decode_request_with_defaults::<code::RegisterWorkflowRequest>(
                &json!({"scope": {"organization": "acme", "project": "acme", "environment": "prod"}}),
                &[],
                &[
                    ("requestId", "sdk-gateway-register-code"),
                    ("idempotencyKey", "sdk-gateway-register-code"),
                    ("workflowVersion", "1.0.0"),
                ],
            )
            .expect("extension request uses its generated serde message");
            assert_eq!(code_request.request_id, "sdk-gateway-register-code");
            assert_eq!(code_request.workflow_version, "1.0.0");
        }
    }

    #[test]
    fn connect_json_rejects_unsafe_int64_numbers_and_overflowing_strings() {
        let scope = json!({"organization": "acme", "project": "acme", "environment": "prod"});
        let execution = json!({"executionId": "execution-1"});
        for cursor in [
            json!(9_007_199_254_740_992_u64),
            json!("18446744073709551616"),
        ] {
            assert_eq!(
                validate_request(
                    "/flektor.control.v1.ControlService/WatchExecution",
                    &json!({
                        "scope": scope.clone(),
                        "execution": execution.clone(),
                        "afterCursor": cursor
                    })
                ),
                Err((
                    StatusCode::BAD_REQUEST,
                    "request number is outside the protobuf field range".to_owned()
                ))
            );
        }
    }

    #[test]
    fn connect_json_shared_mapping_fixture_is_accepted() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../resources/contract-fixtures/connect-json-mapping.json"
        ))
        .expect("shared Connect JSON fixture is valid JSON");
        for case in fixture["accepted"].as_array().expect("accepted cases") {
            let method = case["method"].as_str().expect("method path");
            let request = &case["request"];
            assert_eq!(
                validate_request(method, request),
                Ok(()),
                "accepted case {}",
                case["id"].as_str().unwrap_or("<unnamed>")
            );
        }
    }

    #[test]
    fn connect_json_shared_mapping_fixture_is_rejected_with_stable_errors() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../resources/contract-fixtures/connect-json-mapping.json"
        ))
        .expect("shared Connect JSON fixture is valid JSON");
        for case in fixture["rejected"].as_array().expect("rejected cases") {
            let method = case["method"].as_str().expect("method path");
            let request = &case["request"];
            let expected = case["error"].as_str().expect("stable error");
            assert_eq!(
                validate_request(method, request),
                Err((StatusCode::BAD_REQUEST, expected.to_owned())),
                "rejected case {}",
                case["id"].as_str().unwrap_or("<unnamed>")
            );
        }
    }
}
