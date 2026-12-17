//! JSON field decoding and protobuf-to-Connect response encoding.

use super::proto_json;
use axum::http::StatusCode;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde::Serialize;
use serde_json::Value;
use std::any::type_name as AnyTypeName;

pub(crate) fn to_camel_json<T: Serialize>(value: T) -> Result<Value, (StatusCode, String)> {
    let value = serde_json::to_value(value)
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if let Some(value) = proto_json::canonicalize_response(AnyTypeName::<T>(), value.clone()) {
        return Ok(value);
    }
    Ok(camelize(value))
}

pub(super) fn camelize(value: Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.into_iter().map(camelize).collect()),
        Value::Object(items) => Value::Object(
            items
                .into_iter()
                .map(|(key, value)| {
                    let key = camel_key(&key);
                    let value = if is_proto_bytes_field(&key) {
                        encode_proto_bytes(value)
                    } else {
                        camelize(value)
                    };
                    (key, value)
                })
                .collect(),
        ),
        value => value,
    }
}

pub(super) fn is_proto_bytes_field(key: &str) -> bool {
    // Connect-JSON represents protobuf `bytes` fields as standard Base64 strings. These are the
    // byte fields emitted by the control responses that pass through `to_camel_json`; request
    // bytes are decoded by `bytes` above.
    matches!(
        key,
        "payload"
            | "baseSnapshotJson"
            | "eventsJson"
            | "snapshotJson"
            | "effectIntentsJson"
            | "redactedDetailsJson"
            | "previewJson"
            | "replayJson"
            | "reportJson"
            | "valueJson"
    )
}

pub(super) fn encode_proto_bytes(value: Value) -> Value {
    match value {
        Value::Array(items) => {
            let bytes = items
                .iter()
                .map(|item| item.as_u64().and_then(|value| u8::try_from(value).ok()))
                .collect::<Option<Vec<_>>>();
            match bytes {
                Some(bytes) => Value::String(STANDARD.encode(bytes)),
                None => Value::Array(items.into_iter().map(encode_proto_bytes).collect()),
            }
        }
        value => camelize(value),
    }
}

pub(super) fn camel_key(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let mut uppercase = false;
    for character in value.chars() {
        if character == '_' {
            uppercase = true;
        } else if uppercase {
            output.extend(character.to_uppercase());
            uppercase = false;
        } else {
            output.push(character);
        }
    }
    output
}

pub(super) fn strings(value: &Value, key: &str) -> Vec<String> {
    let alternate = key
        .split('_')
        .enumerate()
        .map(|(index, part)| {
            if index == 0 {
                part.to_owned()
            } else {
                let mut chars = part.chars();
                chars
                    .next()
                    .map(|first| first.to_uppercase().collect::<String>() + chars.as_str())
                    .unwrap_or_default()
            }
        })
        .collect::<String>();
    value
        .get(key)
        .or_else(|| value.get(alternate.as_str()))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

pub(super) fn string(value: &Value, snake: &str, camel: &str) -> String {
    value
        .get(snake)
        .or_else(|| value.get(camel))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

pub(super) fn string_or(value: &Value, keys: &[&str], fallback: &str) -> String {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .filter(|item| !item.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}

pub(super) fn decode_json_bytes(value: &Value) -> Option<Value> {
    if let Some(object) = value.as_object() {
        return Some(Value::Object(object.clone()));
    }
    let bytes = value
        .as_str()
        .and_then(|encoded| STANDARD.decode(encoded).ok())?;
    serde_json::from_slice(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use serde_json::json;

    use super::camelize;

    #[test]
    fn promise_value_bytes_use_connect_json_base64_encoding() {
        // Arrange
        let value = json!({"value_json": [123, 34, 111, 107, 34, 58, 116, 114, 117, 101, 125]});

        // Act
        let encoded = camelize(value);

        // Assert
        assert_eq!(encoded["valueJson"], STANDARD.encode(br#"{"ok":true}"#));
    }
}
