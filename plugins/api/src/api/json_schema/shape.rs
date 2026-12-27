use std::fmt::Write as _;

use serde_json::Value;

/// JSON type matching helpers used by instance validation.
pub struct JsonType;

impl JsonType {
    pub(super) fn type_description(value: &Value) -> String {
        match value {
            Value::Array(names) => names
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(" | "),
            other => other.as_str().unwrap_or("any").to_string(),
        }
    }

    pub(super) fn type_matches(declared: &Value, instance: &Value) -> bool {
        match declared {
            Value::String(name) => Self::single_type_matches(name, instance),
            Value::Array(names) => names
                .iter()
                .filter_map(Value::as_str)
                .any(|name| Self::single_type_matches(name, instance)),
            _ => true,
        }
    }

    fn single_type_matches(name: &str, instance: &Value) -> bool {
        match name {
            "object" => instance.is_object(),
            "array" => instance.is_array(),
            "string" => instance.is_string(),
            "boolean" => instance.is_boolean(),
            "null" => instance.is_null(),
            "number" => instance.is_number(),
            "integer" => instance
                .as_f64()
                .is_some_and(|value| value.fract() == 0.0 && value.is_finite()),
            _ => true,
        }
    }

    pub(super) fn type_name(instance: &Value) -> &'static str {
        match instance {
            Value::Null => "null",
            Value::Bool(_) => "boolean",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }
}

/// Canonical JSON-schema path formatting helpers.
pub struct SchemaPath;

impl SchemaPath {
    pub(super) fn document_path(path: &str) -> String {
        format!("schema{path}")
    }

    pub(super) fn join(path: &str, segment: &str) -> String {
        if path.is_empty() {
            segment.to_string()
        } else {
            format!("{path}.{segment}")
        }
    }

    pub(super) fn display_path(path: &str) -> String {
        if path.is_empty() {
            "$".to_string()
        } else {
            path.to_string()
        }
    }

    pub(super) fn push_pointer(path: &mut String, segment: &str) {
        path.push('/');
        for character in segment.chars() {
            match character {
                '~' => path.push_str("~0"),
                '/' => path.push_str("~1"),
                other => path.push(other),
            }
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "Formatting an index into the in-memory String cannot fail."
    )]
    pub(super) fn push_pointer_index(path: &mut String, index: usize) {
        write!(path, "/{index}").expect("writing to a String cannot fail");
    }

    pub(super) fn decode_reference(reference: &str) -> Option<Vec<String>> {
        let pointer = reference.strip_prefix("#/")?;
        let tokens = pointer
            .split('/')
            .map(Self::decode_pointer_token)
            .collect::<Option<Vec<_>>>()?;
        (tokens.first().is_some_and(|token| token == "$defs") && tokens.len() >= 2)
            .then_some(tokens)
    }

    fn decode_pointer_token(token: &str) -> Option<String> {
        let bytes = token.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%' {
                let high = Self::hex_nibble(*bytes.get(index + 1)?)?;
                let low = Self::hex_nibble(*bytes.get(index + 2)?)?;
                decoded.push((high << 4) | low);
                index += 3;
            } else {
                decoded.push(bytes[index]);
                index += 1;
            }
        }
        let decoded = String::from_utf8(decoded).ok()?;
        let mut unescaped = String::with_capacity(decoded.len());
        let mut chars = decoded.chars();
        while let Some(character) = chars.next() {
            if character != '~' {
                unescaped.push(character);
                continue;
            }
            match chars.next()? {
                '0' => unescaped.push('~'),
                '1' => unescaped.push('/'),
                _ => return None,
            }
        }
        Some(unescaped)
    }

    fn hex_nibble(byte: u8) -> Option<u8> {
        match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        }
    }
}
