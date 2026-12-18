use serde::Serialize;
use serde_json::{Map, Number, Value};
use std::iter::repeat_n as IterRepeatN;

/// Maximum magnitude of an integer that is exact and unambiguous in ECMAScript.
pub const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Failures produced while preparing the shared canonical JSON representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CanonicalJsonError {
    #[error("JSON value could not be serialized")]
    Serialization,
    #[error("JSON number is not finite")]
    NonFiniteNumber,
    #[error("JSON integer exceeds the shared safe-integer range")]
    UnsafeInteger,
    #[error("JSON number could not be represented canonically")]
    InvalidNumber,
}

/// Canonical JSON helpers shared by persisted and cross-language fingerprints.
pub struct CanonicalJson;

impl CanonicalJson {
    pub fn canonicalize(value: &Value) -> Value {
        match value {
            Value::Object(object) => {
                let mut entries = object.iter().collect::<Vec<_>>();
                entries.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
                let mut canonical = Map::new();
                for (key, value) in entries {
                    canonical.insert(key.clone(), Self::canonicalize(value));
                }
                Value::Object(canonical)
            }
            Value::Array(items) => Value::Array(items.iter().map(Self::canonicalize).collect()),
            other => other.clone(),
        }
    }

    /// Serializes any Serde value with the shared canonical JSON profile.
    pub fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>, CanonicalJsonError> {
        let value = serde_json::to_value(value).map_err(|_| CanonicalJsonError::Serialization)?;
        Self::to_vec(&value)
    }

    /// Encodes a JSON value with recursively UTF-8-byte-sorted keys and ECMAScript numbers.
    pub fn to_vec(value: &Value) -> Result<Vec<u8>, CanonicalJsonError> {
        let mut output = String::new();
        write_canonical_json(value, &mut output)?;
        Ok(output.into_bytes())
    }

    /// Validates a number against the shared profile without allocating canonical bytes.
    pub fn validate_number(number: &Number) -> Result<(), CanonicalJsonError> {
        canonical_number(number).map(|_| ())
    }
}

fn write_canonical_json(value: &Value, output: &mut String) -> Result<(), CanonicalJsonError> {
    match value {
        Value::Null => output.push_str("null"),
        Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::Number(number) => output.push_str(&canonical_number(number)?),
        Value::String(value) => {
            output.push_str(
                &serde_json::to_string(value).map_err(|_| CanonicalJsonError::Serialization)?,
            );
        }
        Value::Array(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                write_canonical_json(value, output)?;
            }
            output.push(']');
        }
        Value::Object(values) => {
            let mut entries = values.iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
            output.push('{');
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    output.push(',');
                }
                output.push_str(
                    &serde_json::to_string(key).map_err(|_| CanonicalJsonError::Serialization)?,
                );
                output.push(':');
                write_canonical_json(value, output)?;
            }
            output.push('}');
        }
    }
    Ok(())
}

fn canonical_number(number: &Number) -> Result<String, CanonicalJsonError> {
    let rendered = number.to_string();
    let is_floating = rendered
        .bytes()
        .any(|byte| matches!(byte, b'.' | b'e' | b'E'));
    if !is_floating {
        let integer = rendered
            .parse::<i128>()
            .map_err(|_| CanonicalJsonError::UnsafeInteger)?;
        if integer.unsigned_abs() > u128::from(MAX_SAFE_INTEGER) {
            return Err(CanonicalJsonError::UnsafeInteger);
        }
        return Ok(if integer == 0 {
            "0".to_owned()
        } else {
            integer.to_string()
        });
    }

    let value = number.as_f64().ok_or(CanonicalJsonError::InvalidNumber)?;
    if !value.is_finite() {
        return Err(CanonicalJsonError::NonFiniteNumber);
    }
    if value.fract() == 0.0 && value.abs() > MAX_SAFE_INTEGER as f64 {
        return Err(CanonicalJsonError::UnsafeInteger);
    }
    canonical_f64(value)
}

fn canonical_f64(value: f64) -> Result<String, CanonicalJsonError> {
    if !value.is_finite() {
        return Err(CanonicalJsonError::NonFiniteNumber);
    }
    if value == 0.0 {
        return Ok("0".into());
    }
    let rendered = value.to_string();
    let (negative, unsigned) = rendered
        .strip_prefix('-')
        .map_or((false, rendered.as_str()), |value| (true, value));
    let (mantissa, exponent) = unsigned
        .split_once(['e', 'E'])
        .map(|(mantissa, exponent)| {
            exponent
                .parse::<i32>()
                .map(|exponent| (mantissa, exponent))
                .map_err(|_| CanonicalJsonError::InvalidNumber)
        })
        .transpose()?
        .unwrap_or((unsigned, 0));
    let integer_digits = mantissa.find('.').unwrap_or(mantissa.len());
    let mut digits = mantissa
        .bytes()
        .filter(|byte| *byte != b'.')
        .map(char::from)
        .collect::<String>();
    let leading_zero_count = digits.bytes().take_while(|byte| *byte == b'0').count();
    if leading_zero_count == digits.len() {
        return Ok("0".into());
    }
    digits.drain(..leading_zero_count);
    let decimal_position = integer_digits as i32 + exponent - leading_zero_count as i32;
    while digits.ends_with('0') {
        digits.pop();
    }
    let digit_count = digits.len() as i32;
    let mut output = String::new();
    if negative {
        output.push('-');
    }
    if digit_count <= decimal_position && decimal_position <= 21 {
        output.push_str(&digits);
        output.extend(IterRepeatN('0', (decimal_position - digit_count) as usize));
    } else if decimal_position > 0 && decimal_position <= 21 {
        let split = decimal_position as usize;
        output.push_str(&digits[..split]);
        output.push('.');
        output.push_str(&digits[split..]);
    } else if decimal_position > -6 && decimal_position <= 0 {
        output.push_str("0.");
        output.extend(IterRepeatN('0', (-decimal_position) as usize));
        output.push_str(&digits);
    } else {
        output.push(digits.as_bytes()[0] as char);
        if digit_count > 1 {
            output.push('.');
            output.push_str(&digits[1..]);
        }
        let exponent = decimal_position - 1;
        output.push('e');
        if exponent >= 0 {
            output.push('+');
        }
        output.push_str(&exponent.to_string());
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::{CanonicalJson, CanonicalJsonError};
    use serde_json::{Value, json};

    #[test]
    fn canonicalization_sorts_objects_recursively_and_preserves_array_order() {
        let input = json!({"z": [{"b": 2, "a": 1}], "a": 0});

        let canonical = CanonicalJson::canonicalize(&input);

        assert_eq!(canonical.to_string(), r#"{"a":0,"z":[{"a":1,"b":2}]}"#);
    }

    #[test]
    fn shared_number_fixture_matches_canonical_bytes_and_rejections() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/canonical-json-number-profile.json"
        ))
        .expect("canonical number fixture");
        let cases = fixture["cases"].as_array().expect("number cases");

        for case in cases {
            let input = case["input"].as_str().expect("number input");
            let value: Value = serde_json::from_str(input).expect("valid JSON number input");
            let result = CanonicalJson::to_vec(&value);
            if let Some(expected) = case["canonical"].as_str() {
                assert_eq!(
                    result.expect("canonical number"),
                    expected.as_bytes(),
                    "case {}",
                    case["name"].as_str().unwrap_or("unnamed")
                );
            } else {
                assert!(
                    matches!(result, Err(CanonicalJsonError::UnsafeInteger)),
                    "case {} should reject an unsafe integer",
                    case["name"].as_str().unwrap_or("unnamed")
                );
            }
        }
    }

    #[test]
    fn canonical_writer_sorts_recursively_and_normalizes_ecmascript_numbers() {
        let first = json!({"z": [{"b": 1.0, "a": -0.0}], "a": 0.000001});
        let second: Value =
            serde_json::from_str(r#"{"a":0.000001,"z":[{"a":0.0,"b":1.0}]}"#).expect("valid JSON");

        assert_eq!(
            CanonicalJson::to_vec(&first).expect("canonical bytes"),
            br#"{"a":0.000001,"z":[{"a":0,"b":1}]}"#
        );
        assert_eq!(
            CanonicalJson::to_vec(&first).expect("canonical bytes"),
            CanonicalJson::to_vec(&second).expect("canonical bytes")
        );
    }
}
